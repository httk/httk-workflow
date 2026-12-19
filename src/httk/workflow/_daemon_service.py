"""Foreground broker for the confined workspace daemon."""

import argparse
import errno
import json
import logging
import math
import os
import re
import signal
import stat
import sys
import threading
import time
from collections.abc import Callable, Collection, Mapping
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from types import FrameType
from typing import TypedDict, cast

from httk.core.crypto import SIGNATURE_ALGORITHMS, signature_algorithm_available

from . import _fs, _kernel
from ._daemon_activation import activation_document, policy_digest, read_active_snapshot, verify_active_snapshot
from ._daemon_auth import CLOCK_SKEW_SECONDS, check_request_time, sign_response, verify_request
from ._daemon_document import DAEMON_DOCUMENT, accepted_keys, daemon_document
from ._daemon_jobs import JobExecutor
from ._daemon_keys import (
    REKEY_OWNERSHIP_HINT,
    read_response_seed,
    require_request_verification,
    require_response_signing,
    response_public_key,
    response_seed_path,
)
from ._daemon_mailbox import MAX_DIRECTORY_ENTRIES, MAX_SCANNED_ENTRIES, MailboxDirectory
from ._daemon_policy import Policy, _open_directory, load_policy
from ._daemon_protocol import Request, Response, decode_request, encode_response, request_digest
from ._daemon_scope import read_execution_scope
from ._daemon_slurm import KILL_GRACE_SECONDS, SchedulerError, SlurmGateway, Submission, excerpt
from ._daemon_state import CapacityError, ConflictError, Entry, Ledger, LedgerError, refusal_response
from ._daemon_succession import (
    Succession,
    Successions,
    check_rotation,
    clear_succession,
    clearing_markers,
    clearing_refusal,
    heal_successions,
    key_fingerprint,
    ownership,
    pending_clearings,
    read_successions,
    record_succession,
)
from ._durations import effective_time_limit
from ._exchange import ExchangeUnavailableError, publish_file
from .models import LAUNCHERS_DIRECTORY
from .workspace import Workspace

_LOGGER = logging.getLogger(__name__)
_SNAPSHOT_POLICY = Path("/tmp/daemon-policy.json")
_STATE_DIRECTORY = Path("/tmp/control")
_DAEMON_DIRECTORY = Path("/tmp/daemon")
_EXCHANGE_DIRECTORY = Path("/tmp/daemon-exchange")
_HANDLE = re.compile(r"[0-9a-f]{32}\Z")
_JOB_ID = re.compile(r"[1-9][0-9]{0,19}\Z")
_CLUSTER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z")
#: The least time between two scheduler checks of the submitted managers.
_OBSERVE_SECONDS = 60.0
#: The least time between two retirements of the settled ledger history.
_RETIRE_SECONDS = 3600.0
#: How long a manager may be unknown to both squeue and sacct before it is reported ``GONE``.
_GONE_SECONDS = 30 * 60.0
#: Added to the longest a scheduler call can take (``command_timeout`` plus the kill grace of
#: :func:`httk.workflow._daemon_slurm._run`) before an unanswered submit decision counts as unconfirmed.
_RECOVERY_MARGIN_SECONDS = 60.0
_MAX_LOG_BYTES = 1024 * 1024
_PUBLISHED = ("scheduler_state", "exit_code", "started_at", "ended_at", "log")
_FINAL_STATES = frozenset(
    {
        "COMPLETED",
        "FAILED",
        "CANCELLED",
        "TIMEOUT",
        "OUT_OF_MEMORY",
        "NODE_FAIL",
        "PREEMPTED",
        "BOOT_FAIL",
        "DEADLINE",
    }
)
#: Scheduler states of a manager that holds, or is about to hold, its allocation.
_RUNNING_STATES = frozenset({"RUNNING", "COMPLETING", "STAGE_OUT", "SIGNALING", "SUSPENDED", "STOPPED", "RESIZING"})
#: Scheduler states of a manager still waiting for its allocation.
_QUEUED_STATES = frozenset(
    {None, "PENDING", "CONFIGURING", "REQUEUED", "REQUEUE_HOLD", "REQUEUE_FED", "RESV_DEL_HOLD", "SPECIAL_EXIT"}
)
#: Final scheduler states of a manager that did not complete, and ``GONE``.
_FAILED_STATES = (_FINAL_STATES - {"COMPLETED", "CANCELLED"}) | {"GONE"}
_COUNTED = ("starting", "queued", "running", "unknown", "completed", "failed", "cancelled")
#: The service exit status after the active configuration changed, so ``daemon run`` starts it again (EX_TEMPFAIL).
RELOAD_EXIT_STATUS = 75
_MAX_WARNED = 4096
_MAX_REPORTED = 4096
_MANAGERS_FORMAT = "httk-workspace-daemon-managers"
_MANAGERS_VERSION = 4


class _Observation(TypedDict):
    job_id: str
    cluster: str
    scheduler_state: str
    exit_code: str | None
    started_at: str | None
    ended_at: str | None
    final: bool
    log_published: bool
    checked_at: float
    unknown_since: float | None


_OBSERVATION_TYPES: dict[str, tuple[type, ...]] = {
    "job_id": (str,),
    "cluster": (str,),
    "scheduler_state": (str,),
    "exit_code": (str, type(None)),
    "started_at": (str, type(None)),
    "ended_at": (str, type(None)),
    "final": (bool,),
    "log_published": (bool,),
    "checked_at": (int, float),
    "unknown_since": (int, float, type(None)),
}


def _read_tail(path: Path, limit: int) -> bytes:
    """Return at most the last ``limit`` bytes of a regular file, without following or blocking on it.

    A symlink raises ``OSError`` with ``ELOOP``, and any other non-regular file ``ValueError``.
    """

    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    try:
        information = os.fstat(descriptor)
        if not stat.S_ISREG(information.st_mode):
            raise ValueError("not a regular file")
        os.lseek(descriptor, max(0, information.st_size - limit), os.SEEK_SET)
        data = bytearray()
        while len(data) < limit and (chunk := os.read(descriptor, limit - len(data))):
            data.extend(chunk)
        return bytes(data)
    finally:
        os.close(descriptor)


def _manager_counts(rows: list[dict[str, str | None]]) -> tuple[int, ...]:
    """Count published manager rows as starting, queued, running, unknown, completed, failed and cancelled.

    Starts that were refused or answered without a submission are not managers and are not counted.
    """

    counts: dict[str, int] = dict.fromkeys(_COUNTED, 0)
    for row in rows:
        ledger, state = row["state"], row["scheduler_state"]
        if ledger in ("received", "submitting"):
            key = "starting"
        elif ledger == "uncertain":
            key = "unknown"
        elif ledger != "submitted":
            continue
        elif state in _QUEUED_STATES:
            key = "queued"
        elif state in _RUNNING_STATES:
            key = "running"
        elif state == "COMPLETED":
            key = "completed"
        elif state == "CANCELLED":
            key = "cancelled"
        elif state in _FAILED_STATES:
            key = "failed"
        else:  # UNKNOWN, and any state this daemon does not recognize
            key = "unknown"
        counts[key] += 1
    return tuple(counts.values())


def _parse_observation(data: bytes | None) -> _Observation | None:
    """Validate one stored scheduler observation; anything absent or invalid reads as unobserved."""

    if data is None:
        return None
    try:
        entry = json.loads(data)
    except (ValueError, RecursionError):
        return None
    if (
        not isinstance(entry, dict)
        or set(entry) != set(_OBSERVATION_TYPES)
        or not all(type(entry[key]) in types for key, types in _OBSERVATION_TYPES.items())
        or _JOB_ID.fullmatch(entry["job_id"]) is None
    ):
        return None
    return cast(_Observation, entry)


class ExchangePublisher:
    """Publish ``managers.json`` and the managers' launcher logs into the workspace exchange.

    Every call reopens the exchange from its path without following a symlink and installs through the exchange
    module's descriptor-anchored primitive (an exclusive temporary and a rename), so a name the client planted is
    replaced, never followed. Nothing in the exchange is read back, and a failure is logged once per name and never
    raised: the exchange is hostile territory and the daemon's requests do not depend on it.

    :param exchange: Absolute path of the exchange directory, as the broker sandbox sees it.
    :param enrollment_id: Enrollment identity published in ``managers.json``.
    :raises ValueError: If ``exchange`` is not absolute or contains ``..``.
    """

    def __init__(self, exchange: Path, enrollment_id: str) -> None:
        if not isinstance(exchange, Path) or not exchange.is_absolute() or ".." in exchange.parts:
            raise ValueError("exchange must be an absolute path without '..'")
        self._exchange = exchange
        self._enrollment_id = enrollment_id
        self._reported: set[tuple[str, str]] = set()
        self._managers: list[dict[str, str | None]] | None = None

    def _report(self, name: str, reason: str) -> None:
        # ponytail: one log line per name and reason until 4096 distinct pairs, then the memory resets.
        if (name, reason) in self._reported:
            return
        if len(self._reported) >= _MAX_REPORTED:
            self._reported.clear()
        self._reported.add((name, reason))
        _LOGGER.warning("daemon_exchange_publish_failed name=%s reason=%s", name, reason)

    def _publish(self, name: str, data: bytes, *, directory: str | None = None) -> bool:
        try:
            exchange = _open_directory(self._exchange)
            try:
                publish_file(exchange, name, data, directory=directory)
            finally:
                os.close(exchange)
        except ExchangeUnavailableError as exc:
            self._report(name, str(exc))
            return False
        except OSError as exc:
            self._report(name, exc.strerror or type(exc).__name__)
            return False
        return True

    def poll(self, managers: list[dict[str, str | None]]) -> None:
        """Publish ``managers.json`` when its rows changed.

        :param managers: The manager rows to publish.
        """

        if managers == self._managers:
            return
        document = {
            "format": _MANAGERS_FORMAT,
            "format_version": _MANAGERS_VERSION,
            "enrollment_id": self._enrollment_id,
            "generated_at": datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z"),
            "managers": managers,
        }
        data = json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")
        if self._publish("managers.json", data):
            self._managers = managers

    def publish_daemon_document(self, data: bytes) -> bool:
        """Publish ``daemon.json`` again, after the accepted keys changed.

        :param data: The document (:func:`httk.workflow._daemon_document.daemon_document`).
        :return: Whether the file was installed; a failure is logged.
        """

        return self._publish(DAEMON_DOCUMENT, data)

    def daemon_document_installed(self, data: bytes) -> bool:
        """Return whether ``daemon.json`` holds exactly *data* now.

        The only read of the exchange: the published document is compared with the one this instance would install,
        so whichever instance or operator installed another one (a stale set of accepted keys, or a client's file),
        the next poll installs it again. It is opened by descriptor without following a symlink or blocking on a
        FIFO, and read up to one byte more than *data*; anything unreadable, larger or different is not current.

        :param data: The document this instance would install.
        :return: Whether the installed document is byte for byte *data*.
        """

        try:
            exchange = _open_directory(self._exchange)
            try:
                return _fs.read_bounded(_fs.anchored(exchange, DAEMON_DOCUMENT), len(data), nonblock=True) == data
            finally:
                os.close(exchange)
        except (OSError, ValueError, _fs.UnsafePath, _fs.TooLarge):
            return False

    def publish_log(self, handle: str, data: bytes) -> bool:
        """Publish one manager's Slurm (launcher) output tail as ``launchers/<handle>.log``.

        :param handle: The manager's broker-issued handle: 32 lowercase hexadecimal digits.
        :param data: The bytes to publish.
        :return: Whether the file was installed; a failure is logged.
        :raises ValueError: If ``handle`` is not a broker-issued handle.
        """

        if _HANDLE.fullmatch(handle) is None:
            raise ValueError("handle must be 32 lowercase hexadecimal digits")
        return self._publish(f"{handle}.log", data, directory="launchers")


class _ActivationChanged(Exception):
    """The active snapshot pointer no longer names the policy this instance serves."""


class Broker:
    """Process bounded mailbox requests against the shared lock-free ledger.

    Any number of brokers may serve one enrollment at once. At the start of every poll, and before every
    admission and every decision, a broker calls *activation*; when it reports a change, the broker finishes its
    current step and retires (:attr:`retired`), never between a ``submit`` decision and the submission itself.

    :param policy: Validated protected daemon policy.
    :param gateway: Fixed Slurm gateway for scheduler operations.
    :param ledger: The enrollment's durable daemon ledger.
    :param requests: Descriptor-anchored request mailbox.
    :param responses: Descriptor-anchored response mailbox.
    :param exchange: Publisher of ``managers.json`` and launcher logs into the workspace exchange; ``None``
        skips publication.
    :param response_seed: Validated protected response-signing seed.
    :param observe: Follow submitted manager jobs with the scheduler, keeping each observation in the ledger.
    :param activation: Check that the active snapshot is still the one this broker serves; raising
        ``ValueError`` or ``OSError`` retires the broker. ``None`` never retires it.
    :param mailboxes: Reopen the request and response mailboxes; called at the start of every poll, so a
        client that replaced either directory is followed (or, for a symlink, refused) at the next poll.
        The broker then owns and closes the mailboxes it holds. ``None`` keeps *requests* and *responses*.
    :param job_executor: Authenticated workspace-job command executor; ``None`` refuses job commands.
    :param history_days: How many days a settled request, and a manager start after its manager ended and its log
        was published, stays in the ledger and ``managers.json``; at most once an hour, older history is retired
        (:meth:`httk.workflow._daemon_state.Ledger.retire`), which frees its quota slots. ``None`` never retires.
        A request is never retired while a replay of it could still be accepted (its lifetime plus clock skew).
    :raises ValueError: If the response seed is invalid or cannot sign here, an authorized key's requests cannot be
        verified here, or *history_days* is not a finite non-negative number.
    """

    def __init__(
        self,
        policy: Policy,
        gateway: SlurmGateway,
        ledger: Ledger,
        requests: MailboxDirectory,
        responses: MailboxDirectory,
        *,
        exchange: ExchangePublisher | None = None,
        response_seed: Path,
        observe: bool = False,
        activation: Callable[[], None] | None = None,
        mailboxes: Callable[[], tuple[MailboxDirectory, MailboxDirectory]] | None = None,
        job_executor: JobExecutor | None = None,
        history_days: float | None = None,
    ) -> None:
        if not isinstance(response_seed, Path):
            raise ValueError("response_seed must be a Path")
        if history_days is not None and (
            isinstance(history_days, bool)
            or not isinstance(history_days, (int, float))
            or not math.isfinite(history_days)
            or history_days < 0
        ):
            raise ValueError("history_days must be a finite non-negative number or None")
        require_response_signing(response_seed)
        require_request_verification(policy.authorized_keys)
        self.policy = policy
        self.gateway = gateway
        self.ledger = ledger
        self.requests = requests
        self.responses = responses
        self.exchange = exchange
        self.response_seed = response_seed
        self.observe = observe
        self.activation = activation
        self.mailboxes = mailboxes
        self.job_executor = job_executor
        self.history_days = history_days
        self._mailbox_problem: str | None = None
        #: Rejected publications that could be neither removed nor set aside, in the directory identified.
        self._stuck: set[str] = set()
        self._stuck_identity: tuple[int, int] | None = None
        #: Set once the active snapshot changed: this broker admits and decides nothing more.
        self.retired = False
        self._observed_at: float | None = None
        self._retired_at: float | None = None
        self._warned: set[tuple[str, str]] = set()
        self._counts: tuple[int, ...] | None = None
        #: Why ``daemon.json`` could not be built at the last attempt, logged once until it changes or clears.
        self._unpublishable: str | None = None
        #: The succession conflicts last logged, logged again only when they change.
        self._conflicts: dict[str, tuple[str, ...]] = {}

    def _successions(self) -> Successions:
        """Return the recorded key successions; none for a version 6 policy, which honours none. A version 7 policy
        honours them whether or not ``key_rotation`` admits new rotations.

        :return: The successions.
        :raises LedgerError: If a record is invalid: protected state is damaged.
        """

        if self.policy.key_epochs is None:
            return Successions()
        try:
            return read_successions(self.ledger.directory)
        except ValueError as exc:
            raise LedgerError(f"invalid daemon key successions: {exc}") from exc

    def owns(self, request_key: str | None, owner_key: str | None) -> bool:
        """Return whether a request signed by *request_key* controls what *owner_key* owns: the same key, or a key
        the daemon rotated it to (:meth:`httk.workflow._daemon_succession.Successions.owns`).

        :param request_key: The key that signed the request.
        :param owner_key: The key that signed the start of the manager.
        :return: Whether the request controls it.
        """

        if request_key is None or owner_key is None:
            return False
        return request_key == owner_key or self._successions().owns(request_key, owner_key, self.policy.listings)

    @staticmethod
    def _response(request: Request, outcome: str, **fields: str | None) -> Response:
        return Response(
            request.request_id,
            request.workspace_id,
            request.enrollment_id,
            request_digest(request),
            outcome,
            **fields,
        )

    @classmethod
    def _request_refusal(
        cls, request: Request, reason: str, detail: str | None = None, **rotation: str | None
    ) -> Response:
        """Build a refusal with the command identity required by job operations, and the *rotation* fields of a
        ``key_rotated`` refusal (:meth:`_rotation_fields`)."""

        fields: dict[str, str | None] = {"reason": reason, "detail": detail, **rotation}
        if request.operation == "job_request":
            fields["command_id"] = request.request_id
            fields["detail"] = detail or reason.replace("_", " ")
        elif request.operation == "job_request_status":
            fields["command_id"] = request.command_id
            fields["detail"] = detail or reason.replace("_", " ")
        return cls._response(request, "refused", **fields)

    def _fence(self) -> None:
        """Re-read the active snapshot pointer before an admission or a decision."""

        if self.activation is None:
            return
        try:
            self.activation()
        except (OSError, ValueError) as exc:
            raise _ActivationChanged(str(exc)) from exc

    def _publish(self, publication: str, request: Request, response: Response) -> None:
        """Sign a response, install it while its request is still published, then consume the request.

        Two instances serving one request may both sign and install a response, and their bytes can differ: a
        composite signature is randomized. A client never compares bytes; it verifies the signature against the
        pinned key and then compares the authenticated fields with its request
        (:func:`httk.workflow._daemon_client.decode_matching_response`), so whichever installation it reads is
        accepted on its merits. The request is looked up by name just before the installation: when the client
        already consumed the response and removed its request, a late instance installs nothing. A response name the client blocked (a directory there) is
        logged and its request discarded: the exchange is client territory and must not stop the daemon.
        """

        signed = sign_response(response, seed_path=self.response_seed)
        if self.requests.lstat(publication) is None:
            _LOGGER.debug("daemon_response_skipped request_id=%s: the request is gone", request.request_id)
            return
        try:
            self.responses.replace(f"{request.request_id}.json", encode_response(signed))
        except OSError as exc:
            _LOGGER.warning(
                "daemon_response_unpublishable request_id=%s reason=%s",
                request.request_id,
                exc.strerror or type(exc).__name__,
            )
            self._discard_invalid(publication, "response_unpublishable")
            return
        _LOGGER.info(
            "daemon_request request_id=%s operation=%s outcome=%s reason=%s handle=%s",
            request.request_id,
            request.operation,
            response.outcome,
            response.reason,
            response.handle,
        )
        try:
            self.requests.remove(publication)
        except FileNotFoundError:
            pass

    def _wrong_type(self, publication: str) -> bool:
        """Report whether a publication that failed to read is established as not a regular file (by lstat)."""

        try:
            information = self.requests.lstat(publication)
        except OSError:
            return False
        return information is not None and not stat.S_ISREG(information.st_mode)

    def _unreadable(self, publication: str, exc: OSError) -> None:
        """Log, once per publication and reason, a read failure that may be transient; the request stays."""

        reason = exc.strerror or type(exc).__name__
        if ("unreadable:" + publication, reason) in self._warned:
            return
        # ponytail: one line per publication and reason until 4096 pairs, then the memory resets.
        if len(self._warned) >= _MAX_WARNED:
            self._warned.clear()
        self._warned.add(("unreadable:" + publication, reason))
        _LOGGER.warning("daemon_request_unreadable publication=%s reason=%s: retried next poll", publication, reason)

    def _discard_invalid(self, publication: str, code: str) -> None:
        """Remove a rejected publication; set an unremovable one aside, or at least stop scanning it."""

        _LOGGER.warning("daemon_request_rejected code=%s publication=%s", code, publication)
        try:
            self.requests.remove(publication)
            return
        except FileNotFoundError:
            return
        except OSError:
            pass  # a directory, or an entry this process may not unlink
        try:
            aside = self.requests.set_aside(publication)
        except FileNotFoundError:
            return
        except OSError as exc:
            # ponytail: remembered per mailbox directory up to the scan bound; beyond it they may starve again.
            if len(self._stuck) < MAX_SCANNED_ENTRIES:
                self._stuck.add(publication)
            _LOGGER.warning(
                "daemon_request_unremovable publication=%s reason=%s: skipped from now on",
                publication,
                exc.strerror or type(exc).__name__,
            )
            return
        _LOGGER.info("daemon_request_set_aside publication=%s name=%s", publication, aside)

    def _finish(self, entry: Entry, response: Response) -> Response:
        """Link a response durably and return the stored one (another instance's, when it was first)."""

        stored = self.ledger.finish(entry.request.request_id, response).response
        if stored is None:
            raise LedgerError("finished request has no response")
        return stored

    def _refuse(self, entry: Entry, reason: str, detail: str | None = None, **rotation: str | None) -> Response:
        request = entry.request
        handle = request.handle
        return self._finish(
            entry,
            self._response(
                request, "refused", reason=reason, detail=detail, **rotation, **({"handle": handle} if handle else {})
            ),
        )

    @staticmethod
    def _scheduler_failed(request: Request, handle: str, exc: SchedulerError) -> str | None:
        """Log one failed scheduler call and return its bounded response detail."""

        detail = excerpt(str(exc), 1000) or None
        _LOGGER.warning(
            "daemon_scheduler_failed request_id=%s operation=%s handle=%s detail=%s",
            request.request_id,
            request.operation,
            handle,
            detail,
        )
        return detail

    def _rotation_fields(self, key: str | None, successions: Successions) -> dict[str, str | None]:
        """Return the structured rotation fields of a response about *key*: the fingerprints of its honoured
        successor and of its chain's accepted tip; empty when *key* was not rotated."""

        successor = successions.successor(key, self.policy.listings)
        if successor is None:
            return {}
        tip = successions.tip(key, self.policy.listings)
        return {"successor": key_fingerprint(successor), "chain_tip": None if tip is None else key_fingerprint(tip)}

    def _rotated(self, request: Request) -> tuple[str, dict[str, str | None]] | None:
        """Return the refusal detail and rotation fields of a request whose signing key the daemon rotated, or
        ``None`` when it was not.

        A rotated key signs nothing new: its request is refused before it is admitted, and an admitted one that
        nothing was decided for yet (an instance crashed after admitting it) is refused before it is decided.
        """

        successions = self._successions()
        successor = successions.rotated_to(request.operator_key, self.policy.listings)
        if successor is None:
            return None
        fingerprint = key_fingerprint(successor)
        detail = (
            f"this key was rotated to {fingerprint}: sign with that key (--operator SHORT#{fingerprint}; "
            "'httk identity show' lists the ring)"
        )
        return detail, self._rotation_fields(request.operator_key, successions)

    def _refusal_reason(self, request: Request) -> str | None:
        """Return why a start must be refused, or ``None`` when it may be submitted."""

        assert request.profile is not None
        try:
            check_request_time(request, max_age=self.policy.request_max_age)
        except ValueError:
            return "request_expired"
        if self._rotated(request) is not None:
            return "key_rotated"
        try:
            launcher = self.policy.launcher(request.profile)
        except ValueError:
            return "invalid_configuration"
        if request.configuration_digest != self.policy.configuration_digest(request.profile):
            return "stale_configuration"
        if request.time_limit is not None:
            try:
                effective_time_limit(dict(launcher.settings), request.time_limit)
            except ValueError:
                return "time_limit_exceeded"
        return None

    def _start(self, entry: Entry) -> Response | None:
        """Decide a start once across all instances; the submit winner submits it.

        :param entry: The admitted start.
        :return: The stored response, or ``None`` while another instance's submission is unanswered.
        """

        request = entry.request
        handle = entry.handle
        if handle is None or request.profile is None:
            raise LedgerError("invalid admitted manager start")
        won = False
        if entry.decision is None:
            # _execute re-read the active snapshot just before: this is the decision's fence.
            entry, won = self.ledger.decide(request.request_id, reason=self._refusal_reason(request))
        decision = entry.decision
        assert decision is not None
        if decision.kind == "refuse":
            # Deterministic: any instance links it, also after the decider crashed.
            assert decision.reason is not None
            return self._finish(entry, refusal_response(request, handle, decision.reason))
        if won:
            return self._submit(entry)
        return entry.response

    def _submit(self, entry: Entry) -> Response:
        """Run the submission this instance won, record the scheduler identity, then the response."""

        request = entry.request
        handle = entry.handle
        assert handle is not None and request.profile is not None
        if request.operator_key is None:
            raise LedgerError("admitted manager start has no operator key")
        # The manager claims the jobs of the key and of every key the daemon rotated to it.
        predecessors = self._successions().predecessors(request.operator_key, self.policy.listings)
        time_limit: str | None = None
        try:
            launcher = self.policy.launcher(request.profile)
            time_limit = effective_time_limit(dict(launcher.settings), request.time_limit)
            if predecessors:
                submission = self.gateway.submit(
                    launcher,
                    handle,
                    operator_key=request.operator_key,
                    time_limit=request.time_limit,
                    predecessors=predecessors,
                )
            else:
                submission = self.gateway.submit(
                    launcher, handle, operator_key=request.operator_key, time_limit=request.time_limit
                )
            if (
                type(submission) is not Submission
                or _JOB_ID.fullmatch(submission.job_id) is None
                or _CLUSTER.fullmatch(submission.cluster) is None
                or submission.cluster != self.policy.cluster
            ):
                raise SchedulerError("invalid protected submission identity")
        except SchedulerError as exc:
            response = self._response(
                request,
                "uncertain",
                handle=handle,
                reason="submission_unconfirmed",
                detail=self._scheduler_failed(request, handle, exc),
                time_limit=time_limit,
            )
            return self._finish(entry, response)

        self.ledger.record_scheduler(request.request_id, submission.job_id, submission.cluster)
        _LOGGER.info(
            "daemon_submitted handle=%s job_id=%s cluster=%s time_limit=%s log=%s",
            handle,
            submission.job_id,
            submission.cluster,
            time_limit or "-",
            self.policy.workspace / LAUNCHERS_DIRECTORY / f"{handle}.out",
        )
        return self._finish(entry, self._response(request, "submitted", handle=handle, time_limit=time_limit))

    def _manager(self, entry: Entry) -> Response:
        request = entry.request
        if request.handle is None:
            raise LedgerError("manager request has no handle")
        # The scheduler identity decides, also when the start's response was a premature "uncertain".
        manager = self.ledger.lookup_manager(request.handle)
        if manager is None or manager.job_id is None or manager.cluster is None:
            return self._refuse(entry, "unknown_manager")
        if manager.cluster != self.policy.cluster:
            raise LedgerError("stored scheduler cluster does not match policy")

        try:
            check_request_time(request, max_age=self.policy.request_max_age)
        except ValueError:
            return self._refuse(entry, "request_expired")
        # Only the key that signed the start, and the keys the daemon rotated it to, control the manager. Every
        # admitted start was verified, so its stored request carries the key; a stored start without one (none is
        # known) would be controlled by any key.
        if manager.request.operator_key is not None and not self.owns(
            request.operator_key, manager.request.operator_key
        ):
            return self._refuse(
                entry,
                "not_owner",
                f"only the key that started the manager, or a key the daemon rotated it to, may control it; "
                f"{REKEY_OWNERSHIP_HINT}",
            )

        if request.operation == "manager_status":
            try:
                scheduler_state = self.gateway.status(manager.job_id, manager.cluster, request.handle)
                response = self._response(
                    request,
                    "status",
                    handle=request.handle,
                    scheduler_state=scheduler_state,
                )
            except SchedulerError as exc:
                # A status outcome carries no reason, so the detail is only logged.
                self._scheduler_failed(request, request.handle, exc)
                response = self._response(
                    request,
                    "status",
                    handle=request.handle,
                    scheduler_state="UNKNOWN",
                )
            return self._finish(entry, response)
        try:
            self.gateway.cancel(manager.job_id, manager.cluster, request.handle)
        except SchedulerError as exc:
            return self._refuse(entry, "scheduler_unavailable", self._scheduler_failed(request, request.handle, exc))
        return self._finish(entry, self._response(request, "cancel_requested", handle=request.handle))

    def _undecided(self, entry: Entry) -> bool:
        """Whether nothing was decided for an admitted request without a response: it is to be executed afresh, not
        recovered. A start's decision (:meth:`_start`) and a job command's execution decision are recovered, and a
        rotation (:meth:`_rotate`) checks its own preconditions again."""

        operation = entry.request.operation
        if operation in ("start_manager", "rotate_key"):
            return False
        if operation == "job_request":
            return self.job_executor is not None and self.ledger.execution_decision(entry) is None
        return True

    def _execute(self, entry: Entry) -> Response | None:
        if entry.response is not None:
            if entry.request.operation == "rotate_key":
                # The retry of a rotation whose response or advertisement was lost: install daemon.json again.
                self._advertise(force=True)
            return entry.response
        # Nothing executes, and no start is decided, for a configuration that is no longer active.
        self._fence()
        request = entry.request
        if request.operation == "start_manager":
            return self._start(entry)
        # A replay of an admitted request is recovered only from what was completed or decided; anything still to
        # be done is authorized again first, so a key rotated since its admission executes nothing new.
        if self._undecided(entry) and (rotated := self._rotated(request)) is not None:
            detail, fields = rotated
            if request.operation == "job_request":
                return self._finish(entry, self._request_refusal(request, "key_rotated", detail, **fields))
            return self._refuse(entry, "key_rotated", detail, **fields)
        try:
            check_request_time(request, max_age=self.policy.request_max_age)
        except ValueError:
            if request.operation == "job_request":
                return self._finish(
                    entry,
                    self._request_refusal(
                        request,
                        "request_expired",
                        "the signed job command is outside its accepted time window",
                    ),
                )
            return self._refuse(entry, "request_expired")
        if request.operation == "health":
            return self._finish(entry, self._response(request, "ready"))
        if request.operation == "rotate_key":
            return self._rotate(entry)
        if request.operation == "job_request":
            if self.job_executor is None:
                return self._finish(
                    entry,
                    self._response(
                        request,
                        "refused",
                        reason="service_unavailable",
                        detail="job command execution is unavailable",
                        command_id=request.request_id,
                    ),
                )
            return self._finish(entry, self.job_executor.execute(entry))
        return self._manager(entry)

    def _rotate(self, entry: Entry) -> Response:
        """Record that the request's key was rotated to the key its rotation statement names, once.

        The preconditions: key rotation is enabled; the statement binds this request and its signing key and the new
        key signed it; the old key is accepted (listed, or the tip of a chain rooted in a listed key) and was not
        rotated; the new key has no live succession; and the whole chain through the new succession, from every
        listed key that reaches it, stays sound (:meth:`httk.workflow._daemon_succession.Successions.defect`). The
        record is then published exclusively, under the listing epochs of every listed key whose chain reaches the
        old key: of two rotations of one key, racing on any brokers, exactly one is recorded, and the other is
        refused. A rotation of a key whose clearing is under way (an operator's ``httk daemon succession clear``,
        maybe interrupted) is refused as ``rotation_unavailable`` until the clearing is completed, since no healing
        carries a succession of that key. The records are then read again, and a rotation that a concurrent one made
        unsound (a cycle, a conflict, a chain beyond its bound) is withdrawn and refused; so is one recorded while a
        clearing of the old key started, and one recorded while an activation published another policy
        (:meth:`_withdraw`), which the client retries under the new policy. A sound one is healed with
        the others (:meth:`_heal`), so every succession carries the epochs of every listing that reaches it now.
        ``daemon.json`` is published again with the accepted keys, also when an identical retry is replayed. A
        ``rotated`` response, and a ``key_rotated`` refusal, carry the fingerprints of the old key's successor and of
        its chain's accepted tip.
        """

        request = entry.request
        rotation, old = request.rotation, request.operator_key
        assert rotation is not None and old is not None
        if not self.policy.rotation_enabled:
            return self._refuse(
                entry,
                "key_rotation_disabled",
                "this daemon does not rotate keys (key_rotation is off); ask the operator to authorize the new key",
            )
        listed = self.policy.listings
        successions = self._successions()
        try:
            new = check_rotation(
                rotation,
                old_key=old,
                workspace_id=request.workspace_id,
                enrollment_id=request.enrollment_id,
                request_id=request.request_id,
            )
        except ValueError as exc:
            return self._refuse(entry, "invalid_rotation", excerpt(str(exc), 1000))
        current = successions.successor(old, listed)
        if current == new:
            # A crash or a failed publication may have left the records unhealed or the advertisement stale.
            self._heal(listed)
            self._advertise(force=True)
            return self._finish(entry, self._rotated_response(request, new, successions))
        if current is not None:
            return self._refuse(
                entry,
                "key_rotated",
                f"this key was rotated to {key_fingerprint(current)} already",
                **self._rotation_fields(old, successions),
            )
        if not successions.authorized(old, listed):
            return self._refuse(
                entry,
                "not_authorized",
                "the signing key is neither in authorized_keys nor the tip of a chain rooted there",
            )
        if successions.retired(new, listed):
            return self._refuse(entry, "invalid_rotation", f"the new key {key_fingerprint(new)} was rotated already")
        # No succession of a key whose clearing is under way: no healing would carry it. The markers are read before
        # the recording, so a clearing that starts meanwhile withdraws it below.
        try:
            clearings = clearing_markers(self.ledger.directory, old)
            refusal = clearing_refusal(self.ledger.directory, old)
        except OSError as exc:
            _LOGGER.warning("daemon_rotation_unrecorded request_id=%s reason=%s", request.request_id, exc)
            return self._refuse(entry, "rotation_unavailable", "the daemon could not record the rotation; retry")
        if refusal is not None:
            return self._refuse(entry, "rotation_unavailable", refusal)
        try:
            succession = Succession(old, new, successions.epochs(old, listed), rotation)
        except ValueError as exc:
            return self._refuse(entry, "invalid_rotation", excerpt(str(exc), 1000))
        if (defect := successions.with_record(succession).defect(old, new, listed)) is not None:
            return self._refuse(entry, *defect)
        try:
            won, recorded = record_succession(self.ledger.directory, succession)
        except (OSError, ValueError) as exc:
            # A record that was published all the same still takes effect: daemon.json and every later request
            # name the successor.
            _LOGGER.warning("daemon_rotation_unrecorded request_id=%s reason=%s", request.request_id, exc)
            return self._refuse(entry, "rotation_unavailable", "the daemon could not record the rotation; retry")
        if recorded.new_key != new:
            return self._refuse(
                entry,
                "key_rotated",
                f"this key was rotated to {key_fingerprint(recorded.new_key)} meanwhile",
                **self._rotation_fields(old, self._successions()),
            )
        # A concurrent recording (another broker, or the operator) may have closed a cycle, given the old key another
        # successor, or pushed a chain through it beyond its bound: then this rotation is withdrawn and refused.
        if (defect := self._successions().defect(old, new, listed)) is not None:
            if won:
                clear_succession(self.ledger.directory, old, succession)
            _LOGGER.warning(
                "daemon_rotation_withdrawn request_id=%s reason=%s: %s", request.request_id, defect[0], defect[1]
            )
            return self._refuse(
                entry, defect[0], f"a concurrent rotation made this one unsound: {defect[1]}; it was withdrawn"
            )
        # The operator's clearing of the old key wins over a rotation recorded while it started.
        try:
            refusal = clearing_refusal(self.ledger.directory, old, clearings)
        except OSError as exc:
            refusal = f"the daemon could not check for a clearing of the key ({excerpt(str(exc), 200)})"
        if refusal is not None:
            if won:
                clear_succession(self.ledger.directory, old, succession)
            _LOGGER.warning("daemon_rotation_withdrawn request_id=%s reason=clearing: %s", request.request_id, refusal)
            return self._refuse(entry, "rotation_unavailable", f"{refusal}; it was withdrawn")
        # An activation that published another policy after this broker's check may have carried the records over
        # to it before this one was recorded: then it is withdrawn, and the retry runs under the new policy.
        if (changed := self._configuration_changed()) is not None:
            return self._withdraw(entry, succession, won, changed)
        _LOGGER.info(
            "daemon_key_rotated old=%s new=%s request_id=%s",
            key_fingerprint(old),
            key_fingerprint(new),
            request.request_id,
        )
        self._heal(listed)
        self._advertise(force=True)
        return self._finish(entry, self._rotated_response(request, new, self._successions()))

    def _configuration_changed(self) -> str | None:
        """Return why the active snapshot is no longer the one this broker serves, or ``None`` while it is."""

        try:
            self._fence()
        except _ActivationChanged as exc:
            return str(exc)
        return None

    def _withdraw(self, entry: Entry, succession: Succession, won: bool, reason: str) -> Response:
        """Withdraw a rotation recorded while an activation published another policy, and refuse it for a retry.

        The activation carries over to the new policy what was recorded before it published, and reads the records
        again after it published (:func:`httk.workflow._daemon_setup._carry_successions`); this broker recorded
        before it saw the change, so the activation may have missed the record. The record is withdrawn (when this
        broker published it) and the request refused as ``rotation_unavailable``: the client's retry is decided
        under the new policy. A twin an activation already carried over stays, and the retry finds the rotation
        recorded. When another instance, serving the new policy, answered the request first relying on the same
        record, the record is restored: the answer that counts is that instance's.
        """

        if won:
            clear_succession(self.ledger.directory, succession.old_key, succession)
        _LOGGER.warning(
            "daemon_rotation_withdrawn request_id=%s reason=configuration_changed: %s",
            entry.request.request_id,
            excerpt(reason, 1000),
        )
        response = self._refuse(
            entry,
            "rotation_unavailable",
            "the daemon configuration changed while the rotation was recorded, so it was withdrawn; retry",
        )
        if won and response.outcome == "rotated":
            try:
                record_succession(self.ledger.directory, succession)
            except (OSError, ValueError) as exc:
                _LOGGER.warning("daemon_rotation_unrestored request_id=%s reason=%s", entry.request.request_id, exc)
        return response

    def _heal(self, listed: Mapping[str, str]) -> None:
        """Record again, under every listing that reaches it now, each honoured succession that lacks one
        (:func:`httk.workflow._daemon_succession.heal_successions`).

        This runs after the rotation's own record was read back with the others: of two rotations recorded at once
        from one snapshot (A -> B by one broker, B -> C by another), the one published last reads both, so B -> C
        then also carries the epoch of A's listing, and removing B's listing later never un-retires B. A failure is
        logged: the rotation is recorded all the same, and the next activation heals the records before it
        publishes its policy.
        """

        try:
            heal_successions(self.ledger.directory, listed)
        except (OSError, ValueError) as exc:
            _LOGGER.warning("daemon_succession_unhealed reason=%s", excerpt(str(exc), 1000))

    def _rotated_response(self, request: Request, new: str, successions: Successions) -> Response:
        """Return the ``rotated`` response of a rotation to *new*: its ``successor`` is *new* whatever was recorded
        since, and its ``chain_tip`` the accepted key at the end of the old key's chain, if any."""

        tip = successions.tip(request.operator_key, self.policy.listings) or (
            new if successions.authorized(new, self.policy.listings) else None
        )
        return self._response(
            request,
            "rotated",
            successor=key_fingerprint(new),
            chain_tip=None if tip is None else key_fingerprint(tip),
        )

    def _advertise(self, *, force: bool = False) -> bool:
        """Install ``daemon.json`` again unless the exchange holds exactly the document this instance would install.

        Every poll calls this, so the advertisement converges also after a crash between the recording of a
        succession and its publication, after a failed publication, after a succession another instance or the
        operator recorded or cleared, and after another instance, still serving a superseded policy or an older
        state of the records, installed its stale document. The installed document is read back and compared
        (:meth:`ExchangePublisher.daemon_document_installed`), never a memory of what this instance installed. An
        instance whose policy is no longer active installs nothing: it retires.

        :param force: Install the document without comparing, as after a rotation and its replay.
        :return: Whether the installed advertisement is current; a failure is logged once until its reason changes,
            and retried at the next poll.
        """

        if self.exchange is None or self.retired:
            return True
        try:
            successions = self._successions()
            self._warn_conflicts(successions)
            data = daemon_document(
                self.policy,
                public_key=response_public_key(self.response_seed),
                configuration_digest=policy_digest(self.policy),
                algorithms=[name for name in SIGNATURE_ALGORITHMS if signature_algorithm_available(name)],
                accepted_keys=accepted_keys(self.policy, successions),
            )
        except (OSError, ValueError, LedgerError) as exc:
            reason = excerpt(str(exc))
            if reason != self._unpublishable:
                _LOGGER.warning("daemon_document_unpublishable reason=%s", reason)
            self._unpublishable = reason
            return False
        if self._unpublishable is not None:
            _LOGGER.info("daemon_document_publishable: the earlier reason cleared")
            self._unpublishable = None
        if not force and self.exchange.daemon_document_installed(data):
            return True
        try:
            self._fence()  # a superseded instance must not install its stale document over the active one's
        except _ActivationChanged as exc:
            self._retire(exc)
            return False
        return self.exchange.publish_daemon_document(data)  # a failure is logged by the publisher

    def _warn_conflicts(self, successions: Successions) -> None:
        """Log every key whose live successions name different successors, once until the conflicts change."""

        if self.policy.key_epochs is None:
            return
        conflicts = successions.conflicts(self.policy.listings)
        if conflicts == self._conflicts:
            return
        self._conflicts = conflicts
        for old, successors in sorted(conflicts.items()):
            _LOGGER.warning(
                "daemon_succession_conflict old=%s successors=%s: neither is honoured and its chain authorizes "
                "nothing; clear them (httk daemon succession clear OLD WORKSPACE) and declare the right one again "
                "(httk daemon succession add OLD NEW WORKSPACE)",
                key_fingerprint(old),
                ",".join(key_fingerprint(successor) for successor in successors),
            )

    def _known_keys(self, successions: Successions) -> Collection[str]:
        """Return the keys whose signatures are verified: listed ones and the keys of their honoured chains."""

        return successions.known(self.policy.listings)

    def _process(self, publication: str, request: Request) -> None:
        successions = self._successions()
        try:
            verify_request(request, self._known_keys(successions))
        except ValueError:
            self._discard_invalid(publication, "request_unauthorized")
            return

        existing = self.ledger.lookup_request(request.request_id)
        if existing is not None and request_digest(existing.request) != request_digest(request):
            self._publish(publication, request, self._request_refusal(request, "request_conflict"))
            return
        if request.workspace_id != self.policy.workspace_id:
            self._publish(publication, request, self._request_refusal(request, "wrong_workspace"))
            return
        if request.enrollment_id != self.policy.enrollment_id:
            self._publish(publication, request, self._request_refusal(request, "wrong_enrollment"))
            return
        # A rotated key signs nothing new; the exact retry of a request it signed before is replayed above all, and
        # executed only as far as it was completed or decided (:meth:`_execute`).
        if existing is None and (rotated := self._rotated(request)) is not None:
            detail, fields = rotated
            self._publish(publication, request, self._request_refusal(request, "key_rotated", detail, **fields))
            return
        if request.operation == "job_request_status":
            try:
                self._fence()
                check_request_time(request, max_age=self.policy.request_max_age)
            except ValueError:
                response = self._response(
                    request,
                    "refused",
                    reason="request_expired",
                    detail="the signed status observation is outside its accepted time window",
                    command_id=request.command_id,
                )
            else:
                response = (
                    self.job_executor.status(request)
                    if self.job_executor is not None
                    else self._response(
                        request,
                        "refused",
                        reason="service_unavailable",
                        detail="job command observation is unavailable",
                        command_id=request.command_id,
                    )
                )
            self._publish(publication, request, response)
            return
        if existing is None:
            self._fence()
        try:
            entry = self.ledger.admit(request)
        except ConflictError:
            self._publish(publication, request, self._request_refusal(request, "request_conflict"))
            return
        except CapacityError:
            response = (
                self._request_refusal(request, "capacity", "the daemon command ledger is full")
                if request.operation == "job_request"
                else self._response(request, "busy", reason="capacity")
            )
            self._publish(publication, request, response)
            return
        executed = self._execute(entry)
        if executed is None:
            _LOGGER.debug("daemon_request_pending request_id=%s: another instance submits it", request.request_id)
            return
        self._publish(publication, request, executed)

    def _recover(self, now: float) -> None:
        """Settle starts whose decider crashed: refusals at once, submissions after the longest submission."""

        self.ledger.recover(
            older_than=self.policy.command_timeout + KILL_GRACE_SECONDS + _RECOVERY_MARGIN_SECONDS,
            now_ns=int(now * 1_000_000_000),
        )

    def close(self) -> None:
        """Close the mailboxes this broker currently holds; repeated calls are harmless."""

        self.requests.close()
        self.responses.close()

    def _mailbox_trouble(self, problem: str | None) -> None:
        """Log a mailbox problem once until it changes or clears."""

        if problem is not None and problem != self._mailbox_problem:
            _LOGGER.warning("daemon_mailbox_problem reason=%s", problem)
        self._mailbox_problem = problem

    def _reopen(self) -> bool:
        """Reopen the mailboxes for this poll; ``False`` (logged once) when they cannot be opened."""

        if self.mailboxes is None:
            return True
        try:
            requests, responses = self.mailboxes()
        except (OSError, ValueError) as exc:
            self._mailbox_trouble(f"the mailboxes cannot be opened without following a symlink: {excerpt(str(exc))}")
            return False
        self.close()
        self.requests, self.responses = requests, responses
        return True

    def _scan(self) -> tuple[str, ...]:
        """Return this poll's bounded batch of request publications; a failed scan is logged and skipped."""

        try:
            identity = self.requests.identity()
            if identity != self._stuck_identity:
                self._stuck_identity, self._stuck = identity, set()
            names, truncated = self.requests.scan(self._stuck)
        except (OSError, ValueError) as exc:
            self._mailbox_trouble(f"the request mailbox cannot be scanned: {excerpt(str(exc))}")
            return ()
        self._mailbox_trouble(
            f"the request mailbox holds more than {MAX_DIRECTORY_ENTRIES} publications or {MAX_SCANNED_ENTRIES} "
            "entries; serving it in batches"
            if truncated
            else None
        )
        return names

    def _sweep_responses(self, now: float) -> None:
        """Remove mailbox responses no client can still be waiting for.

        A response older than the request lifetime plus the clock skew answers an expired request: it is
        either one a late instance reinstalled after the client consumed it, or one the client abandoned.
        """

        limit = self.policy.request_max_age + CLOCK_SKEW_SECONDS
        try:
            for name in self.responses.names():
                information = self.responses.lstat(name)
                if information is None or now - information.st_mtime <= limit:
                    continue
                try:
                    self.responses.remove(name)
                except (FileNotFoundError, IsADirectoryError, PermissionError):
                    continue
                _LOGGER.info("daemon_response_swept request_id=%s", name.removesuffix(".json"))
        except (OSError, ValueError) as exc:
            _LOGGER.warning("daemon_response_sweep_failed reason=%s", excerpt(str(exc)))

    def process_once(self, stop: threading.Event) -> int:
        """Recover, process one bounded sorted mailbox snapshot, publish the exchange, retire old history, sweep.

        :param stop: Stop admission before the next request when set.
        :return: Number of request publications considered.
        """

        if self.retired:
            return 0
        try:
            self._fence()  # an idle instance retires within one poll as well
        except _ActivationChanged as exc:
            self._retire(exc)
            return 0
        if self.job_executor is not None:
            self.job_executor.owner.check_alive()
        now = time.time()
        self._recover(now)
        processed = 0
        available = self._reopen()
        for publication in self._scan() if available else ():
            if stop.is_set():
                break
            processed += 1
            try:
                data = self.requests.read(publication)
            except FileNotFoundError:
                continue
            except ValueError:  # not a regular file, or too large: established as invalid
                self._discard_invalid(publication, "invalid_publication")
                continue
            except OSError as exc:
                if self._wrong_type(publication):
                    self._discard_invalid(publication, "invalid_publication")
                else:
                    self._unreadable(publication, exc)
                continue
            try:
                request = decode_request(data)
            except ValueError:
                self._discard_invalid(publication, "invalid_document")
                continue
            if publication != f"{request.request_id}.json":
                self._discard_invalid(publication, "identifier_mismatch")
                continue
            try:
                self._process(publication, request)
            except _ActivationChanged as exc:
                self._retire(exc)
                break
        if self.exchange is not None and not self.retired:
            self._advertise()
        if self.exchange is not None:
            try:
                rows = self.ledger.managers()
                try:
                    self._observe(rows, now)
                except Exception as exc:
                    _LOGGER.warning("daemon_manager_observation_failed reason=%s", excerpt(str(exc)))
                published = self._manager_rows(rows)
                self.exchange.poll(published)
                counts = _manager_counts(published)
                if counts != self._counts:
                    self._counts = counts
                    _LOGGER.info(
                        "daemon_managers %s", " ".join(f"{k}={n}" for k, n in zip(_COUNTED, counts, strict=True))
                    )
            except Exception:
                _LOGGER.exception("daemon_exchange_failed")
        if self.history_days is not None and not self.retired:
            try:
                self._retire_history(now)
            except Exception:
                _LOGGER.exception("daemon_ledger_retire_failed")
        if available:
            self._sweep_responses(now)
        return processed

    def _retire_history(self, now: float) -> None:
        """Retire the ledger history settled longer than ``history_days`` ago, at most once an hour.

        The horizon is never shorter than the longest signed request lifetime plus the clock skew on both sides,
        plus one retirement interval (for a settlement recorded just before this poll): a replay of a request that
        can still be accepted must find its anchor. A start is closed when its stored observation is final and its
        log was published (or nothing is published, without an exchange); the ledger retires refused starts and
        settled requests by itself.

        :param now: The current time in Unix seconds.
        """

        if self._retired_at is not None and 0.0 <= now - self._retired_at < _RETIRE_SECONDS:
            return
        self._retired_at = now
        assert self.history_days is not None
        horizon = max(
            self.history_days * 86400.0,
            self.policy.request_max_age + 2 * CLOCK_SKEW_SECONDS + _RETIRE_SECONDS,
        )
        if horizon >= now:
            return  # nothing settled that long ago
        closed: set[str] = set()
        for row in self.ledger.managers():
            handle = str(row["handle"])
            if row["job_id"] is None:
                continue
            observation = self._observation(handle)
            if observation is None or not observation["final"] or observation["job_id"] != row["job_id"]:
                continue
            if observation["log_published"] or self.exchange is None:
                closed.add(handle)
        self.ledger.retire(closed, cutoff_ns=int((now - horizon) * 1_000_000_000), max_age=self.policy.request_max_age)

    def _retire(self, exc: _ActivationChanged) -> None:
        self.retired = True
        _LOGGER.warning(
            "daemon_retired reason=%s: the active daemon configuration changed; this instance admits and decides "
            "nothing more and stops; 'daemon run' restarts on the new configuration, a --once instance just stops",
            excerpt(str(exc)),
        )

    def _observation(self, handle: str) -> _Observation | None:
        return _parse_observation(self.ledger.observation(handle))

    def _manager_rows(self, rows: list[dict[str, str | None]]) -> list[dict[str, str | None]]:
        """Extend ledger manager rows, which carry the job ID, with what the scheduler last reported."""

        result: list[dict[str, str | None]] = []
        for row in rows:
            observation = self._observation(str(row["handle"]))
            if observation is None:
                result.append({**row, **dict.fromkeys(_PUBLISHED)})
                continue
            result.append(
                {
                    **row,
                    "scheduler_state": observation["scheduler_state"],
                    "exit_code": observation["exit_code"],
                    "started_at": observation["started_at"],
                    "ended_at": observation["ended_at"],
                    "log": f"launchers/{row['handle']}.log" if observation["log_published"] else None,
                }
            )
        return result

    def _observe(self, rows: list[dict[str, str | None]], now: float) -> None:
        """Follow each submitted manager job until it ends, then publish its Slurm output once.

        Runs at most once per 60 seconds; a failed check is logged and retried on the next run. Each
        observation is read from and written to the ledger, so instances share them (last writer wins).
        """

        if not self.observe or self.exchange is None:
            return
        if self._observed_at is not None and 0.0 <= now - self._observed_at < _OBSERVE_SECONDS:
            return
        self._observed_at = now
        for row in rows:
            handle = str(row["handle"])
            previous = self._observation(handle)
            observation = previous
            if row["job_id"] is not None and (observation is None or not observation["final"]):
                entry = self.ledger.lookup_manager(handle)
                if entry is None:
                    continue  # retired by another instance since the listing
                if entry.job_id is None or entry.cluster is None:
                    raise LedgerError("submitted manager has no scheduler identity")
                try:
                    observation = self._check(handle, entry.job_id, entry.cluster, observation, now)
                except SchedulerError as exc:
                    _LOGGER.warning(
                        "daemon_manager_check_failed handle=%s job_id=%s detail=%s",
                        handle,
                        entry.job_id,
                        excerpt(str(exc), 1000),
                    )
                    continue
            if observation is None:
                continue
            if observation["final"] and not observation["log_published"] and self._publish_log(handle):
                observation = cast(_Observation, {**observation, "log_published": True})
            if observation != previous:
                self._save_observation(handle, observation)

    def _save_observation(self, handle: str, observation: _Observation) -> None:
        data = json.dumps(observation, sort_keys=True, separators=(",", ":")).encode("ascii")
        try:
            self.ledger.record_observation(handle, data)
        except OSError as exc:
            _LOGGER.warning("daemon_observations_unsaved handle=%s reason=%s", handle, exc.strerror)

    def _check(self, handle: str, job_id: str, cluster: str, previous: _Observation | None, now: float) -> _Observation:
        """Ask squeue, then sacct once squeue no longer knows the job or reports it ended."""

        state = self.gateway.status(job_id, cluster, handle)
        record = None
        if state == "UNKNOWN" or state in _FINAL_STATES:
            try:
                record = self.gateway.accounting(job_id, cluster, handle)
            except SchedulerError as exc:
                # Treated as no record, so the GONE timer still runs while slurmdbd is down.
                detail = excerpt(str(exc), 1000)
                if (handle, detail) not in self._warned:
                    # ponytail: one line per handle and error until 4096 pairs, then the memory resets.
                    if len(self._warned) >= _MAX_WARNED:
                        self._warned.clear()
                    self._warned.add((handle, detail))
                    _LOGGER.warning(
                        "daemon_manager_accounting_failed handle=%s job_id=%s detail=%s", handle, job_id, detail
                    )
        exit_code, started_at, ended_at = (
            (None, None, None)
            if previous is None
            else (previous["exit_code"], previous["started_at"], previous["ended_at"])
        )
        since = None
        if record is not None:
            state, exit_code, started_at, ended_at = (
                record.scheduler_state,
                record.exit_code,
                record.started_at,
                record.ended_at,
            )
            final = state in _FINAL_STATES
        else:
            if state == "UNKNOWN" and previous is not None and previous["scheduler_state"] in _FINAL_STATES:
                state = previous["scheduler_state"]  # squeue saw it end; accounting has not caught up yet
            # Without sacct a final squeue state is all there will be; with it, wait for the exit code.
            final = state in _FINAL_STATES and self.policy.sacct is None
            if state == "UNKNOWN" or not final and state in _FINAL_STATES:
                since = now if previous is None or previous["unknown_since"] is None else previous["unknown_since"]
                if now - since >= _GONE_SECONDS:
                    state, final = "GONE" if state == "UNKNOWN" else state, True
        observation: _Observation = {
            "job_id": job_id,
            "cluster": cluster,
            "scheduler_state": state,
            "exit_code": exit_code,
            "started_at": started_at,
            "ended_at": ended_at,
            "final": final,
            "log_published": False,
            "checked_at": now,
            "unknown_since": since,
        }
        if previous is None or (previous["scheduler_state"], previous["exit_code"]) != (
            observation["scheduler_state"],
            observation["exit_code"],
        ):
            _LOGGER.info(
                "daemon_manager_state handle=%s job_id=%s state=%s exit_code=%s",
                handle,
                job_id,
                observation["scheduler_state"],
                observation["exit_code"],
            )
        return observation

    def _publish_log(self, handle: str) -> bool:
        """Publish the tail of a finished manager's Slurm output, its launcher log, into the exchange.

        :param handle: The manager handle.
        :return: Whether the log was published.
        """

        assert self.exchange is not None
        source = self.policy.workspace / LAUNCHERS_DIRECTORY / f"{handle}.out"
        try:
            data = _read_tail(source, _MAX_LOG_BYTES)
        except FileNotFoundError:
            data = os.fsencode(f"no Slurm output was found at {source}\n")
        except ValueError:
            data = os.fsencode(f"the Slurm output at {source} is not a regular file\n")
        except OSError as exc:
            if exc.errno != errno.ELOOP:
                _LOGGER.warning("daemon_manager_log_unread handle=%s reason=%s", handle, exc.strerror)
                return False
            data = os.fsencode(f"the Slurm output at {source} is not a regular file\n")
        if not self.exchange.publish_log(handle, data):
            return False
        _LOGGER.info("daemon_manager_log handle=%s path=launchers/%s.log", handle, handle)
        return True

    def run(self, stop: threading.Event, *, once: bool = False) -> None:
        """Run bounded scans until stopped or retired, or one scan when requested."""

        while not stop.is_set() and not self.retired:
            self.process_once(stop)
            if once or self.retired or stop.wait(self.policy.poll_seconds):
                return


def _report_successions(state: Path, policy: Policy, successions: Successions) -> None:
    """Log what ``daemon check`` reports about the successions: every conflict (a running broker logs them at its
    first poll, :meth:`Broker._advertise`), and every clearing under way or interrupted
    (:func:`httk.workflow._daemon_succession.pending_clearings`); a version 6 policy has neither."""

    if policy.key_epochs is None:
        return
    for old, successors in sorted(successions.conflicts(policy.listings).items()):
        _LOGGER.warning(
            "daemon_succession_conflict old=%s successors=%s: neither is honoured and its chain authorizes "
            "nothing; clear them (httk daemon succession clear OLD WORKSPACE) and declare the right one again "
            "(httk daemon succession add OLD NEW WORKSPACE)",
            key_fingerprint(old),
            ",".join(key_fingerprint(successor) for successor in successors),
        )
    for old in pending_clearings(state):
        _LOGGER.warning(
            "daemon_succession_clearing_pending old=%s: a succession clear of the key is under way or was "
            "interrupted; no succession of it is recorded until it is completed (httk daemon succession clear %s "
            "%s)",
            old,
            old,
            policy.workspace,
        )


def _activation_check(daemon: Path, snapshot: Path, policy: Policy) -> Callable[[], None]:
    """Return the check a broker runs before each admission and decision.

    :param daemon: The protected daemon directory holding ``active.json``.
    :param snapshot: The host path of the snapshot this broker serves.
    :param policy: The policy loaded from that snapshot.
    :return: A callable that raises when the active snapshot pointer names anything else.
    """

    def check() -> None:
        verify_active_snapshot(daemon, snapshot, policy)

    return check


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="httk-workspace-daemon-service")
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("--policy-source", type=Path, required=True)
    parser.add_argument("--execution-scope-fd", type=int, required=True)
    parser.add_argument("--host-identity", required=True)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--check", action="store_true")
    modes.add_argument("--once", action="store_true")
    return parser


def _run(arguments: argparse.Namespace) -> int:
    if arguments.policy != _SNAPSHOT_POLICY:
        raise ValueError(f"service policy must be {_SNAPSHOT_POLICY}")
    policy_source: Path = arguments.policy_source
    if not policy_source.is_absolute() or ".." in policy_source.parts:
        raise ValueError("policy source must be an absolute path without '..'")
    execution_scope = read_execution_scope(arguments.execution_scope_fd, arguments.host_identity)
    policy = load_policy(arguments.policy)
    gateway = SlurmGateway(policy)

    seed = response_seed_path(_DAEMON_DIRECTORY)
    try:
        read_response_seed(seed)
    except (OSError, ValueError) as exc:
        raise ValueError(
            f"daemon response seed is missing or invalid; reconcile outstanding manager jobs with squeue and scancel, "
            f"then remove (or move aside) {policy.daemon} and run 'httk daemon init'"
        ) from exc
    # Preflight: a response key this installation cannot sign with, or an authorized key whose requests it cannot
    # verify, stops the daemon here, with the remedy.
    require_response_signing(seed)
    require_request_verification(policy.authorized_keys)

    stop = threading.Event()

    def request_stop(_signum: int, _frame: FrameType | None) -> None:
        stop.set()

    previous_term = signal.signal(signal.SIGTERM, request_stop)
    previous_int = signal.signal(signal.SIGINT, request_stop)
    try:
        with ExitStack() as stack:
            ledger = stack.enter_context(
                Ledger(
                    _STATE_DIRECTORY,
                    policy.workspace_id,
                    policy.enrollment_id,
                    max_records=policy.max_records,
                    max_submissions=policy.max_submissions,
                )
            )
            try:
                verify_active_snapshot(_DAEMON_DIRECTORY, policy_source, policy)
            except ValueError:
                # Another activation superseded this snapshot since 'daemon run' selected it: restart on that one.
                if arguments.check or arguments.once or read_active_snapshot(_DAEMON_DIRECTORY)[0] == policy_source:
                    raise
                _LOGGER.info("daemon_stopped reason=activation_changed workspace=%s", policy.workspace_id)
                return RELOAD_EXIT_STATUS
            # Every record is validated whenever it is read; 'daemon check' also validates the ledger's. The keys a
            # chain made acceptable must be verifiable here too.
            if arguments.check:
                ledger.verify()
            successions = read_successions(_STATE_DIRECTORY) if policy.key_epochs is not None else Successions()
            require_request_verification(accepted_keys(policy, successions))
            if arguments.check:
                _report_successions(_STATE_DIRECTORY, policy, successions)
            try:
                gateway.check()
            except SchedulerError as exc:
                # Only the clients' own --version output: safe and needed to diagnose the operator's setup.
                raise ValueError(f"scheduler client check failed: {exc}") from exc
            _LOGGER.info("daemon_check_passed workspace=%s cluster=%s", policy.workspace_id, policy.cluster)
            exchange = _EXCHANGE_DIRECTORY
            exchange_fd = _open_directory(exchange)
            stack.callback(os.close, exchange_fd)

            def mailboxes() -> tuple[MailboxDirectory, MailboxDirectory]:
                # Through the exchange descriptor, never following a symlink the client put in their place.
                requests = MailboxDirectory.child(exchange_fd, "requests")
                try:
                    return requests, MailboxDirectory.child(exchange_fd, "responses")
                except BaseException:
                    requests.close()
                    raise

            requests, responses = mailboxes()
            stack.callback(responses.close)
            stack.callback(requests.close)
            if arguments.check:
                return 0
            workspace = Workspace(policy.workspace)
            if workspace.workspace_id != policy.workspace_id:
                raise ValueError("daemon policy workspace identity does not match the workspace")
            owner = stack.enter_context(
                _kernel.register_owner(
                    workspace,
                    kind="daemon",
                    label="workspace daemon",
                    allocation=None,
                    advertised={},
                    execution_scope=execution_scope,
                )
            )
            publisher = ExchangePublisher(exchange, policy.enrollment_id)
            jobs = JobExecutor(
                workspace,
                ledger,
                owner,
                configuration_digest=cast(str, activation_document(policy_source, policy)["digest"]),
                owns=ownership(_STATE_DIRECTORY, None if policy.key_epochs is None else policy.listings),
            )
            broker = Broker(
                policy,
                gateway,
                ledger,
                requests,
                responses,
                exchange=publisher,
                response_seed=seed,
                observe=True,
                activation=_activation_check(_DAEMON_DIRECTORY, policy_source, policy),
                mailboxes=mailboxes,
                job_executor=jobs,
                history_days=workspace.policy.retention.daemon_history_days,
            )
            stack.callback(broker.close)
            _LOGGER.info(
                "daemon_started workspace=%s enrollment=%s launchers=%s",
                policy.workspace_id,
                policy.enrollment_id,
                ",".join(launcher.name for launcher in policy.launchers),
            )
            broker.run(stop, once=arguments.once)
            if broker.retired:
                _LOGGER.info("daemon_stopped reason=activation_changed workspace=%s", policy.workspace_id)
            # Only the supervised 'run' starts again; a retired --once scan just stops.
            return RELOAD_EXIT_STATUS if broker.retired and not arguments.once else 0
    finally:
        signal.signal(signal.SIGINT, previous_int)
        signal.signal(signal.SIGTERM, previous_term)


def main(argv: list[str] | None = None) -> int:
    """Run the fixed daemon service command, logging to stdout, and return a process status.

    The status is ``RELOAD_EXIT_STATUS`` when a polling (not ``--once``) broker retired because the active
    configuration changed.
    """

    # The service entry point owns the process; library modules stay handler-free.
    logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        arguments = _parser().parse_args(argv)
        return _run(arguments)
    except (OSError, ValueError, LedgerError, SchedulerError, _kernel.OwnerLost) as exc:
        _LOGGER.error("daemon_service_failed reason=%s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = ["RELOAD_EXIT_STATUS", "Broker", "ExchangePublisher", "main"]

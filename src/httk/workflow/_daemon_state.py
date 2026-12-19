"""Lock-free durable ledger of the confined workspace daemon.

The ledger is a directory, ``<broker>/ledger/``, that any number of daemon
instances share without a lock. Every decision is one atomic no-replace
operation: the rename of a prepared directory onto a name that must not
exist (:func:`httk.workflow._fs.publish_dir`). A once-written record is such a
directory, ``<name>/`` holding ``record`` (the content) and ``.nonce`` (its
publisher's unique token). Every other step is repeatable, and every record is
validated canonically when it is read.

======================================  ==========================================================
Path                                    Content
======================================  ==========================================================
``format``                              format name, version, workspace and enrollment identity
``prep/<nonce>.<rand>/``                an anchor prepared before admission
``req/<id>/envelope``                   canonical JSON: the request, the admitting instance's nonce
                                        (``owner``) and a start's minted ``handle`` (in the prepared anchor)
``req/<id>/decision/``                  a start's ``submit <time_ns> <nonce>`` or ``refuse <reason> <nonce>``
``req/<id>/scheduler/``                 ``<job id> <cluster>``, published by the submit winner
``req/<id>/response/``                  the canonical unsigned response
``handles/<handle>/``                   the request id of a manager start
``slots/record.<k>/``, ``slots/start.<k>/``  ``<request id> <nonce>`` claiming one unit of a quota
``observations/<handle>.json``          the last scheduler observation (last writer wins)
``targets/<id>/``                       a job request's frozen target
``executions/<id>.decision/``, ``.result/``  a job request's execution decision and result
======================================  ==========================================================

Every instance has a random nonce. Whatever is not idempotent carries it (the
envelope's ``owner``, the ``decision``, the slots), so an instance decides
"mine" by nonce equality and never by comparing content another instance may
have produced identically.

Durability order: each file is fsynced, then its directory; the anchor is
durable before any decision, ``decision=submit`` before the scheduler is
contacted, and ``response`` before the daemon publishes it.

History is bounded by retirement (:meth:`Ledger.retire`), not by lifetime totals: a settled request, and a manager
start once its manager ended and its log was published, is removed after the configured history, which frees its
quota slots. Retirement removes a job request's result, execution decision and target, then the anchor in one
atomic move, then a start's handle and observation and the request's slots, so every intermediate state is valid;
the hourly leftover sweep finishes a retirement a crash interrupted. Nothing that can still matter is retired: an
unanswered request, a start whose manager may still be queued or running, or a start answered ``uncertain`` without
a scheduler identity, which is kept forever because nothing can tell whether its job exists.
"""

import errno
import itertools
import json
import logging
import os
import re
import secrets
import stat
import time
import uuid
from collections.abc import Callable, Collection, Iterator
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from types import TracebackType
from typing import Self

from . import _fs
from ._daemon_auth import CLOCK_SKEW_SECONDS
from ._daemon_protocol import (
    _MAX_REQUEST_SIZE,
    Request,
    Response,
    decode_request,
    decode_response,
    encode_request,
    encode_response,
)
from ._daemon_protocol import request_digest as canonical_request_digest
from ._util import fsync_directory

_LOGGER = logging.getLogger(__name__)

_FORMAT = "httk-workspace-daemon-ledger"
_FORMAT_VERSION = 4
_ROOT = "ledger"
_SUBDIRECTORIES = ("prep", "req", "handles", "slots", "observations", "targets", "executions")
#: The files of the SQLite ledger and its instance lock that this ledger replaced.
_LEGACY = ("ledger.sqlite3", "daemon.lock")
_ANCHOR_FILES = frozenset({"envelope", "decision", "scheduler", "response"})
_HEX32 = re.compile(r"[0-9a-f]{32}\Z")
_JOB_ID = re.compile(r"[1-9][0-9]{0,19}\Z")
_CLUSTER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z")
_REASON = re.compile(r"[a-z][a-z0-9_]{0,63}\Z")
_TIME_NS = re.compile(r"0|[1-9][0-9]{0,18}\Z")
_PREPARED = re.compile(r"([0-9a-f]{32})\.[0-9a-f]{16}\Z")
_OBSERVATION_NAME = re.compile(r"([0-9a-f]{32})\.json\Z")
#: A slot's content: the claimed request identifier and the claiming instance's nonce.
_SLOT_CLAIM = re.compile(rb"([0-9a-f]{32}) ([0-9a-f]{32})\n\Z")
#: The prefix a prepared anchor is fenced to before the leftover sweep removes it.
_STALE = ".stale."
_SLOT = re.compile(r"(record|start)\.(0|[1-9][0-9]{0,5})\Z")
#: The largest stored request or response document, with room for the protocol's own bound.
_MAX_DOCUMENT = _MAX_REQUEST_SIZE
_MAX_LINE = 256
#: The largest stored anchor envelope: a request document plus the owner, handle and format fields.
_MAX_ENVELOPE = _MAX_DOCUMENT + 512
_ENVELOPE_FORMAT = "httk-daemon-anchor"
_ENVELOPE_VERSION = 1
_MAX_OBSERVATION = 64 * 1024
_MAX_JOB_RECORD = 64 * 1024
#: The absolute bound of every listing of the ledger, whatever the configured quotas.
_MAX_LISTING = 300_000
#: Requests can never exceed this many, whatever the configured quota.
_MAX_RECORDS = 100_000
#: Admission retries after losing an anchor race before the ledger is reported inconsistent.
_ADMISSION_ATTEMPTS = 8
#: The file of a record directory that holds its content.
_RECORD = "record"
#: Marks the dot-named staging directory of a record being published (and of the ledger itself).
_STAGING = _fs.STAGING_MARK
#: The name prefix of the trash :func:`httk.workflow._fs.discard` uses in ``prep/``.
_TRASH = "trash."
#: Prepared anchors, stagings and trash older than this are crash leftovers.
_LEFTOVER_NS = 3600 * 10**9
_PERMITTED = {
    "health": frozenset({"ready", "refused"}),
    "start_manager": frozenset({"submitted", "uncertain", "refused"}),
    "manager_status": frozenset({"status", "refused"}),
    "cancel_manager": frozenset({"cancel_requested", "refused"}),
    "job_request": frozenset({"applied", "queued", "refused", "uncertain"}),
    "rotate_key": frozenset({"rotated", "refused"}),
}


class LedgerError(RuntimeError):
    """The daemon ledger is missing, corrupt, incompatible, or holds an inconsistent record."""


class ConflictError(RuntimeError):
    """A request identifier is already bound to different request content."""


class CapacityError(RuntimeError):
    """The enrollment's durable record or submission quota is exhausted."""


@dataclass(frozen=True, slots=True)
class Decision:
    """The single decision of a manager start: submit it, or refuse it.

    :param kind: ``"submit"`` or ``"refuse"``.
    :param nonce: The deciding instance's nonce: 32 lowercase hexadecimal digits.
    :param time_ns: For ``submit``, the decider's clock in integer UTC nanoseconds.
    :param reason: For ``refuse``, the protocol reason code.
    :raises ValueError: If the fields do not form a decision.
    """

    kind: str
    nonce: str
    time_ns: int | None = None
    reason: str | None = None

    def __post_init__(self) -> None:
        """Refuse fields that do not form a canonical decision."""

        if type(self.nonce) is not str or _HEX32.fullmatch(self.nonce) is None:
            raise ValueError("invalid decision nonce")
        if self.kind == "submit":
            if type(self.time_ns) is not int or not 0 <= self.time_ns < 1 << 63 or self.reason is not None:
                raise ValueError("a submit decision carries a time and no reason")
        elif self.kind == "refuse":
            if type(self.reason) is not str or _REASON.fullmatch(self.reason) is None or self.time_ns is not None:
                raise ValueError("a refuse decision carries a reason and no time")
        else:
            raise ValueError("invalid decision kind")

    def encode(self) -> bytes:
        """Return the canonical file content of this decision.

        :return: ``submit <time_ns> <nonce>`` or ``refuse <reason> <nonce>``, newline-terminated ASCII.
        """

        middle = str(self.time_ns) if self.kind == "submit" else str(self.reason)
        return f"{self.kind} {middle} {self.nonce}\n".encode("ascii")


@dataclass(frozen=True, slots=True)
class Entry:
    """One validated durable daemon request with everything recorded about it.

    :param request: Canonical admitted request.
    :param owner: Nonce of the instance that installed the anchor.
    :param handle: Opaque manager handle minted for a start request.
    :param decision: A start's decision, once one was recorded.
    :param job_id: Scheduler job identifier, once the submit winner recorded it.
    :param cluster: Scheduler cluster, once the submit winner recorded it.
    :param response: Durable unsigned response, once one was recorded.
    """

    request: Request
    owner: str
    handle: str | None
    decision: Decision | None
    job_id: str | None
    cluster: str | None
    response: Response | None

    @property
    def state(self) -> str:
        """The processing phase derived from which records exist.

        ``submitted`` whenever the scheduler identity is known (also after a premature ``uncertain``),
        otherwise the response outcome (``uncertain``, ``refused``, or ``done``), otherwise
        ``submitting`` or ``refused`` after a decision, otherwise ``received``.
        """

        if self.job_id is not None:
            return "submitted"
        if self.response is not None:
            return {"uncertain": "uncertain", "refused": "refused", "submitted": "submitted"}.get(
                self.response.outcome, "done"
            )
        if self.decision is None:
            return "received"
        return "submitting" if self.decision.kind == "submit" else "refused"


def refusal_response(request: Request, handle: str | None, reason: str) -> Response:
    """Return the deterministic unsigned refusal of a request.

    A refused start's response is a function of the request and the stored reason only, so any instance
    may link it after a crash of the instance that decided the refusal.

    :param request: The refused request.
    :param handle: The handle the response names: a start's minted handle, or the handle a manager
        operation names.
    :param reason: The protocol reason code.
    :return: The refusal.
    :raises ValueError: If the reason or handle is invalid.
    """

    return Response(
        request.request_id,
        request.workspace_id,
        request.enrollment_id,
        canonical_request_digest(request),
        "refused",
        handle=handle,
        reason=reason,
    )


def _legacy_message(path: Path) -> str:
    return (
        f"{path} is a SQLite daemon ledger from an earlier httk-workflow; there is no migration. Reconcile the "
        "enrollment's outstanding manager jobs with squeue and scancel, then remove (or move aside) "
        "the workspace's .httk-workspace/daemon directory and run 'httk daemon init'"
    )


def _read(path: Path, limit: int) -> bytes | None:
    """Read one bounded regular file without following a symlink or blocking; ``None`` when it is absent."""

    try:
        return _fs.read_bounded(_fs.loc(path), limit, nonblock=True)
    except NotADirectoryError:
        return None
    except (_fs.UnsafePath, _fs.TooLarge) as exc:
        raise LedgerError(f"daemon ledger entry {path}: {exc}") from exc


def _line(data: bytes, path: Path) -> str:
    """Return the single canonical ASCII line of a small ledger file."""

    try:
        text = data.decode("ascii")
    except UnicodeDecodeError as exc:
        raise LedgerError(f"daemon ledger entry {path} is not ASCII") from exc
    if not text.endswith("\n") or "\n" in text[:-1] or "\r" in text:
        raise LedgerError(f"daemon ledger entry {path} is not one newline-terminated line")
    return text[:-1]


def _envelope_bytes(request_bytes: bytes, owner: str, handle: str | None) -> bytes:
    """Return the canonical envelope bytes of an anchor: the request, its owner and a start's handle."""

    fields = {
        "format": _ENVELOPE_FORMAT,
        "format_version": _ENVELOPE_VERSION,
        "handle": handle,
        "owner": owner,
        "request": json.loads(request_bytes),
    }
    return json.dumps(fields, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")


#: The test hook: called with the name of every ledger step reached, so a test can raise (a crash) or run
#: another instance (an interleaving) at exactly that point. ``None`` outside tests.
_HOOK: Callable[[str], None] | None = None


def _hook(step: str) -> None:
    """Report reaching one named ledger step to the test hook, if one is installed.

    :param step: The step name, such as ``"ledger.slot"``.
    """

    hook = _HOOK
    if hook is not None:
        hook(step)


def _write(path: Path, data: bytes) -> None:
    """Write one ledger file durably with mode 0600 (:func:`httk.workflow._fs.write_file`)."""

    _fs.write_file(_fs.loc(path), data, durable=True, mode=0o600)


def _remove(path: Path, trash: Path) -> None:
    """Remove a ledger directory of this instance's own through a trash name in *trash* (``prep/``)."""

    _fs.discard(_fs.loc(path), trash_dir=trash, durable=True)


def _publish(directory: Path, name: str, data: bytes) -> bool:
    """Publish the record directory ``<directory>/<name>/`` holding *data*, at most once.

    :func:`httk.workflow._fs.publish_record` stages it in a dot-named directory beside it, whose fresh ``.nonce``
    decides the win whatever the rename reported. The leftover sweep removes stagings older than an hour, so a
    publication stalled that long finds its staging gone: it is then staged again, once.

    :param directory: The ledger directory.
    :param name: The record's name.
    :param data: The exact content.
    :return: ``True`` when this call published the record, ``False`` when the name was taken already.
    :raises FileNotFoundError: If the directory is gone.
    :raises LedgerError: If the record could be published neither time.
    """

    for _attempt in range(2):
        nonce = secrets.token_hex(16).encode("ascii")
        try:
            if _fs.publish_record(directory, name, data, nonce=nonce, durable=True):
                return True
        except (FileNotFoundError, ValueError):
            # FileNotFoundError: the staging (or the directory) vanished; ValueError: its .nonce was swept.
            if not _fs.exists(_fs.loc(directory)):
                raise
        if _fs.exists(_fs.loc(directory / name)):
            return False
        _LOGGER.info("daemon_ledger_publish_retried path=%s: its staging was swept", directory / name)
    raise LedgerError(f"daemon ledger record {directory / name} could not be published")


def _read_record(path: Path, limit: int) -> bytes | None:
    """Read a record directory's content; ``None`` when the record does not exist."""

    return _read(path / _RECORD, limit)


class Ledger:
    """Open the lock-free directory ledger of one daemon enrollment.

    Any number of instances may open the same ledger at once; each gets its own random :attr:`nonce`.

    :param directory: The protected broker directory holding ``ledger/``.
    :param workspace_id: Workspace identity pinned by protected policy.
    :param enrollment_id: Enrollment identity pinned by protected policy.
    :param initialize: Create the ledger; it must not exist yet.
    :param max_records: Maximum durable requests this enrollment retains at once; :meth:`retire` frees slots.
    :param max_submissions: Maximum manager starts this enrollment retains at once; :meth:`retire` frees slots.
    :raises ValueError: If the path, identities or configured bounds are invalid.
    :raises FileExistsError: If *initialize* is set and a ledger already exists.
    :raises LedgerError: If the ledger is missing, malformed, belongs to another enrollment, or the state
        directory holds the SQLite ledger of an earlier version.
    :raises OSError: If the broker directory cannot be opened.
    """

    def __init__(
        self,
        directory: Path,
        workspace_id: str,
        enrollment_id: str,
        *,
        initialize: bool = False,
        max_records: int = 4096,
        max_submissions: int = 128,
    ) -> None:
        if not isinstance(directory, Path) or not directory.is_absolute() or ".." in directory.parts:
            raise ValueError("ledger directory must be an absolute Path without '..'")
        if type(max_records) is not int or not 1 <= max_records <= _MAX_RECORDS:
            raise ValueError(f"max_records must be from 1 through {_MAX_RECORDS}")
        if type(max_submissions) is not int or not 1 <= max_submissions <= max_records:
            raise ValueError("max_submissions must be from 1 through max_records")
        if type(workspace_id) is not str:
            raise ValueError("invalid workspace_id")
        try:
            if str(uuid.UUID(workspace_id)) != workspace_id:
                raise ValueError
        except (ValueError, AttributeError) as exc:
            raise ValueError("invalid workspace_id") from exc
        if type(enrollment_id) is not str or _HEX32.fullmatch(enrollment_id) is None:
            raise ValueError("invalid enrollment_id")

        self.workspace_id = workspace_id
        self.enrollment_id = enrollment_id
        self.max_records = max_records
        self.max_submissions = max_submissions
        #: This instance's nonce: what makes an anchor, a decision or a slot provably its own.
        self.nonce = secrets.token_hex(16)
        self._root = directory / _ROOT
        self._closed = False
        self._swept_at: int | None = None
        self._settled: dict[str, Entry] = {}
        self._open_state(directory)
        for name in _LEGACY:
            if _fs.exists(_fs.loc(directory / name)):
                raise LedgerError(_legacy_message(directory / name))
        if initialize:
            self._initialize(directory)
        self._validate_layout()

    @staticmethod
    def _open_state(path: Path) -> None:
        """Require the broker directory to be reachable from ``/`` without following any symlink."""

        try:
            os.close(_fs.open_dir_under(Path("/"), PurePosixPath(path.relative_to("/"))))
        except _fs.UnsafePath as exc:
            raise OSError(errno.ELOOP, str(exc)) from exc

    def _format_bytes(self) -> bytes:
        return f"{_FORMAT} {_FORMAT_VERSION} {self.workspace_id} {self.enrollment_id}\n".encode("ascii")

    def _initialize(self, directory: Path) -> None:
        if _fs.exists(_fs.loc(self._root)):
            raise FileExistsError(errno.EEXIST, "daemon ledger already exists", str(self._root))
        # Built complete in a dot-named staging and published onto ledger/ at most once.
        staging = directory / f".{_ROOT}{_STAGING}{secrets.token_hex(16)}"
        nonce = secrets.token_hex(16).encode("ascii")
        os.mkdir(staging, 0o700)
        try:
            for name in _SUBDIRECTORIES:
                os.mkdir(staging / name, 0o700)
            _write(staging / "format", self._format_bytes())
            _write(staging / ".nonce", nonce)
            published = _fs.publish_dir(_fs.loc(staging), _fs.loc(self._root), nonce=nonce, durable=True)
        except BaseException:
            if _fs.exists(_fs.loc(staging)):
                _remove(staging, directory)
            raise
        if not published:
            raise FileExistsError(errno.EEXIST, "daemon ledger already exists", str(self._root))

    def _validate_layout(self) -> None:
        information = _fs.lstat(_fs.loc(self._root))
        if information is None:
            raise LedgerError(
                f"daemon ledger {self._root} is missing; remove (or move aside) the workspace's "
                ".httk-workspace/daemon directory and run 'httk daemon init'"
            )
        if not stat.S_ISDIR(information.st_mode):
            raise LedgerError(f"daemon ledger {self._root} is not a directory")
        stored = _read(self._root / "format", _MAX_LINE)
        if stored is None:
            raise LedgerError(f"daemon ledger {self._root} has no format file")
        if stored != self._format_bytes():
            fields = stored.split(b" ")
            if len(fields) == 4 and fields[0] == _FORMAT.encode() and fields[1] == str(_FORMAT_VERSION).encode():
                raise LedgerError("daemon ledger identity mismatch: it belongs to another workspace or enrollment")
            raise LedgerError(
                "unsupported daemon ledger format; this ledger is not migrated. Reconcile outstanding manager "
                "jobs with squeue and scancel, then remove (or move aside) the workspace's "
                ".httk-workspace/daemon directory and run 'httk daemon init' to re-enroll"
            )
        for name in _SUBDIRECTORIES:
            child = _fs.lstat(_fs.loc(self._root / name))
            if child is None or not stat.S_ISDIR(child.st_mode):
                raise LedgerError(f"daemon ledger directory {self._root / name} is missing or not a directory")

    def __enter__(self) -> Self:
        """Return this open ledger."""

        self._check_open()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the ledger."""

        self.close()

    def close(self) -> None:
        """Close the ledger; it holds no lock and no descriptor, and repeated calls are harmless."""

        self._closed = True

    def _check_open(self) -> None:
        if self._closed:
            raise ValueError("ledger is closed")

    # ------------------------------------------------------------------
    # Reading and validation
    # ------------------------------------------------------------------

    def _anchor(self, request_id: str) -> Path:
        return self._root / "req" / request_id

    def _listing(self, directory: Path) -> Iterator[str]:
        """List one ledger directory within the absolute listing bound.

        Dot names (stagings, temporaries, ``.nonce`` and fenced prepared anchors) and trash names are skipped.

        :param directory: The ledger directory to list.
        :yields: Each remaining entry name, in directory order.
        :raises LedgerError: If the directory has more than the absolute listing bound of entries.
        """

        with os.scandir(directory) as entries:
            for count, entry in enumerate(entries, 1):
                if count > _MAX_LISTING:
                    raise LedgerError(f"daemon ledger directory {directory} exceeds {_MAX_LISTING} entries")
                if not entry.name.startswith((".", _TRASH)):
                    yield entry.name

    def _response(self, data: bytes, path: Path) -> Response:
        try:
            response = decode_response(data)
        except ValueError as exc:
            raise LedgerError(f"invalid stored response {path}") from exc
        if encode_response(response) != data:
            raise LedgerError(f"noncanonical stored response {path}")
        return response

    def _check_response(self, entry: Entry, response: Response) -> str | None:
        """Return why *response* cannot be *entry*'s response, or ``None`` when it fits."""

        request = entry.request
        if response.operator_key is not None or response.signature is not None:
            return "ledger responses must be unsigned"
        if (
            response.request_id != request.request_id
            or response.workspace_id != request.workspace_id
            or response.enrollment_id != request.enrollment_id
            or response.request_digest != canonical_request_digest(request)
        ):
            return "response identity mismatch"
        expected_handle = entry.handle if request.operation == "start_manager" else request.handle
        if response.handle != expected_handle:
            return "response handle mismatch"
        if response.outcome not in _PERMITTED[request.operation]:
            return "response operation mismatch"
        if request.operation == "job_request":
            if response.command_id != request.request_id:
                return "job response command id mismatch"
            return None
        if request.operation != "start_manager":
            return None
        decision = entry.decision
        if decision is None:
            return "a start's response requires a recorded decision"
        if decision.kind == "refuse":
            assert decision.reason is not None
            if response != refusal_response(request, entry.handle, decision.reason):
                return "a refused start's response must be its deterministic refusal"
        elif response.outcome == "refused":
            return "a start decided for submission cannot be refused"
        elif response.outcome == "submitted" and entry.job_id is None:
            return "a submitted response requires the recorded scheduler identity"
        return None

    @staticmethod
    def _envelope(anchor: Path) -> tuple[Request, str, str | None] | None:
        """Read and validate an anchor's envelope; ``None`` when it does not exist."""

        data = _read(anchor / "envelope", _MAX_ENVELOPE)
        if data is None:
            return None
        try:
            value = json.loads(data)
            if type(value) is not dict or set(value) != {"format", "format_version", "handle", "owner", "request"}:
                raise ValueError("unexpected envelope fields")
            if value["format"] != _ENVELOPE_FORMAT or type(value["format_version"]) is not int:
                raise ValueError("unsupported envelope")
            if value["format_version"] != _ENVELOPE_VERSION:
                raise ValueError("unsupported envelope version")
            owner, handle = value["owner"], value["handle"]
            if type(owner) is not str or _HEX32.fullmatch(owner) is None:
                raise ValueError("invalid owner")
            if handle is not None and (type(handle) is not str or _HEX32.fullmatch(handle) is None):
                raise ValueError("invalid handle")
            request_bytes = json.dumps(
                value["request"], sort_keys=True, separators=(",", ":"), ensure_ascii=True
            ).encode("ascii")
            request = decode_request(request_bytes)
            canonical = encode_request(request)
            if canonical != request_bytes or _envelope_bytes(canonical, owner, handle) != data:
                raise ValueError("noncanonical envelope")
        except (ValueError, RecursionError) as exc:  # JSONDecodeError and UnicodeDecodeError are ValueErrors
            raise LedgerError(f"invalid stored envelope {anchor}: {exc}") from exc
        return request, owner, handle

    def _entry(self, request_id: str) -> Entry | None:
        """Read and validate one anchor; ``None`` when it does not exist.

        The files are read in the reverse of their write order (response, scheduler, decision, then the
        anchor's envelope), so a file read later always existed when an earlier-read one was written.
        ponytail: a retirement plus a replay's re-admission of the same id between these reads can mix the
        old response with the new envelope (a ``LedgerError`` for a start); the same accepted ceiling as
        :meth:`_retire_entry`.
        """

        anchor = self._anchor(request_id)
        information = _fs.lstat(_fs.loc(anchor))
        if information is None:
            return None
        if not stat.S_ISDIR(information.st_mode):
            raise LedgerError(f"daemon ledger anchor {anchor} is not a directory")
        response_bytes = _read_record(anchor / "response", _MAX_DOCUMENT)
        scheduler_bytes = _read_record(anchor / "scheduler", _MAX_LINE)
        decision_bytes = _read_record(anchor / "decision", _MAX_LINE)
        envelope = self._envelope(anchor)
        if envelope is None:
            if _fs.lstat(_fs.loc(anchor)) is None:
                return None  # retired between the reads: the anchor moves away whole
            raise LedgerError(f"daemon ledger anchor {anchor} is incomplete")
        request, owner, handle = envelope
        if request.request_id != request_id:
            raise LedgerError(f"stored request {anchor} names another request identifier")
        if request.workspace_id != self.workspace_id or request.enrollment_id != self.enrollment_id:
            raise LedgerError(f"invalid stored enrollment identity in {anchor}")
        start = request.operation == "start_manager"
        if start != (handle is not None):
            raise LedgerError(f"invalid stored manager handle in {anchor}")

        decision: Decision | None = None
        if decision_bytes is not None:
            if not start:
                raise LedgerError(f"unexpected stored decision in {anchor}")
            decision = self._decision(_line(decision_bytes, anchor / "decision"), anchor)

        job_id: str | None = None
        cluster: str | None = None
        if scheduler_bytes is not None:
            if decision is None or decision.kind != "submit":
                raise LedgerError(f"unexpected stored scheduler identity in {anchor}")
            fields = _line(scheduler_bytes, anchor / "scheduler").split(" ")
            if len(fields) != 2 or _JOB_ID.fullmatch(fields[0]) is None or _CLUSTER.fullmatch(fields[1]) is None:
                raise LedgerError(f"invalid stored scheduler identity in {anchor}")
            job_id, cluster = fields

        entry = Entry(request, owner, handle, decision, job_id, cluster, None)
        if response_bytes is None:
            return entry
        response = self._response(response_bytes, anchor / "response")
        problem = self._check_response(entry, response)
        if problem is not None:
            raise LedgerError(f"invalid stored response in {anchor}: {problem}")
        return Entry(request, owner, handle, decision, job_id, cluster, response)

    @staticmethod
    def _decision(text: str, anchor: Path) -> Decision:
        fields = text.split(" ")
        try:
            if len(fields) != 3:
                raise ValueError("a decision has three fields")
            kind, middle, nonce = fields
            if kind == "submit":
                if _TIME_NS.fullmatch(middle) is None:
                    raise ValueError("noncanonical decision time")
                return Decision(kind, nonce, time_ns=int(middle))
            return Decision(kind, nonce, reason=middle)
        except ValueError as exc:
            raise LedgerError(f"invalid stored decision in {anchor}: {exc}") from exc

    @property
    def directory(self) -> Path:
        """The broker's state directory that holds the ledger, and the daemon's other durable state beside it."""

        return self._root.parent

    def lookup_request(self, request_id: str) -> Entry | None:
        """Return one durable request without admitting or changing anything.

        :param request_id: Canonical 32-digit lowercase request identifier.
        :return: The validated entry, or ``None``.
        :raises ValueError: If the identifier is malformed.
        :raises LedgerError: If the stored entry is corrupt or inconsistent.
        """

        self._check_open()
        if type(request_id) is not str or _HEX32.fullmatch(request_id) is None:
            raise ValueError("invalid request identifier")
        return self._entry(request_id)

    def _handle_target(self, handle: str) -> str | None:
        data = _read_record(self._root / "handles" / handle, _MAX_LINE)
        if data is None:
            return None
        request_id = _line(data, self._root / "handles" / handle)
        if _HEX32.fullmatch(request_id) is None:
            raise LedgerError(f"invalid stored handle entry {handle}")
        return request_id

    def lookup_manager(self, handle: str) -> Entry | None:
        """Return the manager start that minted *handle*, cross-checked against its anchor.

        :param handle: The manager handle: 32 lowercase hexadecimal digits.
        :return: The start's entry, or ``None`` when no admitted start owns the handle.
        :raises ValueError: If the handle is malformed.
        :raises LedgerError: If a stored entry is corrupt.
        """

        self._check_open()
        if type(handle) is not str or _HEX32.fullmatch(handle) is None:
            raise ValueError("invalid manager handle")
        request_id = self._handle_target(handle)
        if request_id is None:
            return None
        entry = self._entry(request_id)
        if entry is None or entry.handle != handle:
            return None  # an orphan handle entry: ignored
        return entry

    def _starts(self, *, unanswered: bool = False) -> Iterator[Entry]:
        """Yield every manager start reachable from ``handles/``, cross-checked; orphans are skipped.

        A settled start (a response that nothing can change any more: ``refused``, ``submitted``, or
        ``uncertain`` with the scheduler identity recorded) is read and validated once and then served
        from memory, since every ledger file is written once and never replaced; only retirement removes
        them, and :meth:`retire` forgets what it (or another instance) retired.

        :param unanswered: Skip every start whose ``response`` exists, found by a name lookup.
        :yields: Each start's validated entry, in handle order.
        """

        for handle in sorted(self._listing(self._root / "handles")):
            if _HEX32.fullmatch(handle) is None:
                raise LedgerError(f"unexpected entry {handle!r} in the daemon ledger's handles")
            request_id = self._handle_target(handle)
            if request_id is None:
                continue
            settled = self._settled.get(request_id)
            if settled is not None and settled.handle == handle:
                if not unanswered:
                    yield settled
                continue
            if unanswered and _fs.exists(_fs.loc(self._anchor(request_id) / "response")):
                continue
            entry = self._entry(request_id)
            if entry is None or entry.handle != handle:
                _LOGGER.debug("daemon ledger handle %s is an orphan; ignored", handle)
                continue
            if settled is not None:
                # The identifier was retired (by another instance) and admitted again under a new handle.
                del self._settled[request_id]
            if entry.response is not None and (entry.job_id is not None or entry.response.outcome != "uncertain"):
                self._settled[request_id] = entry
            yield entry

    def managers(self) -> list[dict[str, str | None]]:
        """Return every manager start as ``handle``, ``profile``, ``request_id``, ``state``, ``job_id`` and ``time_limit``.

        The rows come from a listing of ``handles/``, each cross-checked against its anchor's ``handle``.

        :return: Rows ordered by request identifier.
        :raises LedgerError: If a stored entry is corrupt.
        """

        self._check_open()
        rows: list[dict[str, str | None]] = []
        for entry in self._starts():
            assert entry.handle is not None and entry.request.profile is not None
            rows.append(
                {
                    "handle": entry.handle,
                    "profile": entry.request.profile,
                    "request_id": entry.request.request_id,
                    "state": entry.state,
                    "job_id": entry.job_id,
                    "time_limit": None if entry.response is None else entry.response.time_limit,
                }
            )
        return sorted(rows, key=lambda row: str(row["request_id"]))

    def verify(self) -> int:
        """Validate every anchor and the shape of every ledger directory.

        An instance may retire history meanwhile: a record that vanished between the listing and its check was
        retired and is skipped, since retirement removes a job request's records before its anchor.

        :return: The number of admitted requests.
        :raises LedgerError: If anything stored is corrupt, unexpected, or beyond the absolute bound.
        """

        self._check_open()
        count = listed = 0
        for request_id in self._listing(self._root / "req"):
            listed += 1
            if listed > _MAX_RECORDS or _HEX32.fullmatch(request_id) is None:
                raise LedgerError(f"unexpected entry {request_id!r} in the daemon ledger's requests")
            try:
                unknown = set(self._listing(self._anchor(request_id))) - _ANCHOR_FILES
            except FileNotFoundError:
                continue  # retired since the listing
            if unknown:
                raise LedgerError(f"unexpected files {sorted(unknown)} in daemon ledger anchor {request_id}")
            if self._entry(request_id) is not None:
                count += 1
        for _start in self._starts():
            pass
        targets = self._root / "targets"
        executions = self._root / "executions"
        for request_id in self._listing(targets):
            if _HEX32.fullmatch(request_id) is None:
                raise LedgerError(f"unexpected entry {request_id!r} in daemon job targets")
            entry = self._entry(request_id)
            if entry is None and not _fs.exists(_fs.loc(targets / request_id)):
                continue  # retired since the listing
            if entry is None or entry.request.operation != "job_request":
                raise LedgerError(f"orphan daemon job target {request_id}")
            if _read_record(targets / request_id, _MAX_JOB_RECORD) is None and _fs.exists(
                _fs.loc(targets / request_id)
            ):
                raise LedgerError(f"invalid daemon job target {request_id}")
        for name in self._listing(executions):
            match = re.fullmatch(r"([0-9a-f]{32})\.(decision|result)", name)
            if match is None:
                raise LedgerError(f"unexpected entry {name!r} in daemon job executions")
            request_id, kind = match.groups()
            entry = self._entry(request_id)
            if entry is None and not _fs.exists(_fs.loc(executions / name)):
                continue  # retired since the listing
            if entry is None or entry.request.operation != "job_request":
                raise LedgerError(f"orphan daemon job execution {request_id}")
            # What each record requires is removed after it, so it is checked by the record still being there.
            required = targets / request_id if kind == "decision" else executions / f"{request_id}.decision"
            if _read_record(required, _MAX_JOB_RECORD) is None and _fs.exists(_fs.loc(executions / name)):
                if kind == "decision":
                    raise LedgerError(f"daemon job execution has no target {request_id}")
                raise LedgerError(f"daemon job result has no decision {request_id}")
            if _read_record(executions / name, _MAX_JOB_RECORD) is None and _fs.exists(_fs.loc(executions / name)):
                raise LedgerError(f"invalid daemon job execution record {name}")
        for name in self._listing(self._root / "slots"):
            if _SLOT.fullmatch(name) is None:
                raise LedgerError(f"unexpected entry {name!r} in the daemon ledger's slots")
        for name in self._listing(self._root / "prep"):
            if _PREPARED.fullmatch(name) is None:
                raise LedgerError(f"unexpected entry {name!r} in the daemon ledger's prepared anchors")
        return count

    # ------------------------------------------------------------------
    # Admission
    # ------------------------------------------------------------------

    def _claim(self, kind: str, limit: int, data: bytes) -> str:
        """Claim one quota slot by exclusive creation, scanning from a listing-count hint and wrapping."""

        slots = self._root / "slots"
        prefix = f"{kind}."
        hint = min(sum(1 for name in self._listing(slots) if name.startswith(prefix)), limit)
        for k in itertools.chain(range(hint, limit), range(hint)):
            name = f"{prefix}{k}"
            if _fs.exists(_fs.loc(slots / name)):
                continue  # taken: a name lookup, never a negative drawn from the listing
            _hook("ledger.slot")
            if _publish(slots, name, data):
                return name
        raise CapacityError(f"daemon {'record' if kind == 'record' else 'submission'} capacity exhausted")

    def _release(self, names: list[str], data: bytes) -> None:
        """Remove the named slots, but only those whose content is exactly this instance's claim."""

        slots = self._root / "slots"
        for name in names:
            if _read_record(slots / name, _MAX_LINE) == data:
                _remove(slots / name, self._root / "prep")

    def _prepare(self, request: Request, handle: str | None) -> Path | None:
        """Build a prepared anchor; ``None`` when the leftover sweep fenced it away meanwhile."""

        for _attempt in range(_ADMISSION_ATTEMPTS):
            prepared = self._root / "prep" / f"{self.nonce}.{secrets.token_hex(8)}"
            try:
                os.mkdir(prepared, 0o700)
            except FileExistsError:
                continue  # a retransmitted mkdir, or a collision: take another name, never share one
            break
        else:
            raise LedgerError("no fresh name for a prepared anchor")
        try:
            # The prepared name is unique to this anchor: it is the nonce publish_dir decides the install by.
            _write(prepared / ".nonce", prepared.name.encode("ascii"))
            _write(prepared / "envelope", _envelope_bytes(encode_request(request), self.nonce, handle))
        except FileNotFoundError:
            if _fs.exists(_fs.loc(prepared)) or not _fs.exists(_fs.loc(prepared.parent)):
                self._discard_prepared(prepared)
                raise
            _LOGGER.info("daemon_ledger_prepared_fenced path=prep/%s: preparing again", prepared.name)
            return None
        except BaseException:
            self._discard_prepared(prepared)
            raise
        _hook("ledger.prepared")
        return prepared

    def _install(self, prepared: Path, anchor: Path) -> bool:
        """Publish the prepared anchor onto ``req/<id>`` (:func:`httk.workflow._fs.publish_dir`).

        Losing (a non-empty destination, or the leftover sweep fenced the prepared anchor away) is not an
        error; the prepared anchor is removed either way.

        :param prepared: The prepared anchor in ``prep/``.
        :param anchor: The destination ``req/<id>``.
        :return: Whether this call installed the anchor.
        """

        try:
            return _fs.publish_dir(
                _fs.loc(prepared), _fs.loc(anchor), nonce=prepared.name.encode("ascii"), durable=True
            )
        except ValueError:
            # Fenced away by the sweep: the prepared anchor no longer holds its .nonce here.
            return False

    def _installed_by_self(self, anchor: Path) -> bool:
        try:
            stored = self._envelope(anchor)
        except (LedgerError, OSError):
            # Undecidable: keeping the slots leaks capacity at worst, freeing them could over-admit.
            return True
        return stored is not None and stored[1] == self.nonce

    def _discard_prepared(self, prepared: Path) -> None:
        if _fs.exists(_fs.loc(prepared)):
            _remove(prepared, self._root / "prep")

    def _link_handle(self, handle: str, request_id: str) -> None:
        handles = self._root / "handles"
        data = f"{request_id}\n".encode("ascii")
        if _read_record(handles / handle, _MAX_LINE) == data:
            return
        if not _publish(handles, handle, data) and _read_record(handles / handle, _MAX_LINE) != data:
            raise LedgerError(f"manager handle {handle} is already bound to another request")
        _hook("ledger.handle")

    def admit(self, request: Request) -> Entry:
        """Durably admit a canonical request, or return its existing entry.

        An existing anchor is compared by canonical bytes. Otherwise a record slot (and, for a start, a
        start slot) is claimed, an anchor is prepared in ``prep/`` and renamed to ``req/<id>``. The anchor
        belongs to whichever instance's nonce its ``owner`` names; a losing instance removes only its own
        slots and reads the winner's anchor. A start's ``handles/<handle>`` entry is linked last, and
        relinked when an admission crashed before it.

        :param request: Validated request for this ledger identity.
        :return: The new or existing durable entry.
        :raises ValueError: If the request is of the wrong type, workspace or enrollment.
        :raises ConflictError: If the request identifier names different content.
        :raises CapacityError: If an applicable quota of retained records is exhausted.
        :raises LedgerError: If the stored state is corrupt or admission never settles.
        """

        self._check_open()
        if type(request) is not Request:
            raise ValueError("request must be a Request")
        if request.workspace_id != self.workspace_id:
            raise ValueError("wrong workspace")
        if request.enrollment_id != self.enrollment_id:
            raise ValueError("wrong enrollment")
        canonical = encode_request(request)
        start = request.operation == "start_manager"
        anchor = self._anchor(request.request_id)
        for _attempt in range(_ADMISSION_ATTEMPTS):
            existing = self._entry(request.request_id)
            if existing is not None:
                if encode_request(existing.request) != canonical:
                    raise ConflictError("request identifier conflict")
                if existing.handle is not None:
                    self._link_handle(existing.handle, request.request_id)
                if existing.response is None:
                    # Another instance may have renamed the anchor in just now: make its directory entry
                    # durable before this instance executes or decides anything for it.
                    fsync_directory(anchor.parent)
                return existing

            claim = f"{request.request_id} {self.nonce}\n".encode("ascii")
            handle = secrets.token_hex(16) if start else None
            claimed = [self._claim("record", self.max_records, claim)]
            try:
                if start:
                    claimed.append(self._claim("start", self.max_submissions, claim))
                prepared = self._prepare(request, handle)
                moved = prepared is not None and self._install(prepared, anchor)
            except BaseException:
                # An error after publish_dir's rename (a failed directory sync) leaves the anchor installed: its
                # slots stay. Otherwise nothing was installed, and the claim is this admission's alone.
                if not self._installed_by_self(anchor):
                    self._release(claimed, claim)
                raise
            # From here the anchor may be installed: an error must not free its slots.
            stored = self._envelope(anchor)
            owner = None if stored is None else stored[1]
            if moved and owner != self.nonce:
                raise LedgerError(f"daemon ledger anchor {anchor} installed by this instance names another owner")
            if owner == self.nonce:
                _hook("ledger.anchored")
                if handle is not None:
                    self._link_handle(handle, request.request_id)
                entry = self._entry(request.request_id)
                if entry is None:
                    raise LedgerError(f"daemon ledger anchor {anchor} vanished after admission")
                return entry
            self._release(claimed, claim)
        raise LedgerError(f"admission of request {request.request_id} did not settle")

    # ------------------------------------------------------------------
    # Execution
    # ------------------------------------------------------------------

    def _start_entry(self, request_id: str) -> Entry:
        entry = self.lookup_request(request_id)
        if entry is None:
            raise ValueError("unknown request")
        if entry.request.operation != "start_manager":
            raise ValueError("request is not a manager start")
        return entry

    def decide(self, request_id: str, *, reason: str | None = None) -> tuple[Entry, bool]:
        """Record a start's single decision: submit it, or refuse it with *reason*.

        The decision carries this instance's nonce (and, for ``submit``, this clock's time), and is linked
        no-replace. The winner is the instance whose nonce the stored decision names, whatever error the
        link reported.

        :param request_id: The admitted start's request identifier.
        :param reason: A refusal reason code, or ``None`` to decide submission.
        :return: The entry with the stored decision, and whether this call's decision won. A start that
            already had a decision is returned unchanged and never won.
        :raises ValueError: If the request is not an admitted start or the reason is invalid.
        :raises LedgerError: If the stored state is corrupt.
        """

        entry = self._start_entry(request_id)
        if entry.decision is not None:
            return entry, False
        decision = (
            Decision("submit", self.nonce, time_ns=time.time_ns())
            if reason is None
            else Decision("refuse", self.nonce, reason=reason)
        )
        _publish(self._anchor(request_id), "decision", decision.encode())
        _hook("ledger.decided")
        stored = self._start_entry(request_id)
        assert stored.decision is not None
        return stored, stored.decision.nonce == self.nonce

    def record_scheduler(self, request_id: str, job_id: str, cluster: str) -> Entry:
        """Record the scheduler identity of a start this instance decided to submit.

        It is linked even when a response (recovery's premature ``uncertain``) already exists, and never
        changes that response.

        :param request_id: The start's request identifier.
        :param job_id: The numeric scheduler job identifier.
        :param cluster: The scheduler cluster.
        :return: The entry with the stored scheduler identity.
        :raises ValueError: If the identity is malformed or this instance did not win a submit decision.
        :raises LedgerError: If a different scheduler identity is already stored.
        """

        if type(job_id) is not str or _JOB_ID.fullmatch(job_id) is None:
            raise ValueError("invalid scheduler job identifier")
        if type(cluster) is not str or _CLUSTER.fullmatch(cluster) is None:
            raise ValueError("invalid scheduler cluster")
        entry = self._start_entry(request_id)
        if entry.decision is None or entry.decision.kind != "submit" or entry.decision.nonce != self.nonce:
            raise ValueError("only the submit winner records the scheduler identity")
        data = f"{job_id} {cluster}\n".encode("ascii")
        anchor = self._anchor(request_id)
        if not _publish(anchor, "scheduler", data) and _read_record(anchor / "scheduler", _MAX_LINE) != data:
            raise LedgerError(f"a different scheduler identity is already stored for request {request_id}")
        _hook("ledger.scheduler")
        return self._start_entry(request_id)

    def finish(self, request_id: str, response: Response) -> Entry:
        """Link a request's unsigned response, or return the response another instance stored first.

        :param request_id: The admitted request's identifier.
        :param response: The validated unsigned response.
        :return: The entry with its stored response, which is *response* only when this call linked it.
        :raises ValueError: If the response is signed, does not belong to the request, or contradicts the
            recorded decision.
        :raises LedgerError: If the stored state is corrupt.
        """

        if type(response) is not Response:
            raise ValueError("response must be a Response")
        entry = self.lookup_request(request_id)
        if entry is None:
            raise ValueError("unknown request")
        if entry.response is not None:
            return entry
        problem = self._check_response(entry, response)
        if problem is not None:
            raise ValueError(problem)
        _publish(self._anchor(request_id), "response", encode_response(response))
        _hook("ledger.response")
        stored = self.lookup_request(request_id)
        if stored is None or stored.response is None:
            raise LedgerError(f"the response of request {request_id} was not recorded")
        return stored

    def _job_record(self, directory: str, entry: Entry, name: str, *, admitted_only: bool = False) -> bytes | None:
        """Read one job record of an admitted job request; ``None`` when absent or the request was retired.

        A retired request (one whose anchor another instance removed since *entry* was read) has no records any
        more, so reading reports ``None``; with *admitted_only* (a write is about to follow) that raises instead.
        """

        self._check_open()
        if not isinstance(entry, Entry) or entry.request.operation != "job_request":
            raise ValueError("a job_request ledger entry is required")
        admitted = self.lookup_request(entry.request.request_id)
        if admitted is None and not admitted_only:
            return None
        if admitted is None or admitted.request != entry.request:
            raise ValueError("job request is not admitted in this ledger")
        if name not in {"target", "decision", "result"}:
            raise ValueError("invalid job ledger record")
        path = self._root / directory
        key = entry.request.request_id if directory == "targets" else f"{entry.request.request_id}.{name}"
        return _read_record(path / key, _MAX_JOB_RECORD)

    def read_target(self, entry: Entry) -> bytes | None:
        """Read the immutable resolved target recorded for one admitted job request.

        :param entry: The admitted job request.
        :return: The winning target bytes, or ``None`` before publication or once the request was retired.
        :raises ValueError: If *entry* is not a job request.
        :raises LedgerError: If the record is unsafe or too large.
        """

        return self._job_record("targets", entry, "target")

    def store_target(self, entry: Entry, data: bytes) -> bytes:
        """Publish a job request's resolved target once and return the winning bytes.

        :param entry: The admitted job request.
        :param data: Canonical target document bytes.
        :return: The bytes stored by this or a concurrent publisher.
        :raises ValueError: If the entry or data is invalid.
        :raises LedgerError: If the winning record cannot be read.
        """

        if type(data) is not bytes or not data or len(data) > _MAX_JOB_RECORD:
            raise ValueError("invalid job target document")
        self._job_record("targets", entry, "target", admitted_only=True)
        directory = self._root / "targets" / entry.request.request_id
        if not _publish(directory.parent, directory.name, data):
            winner = _read_record(directory, _MAX_JOB_RECORD)
            if winner is None:
                raise LedgerError("job target record disappeared after publication")
            return winner
        return data

    def decide_execution(self, entry: Entry, instance_nonce: str, owner_id: str) -> tuple[bool, bytes]:
        """Record the first execution decision for one target and return its canonical winner.

        :param entry: The admitted job request with a published target.
        :param instance_nonce: The deciding daemon instance's nonce.
        :param owner_id: The daemon owner identifier for this execution.
        :return: Whether this call won, and the winner's decision bytes.
        :raises ValueError: If an identifier is invalid or no target exists.
        :raises LedgerError: If the stored decision is malformed.
        """

        if type(instance_nonce) is not str or _HEX32.fullmatch(instance_nonce) is None:
            raise ValueError("invalid instance_nonce")
        if type(owner_id) is not str or _HEX32.fullmatch(owner_id) is None:
            raise ValueError("invalid owner_id")
        if self.read_target(entry) is None:
            raise ValueError("job target must be published before execution")
        data = json.dumps(
            {
                "format": "httk-daemon-job-execution",
                "format_version": 1,
                "instance_nonce": instance_nonce,
                "owner_id": owner_id,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("ascii")
        directory = self._root / "executions"
        name = f"{entry.request.request_id}.decision"
        won = _publish(directory, name, data)
        winner = _read_record(directory / name, _MAX_JOB_RECORD)
        if winner is None:
            raise LedgerError("job execution decision disappeared after publication")
        try:
            decision = json.loads(winner)
        except (UnicodeDecodeError, ValueError) as exc:
            raise LedgerError("invalid stored job execution decision") from exc
        if (
            not isinstance(decision, dict)
            or set(decision) != {"format", "format_version", "instance_nonce", "owner_id"}
            or decision["format"] != "httk-daemon-job-execution"
            or decision["format_version"] != 1
            or type(decision["instance_nonce"]) is not str
            or _HEX32.fullmatch(decision["instance_nonce"]) is None
            or type(decision["owner_id"]) is not str
            or _HEX32.fullmatch(decision["owner_id"]) is None
            or json.dumps(decision, sort_keys=True, separators=(",", ":")).encode("ascii") != winner
        ):
            raise LedgerError("invalid stored job execution decision")
        return won, winner

    def execution_decision(self, entry: Entry) -> bytes | None:
        """Read the immutable winning execution decision for one job request.

        :param entry: The admitted job request.
        :return: Canonical decision bytes, or ``None`` before publication or once the request was retired.
        :raises ValueError: If *entry* is not a job request.
        :raises LedgerError: If the record is unsafe or too large.
        """

        return self._job_record("executions", entry, "decision")

    def execution_result(self, entry: Entry) -> bytes | None:
        """Read the once-written result of a job execution.

        :param entry: The admitted job request.
        :return: Result bytes, or ``None`` before publication or once the request was retired.
        :raises ValueError: If *entry* is not a job request.
        :raises LedgerError: If the record is unsafe or too large.
        """

        return self._job_record("executions", entry, "result")

    def store_execution_result(self, entry: Entry, data: bytes) -> bytes:
        """Store an execution result once and return the winner's bytes.

        :param entry: The admitted job request with a winning execution decision.
        :param data: Canonical result bytes.
        :return: The bytes stored by this or a concurrent publisher.
        :raises ValueError: If the entry, data, or ordering is invalid.
        :raises LedgerError: If the result cannot be read after publication.
        """

        if type(data) is not bytes or not data or len(data) > _MAX_JOB_RECORD:
            raise ValueError("invalid job execution result")
        if self.execution_decision(entry) is None:
            raise ValueError("job execution decision must precede its result")
        directory = self._root / "executions"
        name = f"{entry.request.request_id}.result"
        if not _publish(directory, name, data):
            winner = _read_record(directory / name, _MAX_JOB_RECORD)
            if winner is None:
                raise LedgerError("job execution result disappeared after publication")
            return winner
        return data

    # ------------------------------------------------------------------
    # Recovery
    # ------------------------------------------------------------------

    def _sweep_leftovers(self, now_ns: int) -> None:
        """Remove crash leftovers older than an hour: prepared anchors, trash, record stagings and orphans.

        Record stagings are swept in ``slots/``, ``handles/`` and each ``req/<id>/`` (only names with the staging
        mark there: an installed anchor keeps its ``.nonce``), and a staging of the ledger itself beside it. The
        orphans a retirement leaves when it crashes after removing the anchor go too (:meth:`_sweep_orphans`).
        """

        if self._swept_at is not None and 0 <= now_ns - self._swept_at < _LEFTOVER_NS:
            return
        self._swept_at = now_ns
        prep = self._root / "prep"
        with os.scandir(prep) as entries:
            names = [entry.name for _count, entry in zip(range(_MAX_LISTING), entries, strict=False)]
        for name in names:
            if name.startswith((_STALE, _TRASH)):
                # Fenced or trashed already (by this or a crashed instance): nobody else uses it.
                _remove(prep / name, prep)
                continue
            information = _fs.lstat(_fs.loc(prep / name))
            if information is None or now_ns - information.st_mtime_ns <= _LEFTOVER_NS:
                continue
            # Fence first: the contested move takes the directory from a slow (not dead) owner, whose own publish
            # into req/ then finds no source and loses cleanly. Removing in place could empty its anchor instead.
            fenced = prep / f"{_STALE}{secrets.token_hex(8)}"
            try:
                won = _fs.move_once(_fs.loc(prep / name), _fs.loc(fenced), durable=True, create_parents=False)
            except _fs.MoveFailed:
                continue
            if won is _fs.Moved.WON:
                _LOGGER.info("daemon_ledger_leftover_removed path=prep/%s", name)
                _remove(fenced, prep)
        with os.scandir(self._root / "req") as entries:
            anchors = [entry.path for _count, entry in zip(range(_MAX_LISTING), entries, strict=False)]
        # Per directory, the names to sweep: any dot name in slots/ and handles/; only stagings in an anchor (its
        # .nonce stays); only the ledger's own staging beside it.
        places: list[tuple[str | Path, Callable[[str], bool]]] = [
            (self._root / "slots", lambda name: name.startswith(".")),
            (self._root / "handles", lambda name: name.startswith(".")),
            *((anchor, lambda name: name.startswith(".") and _STAGING in name) for anchor in anchors),
            (self._root.parent, lambda name: name.startswith(f".{_ROOT}{_STAGING}")),
        ]
        stale: list[Path] = []
        for directory, swept in places:
            try:
                with os.scandir(directory) as entries:
                    listed = [entry.name for _count, entry in zip(range(_MAX_LISTING), entries, strict=False)]
            except (FileNotFoundError, NotADirectoryError):
                continue
            stale += [Path(directory, name) for name in listed if swept(name)]
        for path in stale:
            information = _fs.lstat(_fs.loc(path))
            if information is not None and now_ns - information.st_mtime_ns > _LEFTOVER_NS:
                _remove(path, prep)
        self._sweep_orphans(now_ns)

    def _names(self, directory: Path) -> list[str]:
        """List a ledger directory without dot and trash names, truncated (never refused) at the listing bound."""

        with os.scandir(directory) as entries:
            listed = [entry.name for _count, entry in zip(range(_MAX_LISTING), entries, strict=False)]
        return [name for name in listed if not name.startswith((".", _TRASH))]

    def _identity(self, request_id: str) -> tuple[str, str | None] | None:
        """Return an anchor's owner nonce and handle, or ``None`` when no anchor exists.

        :param request_id: The request identifier.
        :return: The owner and handle the envelope names, or ``None``.
        :raises LedgerError: If the anchor exists but its envelope is missing or invalid.
        """

        anchor = self._anchor(request_id)
        if _fs.lstat(_fs.loc(anchor)) is None:
            return None
        stored = self._envelope(anchor)
        if stored is None:
            if _fs.lstat(_fs.loc(anchor)) is None:
                return None
            raise LedgerError(f"daemon ledger anchor {anchor} is incomplete")
        return stored[1], stored[2]

    def _sweep_orphans(self, now_ns: int) -> None:
        """Remove what an interrupted retirement or admission left beside no anchor, once older than an hour.

        A handle whose request has no anchor (or whose anchor minted another handle), an observation whose handle
        is gone, and a slot whose request has no anchor (or whose anchor another instance installed: the claim of
        a crashed losing admission) are removed. The hour protects an admission in progress, which claims its
        slots before it installs the anchor and links the handle after. Anything undecidable is kept.

        :param now_ns: The current time in integer UTC nanoseconds.
        """

        prep = self._root / "prep"
        identities: dict[str, tuple[str, str | None] | None] = {}

        def identity(request_id: str) -> tuple[str, str | None] | None:
            if request_id not in identities:
                identities[request_id] = self._identity(request_id)
            return identities[request_id]

        def old(path: Path) -> bool:
            information = _fs.lstat(_fs.loc(path))
            return information is not None and now_ns - information.st_mtime_ns > _LEFTOVER_NS

        handles = self._root / "handles"
        for handle in self._names(handles):
            try:
                if _HEX32.fullmatch(handle) is None or not old(handles / handle):
                    continue
                request_id = self._handle_target(handle)
                if request_id is None:
                    continue
                stored = identity(request_id)
                if stored is not None and stored[1] == handle:
                    continue
            except (LedgerError, OSError):
                continue  # undecidable: verify reports a corrupt record
            _LOGGER.info("daemon_ledger_leftover_removed path=handles/%s", handle)
            _remove(handles / handle, prep)
        observations = self._root / "observations"
        for name in self._names(observations):
            match = _OBSERVATION_NAME.fullmatch(name)
            if match is None or _fs.exists(_fs.loc(handles / match.group(1))) or not old(observations / name):
                continue
            _LOGGER.info("daemon_ledger_leftover_removed path=observations/%s", name)
            self._remove_observation(match.group(1))
        slots = self._root / "slots"
        for name in self._names(slots):
            try:
                if _SLOT.fullmatch(name) is None or not old(slots / name):
                    continue
                data = _read_record(slots / name, _MAX_LINE)
                claim = None if data is None else _SLOT_CLAIM.fullmatch(data)
                if data is None or claim is None:
                    continue
                stored = identity(claim.group(1).decode("ascii"))
                if stored is not None and stored[0] == claim.group(2).decode("ascii"):
                    continue
                # Read again right before the removal: only this exact claim is removed.
                if _read_record(slots / name, _MAX_LINE) != data:
                    continue
            except (LedgerError, OSError):
                continue
            _LOGGER.info("daemon_ledger_leftover_removed path=slots/%s", name)
            _remove(slots / name, prep)

    def recover(self, *, older_than: float, now_ns: int | None = None) -> list[Entry]:
        """Settle every start whose decider crashed before linking its response.

        A ``refuse`` decision gets its deterministic refusal. A ``submit`` decision older than
        *older_than* seconds (by the decider's clock) gets ``uncertain``/``submission_unconfirmed``: the
        scheduler may or may not have the job. That is safe even when premature, because a late winner
        still links ``scheduler``, which status and cancellation then use. Crash leftovers are swept at
        most once an hour.

        :param older_than: Age in seconds after which a submit decision without a response is unconfirmed.
        :param now_ns: The current time in integer UTC nanoseconds; the clock by default.
        :return: The entries this call settled.
        :raises LedgerError: If the stored state is corrupt.
        """

        self._check_open()
        now = time.time_ns() if now_ns is None else now_ns
        self._sweep_leftovers(now)
        settled: list[Entry] = []
        for entry in list(self._starts(unanswered=True)):
            decision = entry.decision
            if entry.response is not None or decision is None:
                continue
            assert entry.handle is not None
            if decision.kind == "refuse":
                assert decision.reason is not None
                response = refusal_response(entry.request, entry.handle, decision.reason)
            elif decision.time_ns is not None and now - decision.time_ns > older_than * 1e9:
                response = Response(
                    entry.request.request_id,
                    entry.request.workspace_id,
                    entry.request.enrollment_id,
                    canonical_request_digest(entry.request),
                    "uncertain",
                    handle=entry.handle,
                    reason="submission_unconfirmed",
                    time_limit=entry.request.time_limit,
                )
            else:
                continue
            settled.append(self.finish(entry.request.request_id, response))
            _LOGGER.warning(
                "daemon_ledger_recovered request_id=%s handle=%s decision=%s outcome=%s",
                entry.request.request_id,
                entry.handle,
                decision.kind,
                response.outcome,
            )
        return settled

    # ------------------------------------------------------------------
    # History
    # ------------------------------------------------------------------

    def _settled_at(self, request_id: str, handle: str | None) -> int | None:
        """Return when a request settled: the newest of its response record and its start's observation.

        :param request_id: The answered request's identifier.
        :param handle: A start's handle, or ``None``.
        :return: The time in integer UTC nanoseconds, or ``None`` when the response vanished meanwhile.
        """

        response = _fs.lstat(_fs.loc(self._anchor(request_id) / "response"))
        if response is None:
            return None
        newest = response.st_mtime_ns
        if handle is not None:
            observed = _fs.lstat(_fs.loc(self._root / "observations" / f"{handle}.json"))
            if observed is not None:
                newest = max(newest, observed.st_mtime_ns)
        return newest

    def _remove_observation(self, handle: str) -> None:
        """Remove one manager's observation file, never following a symlink; absent is fine."""

        path = self._root / "observations" / f"{handle}.json"
        information = _fs.lstat(_fs.loc(path))
        if information is None:
            return
        if stat.S_ISDIR(information.st_mode):
            _remove(path, self._root / "prep")  # not something _write made, but no reason to keep it
        else:
            _fs.remove_file(_fs.loc(path), durable=True)

    def _slot_claims(self) -> dict[str, bytes]:
        """Return the content of every quota slot, by name."""

        slots = self._root / "slots"
        claims: dict[str, bytes] = {}
        for name in self._listing(slots):
            if _SLOT.fullmatch(name) is None:
                continue
            data = _read_record(slots / name, _MAX_LINE)
            if data is not None:
                claims[name] = data
        return claims

    def _retire_entry(self, entry: Entry, claims: dict[str, bytes]) -> None:
        """Remove one settled request in the crash-safe order; every step is repeatable.

        ponytail: accepted ceiling. If two instances retire the same entry while a replay of its identifier is
        being admitted, the second move can discard the replay's fresh anchor in the microseconds between them;
        the replay would be refused as expired anyway, its admitting instance's ``admit`` raises and that daemon
        exits, and its handle and slots are swept as orphans after an hour.

        :param entry: The settled request.
        :param claims: The slot contents read before any anchor of this retirement was removed.
        """

        request_id = entry.request.request_id
        prep = self._root / "prep"
        if entry.request.operation == "job_request":
            # Each record requires the one removed after it, so verify() holds after a crash at any step.
            _remove(self._root / "executions" / f"{request_id}.result", prep)
            _remove(self._root / "executions" / f"{request_id}.decision", prep)
            _remove(self._root / "targets" / request_id, prep)
        # One atomic move into the trash: readers see the anchor whole or not at all.
        _remove(self._anchor(request_id), prep)
        self._settled.pop(request_id, None)
        _hook("ledger.retired")
        handle = entry.handle
        if handle is not None:
            if self._handle_target(handle) == request_id:
                _remove(self._root / "handles" / handle, prep)
            self._remove_observation(handle)
        prefix = f"{request_id} ".encode("ascii")
        slots = self._root / "slots"
        for name, data in claims.items():
            # Only the claims read before the anchor went: a later admission of the same identifier claims anew.
            if data.startswith(prefix) and _read_record(slots / name, _MAX_LINE) == data:
                _remove(slots / name, prep)

    def retire(self, closed_handles: Collection[str], *, cutoff_ns: int, max_age: int) -> list[str]:
        """Remove the settled history at or before *cutoff_ns*, freeing its quota slots.

        A request is settled once its response is recorded; an unanswered request is never retired. A manager
        start is retired only when it was refused, or when its handle is in *closed_handles* (its manager ended
        and nothing more is published about it) and its scheduler identity is recorded. A start answered
        ``uncertain`` without a scheduler identity is never retired: nothing can tell whether its job exists. The
        settlement time is the modification time of the ``response`` record or, when newer, of the start's
        observation. Whatever the cutoff, a request the daemon could ever accept (a signed lifetime from 1 through
        *max_age* seconds) is retired only after its signed expiry plus the clock-skew allowance, so its anchor
        outlives every time a replay of it could still be accepted and executed again. A request whose lifetime
        no daemon accepts is retired on its settlement age alone, so it cannot hold its quota slot for as long as
        it claims to live.

        A job request's result, execution decision and target are removed first, then the anchor in one atomic
        move, then a start's handle and observation and the request's slots. A crash after the anchor leaves
        orphans that :meth:`managers` skips (except that an instance which cached the settled start may still list
        it until its own next retirement forgets it) and the hourly leftover sweep removes. A retired request
        identifier is new again: a later request with it is admitted afresh. A corrupt anchor is logged and
        skipped (:meth:`verify` reports it); the others are still retired.

        :param closed_handles: Handles of the starts whose manager is known to have ended for good.
        :param cutoff_ns: The latest settlement time retired, in integer UTC nanoseconds.
        :param max_age: The longest signed request lifetime the daemon accepts, in seconds.
        :return: The retired request identifiers, in order.
        :raises ValueError: If *cutoff_ns* is not an integer or *max_age* not a positive integer.
        :raises LedgerError: If a directory is corrupt or exceeds the listing bound.
        """

        self._check_open()
        if type(cutoff_ns) is not int:
            raise ValueError("cutoff_ns must be an integer")
        if type(max_age) is not int or max_age <= 0:
            raise ValueError("max_age must be a positive integer")
        closed = frozenset(closed_handles)
        claims = self._slot_claims()
        retired: list[str] = []
        for request_id in sorted(self._listing(self._root / "req")):
            if _HEX32.fullmatch(request_id) is None:
                raise LedgerError(f"unexpected entry {request_id!r} in the daemon ledger's requests")
            try:
                entry = self._entry(request_id)
            except LedgerError as exc:
                _LOGGER.warning("daemon_ledger_retire_skipped request_id=%s reason=%s", request_id, exc)
                continue
            if entry is None or entry.response is None:
                continue  # retired by another instance meanwhile, or still recovery's to answer
            created_at, expires_at = entry.request.created_at, entry.request.expires_at
            acceptable = created_at > 0 and 0 < expires_at - created_at <= max_age
            if acceptable and (expires_at + CLOCK_SKEW_SECONDS) * 1_000_000_000 >= cutoff_ns:
                continue  # a replay could still be accepted: only the anchor keeps it from acting twice
            handle = entry.handle
            if handle is not None:
                refused = entry.decision is not None and entry.decision.kind == "refuse"
                if not refused and (handle not in closed or entry.job_id is None):
                    continue
            settled_at = self._settled_at(request_id, handle)
            if settled_at is None or settled_at > cutoff_ns:
                continue
            self._retire_entry(entry, claims)
            retired.append(request_id)
            _LOGGER.info(
                "daemon_ledger_retired request_id=%s operation=%s handle=%s",
                request_id,
                entry.request.operation,
                handle,
            )
        # Forget the settled starts another instance retired.
        for request_id in [key for key in self._settled if not _fs.exists(_fs.loc(self._anchor(key)))]:
            del self._settled[request_id]
        return retired

    # ------------------------------------------------------------------
    # Observations
    # ------------------------------------------------------------------

    def observation(self, handle: str) -> bytes | None:
        """Return the stored scheduler observation of one manager, unvalidated.

        :param handle: The manager handle.
        :return: The stored bytes, or ``None`` when there is no readable regular observation file.
        :raises ValueError: If the handle is malformed.
        """

        self._check_open()
        if type(handle) is not str or _HEX32.fullmatch(handle) is None:
            raise ValueError("invalid manager handle")
        try:
            return _read(self._root / "observations" / f"{handle}.json", _MAX_OBSERVATION)
        except (LedgerError, OSError):
            return None

    def record_observation(self, handle: str, data: bytes) -> None:
        """Replace one manager's scheduler observation; the last writer wins.

        :param handle: The manager handle.
        :param data: The observation document.
        :raises ValueError: If the handle is malformed or the document too large.
        :raises OSError: If the file cannot be replaced.
        """

        self._check_open()
        if type(handle) is not str or _HEX32.fullmatch(handle) is None:
            raise ValueError("invalid manager handle")
        if type(data) is not bytes or len(data) > _MAX_OBSERVATION:
            raise ValueError("invalid observation document")
        _write(self._root / "observations" / f"{handle}.json", data)


__all__ = ["CapacityError", "ConflictError", "Decision", "Entry", "Ledger", "LedgerError", "refusal_response"]

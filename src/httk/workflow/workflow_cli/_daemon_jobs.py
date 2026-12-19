"""Signed client commands for job control through a mounted daemon."""

import json
import math
import sys
import time
import uuid
from argparse import Namespace
from pathlib import Path
from typing import cast

from httk.core.cli import CLIContext
from httk.core.crypto import PublicKey
from httk.core.identity import OperatorIdentity, identity_public_key

from .._daemon_client import (
    Endpoint,
    decode_matching_response,
    prepare_job_request,
    prepare_request,
    rotated_as_intended,
    rotation_intent,
    select_signer,
)
from .._daemon_protocol import Request, Response, encode_request
from ..adapters import read_metadata, remote_settings, resolve_remote, run_adapter
from ..registry import WorkspaceBinding
from ._common import _request_budget

#: The bounded mailbox wait for one daemon response.
_WAIT_SECONDS = 10.0
#: The pause between two signed status observations while waiting for a pause.
_POLL_SECONDS = 1.0
#: The least response wait a status observation is given near the end of ``--timeout``.
_MIN_WAIT_SECONDS = 0.05
_TERMINAL_STATES = frozenset({"failed", "succeeded", "cancelled"})


def _exchange(
    bundle: Path, endpoint: Endpoint, request: Request, *, wait_seconds: float, adapter_timeout: float | None
) -> Response:
    """Run one already signed job command, job status observation or key rotation through the mount-daemon adapter
    and validate its signed response."""

    result = run_adapter(
        bundle,
        "daemon",
        {"daemon_request": json.loads(encode_request(request)), "wait_seconds": wait_seconds},
        timeout=adapter_timeout,
    )
    data = result.get("stdout")
    if type(data) is not str:
        raise ValueError("daemon adapter did not return a response document")
    response = decode_matching_response(data.encode("utf-8"), request, public_key=endpoint.require_daemon()[1])
    if request.operation == "rotate_key":
        expected = 0 if response.outcome == "rotated" else 2
    else:
        expected = 1 if response.outcome in {"refused", "uncertain"} else 0
    if result.get("returncode") != expected or result.get("stderr", "") != "":
        raise ValueError("daemon adapter returned an inconsistent job-command result")
    return response


def explicit_key(operator: str | None) -> bool:
    """Return whether ``--operator`` selects one key explicitly (``SHORT#SELECTOR``), which is never rotated to.

    :param operator: The ``--operator`` value, or ``None``.
    :return: Whether it names a key.
    """

    return operator is not None and "#" in operator and "<" not in operator


def prepare_rotation(endpoint: Endpoint, *, old_seed: Path, new_seed: Path, request_id: str | None = None) -> Request:
    """Sign and cache one ``rotate_key`` request, or return the exact cached one of *request_id*; nothing is sent.

    :param endpoint: The pinned mounted exchange.
    :param old_seed: The seed of the key the daemon accepts now; it signs the request.
    :param new_seed: The seed of the key it is rotated to; it signs the rotation statement.
    :param request_id: A request ID for an exact retry, generated fresh when omitted.
    :return: The signed request.
    :raises ValueError: If the request cannot be prepared here (:func:`httk.workflow._daemon_client.prepare_request`).
    :raises OSError: If the private request cache cannot be written.
    """

    intent = rotation_intent(
        endpoint, uuid.uuid4().hex if request_id is None else request_id, old_seed=old_seed, new_seed=new_seed
    )
    return prepare_request(endpoint, intent, seed_path=old_seed)


def send_rotation(
    bundle: Path,
    endpoint: Endpoint,
    request: Request,
    *,
    wait_seconds: float = _WAIT_SECONDS,
    adapter_timeout: float | None = None,
) -> Response:
    """Send one prepared ``rotate_key`` request (:func:`prepare_rotation`) and return its signed response.

    :param bundle: The mount-daemon adapter bundle.
    :param endpoint: Its pinned mounted exchange.
    :param request: The prepared request.
    :param wait_seconds: The bounded mailbox response wait.
    :param adapter_timeout: Optional outer adapter process timeout.
    :return: The matching signed response.
    """

    return _exchange(bundle, endpoint, request, wait_seconds=wait_seconds, adapter_timeout=adapter_timeout)


def rotate_daemon_key(
    bundle: Path,
    endpoint: Endpoint,
    *,
    old_seed: Path,
    new_seed: Path,
    request_id: str | None = None,
    wait_seconds: float = _WAIT_SECONDS,
    adapter_timeout: float | None = None,
) -> tuple[Request, Response]:
    """Send one signed ``rotate_key`` request: the daemon then accepts the new key in place of the old one, and the
    new key controls what the old one owned.

    :param bundle: The mount-daemon adapter bundle.
    :param endpoint: Its pinned mounted exchange.
    :param old_seed: The seed of the key the daemon accepts now; it signs the request.
    :param new_seed: The seed of the key it is rotated to; it signs the rotation statement.
    :param request_id: A request ID for an exact retry, generated fresh when omitted.
    :param wait_seconds: The bounded mailbox response wait.
    :param adapter_timeout: Optional outer adapter process timeout.
    :return: The signed request and its matching signed response.
    """

    request = prepare_rotation(endpoint, old_seed=old_seed, new_seed=new_seed, request_id=request_id)
    return request, send_rotation(bundle, endpoint, request, wait_seconds=wait_seconds, adapter_timeout=adapter_timeout)


def _fingerprint(seed: Path) -> str:
    key = identity_public_key(seed)
    return "?" if key is None else PublicKey.from_text(key).fingerprint


def daemon_signer(
    bundle: Path,
    endpoint: Endpoint,
    identity: OperatorIdentity,
    *,
    explicit: bool,
    adapter_timeout: float | None = None,
) -> OperatorIdentity:
    """Return the identity to sign daemon requests with, after the one key rotation the daemon's accepted keys call
    for, if any (:func:`httk.workflow._daemon_client.select_signer`).

    :param bundle: The mount-daemon adapter bundle.
    :param endpoint: Its pinned mounted exchange.
    :param identity: The selected identity.
    :param explicit: Whether ``--operator`` selected one key (:func:`explicit_key`): it is never rotated to.
    :param adapter_timeout: Optional outer adapter process timeout of the rotation.
    :return: *identity*, now accepted by the daemon.
    :raises ValueError: If the daemon accepts no key it can be signed or rotated with, refuses the rotation, or
        reports that the selected key was rotated further (the response's ``chain_tip`` names another key, which
        the message names): a retired key never signs. A refusal because the key was rotated to the selected key
        already (a rotation whose response or advertisement was lost) is no failure while that key is the tip.
    """

    signer = select_signer(endpoint.live(), identity, explicit=explicit)
    if signer.rotate_from is None:
        return identity
    new_seed = cast(Path, identity.seed_path)
    old, new = _fingerprint(signer.rotate_from), _fingerprint(new_seed)
    request, response = rotate_daemon_key(
        bundle, endpoint, old_seed=signer.rotate_from, new_seed=new_seed, adapter_timeout=adapter_timeout
    )
    if not rotated_as_intended(response, cast(str, identity_public_key(new_seed))):
        raise ValueError(
            f"the daemon refused to rotate {old} to {new} (request {request.request_id}): "
            f"{response.detail or response.reason or response.outcome}; nothing else was sent"
        )
    if response.chain_tip != new:
        # The chain from the old key passes the selected key and goes on (or ends in no accepted key): the selected
        # key is retired too, and a request it signed would only be refused.
        tip = "no key the daemon accepts" if response.chain_tip is None else response.chain_tip
        raise ValueError(
            f"the daemon rotated {old} to {new} (request {request.request_id}), but {new} was rotated further "
            f"since, and its chain ends in {tip}; sign with that key instead (--operator SHORT#<fingerprint>; "
            "'httk identity show' lists the ring); nothing else was sent"
        )
    print(f"the daemon rotated {old} to {new}: it now accepts {new} in its place", file=sys.stderr)
    return identity


def job_request_status(
    bundle: Path,
    endpoint: Endpoint,
    identity: OperatorIdentity,
    command_id: str,
    *,
    request_id: str | None = None,
    wait_seconds: float = _WAIT_SECONDS,
    adapter_timeout: float | None = None,
) -> tuple[Request, Response]:
    """Send one fresh signed observation of an original job command.

    :param bundle: The mount-daemon adapter bundle.
    :param endpoint: Its pinned mounted exchange.
    :param identity: The selected local signing identity.
    :param command_id: The original ``job_request`` command ID.
    :param request_id: A status request ID, generated fresh when omitted.
    :param wait_seconds: The bounded mailbox response wait.
    :param adapter_timeout: Optional outer adapter process timeout.
    :return: The signed observation request and its matching signed response.
    """

    enrollment_id, _ = endpoint.require_daemon()
    intent = Request(
        uuid.uuid4().hex if request_id is None else request_id,
        endpoint.workspace_id,
        "job_request_status",
        enrollment_id=enrollment_id,
        command_id=command_id,
    )
    request = prepare_request(endpoint, intent, seed_path=identity.seed_path)
    return request, _exchange(bundle, endpoint, request, wait_seconds=wait_seconds, adapter_timeout=adapter_timeout)


def _await_pause(
    bundle: Path,
    endpoint: Endpoint,
    identity: OperatorIdentity,
    command_id: str,
    response: Response,
    *,
    timeout: float | None,
    adapter_timeout: float | None,
) -> tuple[str, str, str | None]:
    """Return a pause command's outcome, detail and job state once it lands, is refused, or ``timeout`` passes.

    Each poll is one fresh signed status request of the original command.
    """

    deadline = None if timeout is None else time.monotonic() + timeout
    outcome, detail, state = response.outcome, response.detail or response.reason or "", response.current_state
    while outcome in {"queued", "applied"}:
        if state == "paused":
            return "applied", "job is paused", state
        if state in _TERMINAL_STATES:
            return "refused", f"pause superseded by terminal state {state}", state
        remaining = math.inf if deadline is None else deadline - time.monotonic()
        if remaining <= 0:
            return "refused", "pause request timed out and remains pending", state
        time.sleep(min(_POLL_SECONDS, remaining))
        remaining = math.inf if deadline is None else deadline - time.monotonic()
        if remaining <= 0:
            return "refused", "pause request timed out and remains pending", state
        # ponytail: a status request can overrun by the 50 ms server minimum; reduce it if strict bounds are needed.
        wait = min(_WAIT_SECONDS, max(_MIN_WAIT_SECONDS, remaining))
        _, response = job_request_status(
            bundle, endpoint, identity, command_id, wait_seconds=wait, adapter_timeout=adapter_timeout
        )
        outcome, detail, state = response.outcome, response.detail or response.reason or "", response.current_state
    return outcome, detail, state


def request_remote_jobs(
    binding: WorkspaceBinding,
    context: CLIContext,
    arguments: Namespace,
    identity: OperatorIdentity,
) -> tuple[int, str]:
    """Send one typed daemon request per remote job selector and optionally wait for pauses.

    The caller validates ``--wait`` and ``--timeout``.

    :param binding: The resolved remote workspace binding.
    :param context: The active CLI context.
    :param arguments: The request arguments (as :func:`._job._post_requests` takes them).
    :param identity: The already selected operator identity.
    :return: Exit status and per-job result rows.
    :raises ValueError: If the daemon request or batch options are invalid.
    """

    target = resolve_remote(binding.remote, project=context.cwd)
    if read_metadata(target.bundle).get("kind") != "mount-daemon":
        raise ValueError(f"remote {binding.remote!r} is not a mount-daemon remote")
    endpoint = Endpoint.from_settings(remote_settings(target.bundle))
    enrollment_id, _ = endpoint.require_daemon()
    selectors = list(arguments.job_id)
    if not selectors:
        raise ValueError("daemon job requests require at least one UUID or UUID-prefix selector")
    request_id = getattr(arguments, "request_id", None)
    if request_id is not None and len(selectors) != 1:
        raise ValueError("--request-id is valid only for one daemon-mediated job command")
    if getattr(arguments, "force", False):
        raise ValueError("--force is not supported by the mounted daemon; no request was sent")
    adapter_timeout = arguments.adapter_timeout
    if adapter_timeout is not None and not 0 < adapter_timeout < math.inf:
        raise ValueError("--adapter-timeout must be finite and positive")
    digest = cast(str, endpoint.live()["configuration_digest"])
    identity = daemon_signer(
        target.bundle,
        endpoint,
        identity,
        explicit=explicit_key(getattr(arguments, "operator", None)),
        adapter_timeout=adapter_timeout,
    )
    intents = [
        Request(
            uuid.uuid4().hex if request_id is None else request_id,
            endpoint.workspace_id,
            "job_request",
            enrollment_id=enrollment_id,
            configuration_digest=digest,
            selector=selector,
            action=str(arguments.action),
            reason=str(arguments.reason),
            priority=arguments.priority,
            step=arguments.override_step,
            budget=_request_budget(arguments),
            destination=arguments.destination,
            keep_budget=getattr(arguments, "keep_budget", False),
        )
        for selector in selectors
    ]
    # Sign and verify every request before sending any command in this batch.
    prepared = [prepare_job_request(endpoint, intent, seed_path=identity.seed_path) for intent in intents]

    rows: list[str] = []
    failed = False
    for request in prepared:
        command_id = request.request_id
        try:
            response = _exchange(
                target.bundle, endpoint, request, wait_seconds=_WAIT_SECONDS, adapter_timeout=adapter_timeout
            )
            outcome, detail, state = response.outcome, response.detail or response.reason or "", response.current_state
            if arguments.wait:
                outcome, detail, state = _await_pause(
                    target.bundle,
                    endpoint,
                    identity,
                    command_id,
                    response,
                    timeout=arguments.timeout,
                    adapter_timeout=adapter_timeout,
                )
            columns = (response.job_id or str(request.selector), outcome, response.internal_request_id or "-")
            row = "\t".join((*columns, command_id, detail or "no further detail", state or "-"))
        except (OSError, RuntimeError, TimeoutError, ValueError) as exc:
            outcome = "uncertain"
            row = "\t".join((str(request.selector), outcome, "-", command_id, str(exc), "-"))
        rows.append(row)
        failed |= outcome in {"refused", "uncertain"}
    return (1 if failed else 0), "".join(f"{row}\n" for row in rows)


__all__ = [
    "daemon_signer",
    "explicit_key",
    "job_request_status",
    "prepare_rotation",
    "request_remote_jobs",
    "rotate_daemon_key",
    "send_rotation",
]

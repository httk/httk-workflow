"""Write, read, sign, and verify seal documents for jobs, workspaces, and projects.

A *seal* is a signed statement about what a level of the workflow tree contained
at one moment. A job seal records the files of one payload and lives inside it,
in the payload-private ``.httk-job/seal.json``, so it travels with the job
directory wherever the directory goes and names nothing about the workspace
that held it when it was made; a workspace seal
records, for every job, the digest of that job's seal; a project seal records the
project's loose files and, for every workspace nested below it, the digest of
that workspace's seal. Each level therefore binds the level below it, so a
project seal transitively pins whole payloads without re-hashing them, and a
change to any covered byte becomes a discrepancy the moment the seal is verified.

A job seal's signed content is never rewritten. A sealed file moved out to
another job (``job new --input-move-from-job``) is recorded by a signed
*release record* in the payload's ``.httk-job/releases/`` directory (one record
per path), which amends the seal: verification accepts the file's absence while
a valid record covers it.

The signature is over a domain-separated digest of the document body, exactly as
:mod:`httk.core.project.sealing` signs a project seal, so a digest signed as a
seal can never be replayed as anything else. Verification answers the two
independent questions a signature always raises separately — does the seal still
describe this tree, and was it made by a key this project trusts — and reports
both.

Job and workspace seals are written as ``httk-seal`` version 2 and release
records as ``httk-job-release`` version 2: their bodies bind their signers
(role and full key text, in signature order), their file records carry a
SHAKE256 digest next to the SHA-256 one, a workspace seal pins each job seal by
``seal_shake256`` too, and any supported signature algorithm signs them.
Version 1 seals and release records (Ed25519 only) stay readable and
verifiable; a release against a version 1 job seal is written as version 2,
amending its ``body_sha256``.

Every seal and release record may carry signature layers
(:mod:`httk.core.project.layers`): ``httk project upgrade`` countersigns an
older document with the current keys of the signers that continue it, keeping
every byte of it. Every binding to a document digests its *base* bytes —
``state.json`` ``seal.sha256``, a workspace seal's ``seal_sha256`` and
``seal_shake256``, a project seal's member digests — so a layer never breaks
one; a release record's ``amends`` names the seal's signed-body digest, which
layers never change either. A job's seal and release records are layered only
through the job request protocol (the ``layer`` request), by the job's owner.
"""

import errno
import hashlib
import json
import logging
import os
import re
import stat
import uuid
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from itertools import islice
from pathlib import Path, PurePosixPath

# Version 2 seals need an httk-core that writes them. Every name a released httk-core lacks is imported inside
# this guard, so an older httk-core is named with its remedy rather than surfacing as a bare ImportError.
try:
    from httk.core.crypto import PrivateKey, PublicKey, SignatureAlgorithmUnavailable, signature_algorithm_available
    from httk.core.digests import content_sha256_file, sha256_file, shake256_hex
    from httk.core.format_messages import missing_backend_message, require_document_version
    from httk.core.identity import local_public_keys
    from httk.core.project import accepted_signature_algorithms, trusted_project_keys
    from httk.core.project.anchor import revoked_project_keys, without_revoked_keys
    from httk.core.project.layers import (
        MAX_LAYER_BYTES,
        MAX_LAYERS,
        LayeredDocument,
        LayeredError,
        LayeredVerification,
        SignatureLayer,
        parse_layered,
        sign_layers,
        verify_layered,
    )
    from httk.core.project.manifests import resolve_trusted_keys
    from httk.core.project.sealing import (
        INVALID,
        UNVERIFIABLE,
        VALID_TRUSTED,
        VALID_UNKNOWN_KEY,
        Discrepancy,
        LayeredSeal,
        Seal,
        SealKey,
        SealKeys,
        SealReport,
        SealSignerError,
        SealVerification,
        build_seal_body,
        check_signing_keys,
        default_project_keys,
        diff_records,
        normalize_trusted_keys,
        parse_layered_seal,
        read_layered_seal,
        read_seal,
        release_authorities,
        resolve_seal_keys,
        resolve_signing_keys,
        seal_signers,
        sign_seal_body,
        signing_key,
        verify_layered_seal,
        verify_seal,
        verify_signed_body,
    )
except ImportError as _missing:
    raise ImportError(
        "httk-core is too old for this httk-workflow, which writes version 2 seals; upgrade httk-core"
    ) from _missing

from . import _fs, _kernel
from ._job import JobDefinition
from ._kernel import JobRef
from ._util import decode_errors, json_bytes, utc_now
from .errors import FormatError, SealedError, SealError, WorkflowError
from .manifests import payload_file_records
from .models import JOB_STATE_DIRECTORY, WORKSPACE_DIRECTORY, parse_job_key, parse_placement_text, placement_text
from .projects import (
    PROJECT_DIRECTORY,
    LegacyProjectError,
    canonical_public_key,
    discover_project,
    read_project,
)
from .runtime_utils import DIGEST_MANIFEST_NAME, read_digest_manifest
from .workspace import Workspace

__all__ = [
    "INVALID",
    "LAYER_SEAL_DOCUMENT",
    "UNVERIFIABLE",
    "VALID_TRUSTED",
    "VALID_UNKNOWN_KEY",
    "Discrepancy",
    "Release",
    "Seal",
    "SealKey",
    "SealKeys",
    "SealReport",
    "SealVerification",
    "apply_job_layer",
    "default_project_keys",
    "default_workspace_keys",
    "is_job_sealed",
    "is_project_sealed",
    "is_workspace_sealed",
    "job_document_bytes",
    "job_releases_path",
    "job_seal_digest",
    "job_seal_path",
    "layer_release_document",
    "project_seal_path",
    "project_signature_policy",
    "read_job_release",
    "read_job_releases",
    "read_seal",
    "read_workspace_seal",
    "record_job_release",
    "recorded_job_path",
    "request_job_layer",
    "require_cli_modifiable",
    "resolve_seal_keys",
    "resolve_signing_keys",
    "seal_job",
    "seal_payload",
    "seal_workspace",
    "tree_ledger_keys",
    "unseal_job",
    "unseal_workspace",
    "unsealed_jobs",
    "valid_job_releases",
    "verify_job_seal",
    "verify_seal",
    "verify_tree",
    "verify_workspace_seal",
    "workspace_jobs",
    "workspace_seal_path",
]

_LOGGER = logging.getLogger(__name__)
_SEAL_NAME = "seal.json"
#: The seal version this httk-workflow writes for jobs and workspaces.
_SEAL_VERSION = 2
#: The largest job seal base read from a (job-written) payload; version 2 records are about 1.8 times larger.
_SEAL_LIMIT = 32 * 1024 * 1024
#: The most a layered file adds to its base: the header line and the largest layers.
_LAYERS_LIMIT = 128 + MAX_LAYERS * MAX_LAYER_BYTES
_RELEASES_DIRECTORY = "releases"
_RELEASE_FORMAT = "httk-job-release"
#: Every release record version this httk reads; it writes version 2.
_RELEASE_VERSIONS = (1, 2)
#: The largest release record, and the most records one job's release directory is read with.
_RELEASE_LIMIT = 1024 * 1024
_RELEASES_LIMIT = 65536
_RELEASE_MEMBERS = frozenset({"kind", "amends", "path", "size", "sha256", "released_to", "at"})
_RELEASE_MEMBERS_V2 = _RELEASE_MEMBERS | {"format", "version", "signers"}
_RELEASE_DOCUMENT_V2 = frozenset({"format", "version", "body", "body_shake256", "signatures"})
_WORKSPACE_RECORD_V1 = frozenset({"job_id", "job_key", "placement", "seal_sha256"})
_WORKSPACE_RECORD_V2 = _WORKSPACE_RECORD_V1 | {"seal_shake256"}
_HEX64 = re.compile(r"[0-9a-f]{64}")
_HEX128 = re.compile(r"[0-9a-f]{128}")

# -- locations ---------------------------------------------------------------


def job_seal_path(payload: str | os.PathLike[str]) -> Path:
    """Return where one job's seal lives: inside its own payload.

    The seal sits in the payload-private ``.httk-job/`` directory, which every
    payload digest and seal record excludes, so the seal never covers itself
    and moves with the payload directory.

    :param payload: The job payload directory.
    :return: The job seal path.
    """

    return Path(payload) / JOB_STATE_DIRECTORY / _SEAL_NAME


def workspace_seal_path(workspace: Workspace) -> Path:
    """Return where one workspace's seal lives.

    :param workspace: The workspace whose seal path to build.
    :return: The workspace seal path.
    """

    return workspace.control / "seal.json"


def project_seal_path(project_root: str | os.PathLike[str]) -> Path:
    """Return where one project's seal lives.

    :param project_root: The project root whose seal path to build.
    :return: The project seal path.
    """

    return Path(project_root) / PROJECT_DIRECTORY / "seal.json"


def is_job_sealed(payload: str | os.PathLike[str]) -> bool:
    """Return whether one job payload carries a seal.

    Only a regular ``seal.json`` in a real ``.httk-job`` directory is a seal.
    The check never follows a link: a symlinked ``.httk-job`` or ``seal.json``,
    or a special file there, is not a seal anybody wrote, so it reads as no
    seal rather than as an error. The job could equally delete its own seal,
    and raising here would let it fail every transition of its own marker.

    :param payload: The job payload directory.
    :return: Whether a regular job seal file exists.
    """

    try:
        state = _fs.open_dir_under(Path(payload), JOB_STATE_DIRECTORY)
    except (FileNotFoundError, NotADirectoryError, _fs.UnsafePath) as exc:
        _LOGGER.debug("no usable job seal below %s: %s", payload, exc)
        return False
    try:
        return stat.S_ISREG(os.stat(_SEAL_NAME, dir_fd=state, follow_symlinks=False).st_mode)
    except FileNotFoundError:
        return False
    finally:
        os.close(state)


def is_workspace_sealed(workspace: Workspace) -> bool:
    """Return whether one workspace carries a seal.

    :param workspace: The workspace to check.
    :return: Whether the workspace seal file exists.
    """

    return workspace_seal_path(workspace).is_file()


def read_workspace_seal(workspace: Workspace) -> LayeredSeal:
    """Read a workspace's seal file, plain or layered, layer-aware.

    :param workspace: The sealed workspace.
    :return: The seal its base holds and the signature layers over it.
    :raises ValueError: If the file is not a valid seal (a :class:`~httk.core.project.layers.LayeredError` for a
        layered file whose framing, layers or base are invalid, or whose base is too large).
    :raises OSError: If the file cannot be read.
    """

    return read_layered_seal(workspace_seal_path(workspace), max_base_bytes=_SEAL_LIMIT)


def is_project_sealed(project_root: str | os.PathLike[str]) -> bool:
    """Return whether one project carries a seal.

    :param project_root: The project root to check.
    :return: Whether the project seal file exists.
    """

    return project_seal_path(project_root).is_file()


def project_signature_policy(path: str | os.PathLike[str]) -> tuple[str, ...] | None:
    """Return the accepted signature algorithms of the project enclosing *path*.

    This is the project's ``accepted_signature_algorithms`` downgrade policy,
    which every seal verification that classifies signers against trust anchors
    applies: only signers of an accepted algorithm count as trusted.

    :param path: A path inside the project, such as a workspace root or a job payload.
    :return: The accepted algorithms, or ``None`` when there is no project or it sets no policy.
    :raises ValueError: If the project's policy is malformed.
    """

    try:
        project = discover_project(Path(path))
    except LegacyProjectError:
        return None
    return None if project is None else accepted_signature_algorithms(read_project(project))


# -- keys --------------------------------------------------------------------


def _ref_role(ref: str) -> str:
    """Classify one key ref into the role its signature carries, as httk-core does."""

    if ref == "project":
        return "project"
    if ref == "identity" or ref.startswith("identity:"):
        return "identity"
    return "file"


#: The refs a workspace or tree signs with when the user named none (no ``seal.keys`` setting).
_DEFAULT_REFS = ("project", "identity")


def _below_legacy_project(exc: BaseException) -> bool:
    """Whether *exc* is, or was raised from, the discovery of an httk v1 project (``ht.project``)."""

    while exc is not None:
        if isinstance(exc, LegacyProjectError):
            return True
        exc = exc.__cause__  # type: ignore[assignment]
    return False


def _resolve_refs(
    refs: Sequence[str], root: str | os.PathLike[str], *, best_effort: bool = False, defaulted: bool = False
) -> SealKeys:
    """Resolve seal-key refs one by one, so one key that cannot sign never costs the others their check.

    A ref with no key at all here (no project, no project seed on this
    machine, no configured identity: core's plain ``SealError``) is a missing
    role, as released. Every other failure — an explicit ref that is
    unavailable or cannot sign, a key of an algorithm this installation cannot
    sign with, a key designated twice, a project-role key that is no longer
    the pin, a key that cannot be read — fails the request with
    :class:`~httk.core.project.sealing.SealSignerError`: a ref never narrows
    the signers silently. Only with *best_effort* (a manager sealing a
    succeeded job, which key problems never fail) is it a missing role too,
    with a WARNING. With *defaulted* (the refs are the default
    ``project,identity``, which the user did not name), a tree below an httk v1
    project (``ht.project``) is no failure either: as released, each ref its
    discovery stops is a missing role, with a WARNING naming ``httk project
    import-v1``; refs the user named still fail.
    """

    keys: list[SealKey] = []
    missing: list[str] = []
    for ref in refs:
        try:
            keys.extend(resolve_signing_keys([ref], project_root=root).keys)
        except SealSignerError as exc:
            if not (best_effort or defaulted and _below_legacy_project(exc)):
                raise
            _LOGGER.warning("seal key %r cannot sign and is left out: %s", ref, exc, extra={"context": "seal_key"})
            missing.append(_ref_role(ref))
        except SealError:
            missing.append(_ref_role(ref))
        except (ValueError, OSError) as exc:
            if not (best_effort or defaulted and _below_legacy_project(exc)):
                raise SealSignerError(f"seal key {ref!r} cannot be read: {exc}") from exc
            _LOGGER.warning(
                "seal key %r cannot be read and will not sign: %s", ref, exc, extra={"context": "seal_key_unreadable"}
            )
            missing.append(_ref_role(ref))
    if not keys:
        raise SealError(f"no seal signing key could be resolved from {list(refs)}")
    return SealKeys(tuple(keys), tuple(missing))


def default_workspace_keys(
    workspace: Workspace, refs: Sequence[str] | None = None, *, best_effort: bool = False
) -> SealKeys:
    """Resolve a workspace's signing keys from ``seal.keys`` or explicit *refs*.

    Each ref resolves on its own. One with no key at all here is a missing
    role; any other that cannot sign fails the request (see
    :class:`~httk.core.project.sealing.SealSignerError`), unless *best_effort*.
    Without a ``seal.keys`` setting the default ``project,identity`` is used,
    and a workspace below an httk v1 project (``ht.project``) then signs
    without the refs its discovery stops, with a WARNING, as released.

    :param workspace: The workspace whose ``seal.keys`` setting is read.
    :param refs: Key refs to use instead of the setting, when given.
    :param best_effort: Leave out a key that cannot sign, with a WARNING, rather than fail: only a manager's
        sealing of a succeeded job, which key problems never fail, asks for it.
    :return: The resolved signing keys and the roles that could not be resolved.
    :raises httk.core.project.sealing.SealSignerError: If a ref names a key that cannot sign (an explicit ref that
        is unavailable, malformed, ambiguous or verify-only, a key of an algorithm this installation cannot sign
        with, a key designated twice, a project-role key that is not the pin, an unreadable key), unless
        *best_effort*.
    :raises httk.workflow.errors.SealError: If no key at all could be resolved.
    """

    defaulted = False
    if refs is None:
        setting = workspace.read_settings().get("seal.keys")
        defaulted = setting is None
        refs = _DEFAULT_REFS if setting is None else [item.strip() for item in str(setting).split(",") if item.strip()]
    return _resolve_refs(refs, workspace.root, best_effort=best_effort, defaulted=defaulted)


def tree_ledger_keys(root: str | os.PathLike[str]) -> tuple[SealKey, ...]:
    """Resolve the id-ledger signing keys for collecting a calculation tree.

    A tree has no workspace settings, so the default ``seal.keys`` refs of a
    workspace (``project,identity``) are used, with the ``project`` ref
    discovered from *root*. When no key resolves, the sweep runs without a
    ledger: this logs a warning and returns no keys. Below an httk v1 project
    (``ht.project``) a ref its discovery stops is a missing role, with a
    WARNING, as released: these refs are the default, not the user's.

    :param root: The swept tree.
    :return: The resolved signing keys, or ``()`` when none is available.
    :raises httk.core.project.sealing.SealSignerError: If a key is present but cannot sign (see
        :func:`default_workspace_keys`): never a ledger silently signed by fewer keys.
    """

    try:
        return _resolve_refs(_DEFAULT_REFS, root, defaulted=True).keys
    except SealSignerError:
        raise
    except SealError as exc:
        _LOGGER.warning(
            "no signing key is available to seal an id ledger (%s); entry ids collected from %s are store-minted "
            "and will NOT be stable across rebuilds. Configure seal.keys, or pass --no-id-ledger to silence this.",
            exc,
            root,
        )
        return ()


def _signing_keys(
    keys: Sequence[SealKey], what: str, *, root: str | os.PathLike[str], best_effort: bool
) -> tuple[SealKey, ...]:
    """Check *keys* immediately before they sign *what*, and return them.

    Keys resolved earlier, or supplied by a caller, are checked again right
    before publication, once for all of them
    (:func:`~httk.core.project.sealing.check_signing_keys` in the project
    governing *root*, which reads ``project.json`` and the key rings once: a
    project-role key must still be the pin, no key designated twice), and each
    must be well formed and of an algorithm this installation can sign with. A
    key that fails fails the publication with
    :class:`~httk.core.project.sealing.SealSignerError`; with *best_effort* (a
    manager sealing a succeeded job) it is left out with a WARNING instead.
    """

    usable: list[SealKey] = []
    for role, key in keys:
        try:
            try:
                algorithm = signing_key(key).algorithm
            except ValueError as exc:
                raise SealSignerError(f"the {role} key is malformed: {exc}") from exc
            if not signature_algorithm_available(algorithm):
                raise SealSignerError(
                    f"the {role} key cannot sign here: {missing_backend_message(algorithm, operation='signing with')}"
                )
        except SealSignerError as exc:
            if not best_effort:
                raise SealSignerError(f"{what} cannot be signed: {exc}") from exc
            _LOGGER.warning("the %s key does not sign %s: %s", role, what, exc)
            continue
        usable.append((role, key))
    if not usable:
        return ()
    try:
        check_signing_keys(usable, project_root=root)  # once per publication: project.json and rings read once
    except SealSignerError as exc:
        if not best_effort:
            raise SealSignerError(f"{what} cannot be signed: {exc}") from exc
        # Best effort: find the keys the project refuses and leave out only those; if the rest still does not pass
        # together, sign with none rather than with a refused combination.
        kept: list[SealKey] = []
        for role, key in usable:
            try:
                check_signing_keys([(role, key)], project_root=root)
            except SealSignerError as single:
                _LOGGER.warning("the %s key does not sign %s: %s", role, what, single)
                continue
            kept.append((role, key))
        try:
            if kept:
                check_signing_keys(kept, project_root=root)
        except SealSignerError as rest:
            _LOGGER.warning("the signing keys do not sign %s together: %s", what, rest)
            kept = []
        usable = kept
    return tuple(usable)


def _signed_seal_bytes(
    kind: str,
    subject: Mapping[str, object],
    records: Sequence[dict[str, object]],
    keys: Sequence[SealKey],
    *,
    what: str,
    root: str | os.PathLike[str],
    best_effort: bool,
) -> tuple[bytes, bool]:
    """Return the bytes of a version 2 seal signed by every key of *keys*, and whether it is signed.

    The keys are checked immediately before they sign (:func:`_signing_keys`, in the project governing *root*):
    one that cannot sign fails the seal, or with *best_effort* is left out with a WARNING; with no key left the
    seal is unsigned (no signers). A seal larger than every reader accepts (:data:`_SEAL_LIMIT`) is refused before
    anything is written.

    :param kind: The seal kind.
    :param subject: The seal subject.
    :param records: The seal records.
    :param keys: The signing keys.
    :param what: The seal, for messages.
    :param root: The governing root the keys are checked in (the workspace's).
    :param best_effort: Leave out a key that cannot sign rather than fail.
    :return: The seal document's bytes, and whether it is signed.
    :raises httk.core.project.sealing.SealSignerError: If a key cannot sign, unless *best_effort*.
    :raises httk.workflow.errors.FormatError: If the seal would be larger than its readers accept.
    """

    signing = _signing_keys(keys, what, root=root, best_effort=best_effort)
    try:
        body = build_seal_body(kind, subject, records, format_version=_SEAL_VERSION, keys=signing)
        digest, signatures = sign_seal_body(body, signing, format_version=_SEAL_VERSION)
    except SignatureAlgorithmUnavailable as exc:
        if not best_effort:
            raise SealSignerError(f"{what} cannot be signed here: {exc}") from exc
        _LOGGER.warning("%s cannot be signed here, so it is written unsigned: %s", what, exc)
        body = build_seal_body(kind, subject, records, format_version=_SEAL_VERSION)
        digest, signatures = sign_seal_body(body, (), format_version=_SEAL_VERSION)
    data = json_bytes({**body, "body_shake256": digest, "signatures": signatures}) + b"\n"
    _within_limit(data, _SEAL_LIMIT, what)
    return data, bool(signatures)


def _within_limit(data: bytes, limit: int, what: str) -> None:
    """Refuse to publish a signed document larger than its readers accept, so nothing unreadable is ever written."""

    if len(data) > limit:
        raise FormatError(f"{what} would be {len(data)} bytes, more than the {limit} its readers accept")


# -- job seals ---------------------------------------------------------------


def _job_seal_bytes(payload: str | os.PathLike[str]) -> bytes | None:
    """Read a payload's seal file, layered or plain, without following a link or blocking.

    :param payload: The job payload directory.
    :return: The exact file bytes, or ``None`` when the payload has no seal.
    :raises httk.workflow.errors.FormatError: If ``.httk-job`` or the seal is a symlink or special file,
        or the seal is oversized.
    """

    return _job_state_bytes(payload, _SEAL_NAME, _SEAL_LIMIT + _LAYERS_LIMIT)


def _job_state_bytes(payload: str | os.PathLike[str], name: str, limit: int) -> bytes | None:
    """Read one ``.httk-job`` document of at most *limit* bytes without following a link or blocking."""

    try:
        state = _fs.open_dir_under(Path(payload), JOB_STATE_DIRECTORY)
    except FileNotFoundError:
        return None
    except _fs.UnsafePath as exc:
        raise FormatError(str(exc)) from exc
    try:
        return _fs.read_bounded(_fs.anchored(state, name), limit, nonblock=True)
    except _fs.UnsafePath as exc:
        raise FormatError(str(exc)) from exc
    except OSError as exc:
        if exc.errno == errno.ENXIO:  # a socket: opening one fails rather than reaching the regular-file check
            raise FormatError(f"{Path(payload) / JOB_STATE_DIRECTORY / name} is not a regular file") from exc
        raise
    finally:
        os.close(state)


def _parse_job_seal(data: bytes, shown: Path) -> LayeredSeal:
    """Parse seal bytes read once, layer-aware, by the base's own format version.

    :param data: The seal file's bytes.
    :param shown: The seal's path, for messages.
    :return: The seal and its layered document.
    :raises ValueError: If the bytes are not a valid seal (a :class:`~httk.core.project.layers.LayeredError` for a
        layered file whose framing, layers or base are invalid, or whose base is too large).
    """

    return parse_layered_seal(data, location=shown, max_base_bytes=_SEAL_LIMIT)


def _job_seal_base(payload: str | os.PathLike[str]) -> bytes | None:
    """Return the base bytes of a job's seal, read once, or ``None`` when it has none.

    :param payload: The job payload directory.
    :return: The seal's base bytes, which every binding digests, or ``None``.
    :raises httk.workflow.errors.FormatError: If the seal or ``.httk-job`` is a symlink or special file, or the seal
        is a layered file whose framing is invalid.
    """

    data = _job_seal_bytes(payload)
    if data is None:
        return None
    try:
        return parse_layered(data, max_base_bytes=_SEAL_LIMIT, location=job_seal_path(payload)).base
    except LayeredError as exc:
        raise FormatError(str(exc)) from exc


def job_seal_digest(payload: str | os.PathLike[str]) -> str | None:
    """Return the SHA-256 of a job seal's base bytes, or ``None`` when the job has none.

    Signature layers never change it: it is the digest of the seal as its manager wrote it.

    :param payload: The job directory.
    :return: The hex digest, which ``state.json`` records as ``seal.sha256``.
    :raises httk.workflow.errors.FormatError: If the seal or ``.httk-job`` is a symlink or special file, or a
        layered seal file is malformed.
    """

    base = _job_seal_base(payload)
    return None if base is None else hashlib.sha256(base).hexdigest()


def _job_seal_digests(payload: str | os.PathLike[str]) -> tuple[str, str] | None:
    """Return the SHA-256 and SHAKE256 of a job seal's base bytes, read once, or ``None`` when it has none."""

    base = _job_seal_base(payload)
    return None if base is None else (hashlib.sha256(base).hexdigest(), shake256_hex(base))


def seal_payload(
    payload: str | os.PathLike[str],
    *,
    job_id: str,
    job_key: str,
    keys: Sequence[SealKey],
    durable: bool,
    root: str | os.PathLike[str] | None = None,
    best_effort: bool = False,
) -> tuple[str, bool]:
    """Compute and write the job seal of a quiescent payload directory, replacing any earlier copy.

    The seal is an ``httk-seal`` version 2 document whose records are
    :func:`httk.workflow.manifests.payload_file_records` with SHAKE256 digests.
    The keys are checked immediately before they sign: a key that cannot sign
    (malformed, of an algorithm this installation cannot run, designated twice,
    or a project-role key that is no longer the pin) fails the seal with
    :class:`~httk.core.project.sealing.SealSignerError`. With *best_effort* (a
    manager sealing a succeeded job, which key problems never fail) it is left
    out with a WARNING instead. Without any key the seal is unsigned — its
    records and ``body_shake256``, with no signers and an empty ``signatures``.

    :param payload: The job directory (its processes are gone).
    :param job_id: The job UUID, the seal's subject.
    :param job_key: The job key, the seal's subject.
    :param keys: The signing keys; empty for an unsigned seal.
    :param durable: Fsync the written seal.
    :param root: The governing root whose project the keys are checked in: the root of the workspace managing the
        job, or ``None`` for *payload* itself.
    :param best_effort: Leave out a key that cannot sign, with a WARNING, rather than fail.
    :return: The SHA-256 of the written seal document and whether it is signed.
    :raises httk.core.project.sealing.SealSignerError: If a key cannot sign, unless *best_effort*.
    :raises httk.workflow.errors.FormatError: If ``.httk-job`` is a symlink or not a directory, or the seal would
        be larger than its readers accept.
    """

    base = Path(payload)
    records = payload_file_records(base, shake256=True)
    state = base / JOB_STATE_DIRECTORY
    try:
        if not stat.S_ISDIR(os.lstat(state).st_mode):
            raise FormatError(f"{state} is a symlink or not a directory")
    except FileNotFoundError:
        _fs.make_dirs(state.absolute(), durable=durable)
    # Only the job's own identity: a seal names no workspace or placement, so it stays true wherever the job moves.
    subject = {"job_id": job_id, "job_key": job_key}
    data, signed = _signed_seal_bytes(
        "job",
        subject,
        records,
        keys,
        what=f"the seal of job {job_key}",
        root=base if root is None else root,
        best_effort=best_effort,
    )
    _fs.write_file(_fs.loc(state / _SEAL_NAME), data, durable=durable)
    return hashlib.sha256(data).hexdigest(), signed


# -- signed bodies -----------------------------------------------------------


def _check_body(
    body_bytes: bytes,
    digest: str,
    signatures: Sequence[Mapping[str, object]],
    version: int,
    *,
    trusted_keys: Iterable[str] = (),
    accepted_algorithms: Collection[str] | None = None,
) -> SealVerification:
    """Check one signed body by its version; an unsigned body only needs its digest to match.

    The verdict is ``INVALID`` with the reason, ``UNVERIFIABLE`` when a
    signature's algorithm cannot be checked here, and valid otherwise, trusted
    only under *trusted_keys* and *accepted_algorithms*. An unsigned body is
    valid (``valid_unknown_key``) with no signers.
    """

    if signatures:
        return verify_signed_body(
            body_bytes,
            digest,
            signatures,
            format_version=version,
            trusted_keys=trusted_keys,
            accepted_algorithms=accepted_algorithms,
        )
    try:
        expected = sign_seal_body(json.loads(body_bytes), (), format_version=version)[0]
    except ValueError:
        # Version 2: signing with no keys is the body's own digest only when it binds no signers.
        return SealVerification(False, INVALID, "the body binds signers but carries no signature", (), (), ())
    if expected != digest:
        return SealVerification(False, INVALID, "the body does not match its recorded digest", (), (), ())
    return SealVerification(True, VALID_UNKNOWN_KEY, "unsigned", (), (), ())


def _integrity(
    document: LayeredDocument,
    base: SealVerification,
    *,
    trusted_keys: Iterable[str] = (),
    accepted_algorithms: Collection[str] | None = None,
) -> LayeredVerification:
    """Check a document's signature layers over a base already checked by :func:`_check_body`."""

    return verify_layered(
        document, lambda _base: base, trusted_keys=trusted_keys, accepted_algorithms=accepted_algorithms
    )


def _seal_check(
    seal: LayeredSeal, *, trusted_keys: Iterable[str] = (), accepted_algorithms: Collection[str] | None = None
) -> LayeredVerification:
    """Check a seal's body, its signatures and its signature layers; an unsigned seal needs only its digest.

    Trust is classified only under *trusted_keys* and *accepted_algorithms*.
    """

    trusted = tuple(trusted_keys)
    base = seal.seal
    checked = _check_body(
        base.body_bytes,
        base.body_digest,
        base.signatures,
        base.format_version,
        trusted_keys=trusted,
        accepted_algorithms=accepted_algorithms,
    )
    return _integrity(seal.document, checked, trusted_keys=trusted, accepted_algorithms=accepted_algorithms)


def _seal_integrity(seal: LayeredSeal) -> tuple[str | None, str | None]:
    """Return why a seal is invalid, and why its signatures cannot be checked here; ``(None, None)`` when usable.

    A usable seal's recorded body digest matches its body, every signature it
    carries verifies (an unsigned seal needs only the digest), and every
    signature layer covers what precedes it and verifies; trust in the signers
    is not checked. A signature that cannot be checked here makes the seal
    usable by its digests only.
    """

    return _integrity_reasons(_seal_check(seal))


def _integrity_reasons(verification: LayeredVerification) -> tuple[str | None, str | None]:
    """Return why a checked document is invalid, and why its signatures cannot be checked here."""

    if verification.verdict == INVALID:
        return verification.reason, None
    return None, verification.reason if verification.verdict == UNVERIFIABLE else None


# -- release records ---------------------------------------------------------


@dataclass(frozen=True)
class Release:
    """One release record: a sealed file moved out of its job, which amends the job seal without rewriting it.

    The record is its own signed body (``kind`` ``"release"``), signed like a
    seal, stored as one file per released path. It covers the file only while
    it is valid against the seal it amends (see :func:`valid_job_releases`).
    Version 2 bodies also carry ``format``, ``version`` and the ``signers``
    they bind, and a ``shake256`` file digest when the amended seal records one.

    :param path: The payload-relative path the file had in the released job.
    :param size: The file size in bytes, as the seal records it.
    :param sha256: The file's SHA-256, as the seal records it.
    :param to_job_key: The job key of the job the file was moved into.
    :param to_path: The payload-relative path of the file in that job.
    :param at: When the file was released (UTC ISO 8601).
    :param amends: The body digest of the job seal the record amends, of the seal's own version
        (``body_sha256`` of a version 1 seal, ``body_shake256`` of a version 2 one).
    :param body_sha256: The recorded digest of a version 1 signed body; empty for version 2.
    :param signatures: The detached signatures over the body digest; empty when unsigned.
    :param body: The signed body.
    :param version: The record's format version.
    :param shake256: The file's SHAKE256, as a version 2 seal records it, or ``None``.
    :param body_shake256: The recorded digest of a version 2 signed body; empty for version 1.
    :param document: The record file as read: its base (the stored record document) and any signature layers;
        ``None`` for a record not read from a file.
    """

    path: str
    size: int
    sha256: str
    to_job_key: str
    to_path: str
    at: str
    amends: str
    body_sha256: str
    signatures: tuple[dict[str, object], ...]
    body: Mapping[str, object]
    version: int = 1
    shake256: str | None = None
    body_shake256: str = ""
    document: LayeredDocument | None = None

    @property
    def body_digest(self) -> str:
        """The recorded body digest of this record's version, ``body_sha256`` or ``body_shake256``."""

        return self.body_shake256 if self.version >= 2 else self.body_sha256

    @property
    def layers(self) -> tuple[SignatureLayer, ...]:
        """The signature layers over the record, innermost first; none for a plain record."""

        return () if self.document is None else self.document.layers

    def as_mapping(self) -> dict[str, object]:
        """Return the record document as it is stored: the base of a layered record file.

        :return: ``{format, version, body, body_sha256 | body_shake256, signatures}``.
        """

        digest_member = "body_shake256" if self.version >= 2 else "body_sha256"
        return {
            "format": _RELEASE_FORMAT,
            "version": self.version,
            "body": dict(self.body),
            digest_member: self.body_digest,
            "signatures": list(self.signatures),
        }


def job_releases_path(payload: str | os.PathLike[str]) -> Path:
    """Return where one job's release records live: beside its seal, in the ``.httk-job/releases/`` directory.

    Each released path has one record, ``<SHA-256 of the payload-relative path>.json``.

    :param payload: The job payload directory.
    :return: The release record directory.
    """

    return Path(payload) / JOB_STATE_DIRECTORY / _RELEASES_DIRECTORY


def _release_name(path: str) -> str:
    """Return the record file name of one released payload-relative path."""

    return hashlib.sha256(path.encode("utf-8")).hexdigest() + ".json"


def _parse_release(document: object, location: str = "a release record") -> Release:
    """Structurally validate one stored release record document, by its own version."""

    if not isinstance(document, dict) or document.get("format") != _RELEASE_FORMAT:
        raise FormatError(f"{location} is not an {_RELEASE_FORMAT} document")
    try:
        version = require_document_version(
            document,
            location=location,
            format_name=_RELEASE_FORMAT,
            supported=_RELEASE_VERSIONS,
            version_member="version",
        )
    except ValueError as exc:
        raise FormatError(str(exc)) from exc
    body = document.get("body")
    if not isinstance(body, dict):
        raise FormatError("a release record has a malformed body")
    shake256 = body.get("shake256")
    if version == 1:
        digest = document.get("body_sha256")
        layout = set(body) == _RELEASE_MEMBERS
    else:
        digest = document.get("body_shake256")
        signers = body.get("signers")
        layout = (
            set(document) == _RELEASE_DOCUMENT_V2
            and set(body) - {"shake256"} == _RELEASE_MEMBERS_V2
            and body.get("format") == _RELEASE_FORMAT
            and body.get("version") == version
            and (shake256 is None or (isinstance(shake256, str) and _HEX128.fullmatch(shake256) is not None))
            and isinstance(signers, list)
            and all(isinstance(signer, dict) for signer in signers)
        )
    target = body.get("released_to")
    signatures = document.get("signatures")
    fields = (body.get("path"), body.get("amends"), body.get("at"), digest)
    if (
        not layout
        or body.get("kind") != "release"
        or not all(isinstance(field, str) for field in fields)
        or not isinstance(size := body.get("size"), int)
        or isinstance(size, bool)
        or not isinstance(sha256 := body.get("sha256"), str)
        or not _HEX64.fullmatch(sha256)
        or not isinstance(target, dict)
        or set(target) != {"job_key", "path"}
        or not all(isinstance(value, str) for value in target.values())
        or not isinstance(signatures, list)
        or not all(isinstance(signature, dict) for signature in signatures)
    ):
        raise FormatError("a release record has a malformed body")
    return Release(
        path=str(body["path"]),
        size=size,
        sha256=sha256,
        to_job_key=str(target["job_key"]),
        to_path=str(target["path"]),
        at=str(body["at"]),
        amends=str(body["amends"]),
        body_sha256=str(digest) if version == 1 else "",
        signatures=tuple(signatures),
        body=body,
        version=version,
        shake256=shake256 if isinstance(shake256, str) else None,
        body_shake256=str(digest) if version >= 2 else "",
    )


def _parse_release_file(data: bytes, location: str) -> Release:
    """Parse one release record file, layered or plain: its base is the record document."""

    document = parse_layered(data, max_base_bytes=_RELEASE_LIMIT, location=location)
    release = _parse_release(json.loads(document.base), location)
    return replace(release, document=document)


def _read_release(directory: int, name: str, payload: str | os.PathLike[str]) -> Release | None:
    """Read one record file below the open release directory; ``None`` when absent, unsafe or malformed (warned)."""

    try:
        data = _fs.read_bounded(_fs.anchored(directory, name), _RELEASE_LIMIT + _LAYERS_LIMIT, nonblock=True)
        if data is None:
            return None
        release = _parse_release_file(data, f"the release record {name}")
        if _release_name(release.path) != name:
            raise FormatError(f"it is not named for its path {release.path!r}")
    except (WorkflowError, OSError, ValueError) as exc:
        _LOGGER.warning("skipping the release record %s of %s: %s", name, payload, exc)
        return None
    return release


def _open_releases_readonly(payload: str | os.PathLike[str]) -> int | None:
    """Open a job's release directory without following a link; ``None`` when absent or not a real directory."""

    try:
        return _fs.open_dir_under(Path(payload), f"{JOB_STATE_DIRECTORY}/{_RELEASES_DIRECTORY}")
    except (FileNotFoundError, NotADirectoryError, _fs.UnsafePath) as exc:
        _LOGGER.debug("no usable release records below %s: %s", payload, exc)
        return None


def read_job_releases(payload: str | os.PathLike[str]) -> tuple[Release, ...]:
    """List a job's release records (for diagnostics) without following a link or blocking.

    Validation never lists the directory (see :func:`valid_job_releases`).
    The listing is bounded; a dot-named temporary is skipped silently, and an
    entry that is not a regular file named for its record, or that does not
    parse, is skipped with a warning. A ``releases`` entry that is not a real
    directory (a job could plant one) is no records.

    :param payload: The job payload directory.
    :return: The records, ordered by record file name.
    :raises httk.workflow.errors.FormatError: If the directory holds more than the bounded number of entries.
    """

    directory = _open_releases_readonly(payload)
    if directory is None:
        return ()
    try:
        with os.scandir(directory) as entries:
            names = sorted(entry.name for entry in islice(entries, _RELEASES_LIMIT + 1))
        if len(names) > _RELEASES_LIMIT:
            raise FormatError(f"{job_releases_path(payload)} holds more than {_RELEASES_LIMIT} entries")
        releases = (_read_release(directory, name, payload) for name in names if not name.startswith("."))
        return tuple(release for release in releases if release is not None)
    finally:
        os.close(directory)


def read_job_release(payload: str | os.PathLike[str], path: str) -> Release | None:
    """Read the release record of one payload-relative path, opening only its own record file.

    :param payload: The job payload directory.
    :param path: The payload-relative path of the released file.
    :return: The record, or ``None`` when there is none (or it is unsafe or malformed, with a warning).
    """

    directory = _open_releases_readonly(payload)
    if directory is None:
        return None
    try:
        return _read_release(directory, _release_name(path), payload)
    finally:
        os.close(directory)


def _release_document(
    seal: Seal,
    *,
    path: str,
    size: int,
    sha256: str,
    released_to: Mapping[str, str],
    keys: Sequence[SealKey],
    root: str | os.PathLike[str],
) -> tuple[Release, bytes]:
    """Sign one version 2 release body amending *seal* and return the record with its stored bytes.

    The record amends the seal's body digest of the seal's own version, and
    carries the file's ``shake256`` when the seal records one. The keys are
    checked immediately before they sign, in the project governing *root*
    (:func:`_signing_keys`): one that cannot sign fails the record.
    """

    body: dict[str, object] = {
        "format": _RELEASE_FORMAT,
        "version": 2,
        "kind": "release",
        "amends": seal.body_digest,
        "path": path,
        "size": size,
        "sha256": sha256,
        "released_to": {"job_key": released_to["job_key"], "path": released_to["path"]},
        "at": utc_now(),
    }
    if seal.format_version >= 2:
        recorded = next(
            (item for item in seal.records if item.get("type") == "file" and item.get("path") == path), None
        )
        shake256 = None if recorded is None else recorded.get("shake256")
        if not isinstance(shake256, str):
            raise FormatError(f"the seal of {seal.path} records no SHAKE256 digest of {path!r}")
        body["shake256"] = shake256
    signing = _signing_keys(keys, f"the release record of {path}", root=root, best_effort=False)
    body["signers"] = seal_signers(signing)
    digest, signatures = sign_seal_body(body, signing, format_version=2)
    document = {
        "format": _RELEASE_FORMAT,
        "version": 2,
        "body": body,
        "body_shake256": digest,
        "signatures": signatures,
    }
    data = json_bytes(document) + b"\n"
    _within_limit(data, _RELEASE_LIMIT, f"the release record of {path}")
    return replace(_parse_release(document), document=LayeredDocument(data)), data


def _open_releases(payload: str | os.PathLike[str], durable: bool) -> int:
    """Open (creating) a job's release directory without following a link, as a ``FormatError`` when unsafe."""

    try:
        return _fs.open_dir_under(
            Path(payload), f"{JOB_STATE_DIRECTORY}/{_RELEASES_DIRECTORY}", create=True, mode=0o755, durable=durable
        )
    except _fs.UnsafePath as exc:
        raise FormatError(str(exc)) from exc


def record_job_release(
    workspace: Workspace,
    payload: str | os.PathLike[str],
    *,
    path: str,
    size: int,
    sha256: str,
    released_to: Mapping[str, str],
    keys: Sequence[SealKey],
    seal: Seal | None = None,
    replace: bool = False,
) -> Release:
    """Create the release record of one file of a sealed job, amending its seal for a file moved out of it.

    The record is created exclusively before the file moves (it is the intent
    and the claim): a second mover of the same path finds it and is refused,
    and a record whose file is still in place changes nothing. The seal's
    content is never rewritten, so workspace and project seals binding its digest stay
    valid. The record is always written as version 2, also against a version 1
    seal, whose ``body_sha256`` it then amends.

    :param workspace: The workspace holding the job (its durability setting is used).
    :param payload: The sealed job's payload directory.
    :param path: The payload-relative path of the released file.
    :param size: The file size, as the seal records it.
    :param sha256: The file's SHA-256, as the seal records it.
    :param released_to: ``{"job_key", "path"}``: the receiving job and the file's payload-relative path there.
    :param keys: The signing keys; empty for an unsigned record, exactly as for a seal.
    :param seal: The job's seal (the base of a layered seal file), already validated by the caller; read from the
        payload when not given.
    :param replace: Replace the path's record (a stale one, or one naming another key) in one rename.
    :return: The created record.
    :raises FileExistsError: If the path already has a release record (it is released or being moved).
    :raises httk.core.project.sealing.SealSignerError: If a key cannot sign (checked immediately before it signs,
        in the workspace's project).
    :raises httk.workflow.errors.FormatError: If the job has no seal, its seal or release directory is unusable,
        a version 2 seal does not record the file's SHAKE256, or the record would be larger than its readers accept.
    """

    if seal is None:
        data = _job_seal_bytes(payload)
        if data is None:
            raise FormatError(f"{payload} has no seal to amend")
        try:
            seal = _parse_job_seal(data, job_seal_path(payload)).seal
        except ValueError as exc:
            raise FormatError(str(exc)) from exc
    release, data = _release_document(
        seal, path=path, size=size, sha256=sha256, released_to=released_to, keys=keys, root=workspace.root
    )
    directory = _open_releases(payload, workspace.durable)
    try:
        target = _fs.anchored(directory, _release_name(path))
        if replace:
            _fs.write_file(target, data, durable=workspace.durable)
        else:
            os.close(_fs.create_exclusive(target, data, durable=workspace.durable))
    finally:
        os.close(directory)
    return release


def _withdraw_job_release(workspace: Workspace, payload: Path, release: Release) -> None:
    """Remove one record again (a move rolled back): one unlink, only while the record is still *release*."""

    directory = _open_releases(payload, workspace.durable)
    try:
        # ponytail: read-compare-unlink is not atomic; a mover replacing this record in between loses it.
        current = _read_release(directory, _release_name(release.path), payload)
        if current is not None and current.body_digest == release.body_digest:
            _fs.remove_file(_fs.anchored(directory, _release_name(release.path)), durable=workspace.durable)
    finally:
        os.close(directory)


@dataclass(frozen=True)
class _Anchors:
    """One trust snapshot, resolved together from the governing root: anchors, policy and revoked keys.

    Every check of one subject — its seal's verdict, the authority of its release records, an input move's
    release signer, the upgrade planner — takes one snapshot, so the three never come from different projects:
    the governing root is the workspace that manages a job (or a free-standing payload itself), never the nearest
    project of whatever a payload holds.

    :param trusted: The trust anchors, as key texts or ``sha256:`` fingerprints, never a revoked key.
    :param accepted: The accepted signature algorithms, or ``None`` for all.
    :param revoked: The governing project's revoked keys, which never authorize a release record.
    """

    trusted: tuple[str, ...]
    accepted: Collection[str] | None
    revoked: tuple[str, ...] = ()


def _governing_project(path: str | os.PathLike[str]) -> tuple[Path | None, Mapping[str, object]]:
    """Return the project enclosing *path* (``None`` outside one) and its metadata, read once.

    :param path: A path inside the tree, from which the project is discovered.
    :return: The project root (or ``None``) and its metadata (empty outside a project).
    :raises LegacyProjectError: If *path* is inside a legacy project.
    :raises ValueError: If the project's metadata is malformed.
    """

    project = discover_project(Path(path))
    return project, ({} if project is None else read_project(project))


def _trust_anchors(path: str | os.PathLike[str], explicit: Sequence[str] = ()) -> tuple[str, ...]:
    """Return the default trust anchors of the tree holding *path*.

    These are the enclosing project's pinned keys, every *explicit* anchor, and
    the local identities' public keys, so a tree sealed by its own project or
    its own operator verifies as trusted without naming a key. A key the
    project revoked is never among them: it is dropped from the merged list,
    also when a local key ring holds it or it is named explicitly. The
    project's accepted-algorithm policy is not applied here: every
    verification applies it (:func:`project_signature_policy`).

    :param path: A path inside the tree, from which the project is discovered.
    :param explicit: Explicit anchors: keys, ``sha256:`` fingerprints or ``*.pub`` files.
    :return: The trust anchors, unique, in stable order.
    :raises LegacyProjectError: If *path* is inside a legacy project.
    :raises ValueError: If an explicit anchor cannot be canonicalized, or the project's metadata is malformed.
    """

    return _default_anchors(*_governing_project(path), explicit)


def _default_anchors(project: Path | None, metadata: Mapping[str, object], explicit: Sequence[str]) -> tuple[str, ...]:
    """Merge a project's anchors, *explicit* ones and the local identity keys, then drop the revoked ones."""

    trusted = list(trusted_project_keys(metadata)) if project is not None else []
    trusted += [key for key in resolve_trusted_keys(None, trusted_keys=explicit) if key not in trusted]
    trusted += [key for key in local_public_keys() if key not in trusted]
    return without_revoked_keys(metadata, trusted)


def _tree_anchors(path: str | os.PathLike[str]) -> _Anchors:
    """Return the trust snapshot of the tree holding *path*: its default anchors (:func:`_trust_anchors`), its
    project's accepted-algorithm policy and its project's revoked keys, from one read of its project.

    Inside a legacy project, whose keys and policy are not read, these are the local identity keys and no policy;
    a legacy project has no key history, so it revokes nothing.

    :param path: A path inside the tree, from which the project is discovered: the governing root.
    :return: The trust snapshot.
    :raises ValueError: If the project's metadata is malformed.
    """

    try:
        project, metadata = _governing_project(path)
    except LegacyProjectError:
        return _Anchors(tuple(local_public_keys()), None)
    return _Anchors(
        _default_anchors(project, metadata, ()),
        accepted_signature_algorithms(metadata),
        revoked_project_keys(metadata),
    )


def _explicit_anchors(
    path: str | os.PathLike[str], anchors: Iterable[str], accepted: Collection[str] | None
) -> _Anchors:
    """Return the trust snapshot of explicit *anchors* and policy, under the project governing *path*.

    The project's revoked keys are dropped from *anchors* — explicit anchors a library caller passes are filtered
    too, so a revoked project key never comes back as an anchor, whoever names it — and carried as the snapshot's
    revoked keys. A legacy project has no key history, so nothing is dropped inside one.

    :param path: A path inside the tree, from which the project is discovered: the governing root.
    :param anchors: The explicit trust anchors, as key texts or ``sha256:`` fingerprints.
    :param accepted: The accepted signature algorithms, or ``None`` for all.
    :return: The trust snapshot.
    :raises ValueError: If the project's metadata is malformed.
    """

    listed = tuple(anchors)
    try:
        _project, metadata = _governing_project(path)
    except LegacyProjectError:
        return _Anchors(listed, accepted)
    return _Anchors(without_revoked_keys(metadata, listed), accepted, revoked_project_keys(metadata))


def _as_layered(payload: str | os.PathLike[str], seal: Seal | LayeredSeal) -> LayeredSeal | None:
    """Return *seal* layer-aware, or ``None`` when the payload's seal file no longer holds it.

    A bare :class:`Seal` (from the frozen reader) is never wrapped: the
    payload's seal file is read again, without following a link, and parsed
    from its one byte representation, so its layers are the ones over exactly
    that seal; it must still hold the seal given (the same signed body, and
    base bytes of the digest the seal was read with).
    """

    if isinstance(seal, LayeredSeal):
        return seal
    try:
        data = _job_seal_bytes(payload)
        layered = None if data is None else _parse_job_seal(data, job_seal_path(payload))
    except (WorkflowError, OSError, ValueError) as exc:
        _LOGGER.info("%s: the seal cannot be read again with its layers: %s", payload, exc)
        return None
    if layered is None or layered.seal.body_digest != seal.body_digest:
        return None
    if seal.file_sha256 and hashlib.sha256(layered.document.base).hexdigest() != seal.file_sha256:
        return None
    return layered


def _public_key_or_none(text: object) -> PublicKey | None:
    """Parse one recorded key text, or ``None`` when it is not a key this httk reads."""

    try:
        return PublicKey.from_text(canonical_public_key(str(text)))
    except ValueError:
        return None


@dataclass(frozen=True)
class _ReleaseSigners:
    """What checking one release record's signatures, in its base and its layers, established.

    :param problem: Why the record is invalid, or ``None``.
    :param verified: The key texts whose signature verified, in the base or a layer.
    :param unchecked: The base signers whose signature cannot be checked here (by key text, or the verbatim text
        of a key this httk cannot read).
    :param unchecked_layers: The layer signers whose signature cannot be checked here.
    """

    problem: str | None
    verified: frozenset[str] = frozenset()
    unchecked: frozenset[str] = frozenset()
    unchecked_layers: frozenset[str] = frozenset()


def _split_signers(keys: Iterable[object], verified: Collection[str]) -> tuple[set[str], set[str]]:
    """Split signer key texts into those whose fingerprint is among *verified* and the others."""

    good: set[str] = set()
    other: set[str] = set()
    for text in keys:
        key = _public_key_or_none(text)
        if key is None:
            other.add(str(text))
        else:
            (good if key.fingerprint in verified else other).add(key.text)
    return good, other


def _release_signers(release: Release) -> _ReleaseSigners:
    """Check a record's body digest, its signatures and its signature layers (no anchors)."""

    base = _check_body(json_bytes(release.body), release.body_digest, release.signatures, release.version)
    document = release.document if release.document is not None else LayeredDocument(b"")
    verification = _integrity(document, base)
    if verification.verdict == INVALID:
        return _ReleaseSigners(verification.reason)
    verified, unchecked = _split_signers((signature.get("key") for signature in release.signatures), base.signers)
    unchecked_layers: set[str] = set()
    for layer, result in zip(release.layers, verification.layers, strict=False):
        good, other = _split_signers((signer.get("key") for signer in layer.signers), result.signers)
        verified |= good
        unchecked_layers |= other
    return _ReleaseSigners(None, frozenset(verified), frozenset(unchecked), frozenset(unchecked_layers - verified))


def _authorities(seal: LayeredSeal, anchors: _Anchors) -> frozenset[str] | None:
    """Return the keys whose signature on a release record of *seal* counts, under one trust snapshot.

    :func:`~httk.core.project.sealing.release_authorities` with the snapshot's anchors, policy and revoked keys,
    all from the governing root: never a revocation (or its absence) read from the payload's own tree.
    """

    return release_authorities(
        seal, trusted_keys=anchors.trusted, accepted_algorithms=anchors.accepted, revoked_keys=anchors.revoked
    )


def _former_authorities(seal: LayeredSeal) -> frozenset[str] | None:
    """Return the keys whose signature on a release record of *seal* could have counted: every signer of the seal.

    The authorities of the seal were every key that signed it trusted, with no key revoked and every algorithm
    accepted: its base candidates and every signer whose signature verified on it, in its base or in a layer (as
    :func:`~httk.core.project.sealing.release_authorities` computes them with each of the seal's signers as an
    anchor). A record that is valid against these and not against :func:`_authorities` is ineffective only because
    its authorizing signer was revoked or is no longer trusted here, also a layer signer whose trust was the record's
    only authority, which the upgrade planner reports as blocked (re-release the file, or re-seal the job), never
    as nothing to do.

    :param seal: The seal, read with :func:`read_layered_seal`.
    :return: The keys, or ``None`` when the seal is unsigned.
    """

    base = release_authorities(seal)
    if base is None:
        return None
    entries = (*seal.seal.signers, *seal.seal.signatures, *(s for layer in seal.document.layers for s in layer.signers))
    signers = {key.text for entry in entries if (key := _public_key_or_none(entry.get("key"))) is not None}
    return base | (release_authorities(seal, trusted_keys=sorted(signers)) or frozenset())


def _authorized_anchors(authorities: frozenset[str] | None, anchors: _Anchors) -> tuple[str, ...]:
    """Return the trust anchors among the release *authorities*: the keys whose verified signature makes a record
    trusted.

    A record's verdict is the shared layered verdict with the release authority applied to its verified signers,
    so only an authorized key the snapshot anchors counts as trusted; any other trusted cosigner is a signer of
    unknown key for it. Against an unsigned seal (no authority) every anchor counts.
    """

    if authorities is None:
        return anchors.trusted
    listed = normalize_trusted_keys(anchors.trusted)
    kept: list[str] = []
    for text in sorted(authorities):
        key = _public_key_or_none(text)
        if key is not None and (key.text in listed or key.fingerprint in listed):
            kept.append(key.text)
    return tuple(kept)


def _job_releases(
    payload: str | os.PathLike[str],
    seal: LayeredSeal,
    paths: Iterable[str],
    authorities: Callable[[], frozenset[str] | None],
) -> tuple[dict[str, Release], dict[str, Release]]:
    """Return the valid release records of the missing files *paths*, and those valid but not checkable here.

    The authorizing keys are what *authorities* returns (called only when a record is consulted): :func:`_authorities`
    of *seal* under one trust snapshot of the governing root. A record counts by a signature that verified, or one that cannot
    be checked here, in its base or a layer, by an authorizing key. As for every layered document, trust is
    decided over the checkable signatures: a record with an authorized signature that verified is valid, and one
    whose signatures (in its base or a layer) cannot be checked here only counts against it when no authorized
    signature verified; such a record is returned among those not checkable here.
    """

    records = seal.seal.records
    recorded = {str(record.get("path")): record for record in records if record.get("type") == "file"}
    wanted = [
        path
        for path in dict.fromkeys(paths)
        if path in recorded and not os.path.lexists(Path(payload).joinpath(*PurePosixPath(path).parts))
    ]
    if not wanted:
        return {}, {}
    authorized = authorities()
    valid: dict[str, Release] = {}
    unchecked: dict[str, Release] = {}
    for path in wanted:
        release = read_job_release(payload, path)
        if release is None:
            continue
        signers = _release_signers(release)
        problem = _release_problem(release, signers, seal.seal, recorded[path], authorized)
        if problem is not None:
            _LOGGER.info("%s: the release record of %s is not valid: %s", payload, path, problem)
            continue
        (unchecked if _unchecked(signers, authorized) else valid)[path] = release
    return valid, unchecked


def _release_problem(
    release: Release,
    signers: _ReleaseSigners,
    seal: Seal,
    record: Mapping[str, object],
    authorities: frozenset[str] | None,
) -> str | None:
    """Return why *release* (its *signers* checked) does not validly amend *seal*'s *record*, or ``None``."""

    if signers.problem is not None:
        return signers.problem
    signed = signers.verified | signers.unchecked | signers.unchecked_layers
    if authorities is not None and not signed & authorities:
        return "no key that signed the seal signed it"
    if release.amends != seal.body_digest:
        return "it amends another seal"
    if (record.get("sha256"), record.get("size"), record.get("shake256")) != (
        release.sha256,
        release.size,
        release.shake256,
    ):
        return "it does not match the sealed file"
    return None


def _unchecked(signers: _ReleaseSigners, authorities: frozenset[str] | None) -> bool:
    """Whether a valid record counts only by its digests: no authorized signature verified, and one is uncheckable.

    This is the shared layered verdict (trust over the checkable signatures) with the release authority applied
    to the verified signers: a signature this installation cannot check, in the record's base or in a layer, only
    matters when no authorized signature verified, so an authorized Ed25519 layer over a base whose composite
    signature cannot be checked here counts as checked, exactly as ``httk project upgrade`` classifies it.
    """

    authorized = signers.verified if authorities is None else signers.verified & authorities
    return not authorized and bool(signers.unchecked or signers.unchecked_layers)


def valid_job_releases(
    payload: str | os.PathLike[str],
    seal: Seal | LayeredSeal,
    paths: Iterable[str],
    *,
    trusted_keys: Iterable[str] | None = (),
    accepted_algorithms: Collection[str] | None = None,
    unverifiable: bool = False,
    anchor_root: str | os.PathLike[str] | None = None,
) -> dict[str, Release]:
    """Return the release records that validly cover the missing files *paths* of *seal*, by path.

    Only the record files of *paths* are opened; the release directory is never
    listed, so nothing else in it affects validation. A record is valid when
    its body digest checks, every signature layer it carries covers what
    precedes it, it amends exactly *seal* (``amends`` is the seal's base body
    digest of its own version, which layers never change), and its ``sha256``,
    ``size`` and, against a version 2 seal, ``shake256`` are those *seal*
    records for the path. Against a signed seal it must also carry a verifying
    signature, in its base or a layer, by an authorized key, and every other
    signature it carries must verify. The authorized keys are
    :func:`~httk.core.project.sealing.release_authorities` of the seal: when
    the seal (with its layers) is ``valid_trusted`` under *trusted_keys* and
    *accepted_algorithms*, its trusted signers in the base or a layer;
    otherwise only its base signers, the trusted ones when there are any, so
    a layer appended to an untrusted seal never authorizes. A bound signer of
    an algorithm this httk does not know is a candidate by its exact key text,
    never trusted; a record it signed is one with a signature not checkable
    here. Against an unsigned seal an unsigned record is accepted. A record
    whose file is present in the payload covers nothing, so a stale record (a
    move that never happened) changes nothing.

    :param payload: The job payload directory.
    :param seal: The job's seal: read layer-aware, or a plain seal from the frozen reader, in which case the
        payload's seal file is read again with its layers and must still hold that seal (else no record is valid).
    :param paths: The payload-relative paths to look up, normally the sealed files that are missing.
    :param trusted_keys: Trust anchors that select the authorizing signers; ``None`` for the default anchors of
        the tree holding *anchor_root* (its project's pinned keys and the local identity keys) under its
        project's accepted-algorithm policy, resolved only when a record is consulted. A key that project
        revoked is never an anchor, also not when named here, and never authorizes.
    :param accepted_algorithms: The algorithms whose signers may count as trusted, or ``None`` for all;
        ignored when *trusted_keys* is ``None``.
    :param unverifiable: Also return records carrying a signature whose algorithm this installation cannot
        check (with a WARNING): they are used by their digests.
    :param anchor_root: The governing root, whose project's anchors, policy and revoked keys are resolved together
        (one snapshot): the root of the workspace that manages the job, so they are the ones ``workspace verify``
        applies, or ``None`` for *payload* itself (a free-standing payload, whose nearest project is used). With
        explicit *trusted_keys*, only its revoked keys are used. A project the payload holds below it is never
        read.
    :return: The valid records by released path.
    :raises ValueError: If the anchors' project metadata is malformed.
    """

    layered = _as_layered(payload, seal)
    if layered is None:
        _LOGGER.info("%s: the seal changed since it was read, so no release record is valid against it", payload)
        return {}
    current = layered
    root = payload if anchor_root is None else anchor_root

    def authorities() -> frozenset[str] | None:
        # One snapshot of the governing root: its anchors, its policy and its revoked keys together.
        if trusted_keys is None:
            return _authorities(current, _tree_anchors(root))
        return _authorities(current, _explicit_anchors(root, trusted_keys, accepted_algorithms))

    valid, unchecked = _job_releases(payload, layered, paths, authorities)
    if unverifiable and unchecked:
        _LOGGER.warning(
            "%s: the release records of %s carry signatures this installation cannot check; "
            "they are used by their digests",
            payload,
            ", ".join(sorted(unchecked)),
        )
        return {**valid, **unchecked}
    return valid


def _request(workspace: Workspace, ref: JobRef, action: str) -> str | None:
    from .removal import request_now  # removal executes requests with this module's seal_payload

    with _kernel.register_owner(workspace, kind="cli", label=f"job {action}", allocation=None, advertised={}) as owner:
        return request_now(workspace, owner, ref, action, f"job {action}")


def _layer_document_limit(document: str) -> int:
    """Return the largest base of one job document a ``layer`` request names: a seal's or a release record's."""

    return _SEAL_LIMIT if document == LAYER_SEAL_DOCUMENT else _RELEASE_LIMIT


def job_document_bytes(payload: str | os.PathLike[str], document: str) -> bytes | None:
    """Read one signed job document a ``layer`` request may name, without following a link or blocking.

    :param payload: The job payload directory.
    :param document: :data:`LAYER_SEAL_DOCUMENT` or :func:`layer_release_document`.
    :return: The exact file bytes, or ``None`` when the document is absent.
    :raises httk.workflow.errors.FormatError: If a path component is a symlink or special file, or the file is
        larger than its kind's base and the largest signature layers.
    """

    relative, _, name = f"{JOB_STATE_DIRECTORY}/{document}".rpartition("/")
    try:
        directory = _fs.open_dir_under(Path(payload), relative)
    except FileNotFoundError:
        return None
    except _fs.UnsafePath as exc:
        raise FormatError(str(exc)) from exc
    try:
        return _fs.read_bounded(
            _fs.anchored(directory, name), _layer_document_limit(document) + _LAYERS_LIMIT, nonblock=True
        )
    except _fs.UnsafePath as exc:
        raise FormatError(str(exc)) from exc
    finally:
        os.close(directory)


#: The ``layer`` request's name of a job's seal, relative to its ``.httk-job``.
LAYER_SEAL_DOCUMENT = _SEAL_NAME


def layer_release_document(path: str) -> str:
    """Return the ``layer`` request's name of the release record of one payload-relative path.

    :param path: The payload-relative path of the released file.
    :return: ``releases/<name>.json``, relative to the payload's ``.httk-job``.
    """

    return f"{_RELEASES_DIRECTORY}/{_release_name(path)}"


#: The reason a ``layer`` request carries.
_LAYER_REASON = "project upgrade"


def _layer_request_room(job_id: str, placement: str | PurePosixPath, document: str) -> int:
    """Return how many bytes the ``layer`` request for *document* of a job leaves for its layer line.

    The line is carried as the request's ``layer`` string, JSON-escaped and without its newline
    (:func:`_escaped_layer_size`), in an unsigned request whose every other member is at its longest; a layer
    whose escaped size is at most this can always be posted (:data:`~httk.workflow._requests.MAX_REQUEST_BYTES`).
    """

    from . import _requests

    probe = _requests.compose(
        action="layer",
        job_id=job_id,
        placement=placement,
        operator="cli",
        reason=_LAYER_REASON,
        seed_path=None,
        request_id=str(uuid.UUID(int=0)),
        created_at="0001-01-01T00:00:00.000000+00:00",
        document=document,
        expected_sha256="0" * 64,
        layer="x",
    )
    return _requests.MAX_REQUEST_BYTES - (len(json_bytes(probe)) - 1)


def _escaped_layer_size(line: bytes) -> int:
    """Return the bytes a layer line takes as a ``layer`` request's string, JSON-escaped, without its newline."""

    return len(json_bytes(line.decode("utf-8").removesuffix("\n"))) - 2


def _sign_request_layers(
    current: LayeredDocument,
    keys: Sequence[tuple[str, PrivateKey]],
    *,
    job_id: str,
    placement: str | PurePosixPath,
    document: str,
) -> tuple[SignatureLayer, ...]:
    """Sign the layers that add every key's signature over one job document, each small enough for its request.

    Each layer travels in one ``layer`` request (:func:`request_job_layer`), whose size is bounded: the signers are
    split over layers (:func:`~httk.core.project.layers.sign_layers`) budgeted against the serialized request, so
    every layer produced can be posted. The budget is first what the request leaves; a layer whose JSON escaping
    takes it past that shrinks the budget by the excess, and the keys sign again (rarely: only when a layer
    nearly fills a request).

    :param current: The job document as it stands, layered or plain.
    :param keys: The signing keys, each a ``(role, key)`` pair, in signature order.
    :param job_id: The job's UUID.
    :param placement: The job's placement.
    :param document: :data:`LAYER_SEAL_DOCUMENT` or :func:`layer_release_document`.
    :return: The new layers, innermost first.
    :raises httk.core.project.layers.LayeredError: If one signer alone does not fit in a request, or the document
        would hold too many layers.
    """

    room = _layer_request_room(job_id, placement, document)
    budget = room + 1  # sign_layers counts the newline, which the request does not carry
    while True:
        if budget <= 0:
            raise LayeredError(f"a {document} layer request leaves no room for a signature layer")
        layers = sign_layers(current, keys, max_layer_bytes=budget)
        excess = max(_escaped_layer_size(layer.line) - room for layer in layers)
        if excess <= 0:
            return layers
        budget -= excess


def request_job_layer(workspace: Workspace, ref: JobRef, *, document: str, layer: bytes, expected: bytes) -> str | None:
    """Ask the owner of a sealed job to append a signature layer to its seal or one of its release records.

    The ``layer`` request applies now when the job is unowned, as ``job seal`` does; a manager that owns the job
    applies it at the job's next boundary. Either way the owner appends the layer only while the document still
    holds exactly *expected* (a compare-and-swap) and the job's ``state.json`` still binds its seal. A layer adds
    no claims, so the request is not a modification that a sealed workspace or project refuses.

    :param workspace: The workspace.
    :param ref: The job.
    :param document: :data:`LAYER_SEAL_DOCUMENT` or :func:`layer_release_document`.
    :param layer: One signed layer line, its newline included, small enough for one request (``httk project
        upgrade`` splits its signers over layers budgeted against the request); a document taking several layers
        takes one request each, in order, each expecting the document with every earlier layer appended.
    :param expected: The exact current file bytes the layer countersigns.
    :return: ``None`` when the layer was appended now, otherwise why not (yet).
    """

    from .removal import request_now  # removal executes requests with this module's helpers

    extra = {
        "document": document,
        "layer": layer.decode("utf-8").removesuffix("\n"),
        "expected_sha256": hashlib.sha256(expected).hexdigest(),
    }
    with _kernel.register_owner(workspace, kind="cli", label="job layer", allocation=None, advertised={}) as owner:
        return request_now(workspace, owner, ref, "layer", _LAYER_REASON, extra=extra)


def apply_job_layer(
    payload: str | os.PathLike[str],
    *,
    root: str | os.PathLike[str],
    binding: str | None,
    document: str,
    layer: str,
    expected_sha256: str,
    durable: bool,
) -> str | None:
    """Append a signature layer to a job's seal or one release record, as the job's owner (the ``layer`` request).

    Every directory from the workspace *root* down to the document is opened
    without following a link, and kept open until the document is replaced.
    Immediately before publishing, the owner checks again everything that made
    the document layerable: it must still hold exactly the bytes the layer was
    signed over, the job's seal base must be the one ``state.json`` binds
    (*binding*), be a seal of this job and carry a signature (a layer never
    signs a seal nobody signed), and the new file must parse strictly and
    verify. A release record must also still be effective against that seal:
    signed, amending it, matching its record of the file, authorized by its
    release authority (:func:`~httk.core.project.sealing.release_authorities`
    under the workspace's default anchors, policy and revoked keys, as
    verification applies them now), and its file must not be present in the
    payload again; the record as it stands must be all that before the record
    with the new layer is checked, so a layer never makes a record effective
    that is not. The document is then replaced atomically, keeping its exact
    mode. A layer never changes the base, so no binding changes.

    :param payload: The owned job's payload directory, below *root*.
    :param root: The workspace root, below which no directory on the way to the document may be a link.
    :param binding: ``state.json`` ``seal.sha256``.
    :param document: :data:`LAYER_SEAL_DOCUMENT` or :func:`layer_release_document`.
    :param layer: The canonical layer line, without its newline.
    :param expected_sha256: The SHA-256 of the exact file bytes the layer countersigns.
    :param durable: Fsync the new document.
    :return: ``None`` when the layer was appended, otherwise why it was not.
    """

    is_seal = document == LAYER_SEAL_DOCUMENT
    location = Path(os.path.abspath(payload))
    seal_path = location / JOB_STATE_DIRECTORY / _SEAL_NAME
    shown = location / JOB_STATE_DIRECTORY / document
    try:
        below = location.relative_to(os.path.abspath(root))
        state = _fs.open_dir_under(Path(root), PurePosixPath(*below.parts, JOB_STATE_DIRECTORY))
    except (FileNotFoundError, ValueError, TypeError, _fs.UnsafePath) as exc:
        return f"{shown} cannot be opened below the workspace root without following a link: {exc}"
    directory = state
    try:
        seal_data = _fs.read_bounded(_fs.anchored(state, _SEAL_NAME), _SEAL_LIMIT + _LAYERS_LIMIT, nonblock=True)
        if seal_data is None:
            return f"{seal_path} is gone"
        sealed = _parse_job_seal(seal_data, seal_path)
        if hashlib.sha256(sealed.document.base).hexdigest() != binding:
            return "the job's seal is not the one its manager wrote (state.json); verify the job"
        if not sealed.seal.signatures and not sealed.seal.signers:
            return "the job's seal is unsigned, and a layer never signs a seal nobody signed"
        if (subject := _job_subject_problem(sealed.seal, location)) is not None:
            return f"the job's seal is not this job's: {subject}"
        name = _SEAL_NAME
        if not is_seal:
            directory = _fs.open_dir_under(state, _RELEASES_DIRECTORY)
            name = document.rpartition("/")[2]
        limit = _layer_document_limit(document)
        data = (
            seal_data
            if is_seal
            else _fs.read_bounded(_fs.anchored(directory, name), limit + _LAYERS_LIMIT, nonblock=True)
        )
        if data is None:
            return f"{shown} is gone"
        if hashlib.sha256(data).hexdigest() != expected_sha256:
            return f"{shown} changed since the layer was signed; rerun the upgrade"
        current = parse_layered(data, max_base_bytes=limit, location=shown)
        new = LayeredDocument(
            current.base, (*current.layers, SignatureLayer.from_line(layer.encode("utf-8") + b"\n"))
        ).data
        if is_seal:
            problem = _seal_integrity(_parse_job_seal(new, shown))[0]
        else:
            # The record as it stands must be effective under the authorities of now, before the proposed layer
            # is considered: a layer never makes a record effective that was not (its signer lost authority, say).
            anchors = _tree_anchors(root)
            original = _release_layer_problem(
                location, anchors, sealed, _parse_release_file(data, str(shown)), document
            )
            if original is not None:
                return f"{shown} is not an effective release record now: {original}"
            problem = _release_layer_problem(location, anchors, sealed, _parse_release_file(new, str(shown)), document)
        if problem is not None:
            return f"the layer does not verify over {shown}: {problem}"
        mode = stat.S_IMODE(os.stat(name, dir_fd=directory, follow_symlinks=False).st_mode)
        _write_exact_mode(_fs.anchored(directory, name), new, mode, durable=durable)
    except (OSError, ValueError, WorkflowError, _fs.UnsafePath) as exc:
        return f"{shown}: {exc}"
    finally:
        if directory != state:
            os.close(directory)
        os.close(state)
    return None


def _write_exact_mode(target: _fs.Loc, data: bytes, mode: int, *, durable: bool) -> None:
    """Replace *target* atomically with *data*, its new file having exactly *mode*, whatever the umask.

    The temporary is created as :func:`httk.workflow._fs.write_file` creates it, then given *mode* through a
    descriptor of that very file (checked by its identity) before it is renamed onto *target*.
    """

    staged = _fs.stage_file(target, data, durable=False, mode=mode)
    try:
        descriptor = os.open(
            staged.temporary.path,
            os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK,
            dir_fd=staged.temporary.at,
        )
        try:
            status = os.fstat(descriptor)
            if (status.st_dev, status.st_ino) != staged.identity:
                raise OSError(errno.ESTALE, f"the temporary of {target.path} was replaced")
            os.fchmod(descriptor, mode)
            if durable:
                os.fsync(descriptor)
        finally:
            os.close(descriptor)
    except BaseException:
        _fs.remove_file(staged.temporary, durable=False)
        raise
    _fs.replace_staged(staged, durable=durable)


def _release_layer_problem(
    payload: Path, anchors: _Anchors, seal: LayeredSeal, release: Release, document: str
) -> str | None:
    """Return why a release record (as it stands, or with its new layer) is not one to layer now, or ``None``.

    It must be the record of the path it names, signed in its base, and still
    effective against *seal*: amending it, matching its record of the file,
    authorized under *anchors* (the workspace's default anchors, policy and
    revoked keys, one snapshot), every signature verifying, and its file
    absent from the payload.
    """

    if layer_release_document(release.path) != document:
        return "it is not the release record of the path it names"
    if not release.signatures:
        return "the release record is unsigned, and a layer never signs a record nobody signed"
    if os.path.lexists(payload.joinpath(*PurePosixPath(release.path).parts)):
        return "its file is present in the job again, so the record covers nothing"
    recorded = next(
        (item for item in seal.seal.records if item.get("type") == "file" and item.get("path") == release.path), None
    )
    if recorded is None:
        return "the job's seal records no such file"
    problem = _release_problem(release, _release_signers(release), seal.seal, recorded, _authorities(seal, anchors))
    if problem == "it amends another seal":
        return "it does not amend the job's seal (a historical or stale record)"
    return problem


def seal_job(workspace: Workspace, ref: JobRef) -> str | None:
    """Seal a succeeded job that has no seal (a repair verb): a ``seal`` request, applied now when unowned.

    :param workspace: The workspace.
    :param ref: The job.
    :return: ``None`` when the job is sealed now, otherwise why not (yet).
    """

    return _request(workspace, ref, "seal")


def unseal_job(workspace: Workspace, ref: JobRef) -> str | None:
    """Release a succeeded job from its protection (removing its seal), so ``job delete`` applies.

    :param workspace: The workspace.
    :param ref: The job.
    :return: ``None`` when the job is released now, otherwise why not (yet).
    """

    return _request(workspace, ref, "unseal")


# -- workspace seals ---------------------------------------------------------


def workspace_jobs(workspace: Workspace) -> list[tuple[JobRef, PurePosixPath]]:
    """List every job of a workspace (owned ones included) with its placement, ordered by job key.

    Interactive use: the walk visits every placement and every owner.

    :param workspace: The workspace.
    :return: The references and placements.
    """

    found: list[tuple[JobRef, PurePosixPath]] = []
    for state in _kernel.UNOWNED_STATES:
        found += [(ref, ref.placement or PurePosixPath()) for ref in _kernel.list_jobs(workspace, state)]
    owned = workspace.jobs / _kernel.OWNED
    for owner_id in sorted(os.listdir(owned)) if owned.is_dir() else []:
        for name in sorted(os.listdir(owned / owner_id)) if (owned / owner_id).is_dir() else []:
            try:
                ref = JobRef.from_path(owned / owner_id / name, state=_kernel.OWNED, owner_id=owner_id)
                found.append((ref, JobDefinition.from_path(ref.path / "job.json").placement))
            except (FormatError, OSError):
                continue
    return sorted(found, key=lambda item: item[0].job_key)


def unsealed_jobs(workspace: Workspace) -> list[JobRef]:
    """Return the jobs of a workspace that carry no seal, ordered by job key.

    :param workspace: The workspace to inspect.
    :return: The references.
    """

    unsealed: list[JobRef] = []
    for ref, _placement in workspace_jobs(workspace):
        try:
            if job_seal_digest(ref.path) is None:
                unsealed.append(ref)
        except FormatError:
            unsealed.append(ref)
    return unsealed


def require_cli_modifiable(workspace: Workspace) -> None:
    """The CLI guard: refuse a modifying command while the workspace or its project is sealed.

    Managers and jobs never check it: a workspace seal is a snapshot, not a freeze.

    :param workspace: The workspace.
    :raises httk.workflow.errors.SealedError: If the workspace or its project is sealed.
    """

    if is_workspace_sealed(workspace):
        raise SealedError("the workspace is sealed; `httk workspace unseal` it first")
    project = discover_project(workspace.root)
    if project is not None and is_project_sealed(project):
        raise SealedError(f"project at {project} is sealed; unseal it first")


def seal_workspace(workspace: Workspace, *, keys: SealKeys | None = None) -> tuple[Path, list[JobRef]]:
    """Seal a workspace: a snapshot of the job seals present now (no waiting, no sealing of other jobs).

    Every job is recorded with the SHA-256 and SHAKE256 of its seal, read once;
    a job without one (unfinished, failed, cancelled, opted out) is recorded
    with ``None`` and returned so the caller can list it. Unsigned when no key
    resolves.

    :param workspace: The workspace.
    :param keys: The signing keys, or ``None`` for the workspace's ``seal.keys``.
    :return: The workspace seal path and the jobs without a seal.
    :raises httk.workflow.errors.SealedError: If the workspace is already sealed.
    :raises httk.core.project.sealing.SealSignerError: If a key of ``seal.keys``, or one of *keys*, cannot sign
        (checked again immediately before it signs).
    :raises httk.workflow.errors.FormatError: If the seal would be larger than its readers accept.
    """

    if is_workspace_sealed(workspace):
        raise SealedError("the workspace is already sealed")
    records: list[dict[str, object]] = []
    unsealed: list[JobRef] = []
    for ref, placement in workspace_jobs(workspace):
        try:
            digests = _job_seal_digests(ref.path)
        except FormatError:
            digests = None
        if digests is None:
            unsealed.append(ref)
        records.append(
            {
                "job_id": ref.job_id,
                "job_key": ref.job_key,
                "placement": placement_text(placement),
                "seal_sha256": None if digests is None else digests[0],
                "seal_shake256": None if digests is None else digests[1],
            }
        )
    if keys is None:
        try:
            keys = default_workspace_keys(workspace)
        except SealSignerError:
            raise
        except SealError:
            keys = None
    subject = {"workspace_id": workspace.workspace_id, "unsealed_jobs": len(unsealed)}
    signing = () if keys is None else keys.keys
    data, _signed = _signed_seal_bytes(
        "workspace", subject, records, signing, what="the workspace seal", root=workspace.root, best_effort=False
    )
    path = workspace_seal_path(workspace)
    _fs.write_file(_fs.loc(path), data, durable=workspace.durable)
    return path, unsealed


def unseal_workspace(workspace: Workspace) -> None:
    """Remove a workspace's seal, refusing while its project is sealed.

    :param workspace: The workspace to unseal.
    :raises httk.workflow.errors.SealedError: If the enclosing project is sealed.
    """

    project = discover_project(workspace.root)
    if project is not None and is_project_sealed(project):
        raise SealedError("cannot unseal a workspace while its project is sealed; unseal the project first")
    _fs.remove_file(_fs.loc(workspace_seal_path(workspace)), durable=workspace.durable)


def _workspace_subject_problem(workspace: Workspace, seal: Seal) -> str | None:
    """Return why a workspace seal is not a well-formed seal of *workspace*, or ``None``.

    It must be a ``workspace`` seal whose complete subject names this
    workspace and counts the jobs it records without a seal, with one record
    of its version's layout per job key, each naming its job consistently
    (:func:`_names_its_job`). Nothing traverses the records of a seal that fails this.
    """

    subject = seal.subject
    count = subject.get("unsealed_jobs")
    if (
        seal.kind != "workspace"
        or set(subject) != {"workspace_id", "unsealed_jobs"}
        or subject.get("workspace_id") != workspace.workspace_id
        or not isinstance(count, int)
        or isinstance(count, bool)
    ):
        return "the workspace seal does not name this workspace with a complete subject"
    layout = _WORKSPACE_RECORD_V1 if seal.format_version < 2 else _WORKSPACE_RECORD_V2
    digests = ("seal_sha256",) if seal.format_version < 2 else ("seal_sha256", "seal_shake256")
    for record in seal.records:
        if (
            set(record) != layout
            or not _names_its_job(record)
            or any(
                not _is_hex_or_none(record.get(name), _HEX64 if name == "seal_sha256" else _HEX128) for name in digests
            )
            or (record.get("seal_sha256") is None) != (record.get(digests[-1]) is None)
        ):
            return "the workspace seal has malformed or duplicate records"
    if not _unique_records(seal.records, "job_key"):
        return "the workspace seal has malformed or duplicate records"
    if count != sum(1 for record in seal.records if record.get("seal_sha256") is None):
        return "the workspace seal's subject does not count its unsealed jobs"
    return None


def _is_hex_or_none(value: object, pattern: re.Pattern[str]) -> bool:
    """Whether *value* is ``None`` or a lowercase hex digest of *pattern*'s length."""

    return value is None or (isinstance(value, str) and pattern.fullmatch(value) is not None)


def _names_its_job(record: Mapping[str, object]) -> bool:
    """Whether a workspace seal record's ``job_id`` is its ``job_key``'s and its ``placement`` is canonical text."""

    job_key, job_id, placement = record.get("job_key"), record.get("job_id"), record.get("placement")
    if not isinstance(job_key, str) or not isinstance(placement, str):
        return False
    try:
        return parse_job_key(job_key)[1] == job_id and placement_text(parse_placement_text(placement)) == placement
    except FormatError:
        return False


def _live_jobs(workspace: Workspace) -> dict[str, tuple[JobRef, PurePosixPath]]:
    """Return every job the workspace holds now (an exhaustive walk), by job key, with its placement."""

    return {ref.job_key: (ref, placement) for ref, placement in workspace_jobs(workspace)}


def _live_job(record: Mapping[str, object], live: Mapping[str, tuple[JobRef, PurePosixPath]]) -> JobRef | None:
    """Return the live job a well-formed workspace seal record names, or ``None`` when it is not that job now.

    The job of the record's key must carry the recorded job id and sit at the recorded placement.
    """

    found = live.get(str(record.get("job_key")))
    if found is None:
        return None
    ref, placement = found
    if ref.job_id != record.get("job_id") or placement_text(placement) != record.get("placement"):
        return None
    return ref


def _combine(base: SealVerification, discrepancies: Sequence[Discrepancy]) -> SealVerification:
    """Fold record discrepancies into a signature verdict; ``reencoded`` alone is reported, not invalidating."""

    if all(item.kind == "reencoded" for item in discrepancies):
        return replace(base, discrepancies=tuple(discrepancies))
    reason = base.reason if base.verdict == INVALID else "the sealed subject no longer matches the seal"
    return replace(base, valid=False, verdict=INVALID, reason=reason, discrepancies=tuple(discrepancies))


def verify_job_seal(
    payload: str | os.PathLike[str],
    *,
    trusted_keys: Iterable[str] = (),
    expected_roles: Iterable[str] = (),
    content: bool = False,
    accepted_algorithms: Collection[str] | None = None,
    anchor_root: str | os.PathLike[str] | None = None,
) -> SealVerification:
    """Verify a job seal's signature and that it still describes the payload.

    Verification needs only the payload directory, so it works the same for a
    job inside a workspace and for a free-standing job directory. The seal's
    signature layers are verified with it
    (:func:`~httk.core.project.sealing.verify_layered_seal`): it is trusted
    when any checkable signature, in its base or a layer, is. A sealed
    file that is missing because it was moved to another job is not a
    discrepancy while a valid release record covers it (:func:`valid_job_releases`,
    authorized under *trusted_keys*, *accepted_algorithms* and the revoked keys
    of the project governing *anchor_root*). A record counts by an authorized
    signature that verified; one with no such signature, which counts only by
    an authorized signature that cannot be checked here, covers its file but
    makes an otherwise valid verdict ``unverifiable``. The seal must be a
    ``job`` seal naming the job its ``job.json`` defines, with one record per
    path.

    With *content*, every sealed digest manifest
    (:data:`httk.workflow.runtime_utils.DIGEST_MANIFEST_NAME`) is checked too: every
    existing form of each file it names, compressed by any registered codec or
    not, must decompress to the recorded digest (``content_missing``,
    ``content_mismatch``; a malformed manifest is ``invalid``). When all do, the
    changed, added or absent forms are reported as one ``reencoded``, which does
    not invalidate the seal.

    :param payload: The job payload directory.
    :param trusted_keys: Trust anchors to classify the signers against; a key the enclosing project revoked is
        never one.
    :param expected_roles: Signing roles the seal is expected to carry.
    :param content: Also verify the content digests of the sealed digest manifests.
    :param accepted_algorithms: The algorithms whose signers may count as trusted (the project's
        :func:`project_signature_policy`), or ``None`` for all.
    :param anchor_root: The governing root whose project's revoked keys are dropped from *trusted_keys* and
        never authorize a release record: the root of the workspace that manages the job, or ``None`` for
        *payload* itself (a free-standing payload, whose nearest project governs). A project the payload holds
        below the governing root is never read.
    :return: The verdict, including any payload discrepancies; a symlinked or
        special ``.httk-job`` or ``seal.json`` is an ``invalid`` discrepancy.
    :raises ValueError: If the governing project's metadata is malformed.
    """

    root = payload if anchor_root is None else anchor_root
    return _verify_job_seal(
        Path(payload),
        _explicit_anchors(root, trusted_keys, accepted_algorithms),
        expected_roles=tuple(expected_roles),
        content=content,
    )


def _verify_job_seal(
    payload: Path,
    anchors: _Anchors,
    *,
    expected_roles: tuple[str, ...] = (),
    content: bool = False,
) -> SealVerification:
    """Verify a job seal under one trust snapshot of its governing root (:func:`verify_job_seal`)."""

    expected = expected_roles
    path = job_seal_path(payload)
    try:
        data = _job_seal_bytes(payload)
    except FormatError as exc:
        # A symlinked or special .httk-job or seal.json is never followed, and
        # is no seal (as for is_job_sealed); here it is reported, not raised.
        return SealVerification(
            False,
            INVALID,
            f"job seal is not a regular file in a real directory: {path} ({exc})",
            (),
            expected,
            (Discrepancy(payload.name, "invalid"),),
        )
    if data is None:
        return SealVerification(
            False,
            INVALID,
            f"job seal is absent: {path}",
            (),
            expected,
            (Discrepancy(payload.name, "missing"),),
        )
    try:
        layered = _parse_job_seal(data, path)
    except LayeredError as exc:
        return SealVerification(False, INVALID, str(exc), (), expected, (Discrepancy(payload.name, "invalid"),))
    seal = layered.seal
    # The signature check of the seal and its layers, on the file read once through the descriptor.
    base = verify_layered_seal(
        layered, trusted_keys=anchors.trusted, expected_roles=expected, accepted_algorithms=anchors.accepted
    )
    if (problem := _job_subject_problem(seal, payload)) is not None:
        base = replace(base, valid=False, verdict=INVALID, reason=problem)
    actual = payload_file_records(payload, shake256=seal.format_version >= 2)
    discrepancies = diff_records(list(seal.records), actual)
    if any(item.kind == "missing" for item in discrepancies):
        # A file moved out to another job is covered by a valid release record, not missing.
        missing = [item.path for item in discrepancies if item.kind == "missing"]
        released, unchecked = _job_releases(payload, layered, missing, lambda: _authorities(layered, anchors))
        covered = {*released, *unchecked}
        discrepancies = [item for item in discrepancies if not (item.kind == "missing" and item.path in covered)]
        if unchecked and base.valid:
            base = replace(
                base,
                valid=False,
                verdict=UNVERIFIABLE,
                reason=f"the release records of {', '.join(sorted(unchecked))} carry signatures this installation "
                "cannot check",
            )
    if content:
        discrepancies = _content_discrepancies(payload, actual, discrepancies)
    return _combine(base, discrepancies)


def _unique_records(records: Iterable[Mapping[str, object]], member: str) -> bool:
    """Whether every record carries a string *member*, each value once."""

    values = [record.get(member) for record in records]
    return all(isinstance(value, str) for value in values) and len(set(values)) == len(values)


def _job_subject_problem(seal: Seal, payload: Path) -> str | None:
    """Return why a job seal is not a well-formed seal of the job in *payload*, or ``None``.

    It must be a ``job`` seal of a complete subject (``job_id`` and
    ``job_key``) with one record per path, and its subject must name the job
    the payload's ``job.json`` defines; a ``job.json`` that does not parse is
    left to the records, which seal it.
    """

    subject = seal.subject
    if (
        seal.kind != "job"
        or set(subject) != {"job_id", "job_key"}
        or not all(isinstance(value, str) for value in subject.values())
    ):
        return "the seal is not a job seal with a complete subject"
    if not _unique_records(seal.records, "path"):
        return "the seal has malformed or duplicate records"
    try:
        definition = JobDefinition.from_path(payload / "job.json")
    except (FormatError, OSError, ValueError):
        return None
    if (subject["job_id"], subject["job_key"]) != (definition.id, definition.job_key):
        return f"the seal's subject, job {subject['job_key']} with id {subject['job_id']}, is not this job"
    return None


def _uncompressed_path(path: str) -> str | None:
    """Return *path* without its registered compression suffix, or ``None`` when it has none."""

    # Lazy: lean CLI paths must not load httk.core.datastream.
    from httk.core.datastream.compression import split_compression_suffix

    stripped, codec = split_compression_suffix(path)
    return None if codec is None else stripped


def _content_discrepancies(
    payload: Path, actual: Sequence[Mapping[str, object]], discrepancies: Sequence[Discrepancy]
) -> list[Discrepancy]:
    """Check the payload's sealed digest manifests against the content of the files they name.

    Only a manifest without a discrepancy of its own is trusted. Every existing form
    of a named file (compressed by a registered codec, or plain) must decode to the
    manifest's digest, else each form that does not is a ``content_mismatch``. When
    all do, the ordinary discrepancies of its forms are settled into one ``reencoded``.
    """

    errors = decode_errors()
    flagged = {item.path for item in discrepancies}
    files = sorted(str(record["path"]) for record in actual if record["type"] == "file")
    # Every form of each logical path: compressed forms first (sorted), then the plain file.
    forms: dict[str, list[str]] = {}
    for path in files:
        if (stripped := _uncompressed_path(path)) is not None:
            forms.setdefault(stripped, []).append(path)
    for path in files:
        forms.setdefault(path, []).append(path)
    result = list(discrepancies)
    for manifest in files:
        if PurePosixPath(manifest).name != DIGEST_MANIFEST_NAME or manifest in flagged:
            continue
        directory = PurePosixPath(manifest).parent
        try:
            entries = read_digest_manifest(payload / directory)
        except ValueError:
            result.append(Discrepancy(manifest, "invalid"))
            continue
        for name, expected in entries.items():
            logical = (directory / name).as_posix()
            candidates = forms.get(logical, [])
            if not candidates:
                result.append(Discrepancy(logical, "content_missing"))
                continue
            failing = []
            for candidate in candidates:
                try:
                    digest = (content_sha256_file if candidate != logical else sha256_file)(payload / candidate)
                except errors:
                    digest = None  # a form that fails to decode does not match
                if digest != expected:
                    failing.append(candidate)
            if failing:
                result.extend(Discrepancy(candidate, "content_mismatch") for candidate in failing)
                continue
            # Every existing form is verified: settle its changes, and the absence of any other form.
            settled = [
                item
                for item in result
                if (item.kind in ("mismatch", "extra") and item.path in candidates)
                or (item.kind == "missing" and logical in (item.path, _uncompressed_path(item.path)))
            ]
            if settled:
                result = [item for item in result if item not in settled]
                result.append(Discrepancy(candidates[0], "reencoded"))
    return sorted(result, key=lambda item: item.path)


def _workspace_discrepancies(seal: Seal, live: Mapping[str, tuple[JobRef, PurePosixPath]]) -> list[Discrepancy]:
    """Diff a well-formed workspace seal's job records against the jobs and job seals the workspace holds now."""

    v2 = seal.format_version >= 2
    recorded = {str(record["job_key"]): record for record in seal.records}
    discrepancies: list[Discrepancy] = []
    # Drift since the snapshot: recorded jobs gone, moved or changed, and jobs present but not recorded.
    for job_key in sorted(set(recorded) | set(live)):
        if job_key not in live:
            discrepancies.append(Discrepancy(job_key, "missing_job"))
        elif job_key not in recorded:
            discrepancies.append(Discrepancy(job_key, "unsealed"))
        elif (ref := _live_job(recorded[job_key], live)) is None:
            discrepancies.append(Discrepancy(job_key, "misplaced"))
        else:
            try:
                digests = _job_seal_digests(ref.path)
            except FormatError:
                digests = None
            record = recorded[job_key]
            expected = record.get("seal_sha256")
            if digests is None:
                if expected is not None:
                    discrepancies.append(Discrepancy(job_key, "missing"))
            elif digests[0] != expected or (v2 and digests[1] != record.get("seal_shake256")):
                discrepancies.append(Discrepancy(job_key, "mismatch"))
    return discrepancies


def _verify_workspace(
    workspace: Workspace,
    seal: LayeredSeal,
    live: Mapping[str, tuple[JobRef, PurePosixPath]],
    *,
    trusted_keys: Iterable[str],
    expected_roles: Iterable[str],
    accepted_algorithms: Collection[str] | None,
) -> tuple[SealVerification, bool]:
    """Verify one read workspace seal, with its layers, against the live jobs *live*; also whether it is well formed.

    A seal that fails subject validation is ``invalid`` without any record diff: its records are not traversed.
    """

    base = verify_layered_seal(
        seal, trusted_keys=trusted_keys, expected_roles=expected_roles, accepted_algorithms=accepted_algorithms
    )
    if (problem := _workspace_subject_problem(workspace, seal.seal)) is not None:
        return replace(base, valid=False, verdict=INVALID, reason=problem), False
    return _combine(base, _workspace_discrepancies(seal.seal, live)), True


def verify_workspace_seal(
    workspace: Workspace,
    *,
    trusted_keys: Iterable[str] = (),
    expected_roles: Iterable[str] = (),
    accepted_algorithms: Collection[str] | None = None,
) -> SealVerification:
    """Verify a workspace seal's signature and every job's seal digest.

    A version 2 seal pins each job seal by both its SHA-256 and its SHAKE256
    of the job seal's base bytes, which are taken from one read. Its signature
    layers are verified with it. The seal must be a ``workspace`` seal naming
    this workspace, counting the jobs it records without a seal, with one
    well-formed record per job key whose ``job_id`` is its key's; otherwise it
    is ``invalid`` and its records are not compared. Each recorded job must be
    present (else ``missing_job``) at its recorded placement (else
    ``misplaced``), with the recorded seal digests (else ``missing`` or
    ``mismatch``); a job present but not recorded is ``unsealed``.

    :param workspace: The workspace to verify.
    :param trusted_keys: Trust anchors to classify the signers against; a key the enclosing project revoked is
        never one.
    :param expected_roles: Signing roles the seal is expected to carry.
    :param accepted_algorithms: The algorithms whose signers may count as trusted (the project's
        :func:`project_signature_policy`), or ``None`` for all.
    :return: The verdict, including jobs that disagree with the seal.
    :raises ValueError: If the enclosing project's metadata is malformed.
    """

    if not is_workspace_sealed(workspace):
        return SealVerification(False, INVALID, "not sealed", (), tuple(expected_roles), ())
    try:
        seal = read_workspace_seal(workspace)
    except LayeredError as exc:
        return SealVerification(False, INVALID, str(exc), (), tuple(expected_roles), ())
    verification, _wellformed = _verify_workspace(
        workspace,
        seal,
        _live_jobs(workspace),
        trusted_keys=_explicit_anchors(workspace.root, trusted_keys, accepted_algorithms).trusted,
        expected_roles=expected_roles,
        accepted_algorithms=accepted_algorithms,
    )
    return verification


def _workspace_entries(
    workspace: Workspace,
    *,
    trusted_keys: Sequence[str],
    accepted_algorithms: Collection[str] | None,
    deep: bool,
    content: bool = False,
) -> list[dict[str, object]]:
    """Verify a workspace seal and, when deep, every job seal it records: the report entries, workspace first.

    The seal is read once and the jobs are walked once (exhaustively). Deep
    verification recurses only through well-formed records, each into the live
    job of its key carrying its job id at its placement. A sealed job that does
    not resolve so is reported as an ``invalid`` job entry with its
    ``missing_job`` or ``misplaced`` discrepancy, never skipped; a job recorded
    without a seal has no job seal, and its drift is the workspace verdict's.
    """

    if not is_workspace_sealed(workspace):
        verification = SealVerification(False, INVALID, "not sealed", (), (), ())
        return [verification.as_entry("workspace", workspace.workspace_id)]
    anchors = _explicit_anchors(workspace.root, trusted_keys, accepted_algorithms)
    try:
        seal = read_workspace_seal(workspace)
    except LayeredError as exc:
        return [SealVerification(False, INVALID, str(exc), (), (), ()).as_entry("workspace", workspace.workspace_id)]
    live = _live_jobs(workspace)
    verification, wellformed = _verify_workspace(
        workspace,
        seal,
        live,
        trusted_keys=anchors.trusted,
        expected_roles=(),
        accepted_algorithms=anchors.accepted,
    )
    entries = [verification.as_entry("workspace", workspace.workspace_id)]
    if not deep or not wellformed:
        return entries
    for record in seal.seal.records:
        if record["seal_sha256"] is None:
            continue
        job_key = str(record["job_key"])
        ref = _live_job(record, live)
        if ref is None:
            kind = "missing_job" if job_key not in live else "misplaced"
            where = "is gone" if kind == "missing_job" else f"is not at its recorded placement {record['placement']!r}"
            job = SealVerification(
                False,
                INVALID,
                f"job {job_key}, which the workspace seal records as sealed, {where}",
                (),
                (),
                (Discrepancy(job_key, kind),),
            )
        else:
            job = _verify_job_seal(ref.path, anchors, content=content)
        entries.append(job.as_entry("job", job_key))
    return entries


def recorded_job_path(workspace: Workspace, record: Mapping[str, object]) -> Path | None:
    """Return where a job a workspace seal records is now, or ``None`` when it is not there.

    The job of the record's key must carry the recorded job id at the
    recorded placement. Interactive use: this walks every job of the workspace.

    :param workspace: The workspace.
    :param record: One record of the workspace seal.
    :return: The job directory, or ``None`` when the record is malformed or names no live job.
    """

    if not _names_its_job(record):
        return None
    ref = _live_job(record, _live_jobs(workspace))
    return None if ref is None else ref.path


def verify_tree(
    path: str | os.PathLike[str],
    *,
    trusted_keys: Iterable[str] = (),
    deep: bool = True,
    content: bool = False,
) -> SealReport:
    """Verify the seal at *path* and, when deep, every seal it references.

    *path* is a project root (holds ``httk_project/``), a workspace root (holds
    ``.httk-workspace/``), or a job payload directory (holds ``job.json``),
    which need not be inside any workspace. Discrepancies are never raised;
    only missing or malformed seal files are. Signers count as trusted only
    when their algorithm is accepted by the enclosing project's policy
    (:func:`project_signature_policy`), discovered from *path*: for a job
    payload that is its nearest project, as for a free-standing payload (``job
    verify`` applies the workspace's policy to a job it selects in a workspace).
    A deep workspace verification follows only well-formed records, each into
    the live job of its key at its recorded placement, and reports a sealed
    job that does not resolve as an ``invalid`` job entry.

    :param path: The project root, workspace root, or job payload to verify.
    :param trusted_keys: Trust anchors to classify signers against.
    :param deep: Whether to recurse into every referenced child seal.
    :param content: Also verify job payload content against their sealed digest
        manifests (:func:`verify_job_seal`); a workspace root or job payload only.
    :return: The flat report of every verdict, with an overall ``ok``.
    :raises httk.workflow.errors.FormatError: If *path* is not inside any seal-able subject,
        or *content* is asked for a project root or a shallow workspace verification.
    :raises OSError: If a seal file cannot be read.
    """

    location = Path(path).expanduser().resolve()
    trusted = tuple(trusted_keys)
    if (location / PROJECT_DIRECTORY).is_dir():
        if content:
            raise FormatError(
                f"{location} is a project root; --content verifies workspaces and jobs, so run it on each workspace"
            )
        # The project level is core-owned: core seals a project's members and
        # verifies them through their registered handlers.
        from httk.core.project.sealing import verify_project

        return verify_project(location, trusted_keys=list(trusted), deep=deep)
    accepted = project_signature_policy(location)
    entries: list[dict[str, object]] = []
    if (location / WORKSPACE_DIRECTORY).is_dir():
        if content and not deep:
            raise FormatError(f"{location} is a workspace root; --content needs a deep verification")
        entries += _workspace_entries(
            Workspace(location), trusted_keys=trusted, accepted_algorithms=accepted, deep=deep, content=content
        )
    elif (location / "job.json").is_file():
        # A job seal lives in its payload, so a job verifies from its own
        # directory alone, inside a workspace or free-standing.
        definition = JobDefinition.from_path(location / "job.json")
        verification = verify_job_seal(location, trusted_keys=trusted, content=content, accepted_algorithms=accepted)
        entries.append(verification.as_entry("job", definition.job_key))
    else:
        raise FormatError(f"{location} is not a project, workspace, or job payload")
    ok = bool(entries) and all(bool(entry["valid"]) for entry in entries)
    return SealReport(tuple(entries), ok)

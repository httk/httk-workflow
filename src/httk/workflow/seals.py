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

A job seal is never rewritten. A sealed file moved out to another job (``job
new --input-move-from-job``) is recorded by a signed *release record* in the
payload's ``.httk-job/releases/`` directory (one record per path), which amends the seal: verification
accepts the file's absence while a valid record covers it.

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
verifiable. A version 1 workspace seal is upgraded in place by
:func:`upgrade_workspace_seal`; a version 1 job seal is not, and a release
against it is written as version 2, amending its ``body_sha256``.
"""

import errno
import hashlib
import json
import logging
import os
import re
import stat
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from itertools import islice
from pathlib import Path, PurePosixPath

# Version 2 seals need an httk-core that writes them. Every name a released httk-core lacks is imported inside
# this guard, so an older httk-core is named with its remedy rather than surfacing as a bare ImportError.
try:
    from httk.core.crypto import PublicKey, SignatureAlgorithmUnavailable, signature_algorithm_available
    from httk.core.digests import content_sha256_file, sha256_file, shake256_hex
    from httk.core.format_messages import missing_backend_message, require_document_version
    from httk.core.identity import local_public_keys
    from httk.core.project import accepted_signature_algorithms
    from httk.core.project.manifests import (
        _project_signer_keys,
        _refuse_unrelated_local_signers,
        resolve_trusted_keys,
    )
    from httk.core.project.sealing import (
        INVALID,
        UNVERIFIABLE,
        VALID_TRUSTED,
        VALID_UNKNOWN_KEY,
        Discrepancy,
        Seal,
        SealKey,
        SealKeys,
        SealReport,
        SealVerification,
        build_seal_body,
        default_project_keys,
        diff_records,
        normalize_trusted_keys,
        parse_seal,
        read_seal,
        resolve_seal_keys,
        resolve_signing_keys,
        seal_signers,
        seal_upgrade_provenance,
        sign_seal_body,
        signing_key,
        verify_seal,
        verify_seal_body,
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
    "default_project_keys",
    "default_workspace_keys",
    "is_job_sealed",
    "is_project_sealed",
    "is_workspace_sealed",
    "job_releases_path",
    "job_seal_digest",
    "job_seal_path",
    "project_seal_path",
    "project_signature_policy",
    "read_job_release",
    "read_job_releases",
    "read_seal",
    "record_job_release",
    "recorded_job_path",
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
    "upgrade_workspace_seal",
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
#: The largest job seal read from a (job-written) payload; version 2 records are about 1.8 times larger.
_SEAL_LIMIT = 32 * 1024 * 1024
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


def _resolve_refs(refs: Sequence[str], root: str | os.PathLike[str]) -> SealKeys:
    """Resolve seal-key refs one by one, so one unreadable key never costs the others.

    A ref that is unavailable — absent, of an algorithm this installation cannot
    sign with (logged by httk-core), or unreadable (logged here) — is a missing role.
    """

    keys: list[SealKey] = []
    missing: list[str] = []
    for ref in refs:
        try:
            keys.extend(resolve_signing_keys([ref], project_root=root).keys)
        except SealError:
            missing.append(_ref_role(ref))
        except (ValueError, OSError) as exc:
            _LOGGER.warning(
                "seal key %r cannot be read and will not sign: %s", ref, exc, extra={"context": "seal_key_unreadable"}
            )
            missing.append(_ref_role(ref))
    if not keys:
        raise SealError(f"no seal signing key could be resolved from {list(refs)}")
    return SealKeys(tuple(keys), tuple(missing))


def default_workspace_keys(workspace: Workspace, refs: Sequence[str] | None = None) -> SealKeys:
    """Resolve a workspace's signing keys from ``seal.keys`` or explicit *refs*.

    Each ref resolves on its own: one that is unavailable, cannot sign here, or
    is unreadable is a missing role (with a WARNING for the last two), and the
    others still sign.

    :param workspace: The workspace whose ``seal.keys`` setting is read.
    :param refs: Key refs to use instead of the setting, when given.
    :return: The resolved signing keys and the roles that could not be resolved.
    :raises httk.workflow.errors.SealError: If no key at all could be resolved.
    """

    if refs is None:
        setting = workspace.read_settings().get("seal.keys", "project,identity")
        refs = [item.strip() for item in str(setting).split(",") if item.strip()]
    return _resolve_refs(refs, workspace.root)


def tree_ledger_keys(root: str | os.PathLike[str]) -> tuple[SealKey, ...]:
    """Resolve the id-ledger signing keys for collecting a calculation tree.

    A tree has no workspace settings, so the default ``seal.keys`` refs of a
    workspace (``project,identity``) are used, with the ``project`` ref
    discovered from *root*. When no key resolves, the sweep runs without a
    ledger: this logs a warning and returns no keys.

    :param root: The swept tree.
    :return: The resolved signing keys, or ``()`` when none is available.
    """

    try:
        return _resolve_refs(("project", "identity"), root).keys
    except SealError as exc:
        _LOGGER.warning(
            "no signing key is available to seal an id ledger (%s); entry ids collected from %s are store-minted "
            "and will NOT be stable across rebuilds. Configure seal.keys, or pass --no-id-ledger to silence this.",
            exc,
            root,
        )
        return ()


def _signing_keys(keys: Sequence[SealKey], what: str) -> tuple[SealKey, ...]:
    """Keep the keys that can sign here; a malformed key or an unavailable algorithm is skipped with a WARNING."""

    usable: list[SealKey] = []
    for role, key in keys:
        try:
            algorithm = signing_key(key).algorithm
        except ValueError as exc:
            _LOGGER.warning("the %s key is malformed and does not sign %s: %s", role, what, exc)
            continue
        if not signature_algorithm_available(algorithm):
            message = missing_backend_message(algorithm, operation="signing with")
            _LOGGER.warning("the %s key does not sign %s: %s", role, what, message)
            continue
        usable.append((role, key))
    return tuple(usable)


def _signed_seal_bytes(
    kind: str,
    subject: Mapping[str, object],
    records: Sequence[dict[str, object]],
    keys: Sequence[SealKey],
    *,
    what: str,
) -> tuple[bytes, bool]:
    """Return the bytes of a version 2 seal signed by every key of *keys* that can sign here, and whether it is signed.

    Key problems never fail the seal: a key that cannot sign is left out with a
    WARNING, and with no key left the seal is unsigned (no signers).
    """

    signing = _signing_keys(keys, what)
    try:
        body = build_seal_body(kind, subject, records, format_version=_SEAL_VERSION, keys=signing)
        digest, signatures = sign_seal_body(body, signing, format_version=_SEAL_VERSION)
    except SignatureAlgorithmUnavailable as exc:
        _LOGGER.warning("%s cannot be signed here, so it is written unsigned: %s", what, exc)
        body = build_seal_body(kind, subject, records, format_version=_SEAL_VERSION)
        digest, signatures = sign_seal_body(body, (), format_version=_SEAL_VERSION)
    return json_bytes({**body, "body_shake256": digest, "signatures": signatures}) + b"\n", bool(signatures)


# -- job seals ---------------------------------------------------------------


def _job_seal_bytes(payload: str | os.PathLike[str]) -> bytes | None:
    """Read a payload's seal document without following a link or blocking.

    :param payload: The job payload directory.
    :return: The seal bytes, or ``None`` when the payload has no seal.
    :raises httk.workflow.errors.FormatError: If ``.httk-job`` or the seal is a symlink or special file,
        or the seal is oversized.
    """

    return _job_state_bytes(payload, _SEAL_NAME)


def _job_state_bytes(payload: str | os.PathLike[str], name: str) -> bytes | None:
    """Read one ``.httk-job`` document (the seal or the releases) without following a link or blocking."""

    try:
        state = _fs.open_dir_under(Path(payload), JOB_STATE_DIRECTORY)
    except FileNotFoundError:
        return None
    except _fs.UnsafePath as exc:
        raise FormatError(str(exc)) from exc
    try:
        return _fs.read_bounded(_fs.anchored(state, name), _SEAL_LIMIT, nonblock=True)
    except _fs.UnsafePath as exc:
        raise FormatError(str(exc)) from exc
    except OSError as exc:
        if exc.errno == errno.ENXIO:  # a socket: opening one fails rather than reaching the regular-file check
            raise FormatError(f"{Path(payload) / JOB_STATE_DIRECTORY / name} is not a regular file") from exc
        raise
    finally:
        os.close(state)


def _parse_job_seal(data: bytes, shown: Path) -> Seal:
    """Validate seal bytes read once, by their own format version."""

    return parse_seal(data, location=shown)


def job_seal_digest(payload: str | os.PathLike[str]) -> str | None:
    """Return the SHA-256 of a job's seal document, or ``None`` when it has none.

    :param payload: The job directory.
    :return: The hex digest, which ``state.json`` records as ``seal.sha256``.
    :raises httk.workflow.errors.FormatError: If the seal or ``.httk-job`` is a symlink or special file.
    """

    data = _job_seal_bytes(payload)
    return None if data is None else hashlib.sha256(data).hexdigest()


def _job_seal_digests(payload: str | os.PathLike[str]) -> tuple[str, str] | None:
    """Return the SHA-256 and SHAKE256 of a job's seal document, read once, or ``None`` when it has none."""

    data = _job_seal_bytes(payload)
    return None if data is None else (hashlib.sha256(data).hexdigest(), shake256_hex(data))


def seal_payload(
    payload: str | os.PathLike[str], *, job_id: str, job_key: str, keys: Sequence[SealKey], durable: bool
) -> tuple[str, bool]:
    """Compute and write the job seal of a quiescent payload directory, replacing any earlier copy.

    The seal is an ``httk-seal`` version 2 document whose records are
    :func:`httk.workflow.manifests.payload_file_records` with SHAKE256 digests.
    Key problems never fail it: a key that cannot sign here (malformed, or of an
    algorithm this installation cannot run) is left out with a WARNING, and
    without any key the seal is unsigned — its records and ``body_shake256``,
    with no signers and an empty ``signatures``.

    :param payload: The job directory (its processes are gone).
    :param job_id: The job UUID, the seal's subject.
    :param job_key: The job key, the seal's subject.
    :param keys: The signing keys; empty for an unsigned seal.
    :param durable: Fsync the written seal.
    :return: The SHA-256 of the written seal document and whether it is signed.
    :raises httk.workflow.errors.FormatError: If ``.httk-job`` is a symlink or not a directory.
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
    data, signed = _signed_seal_bytes("job", subject, records, keys, what=f"the seal of job {job_key}")
    _fs.write_file(_fs.loc(state / _SEAL_NAME), data, durable=durable)
    return hashlib.sha256(data).hexdigest(), signed


# -- signed bodies -----------------------------------------------------------


def _check_body(
    body_bytes: bytes, digest: str, signatures: Sequence[Mapping[str, object]], version: int
) -> SealVerification:
    """Check one signed body by its version; an unsigned body only needs its digest to match.

    The verdict is ``INVALID`` with the reason, ``UNVERIFIABLE`` when a
    signature's algorithm cannot be checked here, and valid otherwise (trust is
    not classified: no anchors are given). An unsigned body is valid with no signers.
    """

    if signatures:
        return verify_signed_body(body_bytes, digest, signatures, format_version=version)
    try:
        expected = sign_seal_body(json.loads(body_bytes), (), format_version=version)[0]
    except ValueError:
        # Version 2: signing with no keys is the body's own digest only when it binds no signers.
        return SealVerification(False, INVALID, "the body binds signers but carries no signature", (), (), ())
    if expected != digest:
        return SealVerification(False, INVALID, "the body does not match its recorded digest", (), (), ())
    return SealVerification(True, VALID_UNKNOWN_KEY, "unsigned", (), (), ())


def _seal_integrity(seal: Seal) -> tuple[str | None, str | None]:
    """Return why a seal is invalid, and why its signatures cannot be checked here; ``(None, None)`` when usable.

    A usable seal's recorded body digest matches its body and every signature it
    carries verifies (an unsigned seal needs only the digest); trust in the
    signers is not checked.
    """

    verification = _check_body(seal.body_bytes, seal.body_digest, seal.signatures, seal.format_version)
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

    @property
    def body_digest(self) -> str:
        """The recorded body digest of this record's version, ``body_sha256`` or ``body_shake256``."""

        return self.body_shake256 if self.version >= 2 else self.body_sha256

    def as_mapping(self) -> dict[str, object]:
        """Return the record document as it is stored.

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


def _read_release(directory: int, name: str, payload: str | os.PathLike[str]) -> Release | None:
    """Read one record file below the open release directory; ``None`` when absent, unsafe or malformed (warned)."""

    try:
        data = _fs.read_bounded(_fs.anchored(directory, name), _RELEASE_LIMIT, nonblock=True)
        if data is None:
            return None
        release = _parse_release(json.loads(data), f"the release record {name}")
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
    seal: Seal, *, path: str, size: int, sha256: str, released_to: Mapping[str, str], keys: Sequence[SealKey]
) -> tuple[Release, bytes]:
    """Sign one version 2 release body amending *seal* and return the record with its stored bytes.

    The record amends the seal's body digest of the seal's own version, and
    carries the file's ``shake256`` when the seal records one.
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
    signing = _signing_keys(keys, f"the release record of {path}")
    body["signers"] = seal_signers(signing)
    digest, signatures = sign_seal_body(body, signing, format_version=2)
    document = {
        "format": _RELEASE_FORMAT,
        "version": 2,
        "body": body,
        "body_shake256": digest,
        "signatures": signatures,
    }
    return _parse_release(document), json_bytes(document) + b"\n"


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
    and a record whose file is still in place changes nothing. The seal itself
    is never rewritten, so workspace and project seals binding its digest stay
    valid. The record is always written as version 2, also against a version 1
    seal, whose ``body_sha256`` it then amends.

    :param workspace: The workspace holding the job (its durability setting is used).
    :param payload: The sealed job's payload directory.
    :param path: The payload-relative path of the released file.
    :param size: The file size, as the seal records it.
    :param sha256: The file's SHA-256, as the seal records it.
    :param released_to: ``{"job_key", "path"}``: the receiving job and the file's payload-relative path there.
    :param keys: The signing keys; empty for an unsigned record, exactly as for a seal.
    :param seal: The job's seal, already validated by the caller; read from the payload when not given.
    :param replace: Replace the path's record (a stale one, or one naming another key) in one rename.
    :return: The created record.
    :raises FileExistsError: If the path already has a release record (it is released or being moved).
    :raises httk.workflow.errors.FormatError: If the job has no seal, its seal or release directory is unusable,
        or a version 2 seal does not record the file's SHAKE256.
    """

    if seal is None:
        data = _job_seal_bytes(payload)
        if data is None:
            raise FormatError(f"{payload} has no seal to amend")
        try:
            seal = _parse_job_seal(data, job_seal_path(payload))
        except ValueError as exc:
            raise FormatError(str(exc)) from exc
    release, data = _release_document(seal, path=path, size=size, sha256=sha256, released_to=released_to, keys=keys)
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


def _trust_anchors(path: str | os.PathLike[str], explicit: Sequence[str] = ()) -> tuple[str, ...]:
    """Return the default trust anchors of the tree holding *path*.

    These are the enclosing project's pinned keys, every *explicit* anchor, and
    the local identities' public keys, so a tree sealed by its own project or
    its own operator verifies as trusted without naming a key. The project's
    accepted-algorithm policy is not applied here: every verification applies
    it (:func:`project_signature_policy`).

    :param path: A path inside the tree, from which the project is discovered.
    :param explicit: Explicit anchors: keys, ``sha256:`` fingerprints or ``*.pub`` files.
    :return: The trust anchors, unique, in stable order.
    :raises LegacyProjectError: If *path* is inside a legacy project.
    :raises ValueError: If an explicit anchor cannot be canonicalized.
    """

    project = discover_project(Path(path))
    trusted = list(resolve_trusted_keys(project, trusted_keys=explicit))
    trusted += [key for key in local_public_keys() if key not in trusted]
    return tuple(trusted)


#: The trust anchors and the accepted-algorithm policy release records are authorized under.
type _Anchors = tuple[tuple[str, ...], Collection[str] | None]


def _tree_anchors(path: str | os.PathLike[str]) -> _Anchors:
    """Return the default trust anchors of the tree holding *path* and its project's policy (:func:`_trust_anchors`).

    Inside a legacy project, whose keys and policy are not read, these are the local identity keys and no policy.
    """

    try:
        return _trust_anchors(path), project_signature_policy(path)
    except LegacyProjectError:
        return tuple(local_public_keys()), None


def _seal_release_keys(
    seal: Seal, trusted_keys: Collection[str], accepted_algorithms: Collection[str] | None = None
) -> frozenset[str] | None:
    """Return the key texts whose signature on a release record counts against *seal*; ``None`` when it is unsigned.

    The candidates are, for a version 2 seal, its bound signers while its body
    digest matches, and for a version 1 seal (whose signature list lies outside
    its body) the keys of its signatures while they all verify. When some
    candidate is trusted — anchored by *trusted_keys*, of an algorithm
    *accepted_algorithms* accepts (when given) — only the trusted candidates
    authorize, so neither a signer appended to a version 1 list nor a signer of
    an algorithm the policy refuses can excuse a missing file of a trusted seal.
    Otherwise every candidate authorizes: the seal is then not trusted anyway.

    A signer whose key text this httk cannot read (an algorithm it does not
    know) stays a candidate as its opaque text, matched exactly. It is never
    trusted, but a release record it signed is still recognized as its; such a
    record is usable only by its digests, as its signature cannot be checked here.
    """

    if not seal.signatures and not seal.signers:
        return None
    if _seal_integrity(seal)[0] is not None:
        return frozenset()
    texts = [item.get("key") for item in (seal.signers if seal.format_version >= 2 else seal.signatures)]
    candidates: set[PublicKey] = set()
    opaque: set[str] = set()
    for text in texts:
        if (key := _public_key_or_none(text)) is not None:
            candidates.add(key)
        elif isinstance(text, str):
            opaque.add(text)
    anchors = normalize_trusted_keys(trusted_keys)
    trusted = {
        key.text
        for key in candidates
        if (key.text in anchors or key.fingerprint in anchors)
        and (accepted_algorithms is None or key.algorithm in accepted_algorithms)
    }
    return frozenset(trusted or {key.text for key in candidates} | opaque)


def _public_key_or_none(text: object) -> PublicKey | None:
    """Parse one recorded key text, or ``None`` when it is not a key this httk reads."""

    try:
        return PublicKey.from_text(canonical_public_key(str(text)))
    except ValueError:
        return None


def _release_signers(release: Release) -> tuple[str | None, frozenset[str], frozenset[str]]:
    """Return why a record is invalid, the keys whose signature on it verified, and those not checkable here."""

    verification = _check_body(json_bytes(release.body), release.body_digest, release.signatures, release.version)
    if verification.verdict == INVALID:
        return verification.reason, frozenset(), frozenset()
    verified: set[str] = set()
    unchecked: set[str] = set()
    for signature in release.signatures:
        text = str(signature.get("key"))
        key = _public_key_or_none(text)
        if key is None:
            unchecked.add(text)
            continue
        (verified if key.fingerprint in verification.signers else unchecked).add(key.text)
    return None, frozenset(verified), frozenset(unchecked)


def _job_releases(
    payload: str | os.PathLike[str], seal: Seal, paths: Iterable[str], anchors: Callable[[], _Anchors]
) -> tuple[dict[str, Release], dict[str, Release]]:
    """Return the valid release records of the missing files *paths*, and those valid but not checkable here.

    A record is checkable only when every signature it carries could be
    checked: one unchecked signature keeps it out of the valid records even
    when an authorized one verified. *anchors* is called only when a record
    is consulted.
    """

    recorded = {str(record.get("path")): record for record in seal.records if record.get("type") == "file"}
    wanted = [
        path
        for path in dict.fromkeys(paths)
        if path in recorded and not os.path.lexists(Path(payload).joinpath(*PurePosixPath(path).parts))
    ]
    if not wanted:
        return {}, {}
    authorities = _seal_release_keys(seal, *anchors())
    valid: dict[str, Release] = {}
    unchecked: dict[str, Release] = {}
    for path in wanted:
        release = read_job_release(payload, path)
        if release is None:
            continue
        record = recorded[path]
        problem, verified, unverified = _release_signers(release)
        if problem is None and authorities is not None and not (verified | unverified) & authorities:
            problem = "no key that signed the seal signed it"
        if problem is None and release.amends != seal.body_digest:
            problem = "it amends another seal"
        elif problem is None and (record.get("sha256"), record.get("size"), record.get("shake256")) != (
            release.sha256,
            release.size,
            release.shake256,
        ):
            problem = "it does not match the sealed file"
        if problem is not None:
            _LOGGER.info("%s: the release record of %s is not valid: %s", payload, path, problem)
            continue
        (unchecked if unverified else valid)[path] = release
    return valid, unchecked


def valid_job_releases(
    payload: str | os.PathLike[str],
    seal: Seal,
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
    its body digest checks, it amends exactly *seal* (``amends`` is the seal's
    body digest of its own version), and its ``sha256``, ``size`` and, against
    a version 2 seal, ``shake256`` are those *seal* records for the path.
    Against a signed seal it must also carry a verifying signature by an
    authorized key, and every other signature it carries must verify. The
    candidates are the keys bound into a version 2 seal's ``signers``, or the
    keys whose signatures verify on a version 1 seal; when some candidate is
    trusted (anchored by *trusted_keys*, of an algorithm *accepted_algorithms*
    accepts), only the trusted ones authorize. A bound signer of an algorithm
    this httk does not know is a candidate by its exact key text, never
    trusted; a record it signed is one with a signature not checkable here.
    Against an unsigned seal an unsigned record is accepted. A record whose
    file is present in the payload covers nothing, so a stale record (a move
    that never happened) changes nothing.

    :param payload: The job payload directory.
    :param seal: The job's seal.
    :param paths: The payload-relative paths to look up, normally the sealed files that are missing.
    :param trusted_keys: Trust anchors that select the authorizing signers; ``None`` for the default anchors of
        the tree holding *anchor_root* (its project's pinned keys and the local identity keys) under its
        project's accepted-algorithm policy, resolved only when a record is consulted.
    :param accepted_algorithms: The algorithms whose signers may count as trusted, or ``None`` for all;
        ignored when *trusted_keys* is ``None``.
    :param unverifiable: Also return records carrying a signature whose algorithm this installation cannot
        check (with a WARNING): they are used by their digests.
    :param anchor_root: Where the default anchors and policy are resolved from: the root of the workspace that
        manages the job, so they are the ones ``workspace verify`` applies, or ``None`` for *payload* itself
        (a free-standing payload, whose nearest project is used). Ignored unless *trusted_keys* is ``None``.
    :return: The valid records by released path.
    """

    def anchors() -> _Anchors:
        if trusted_keys is None:
            return _tree_anchors(payload if anchor_root is None else anchor_root)
        return tuple(trusted_keys), accepted_algorithms

    valid, unchecked = _job_releases(payload, seal, paths, anchors)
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
        except SealError:
            keys = None
    subject = {"workspace_id": workspace.workspace_id, "unsealed_jobs": len(unsealed)}
    signing = () if keys is None else keys.keys
    data, _signed = _signed_seal_bytes("workspace", subject, records, signing, what="the workspace seal")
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


def _canonical_or_none(value: object) -> str | None:
    """Return the canonical text of one recorded key, or ``None`` when it is not a key."""

    try:
        return canonical_public_key(str(value))
    except ValueError:
        return None


def _continuity_keys(workspace: Workspace, old: Seal) -> tuple[SealKey, ...]:
    """Resolve the keys that continue an old workspace seal's signers, by core's rule for project seals.

    The project key signs when the old seal carried a project-role signature by
    a key of the enclosing project: a pinned one, or the key of its current or
    a retired seed (read through core's protected, pin-checked reader). The
    operator's default identity signs only when a local identity key itself
    signed the old seal (by key text, whatever its role), and no key that is a
    local identity key signs otherwise, so an identity never signs content that
    no local identity signed. Trust anchors establish validity, never continuity.
    """

    try:
        project = discover_project(workspace.root)
    except LegacyProjectError:
        project = None
    project_keys = set() if project is None else _project_signer_keys(project, read_project(project))
    old_signers = {key for key in (_canonical_or_none(item.get("key")) for item in old.signatures) if key is not None}
    refs: list[str] = []
    if any(
        item.get("role") == "project" and _canonical_or_none(item.get("key")) in project_keys for item in old.signatures
    ):
        refs.append("project")
    if old_signers & set(local_public_keys()):
        refs.append("identity")
    if not refs:
        raise SealError(
            "no signer of the old workspace seal is a project key or a local identity, so nothing here may re-sign it"
        )
    try:
        resolved = _resolve_refs(refs, workspace.root)
    except SealError:
        resolved = SealKeys((), tuple(refs))
    if resolved.missing_roles:
        raise SealError(
            f"cannot resolve the {', '.join(resolved.missing_roles)} key that signed the old workspace seal"
        )
    try:
        _refuse_unrelated_local_signers(
            [signing_key(key).public_key.text for _role, key in resolved.keys], old_signers, "workspace seal"
        )
    except ValueError as exc:
        raise SealError(str(exc)) from exc
    return resolved.keys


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


def _upgraded_workspace_records(workspace: Workspace, old: Seal) -> list[dict[str, object]]:
    """Return a version 1 workspace seal's records with ``seal_shake256``, each job seal read once.

    The old seal must be well formed (unique records of the version 1 layout
    and a complete subject naming this workspace), and the workspace must hold
    exactly the recorded jobs, each with the seal bytes whose SHA-256 is recorded.
    """

    if (problem := _workspace_subject_problem(workspace, old)) is not None:
        raise SealError(problem)
    present = _live_jobs(workspace)
    records: list[dict[str, object]] = []
    seen: set[str] = set()
    for record in old.records:
        job_key, sha256 = str(record["job_key"]), record["seal_sha256"]
        seen.add(job_key)
        ref = _live_job(record, present)
        if ref is None:
            raise SealError(f"job {job_key} that the workspace seal records is gone; verify the workspace")
        try:
            data = _job_seal_bytes(ref.path)
        except FormatError as exc:
            raise SealError(f"the seal of job {job_key} is unusable: {exc}; verify the workspace") from exc
        if (None if data is None else hashlib.sha256(data).hexdigest()) != sha256:
            raise SealError(f"job {job_key} no longer matches the workspace seal; verify the workspace")
        records.append({**record, "seal_shake256": None if data is None else shake256_hex(data)})
    if set(present) != seen:
        raise SealError(
            "the workspace holds jobs its seal does not record; verify it, and seal it anew (unseal, seal) to "
            "snapshot them"
        )
    return records


def upgrade_workspace_seal(workspace: Workspace, *, trusted_keys: Iterable[str]) -> bool:
    """Upgrade a version 1 workspace seal to version 2, rebuilt from its own verified content.

    Only the workspace seal is rewritten; job seals are never rewritten. The
    old seal must verify ``valid_trusted`` against *trusted_keys* under the
    enclosing project's accepted-algorithm policy, and the workspace must hold
    exactly the recorded jobs. Each recorded job seal is read once: its SHA-256
    must equal the recorded ``seal_sha256``, and the new seal records its
    ``seal_shake256`` too. The new seal keeps the old subject and records, is
    signed by the keys that continue the old signers (the project key for a
    project signature, the operator's default identity only when a local
    identity signed), records the old seal as ``upgraded_from``, replaces it
    atomically, and is verified after writing; the old seal is restored when
    that fails. A version 2 seal is left alone.

    :param workspace: The workspace whose seal to upgrade.
    :param trusted_keys: The trust anchors the old seal must verify against: canonical keys or
        ``sha256:`` fingerprints (``httk.core.project.manifests.resolve_trusted_keys`` resolves files).
    :return: Whether the seal was rewritten.
    :raises httk.workflow.errors.SealError: If the workspace is unsealed, the seal is not a trusted, well-formed
        seal of this workspace, the workspace changed since it was sealed, no key continues its signers, or the
        upgraded seal does not verify.
    """

    path = workspace_seal_path(workspace)
    try:
        old_data = path.read_bytes()
    except FileNotFoundError as exc:
        raise SealError(f"workspace {workspace.workspace_id} is not sealed") from exc
    try:
        old = parse_seal(old_data, location=path)
    except ValueError as exc:
        raise SealError(str(exc)) from exc
    if old.format_version >= _SEAL_VERSION:
        return False
    if not old.signatures:
        # Nothing vouches for an unsigned seal's content, so nothing may re-sign it: only a new snapshot helps.
        raise SealError(
            "the workspace seal is unsigned, so it cannot be upgraded: seal the workspace anew with "
            "`httk workspace unseal` and then `httk workspace seal` (unseal its project first when it is sealed)"
        )
    trusted = tuple(trusted_keys)
    accepted = project_signature_policy(workspace.root)
    base = verify_seal_body(old, trusted_keys=trusted, accepted_algorithms=accepted)
    if base.verdict != VALID_TRUSTED:
        remedy = (
            "name a key you trust with --trusted-key"
            if base.verdict == VALID_UNKNOWN_KEY
            else "verify the workspace (`httk workspace verify`)"
        )
        raise SealError(
            f"the workspace seal does not verify as trusted ({base.verdict}: {base.reason}); only a valid_trusted "
            f"seal is upgraded: {remedy}"
        )
    records = _upgraded_workspace_records(workspace, old)
    keys = _continuity_keys(workspace, old)
    body = build_seal_body(
        old.kind,
        old.subject,
        records,
        format_version=_SEAL_VERSION,
        keys=keys,
        upgraded_from=seal_upgrade_provenance(old),
    )
    digest, signatures = sign_seal_body(body, keys, format_version=_SEAL_VERSION)
    _fs.write_file(
        _fs.loc(path), json_bytes({**body, "body_shake256": digest, "signatures": signatures}) + b"\n", durable=True
    )
    signer_keys = [signing_key(key).public_key.text for _role, key in keys]
    check = verify_workspace_seal(workspace, trusted_keys=[*trusted, *signer_keys], accepted_algorithms=accepted)
    if check.verdict != VALID_TRUSTED or check.discrepancies:
        _fs.write_file(_fs.loc(path), old_data, durable=True)
        raise SealError(
            f"the upgraded workspace seal does not verify ({check.verdict}: {check.reason}); the old seal was restored"
        )
    return True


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
) -> SealVerification:
    """Verify a job seal's signature and that it still describes the payload.

    Verification needs only the payload directory, so it works the same for a
    job inside a workspace and for a free-standing job directory. A sealed
    file that is missing because it was moved to another job is not a
    discrepancy while a valid release record covers it (:func:`valid_job_releases`,
    authorized under *trusted_keys* and *accepted_algorithms*); one covered by
    a record carrying any signature that cannot be checked here makes an
    otherwise valid verdict ``unverifiable``. The seal must be a ``job`` seal
    naming the job its ``job.json`` defines, with one record per path.

    With *content*, every sealed digest manifest
    (:data:`httk.workflow.runtime_utils.DIGEST_MANIFEST_NAME`) is checked too: every
    existing form of each file it names, compressed by any registered codec or
    not, must decompress to the recorded digest (``content_missing``,
    ``content_mismatch``; a malformed manifest is ``invalid``). When all do, the
    changed, added or absent forms are reported as one ``reencoded``, which does
    not invalidate the seal.

    :param payload: The job payload directory.
    :param trusted_keys: Trust anchors to classify the signers against.
    :param expected_roles: Signing roles the seal is expected to carry.
    :param content: Also verify the content digests of the sealed digest manifests.
    :param accepted_algorithms: The algorithms whose signers may count as trusted (the project's
        :func:`project_signature_policy`), or ``None`` for all.
    :return: The verdict, including any payload discrepancies; a symlinked or
        special ``.httk-job`` or ``seal.json`` is an ``invalid`` discrepancy.
    """

    payload = Path(payload)
    trusted = tuple(trusted_keys)
    expected = tuple(expected_roles)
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
    seal = _parse_job_seal(data, path)
    # verify_seal's signature check, on the seal read once through the descriptor.
    base = verify_seal_body(
        seal, trusted_keys=trusted, expected_roles=expected, accepted_algorithms=accepted_algorithms
    )
    if (problem := _job_subject_problem(seal, payload)) is not None:
        base = replace(base, valid=False, verdict=INVALID, reason=problem)
    actual = payload_file_records(payload, shake256=seal.format_version >= 2)
    discrepancies = diff_records(list(seal.records), actual)
    if any(item.kind == "missing" for item in discrepancies):
        # A file moved out to another job is covered by a valid release record, not missing.
        missing = [item.path for item in discrepancies if item.kind == "missing"]
        released, unchecked = _job_releases(payload, seal, missing, lambda: (trusted, accepted_algorithms))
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
    seal: Seal,
    live: Mapping[str, tuple[JobRef, PurePosixPath]],
    *,
    trusted_keys: Iterable[str],
    expected_roles: Iterable[str],
    accepted_algorithms: Collection[str] | None,
) -> tuple[SealVerification, bool]:
    """Verify one read workspace seal against the live jobs *live*; also return whether its records are well formed.

    A seal that fails subject validation is ``invalid`` without any record diff: its records are not traversed.
    """

    base = verify_seal_body(
        seal, trusted_keys=trusted_keys, expected_roles=expected_roles, accepted_algorithms=accepted_algorithms
    )
    if (problem := _workspace_subject_problem(workspace, seal)) is not None:
        return replace(base, valid=False, verdict=INVALID, reason=problem), False
    return _combine(base, _workspace_discrepancies(seal, live)), True


def verify_workspace_seal(
    workspace: Workspace,
    *,
    trusted_keys: Iterable[str] = (),
    expected_roles: Iterable[str] = (),
    accepted_algorithms: Collection[str] | None = None,
) -> SealVerification:
    """Verify a workspace seal's signature and every job's seal digest.

    A version 2 seal pins each job seal by both its SHA-256 and its SHAKE256,
    which are taken from one read. The seal must be a ``workspace`` seal naming
    this workspace, counting the jobs it records without a seal, with one
    well-formed record per job key whose ``job_id`` is its key's; otherwise it
    is ``invalid`` and its records are not compared. Each recorded job must be
    present (else ``missing_job``) at its recorded placement (else
    ``misplaced``), with the recorded seal digests (else ``missing`` or
    ``mismatch``); a job present but not recorded is ``unsealed``.

    :param workspace: The workspace to verify.
    :param trusted_keys: Trust anchors to classify the signers against.
    :param expected_roles: Signing roles the seal is expected to carry.
    :param accepted_algorithms: The algorithms whose signers may count as trusted (the project's
        :func:`project_signature_policy`), or ``None`` for all.
    :return: The verdict, including jobs that disagree with the seal.
    """

    if not is_workspace_sealed(workspace):
        return SealVerification(False, INVALID, "not sealed", (), tuple(expected_roles), ())
    seal = read_seal(workspace_seal_path(workspace))
    verification, _wellformed = _verify_workspace(
        workspace,
        seal,
        _live_jobs(workspace),
        trusted_keys=trusted_keys,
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
    seal = read_seal(workspace_seal_path(workspace))
    live = _live_jobs(workspace)
    verification, wellformed = _verify_workspace(
        workspace,
        seal,
        live,
        trusted_keys=trusted_keys,
        expected_roles=(),
        accepted_algorithms=accepted_algorithms,
    )
    entries = [verification.as_entry("workspace", workspace.workspace_id)]
    if not deep or not wellformed:
        return entries
    for record in seal.records:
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
            job = verify_job_seal(
                ref.path, trusted_keys=trusted_keys, content=content, accepted_algorithms=accepted_algorithms
            )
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

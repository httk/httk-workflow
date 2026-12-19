"""Deterministic signed project manifests, and the read-only verification of legacy *httk* 1.x manifests.

Version 2 and newer manifests are core's (:mod:`httk.core.project.manifests`).
A legacy ``ht.project/manifest.bz2`` is told apart by its own content — bz2
text whose first line is a base64 Ed25519 key, not a JSON header — never by a
failed core read or a missing newer manifest, and it is Ed25519 only.
"""

import base64
import bz2
import os
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path

from httk.core.crypto import ed25519_verify
from httk.core.digests import sha256_file
from httk.core.project import LegacyProjectError
from httk.core.project.manifests import (
    INVALID,
    VALID_UNKNOWN_KEY,
    ManifestVerification,
    resolve_trusted_keys,
    verdict_for_key,
)
from httk.core.project.manifests import verify_manifest as _core_verify_manifest
from httk.core.records import file_records

from . import _death, _kernel
from .models import TRANSFER_DIRECTORY, is_payload_private
from .projects import (
    PROJECT_DIRECTORY,
    discover_project,
    format_public_key,
)
from .workspace import Workspace

__all__ = [
    "ManifestVerification",
    "is_legacy_manifest",
    "payload_file_records",
    "require_quiescent_workspace",
    "verify_legacy_manifest",
    "verify_manifest",
    "workspace_maintenance_guard",
]

#: Owner-written entries at a job's root that no payload record covers (besides the runner-private ones).
_UNRECORDED = frozenset({TRANSFER_DIRECTORY, "state.json", "seal.json"})


def payload_file_records(root: Path, *, shake256: bool = False) -> list[dict[str, object]]:
    """Return the deterministic records of one job payload, minus runner scratch and owner documents.

    The runner-private entries (``attempts/``, ``logs/``, ``.httk-job/``), the
    transfer envelope, the owner's ``state.json`` and a root ``seal.json`` are
    excluded from every seal record exactly as they are from a transfer payload
    digest, so committing an outcome, or moving the job out of its workspace
    and back, never changes a sealed payload's records.

    :param root: The job directory.
    :param shake256: Whether file records also carry their SHAKE256 digest, as version 2 seals record them.
    :return: The file records.
    """

    base = Path(root)
    return file_records(
        base,
        skip=lambda entry: entry.parent == base and (is_payload_private(entry.name) or entry.name in _UNRECORDED),
        shake256=shake256,
    )


def require_quiescent_workspace(workspace: Workspace) -> None:
    """Refuse while any owner of the workspace is not proven dead; read-only, holds nothing.

    A closed owner leaves no ``owners/<id>/``; a dead one is reclaimed by
    ``httk workspace gc``. The check is a snapshot: an owner registering
    afterwards is not fenced, which suits manifests and project snapshots of a
    workspace nobody is running.

    :param workspace: The workspace.
    :raises ValueError: If an owner is alive or its death cannot be proven.
    """

    scheduler, here = _death.SchedulerQueries(), _death.process_identity()
    busy = [
        record.owner_id
        for record in _kernel.list_owners(workspace)
        if _death.probe(record.path, visibility_deadline=0.0, scheduler=scheduler, here=here)[0]
        is not _death.Liveness.DEAD
    ]
    if busy:
        raise ValueError(f"manifest requires a quiescent workspace; owners not proven dead: {', '.join(busy)}")


@contextmanager
def workspace_maintenance_guard(workspace: Workspace) -> Iterator[None]:
    """Run :func:`require_quiescent_workspace` before the guarded work (no lock is held).

    :param workspace: The workspace.
    :return: A context manager.
    :raises ValueError: If an owner is alive or its death cannot be proven.
    """

    require_quiescent_workspace(workspace)
    yield


def _legacy_file_digest(path: Path) -> str:
    return sha256_file(path)


#: A legacy manifest is signed with an Ed25519 key, always 32 bytes.
_LEGACY_KEY_BYTES = 32


def _legacy_public_key(path: Path) -> str | None:
    """Return the Ed25519 public key one legacy manifest names, when it is readable."""

    try:
        raw = bz2.decompress(path.read_bytes())
        key = base64.b64decode(raw.splitlines()[0].strip(), validate=True)
    except (OSError, EOFError, IndexError, ValueError):
        return None
    return format_public_key(key) if len(key) == _LEGACY_KEY_BYTES else None


def is_legacy_manifest(path: Path) -> bool:
    """Return whether *path* holds a legacy *httk* 1.x manifest, by its own content.

    A legacy manifest is bz2-compressed text whose first line is a base64 key;
    every newer manifest starts with a JSON header object.

    :param path: The manifest file.
    :return: Whether it decompresses to a document that does not start with a JSON object.
    """

    try:
        raw = bz2.decompress(path.read_bytes())
    except (OSError, EOFError, ValueError):
        return False
    return bool(raw) and not raw.lstrip().startswith(b"{")


def verify_legacy_manifest(root: Path, path: Path) -> bool:
    """Verify a legacy manifest without modifying its project tree.

    :param root: Locate the tree the manifest should describe.
    :param path: Locate the legacy manifest to verify.
    :return: Whether the legacy tree records and signature verify.
    """

    try:
        raw = bz2.decompress(path.read_bytes())
    except (OSError, EOFError):
        return False
    lines = raw.splitlines(keepends=True)
    try:
        first_blank = lines.index(b"\n")
        second_blank = lines.index(b"\n", first_blank + 1)
    except ValueError:
        return False
    if first_blank == 0 or second_blank + 1 >= len(lines):
        return False
    signed = b"".join(lines[: first_blank + 1] + lines[first_blank + 1 : second_blank])
    try:
        public_key = base64.b64decode(lines[0].strip(), validate=True)
        signature = base64.b64decode(lines[second_blank + 1].strip(), validate=True)
    except ValueError:
        return False
    if len(public_key) != _LEGACY_KEY_BYTES or not ed25519_verify(public_key, signed, signature):
        return False
    for line in lines[first_blank + 1 : second_blank]:
        try:
            digest, relative_bytes = line.rstrip(b"\n").split(b" ", 1)
            relative = relative_bytes.decode("utf-8")
        except (ValueError, UnicodeError):
            return False
        target = root / relative.rstrip("/")
        manifest_target = target / "ht.manifest.bz2" if relative.endswith("/") else target
        if not manifest_target.is_file() or _legacy_file_digest(manifest_target) != digest.decode("ascii"):
            return False
        if relative.endswith("/") and not verify_legacy_manifest(target, manifest_target):
            return False
    return True


def _verify_legacy(
    root: Path, path: Path, trusted: Sequence[str], accepted: Sequence[str] | None = None
) -> ManifestVerification:
    """Verify a legacy (Ed25519-only) manifest and classify the identity that signed it under *accepted*."""

    public_key = _legacy_public_key(path)
    if not verify_legacy_manifest(root, path):
        return ManifestVerification(
            INVALID,
            "the legacy manifest does not verify against this tree",
            path,
            "legacy",
            public_key,
            tuple(trusted),
        )
    if public_key is None:
        return ManifestVerification(
            VALID_UNKNOWN_KEY,
            "the legacy manifest verifies, but its signing key could not be read back",
            path,
            "legacy",
            None,
            tuple(trusted),
        )
    return verdict_for_key(public_key, trusted, manifest=path, manifest_format="legacy", accepted_algorithms=accepted)


def verify_manifest(
    project: str | os.PathLike[str] | None = None,
    *,
    manifest: str | os.PathLike[str] | None = None,
    trusted_keys: Sequence[str | os.PathLike[str]] | None = None,
) -> ManifestVerification:
    """Verify a project manifest, dispatching on the manifest's own format, against its trust anchors.

    The trust anchor is the key pinned in ``project.json`` — never the key the
    manifest being verified names in its own header — plus any key passed in
    *trusted_keys*, as a recorded value or as the path of a ``*.pub`` file. A
    version 2 or newer manifest is verified by httk-core. A legacy *httk* 1.x
    manifest (:func:`is_legacy_manifest`) is verified read-only: the default
    one of a v1 ``ht.project``, or one named by *manifest* in a v2 project,
    where the project's accepted-algorithm policy applies to its Ed25519 signer.
    A v2 project's default is always its own manifest: a missing one never
    falls back to a legacy manifest.

    :param project: Locate the project to discover and verify.
    :param manifest: Select a manifest path instead of the project default.
    :param trusted_keys: Add explicit trust anchors to the project keys.
    :return: The detailed verification verdict.
    :raises ValueError: If no project or usable manifest exists.
    :raises FileNotFoundError: If the selected manifest file is absent.
    """

    supplied = Path(project).expanduser().resolve() if project is not None else Path.cwd().resolve()
    try:
        v2_root = discover_project(supplied)
    except LegacyProjectError as error:
        # A v1 ht.project has a read-only legacy verification path here.
        path = (
            Path(manifest).expanduser().resolve()
            if manifest is not None
            else error.root / "ht.project" / "manifest.bz2"
        )
        if not path.is_file():
            raise ValueError(f"the v1 project at {error.root} has no manifest to verify: {path}") from error
        return _verify_legacy(error.root, path, resolve_trusted_keys(None, trusted_keys=trusted_keys))
    if v2_root is None:
        raise ValueError("no v2 or legacy httk project exists at or above the working directory")
    if manifest is None:
        default = v2_root / PROJECT_DIRECTORY / "manifest.jsonl.bz2"
        legacy = v2_root / "ht.project" / "manifest.bz2"
        if not default.is_file() and legacy.is_file():
            raise ValueError(
                f"the project at {v2_root} has no {PROJECT_DIRECTORY}/manifest.jsonl.bz2; its legacy manifest is "
                f"verified only when named: --manifest {legacy}"
            )
        return _core_verify_manifest(v2_root, trusted_keys=trusted_keys)
    path = Path(manifest).expanduser().resolve()
    if is_legacy_manifest(path):
        # Lazy (seals imports this module): seals also names an httk-core too old for the policy.
        from .seals import project_signature_policy

        trusted = resolve_trusted_keys(v2_root, trusted_keys=trusted_keys)
        return _verify_legacy(v2_root, path, trusted, project_signature_policy(v2_root))
    return _core_verify_manifest(v2_root, manifest=path, trusted_keys=trusted_keys)

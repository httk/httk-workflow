"""The workflow-workspace project-member handler.

Core owns the project verbs — seal, manifest, repair, verify, upgrade — and
delegates a member's internals to the handler its kind registers (see
:mod:`httk.core.project.members`). A *workflow workspace* is one member kind;
this module is what core calls to seal it, exclude its scratch from a project
manifest, verify it, check its health, and bring its signed documents up to
date (``httk project upgrade``), all through :func:`handler`. A workspace
outside any project is upgraded alone, as a standalone member.
"""

import bz2
import contextlib
import functools
import hashlib
import json
import os
import re
import stat
from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager
from dataclasses import replace
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from httk.core.project.layers import LayeredDocument, LayeredVerification
    from httk.core.project.sealing import LayeredSeal, SealVerification
    from httk.core.project.upgrade import UpgradeContext, UpgradeItem

    from ._kernel import JobRef
    from .seals import Release, _Anchors
    from .workspace import Workspace

__all__ = ["handler"]


def handler() -> "WorkspaceMemberHandler":
    """Return the workspace project-member handler.

    Core resolves the registered ``"module:callable"`` reference and calls it
    with no arguments to build the handler, so importing this module is deferred
    until a workspace member is actually acted on.

    :return: The workspace member handler.
    """

    return WorkspaceMemberHandler()


class WorkspaceMemberHandler:
    """Implement :class:`httk.core.project.members.ProjectMemberHandler` for a workspace.

    It also provides the upgrade capabilities
    :class:`~httk.core.project.upgrade.ProjectMemberUpgrade`,
    :class:`~httk.core.project.upgrade.ProjectMemberRoot` and
    :class:`~httk.core.project.upgrade.ProjectMemberDiscovery`.
    """

    def __init__(self) -> None:
        # The jobs the last plan_upgrade walked, by job key, so apply_upgrade need not walk them again.
        self._jobs: dict[str, tuple[JobRef, PurePosixPath]] = {}

    def manifest_exclusions(self, project_root: Path, member_relpath: str) -> tuple[str, ...]:
        """Return this workspace's exclusions: its whole subtree and any external postprocess root.

        The patterns are posix relpaths below the *project* root. The member
        workspace is left out of a project manifest and seal — it is covered
        through the workspace seal chain rather than re-hashed loose — as is a
        configured postprocess output tree that lies elsewhere inside the project.

        :param project_root: The project root the patterns are relative to.
        :param member_relpath: This workspace's relpath below the project root.
        :return: The exclusion patterns.
        :raises ValueError: If the workspace is the project root itself.
        """

        from .workspace import Workspace

        root = Path(project_root)
        member = member_relpath.rstrip("/")
        if member in {"", "."}:
            raise ValueError("a workspace cannot be the project root; move it into a directory of its own")
        patterns: list[str] = [member, f"{member}/**"]
        try:
            workspace = Workspace(root / member)
        except Exception:
            return tuple(patterns)
        from .postprocessing import postprocess_root

        try:
            output_root = postprocess_root(workspace)
        except (OSError, ValueError):
            output_root = None
        if output_root is not None and output_root.is_relative_to(root):
            rel = output_root.relative_to(root).as_posix()
            patterns.extend((rel, f"{rel}/**"))
        return tuple(patterns)

    def seal_digest(self, member_root: Path) -> tuple[str, str]:
        """Return this workspace's id and the SHA-256 of its seal's base bytes (what a version 1 project seal records).

        :param member_root: This workspace's root directory.
        :return: The workspace id and the hex SHA-256 of its seal's base bytes, which signature layers never change.
        :raises httk.core.project.sealing.SealError: If the workspace is unsealed.
        :raises ValueError: If the seal file is a malformed layered file, or its base is larger than any seal
            (:data:`~httk.core.project.sealing.MAX_SEAL_BYTES`).
        """

        from httk.core.project.layers import read_base_bytes
        from httk.core.project.sealing import MAX_SEAL_BYTES

        member_id, path = self.seal_file(member_root)
        return member_id, hashlib.sha256(read_base_bytes(path, max_base_bytes=MAX_SEAL_BYTES)).hexdigest()

    def seal_file(self, member_root: Path) -> tuple[str, Path]:
        """Return this workspace's id and the path of its seal file, which core reads and digests once.

        :param member_root: This workspace's root directory.
        :return: The workspace id and its seal path.
        :raises httk.core.project.sealing.SealError: If the workspace is unsealed.
        """

        from httk.core.project.sealing import SealError

        from . import seals
        from .workspace import Workspace

        workspace = Workspace(member_root)
        path = seals.workspace_seal_path(workspace)
        if not path.is_file():
            raise SealError(f"workspace {workspace.workspace_id} is not sealed")
        return workspace.workspace_id, path

    def standalone_member_root(self, start: Path) -> Path | None:
        """Return the root of the workspace at or above *start*, for ``httk project upgrade`` outside any project.

        :param start: Where to search from.
        :return: The workspace root, or ``None`` when *start* is in no workspace.
        """

        from .models import WORKSPACE_DIRECTORY

        for candidate in (start, *start.parents):
            if (candidate / WORKSPACE_DIRECTORY / "format.json").is_file():
                return candidate
        return None

    def discover_member_roots(self, project_root: Path) -> Sequence[Path]:
        """Return the root of every workspace below *project_root*, registered or not, for ``httk project upgrade``.

        Core reports each one the project never registered as blocked, naming
        the remedy (register it), rather than skipping its documents silently.
        The walk prunes at each workspace, so a workspace nested inside another
        is covered by that outer workspace.

        :param project_root: The project root.
        :return: The workspace roots found.
        """

        root = Path(project_root)
        return [root if relpath == "." else root / relpath for relpath in _workspaces_on_disk(root)]

    def plan_upgrade(self, member_root: Path, context: "UpgradeContext") -> Sequence["UpgradeItem"]:
        """Classify every signed document of this workspace for ``httk project upgrade``; change nothing.

        The documents are each sealed job's seal and the release records
        effective against it, and the workspace seal. A job's documents are
        planned only for a succeeded job that is not away (others are
        reported, not applicable) whose ``state.json`` binds exactly its seal's
        base bytes (blocked otherwise). A release record that is not effective
        against that exact seal — historical, stale or incomplete — is
        reported, never layered. A document the project manifest or project
        seal records as a plain file (the workspace was not a registered member
        when they were written) is never layered either: a layer would change
        the bytes they bind. It is reported blocked, with the remedy.

        :param member_root: This workspace's root directory.
        :param context: The anchors, the policy and the continuity to classify against.
        :return: One item per signed document.
        """

        from . import seals
        from .workspace import Workspace

        workspace = Workspace(member_root)
        self._jobs = {}
        items: list[UpgradeItem] = []
        for ref, placement in seals.workspace_jobs(workspace):
            self._jobs[ref.job_key] = ref, placement
            items.extend(_plan_job(ref, context))
        if (workspace_seal := _plan_workspace_seal(workspace, context)) is not None:
            items.append(workspace_seal)
        return _plain_covered(items, context.project_root)

    def apply_upgrade(self, member_root: Path, item: "UpgradeItem", context: "UpgradeContext") -> "UpgradeItem":
        """Add the layer one upgradeable document of this workspace needs.

        The workspace seal is layered here, by core's protected compare-and-swap
        publication (:func:`~httk.core.project.upgrade.apply_layer`). A job's
        seal and release records belong to the job: the layer is signed here
        over the exact bytes the item was classified from, and appended by the
        job's owner through a ``layer`` request — now, when the job is unowned,
        or by the manager that owns it at the job's next boundary — only while
        the document still holds those bytes. Neither is refused for a sealed
        workspace or project: a layer adds no claims.

        :param member_root: This workspace's root directory.
        :param item: One upgradeable item :meth:`plan_upgrade` returned.
        :param context: The same context.
        :return: The item afterwards: current, or blocked naming why.
        """

        from httk.core.project.upgrade import UPGRADEABLE, apply_layer

        from . import seals
        from .workspace import Workspace

        if item.status != UPGRADEABLE:
            return item
        workspace = Workspace(member_root)
        if item.kind == _WORKSPACE_SEAL:
            _remove_layer_temporaries(workspace)

            def replan() -> "UpgradeItem":
                after = _plan_workspace_seal(workspace, context)
                return replace(item, status=_blocked(), reason="it is gone", signers=()) if after is None else after

            # Below the trusted layer root (the project root, or this standalone workspace's), never through a link.
            return apply_layer(item, context, replan, max_base_bytes=seals._SEAL_LIMIT)
        job_key = item.subject.partition(":")[0]
        if job_key not in self._jobs:
            self._jobs = {ref.job_key: (ref, placement) for ref, placement in seals.workspace_jobs(workspace)}
        planned = self._jobs.get(job_key)
        if planned is None:
            return replace(item, status=_blocked(), reason=f"job {job_key} is gone; rerun the upgrade", signers=())
        return _apply_job_layer(workspace, planned[0].job_id, planned[1], item, context)

    def verify(
        self,
        member_root: Path,
        *,
        trusted_keys: Sequence[str],
        deep: bool,
    ) -> tuple[dict[str, object], ...]:
        """Verify this workspace and, when deep, every job it seals.

        Signers count as trusted only when their algorithm is among the
        project's ``accepted_signature_algorithms`` (when set), resolved from
        this workspace, as ``workspace verify`` resolves it. Deep verification
        follows only well-formed records, each into the live job of its key at
        its recorded placement, and reports a sealed job that does not resolve
        as an invalid job entry (``missing_job`` or ``misplaced``).

        :param member_root: This workspace's root directory.
        :param trusted_keys: Trust anchors to classify the signers against.
        :param deep: Whether to verify every referenced job seal.
        :return: The workspace entry followed by any job entries.
        """

        from . import seals
        from .workspace import Workspace

        entries = seals._workspace_entries(
            Workspace(member_root),
            trusted_keys=tuple(trusted_keys),
            accepted_algorithms=seals.project_signature_policy(member_root),
            deep=deep,
        )
        return tuple(entries)

    def repair(self, member_root: Path, *, apply: bool) -> tuple[dict[str, object], ...]:
        """Repair this workspace member's own health, or report only.

        Project-scope checks — the recorded default binding and any workspace on
        disk that is not a registered member — live in :meth:`scan_project`.

        :param member_root: This workspace's root directory.
        :param apply: Whether to apply repairs; ``False`` reports only.
        :return: The workspace's repair findings.
        """

        from .hygiene import _check_owners, _check_tmp_leftovers, _check_transfers

        return (
            _check_owners(member_root, apply).as_mapping(),
            _check_tmp_leftovers(member_root, apply).as_mapping(),
            _check_transfers(member_root).as_mapping(),
        )

    def scan_project(self, project_root: Path, *, apply: bool, adopt: bool) -> tuple[dict[str, object], ...]:
        """Report project-scope workspace findings, even with no registered member.

        Core calls this once for the workspace kind whether or not members.json
        holds any workspace. Every mutation this scan makes — re-registering a
        workspace as a member and linking its name into this machine's registry —
        is part of adoption, so it mutates only when both *apply* and *adopt* are
        set; otherwise it reports and touches nothing.

        :param project_root: The project root to scan.
        :param apply: Whether to apply repairs; ``False`` reports only.
        :param adopt: Whether to adopt members on this machine.
        :return: The project-scope findings.
        """

        from .hygiene import _check_workspace_default

        mutate = apply and adopt
        findings: list[dict[str, object]] = [_unregistered_workspaces(project_root, mutate)]
        default = _check_workspace_default(project_root)
        if default is not None:
            if mutate and default.status == "error":
                findings.extend(_adopt_default_workspace(project_root))
                default = _check_workspace_default(project_root)
            if default is not None:
                findings.append(default.as_mapping())
        return tuple(findings)

    def adopt(self, member_root: Path, *, name: str | None) -> tuple[dict[str, object], ...]:
        """Re-establish this workspace's local links on this machine.

        :param member_root: This workspace's root directory.
        :param name: The member's recorded name, or ``None`` when it has none.
        :return: The adoption findings.
        """

        from .registry import adopt_workspace

        return adopt_workspace(member_root, name=name)

    def guard(self, member_root: Path) -> AbstractContextManager[object]:
        """Refuse to snapshot this workspace while any of its owners is not proven dead (read-only, no lock).

        :param member_root: This workspace's root directory.
        :return: A context manager that checks on entry.
        """

        from .manifests import workspace_maintenance_guard
        from .workspace import Workspace

        return workspace_maintenance_guard(Workspace(member_root))


def _unregistered_workspaces(project_root: Path, adopt: bool) -> dict[str, object]:
    """Report every workspace on disk under a project that is not a member.

    The walk prunes at each workspace, so a workspace nested inside another is
    covered by that outer workspace rather than reported separately.
    """

    from httk.core.project.members import project_members

    from .hygiene import Finding
    from .registry import _read_global, adopt_workspace

    project = Path(project_root)
    members = list(project_members(project))
    registered = {member.path for member in members}
    on_disk = _workspaces_on_disk(project)

    if adopt:
        # Idempotent: adopt every workspace under the project, whether or not it is
        # already a member or already centrally registered. This fully wires a
        # cleanly-copied tree in one pass.
        refused = [
            str(item["message"])
            for relpath in on_disk
            for item in adopt_workspace(project if relpath == "." else project / relpath)
            if item["check"] == "workspace_adopt" and item["status"] == "error"
        ]
        if refused:
            return Finding(
                "workspace_members", "error", "; ".join(refused), details={"workspaces": on_disk}
            ).as_mapping()
        return Finding(
            "workspace_members",
            "ok",
            f"adopted {len(on_disk)} workspace(s) under the project",
            details={"workspaces": on_disk},
        ).as_mapping()

    # Detection only: a workspace missing from members.json, or a member whose
    # recorded name is not registered centrally on this machine (a freshly copied
    # tree), both need `httk workspace register` / `httk project repair`.
    central = {str(Path(record["path"]).resolve()) for record in _read_global().values()}
    unregistered = [relpath for relpath in on_disk if relpath not in registered]
    # Only a workspace member with a recorded *name* is adoptable by name; an unnamed
    # local init has nothing to adopt and is left alone, and other kinds are not ours.
    unadopted = [
        member.path
        for member in members
        if member.kind == "workspace"
        and member.name is not None
        and str((project / member.path).resolve()) not in central
    ]
    problems = sorted(set(unregistered) | set(unadopted))
    if not problems:
        return Finding(
            "workspace_members", "ok", "every workspace under the project is a registered, adopted member"
        ).as_mapping()
    return Finding(
        "workspace_members",
        "error",
        f"{len(problems)} workspace(s) are not registered members or not adopted on this machine "
        f"({', '.join(problems)}); run `httk project repair`",
        repairable=True,
        details={"workspaces": problems},
    ).as_mapping()


def _workspaces_on_disk(project: Path) -> list[str]:
    """Return the relpath of every workspace below *project*, pruning the walk at each one."""

    from .models import WORKSPACE_DIRECTORY

    on_disk: list[str] = []
    for dirpath, dirnames, _filenames in os.walk(project):
        directory = Path(dirpath)
        if (directory / WORKSPACE_DIRECTORY / "format.json").is_file():
            on_disk.append(directory.relative_to(project).as_posix())
            dirnames[:] = []
    return on_disk


#: The temporary a killed :func:`~httk.core.project.layers.append_layer` of the workspace seal leaves beside it.
_LAYER_TEMPORARY = re.compile(r"\.seal\.json\.tmp\.[a-z0-9_]{8}")


def _remove_layer_temporaries(workspace: "Workspace") -> None:
    """Remove the temporaries a killed layer publication of the workspace seal left in its control directory.

    Only regular files of exactly that name are removed, without following a link, before a new layer is added.
    """

    from . import _fs

    try:
        directory = _fs.open_dir_under(workspace.root, workspace.control.name)
    except (OSError, ValueError, _fs.UnsafePath):
        return
    try:
        for name in os.listdir(directory):
            if not _LAYER_TEMPORARY.fullmatch(name):
                continue
            with contextlib.suppress(OSError):
                if stat.S_ISREG(os.stat(name, dir_fd=directory, follow_symlinks=False).st_mode):
                    _fs.remove_file(_fs.anchored(directory, name), durable=workspace.durable)
    finally:
        os.close(directory)


def _adopt_default_workspace(project_root: Path) -> list[dict[str, object]]:
    """Adopt the member that carries the project's recorded default-workspace name."""

    from httk.core.project.members import project_members

    from .projects import read_project_section
    from .registry import adopt_workspace

    default = read_project_section(project_root, "workspace").get("default")
    if not isinstance(default, str) or not default:
        return []
    for member in project_members(project_root):
        if member.kind == "workspace" and member.name == default:
            root = project_root if member.path == "." else project_root / member.path
            return list(adopt_workspace(root, name=default))
    return []


#: The upgrade item kinds of a workspace's documents.
_JOB_SEAL = "job-seal"
_JOB_RELEASE = "job-release"
_WORKSPACE_SEAL = "workspace-seal"
_JOB_REMEDY = "unseal the job (`httk job unseal`) and seal it again (`httk job seal`)"
_WORKSPACE_REMEDY = "unseal the workspace (`httk workspace unseal`) and seal it again (`httk workspace seal`)"


def _blocked() -> str:
    from httk.core.project.upgrade import BLOCKED

    return BLOCKED


def _item(
    kind: str,
    path: Path,
    status: str,
    reason: str,
    *,
    subject: str,
    data: bytes | None = None,
    layered: bool = False,
) -> "UpgradeItem":
    from httk.core.project.upgrade import UpgradeItem

    expected = None if data is None else hashlib.sha256(data).hexdigest()
    return UpgradeItem(kind, path, status, reason, expected_sha256=expected, subject=subject, layered=layered)


def _classified(
    kind: str,
    path: Path,
    document: "LayeredDocument",
    context: "UpgradeContext",
    *,
    subject: str,
    verification: "SealVerification | LayeredVerification",
    present: Sequence[str],
    remedy: str,
) -> "UpgradeItem":
    """Classify one document from its signature-level verification (:meth:`UpgradeContext.classify`).

    Each verified signer's algorithm is passed along, so a signer the accepted-algorithm policy excludes never
    continues, exactly as core's own planner classifies.
    """

    from httk.core.project.upgrade import UpgradeItem

    freshness = context.classify(
        verification.verdict,
        verification.signers,
        present=present,
        reason=verification.reason,
        remedy=remedy,
        algorithms=verification.signer_algorithms,
    )
    return UpgradeItem(
        kind,
        path,
        freshness.status,
        freshness.reason,
        freshness.signers,
        hashlib.sha256(document.data).hexdigest(),
        subject=subject,
        layered=bool(document.layers),
    )


def _classify_seal(
    seal: "LayeredSeal",
    path: Path,
    context: "UpgradeContext",
    *,
    kind: str,
    subject: str,
    remedy: str,
    problem: str | None,
) -> "UpgradeItem":
    """Classify one job or workspace seal, plain or layered, at signature level.

    *problem* is what the inexpensive checks verification applies (the seal's kind, its subject and its record
    structure) found wrong with it: such a seal is blocked, so a seal of another kind or subject dropped in place
    is never layered. A seal whose base is unsigned never takes a layer, whatever layers it carries: a layer never
    signs a seal nobody signed, and adds no authority to one.
    """

    from httk.core.project.sealing import verify_layered_seal
    from httk.core.project.upgrade import BLOCKED, NOT_APPLICABLE, seal_signer_keys

    data, layered = seal.document.data, bool(seal.document.layers)
    if problem is not None:
        return _item(kind, path, BLOCKED, problem, subject=subject, data=data, layered=layered)
    if not seal.seal.signatures and not seal.seal.signers:
        reason = f"it is unsigned, and a layer never signs a seal nobody signed (to sign it: {remedy})"
        return _item(kind, path, NOT_APPLICABLE, reason, subject=subject, data=data, layered=layered)
    verification = verify_layered_seal(
        seal, trusted_keys=context.trusted_keys, accepted_algorithms=context.accepted_algorithms
    )
    return _classified(
        kind,
        path,
        seal.document,
        context,
        subject=subject,
        verification=verification,
        present=seal_signer_keys(seal),
        remedy=remedy,
    )


def _plan_workspace_seal(workspace: "Workspace", context: "UpgradeContext") -> "UpgradeItem | None":
    """Classify the workspace seal, or ``None`` when the workspace is unsealed."""

    from httk.core.project.upgrade import BLOCKED

    from . import seals

    path = seals.workspace_seal_path(workspace)
    if not path.is_file():
        return None
    try:
        seal = seals.read_workspace_seal(workspace)
    except (OSError, ValueError) as exc:
        return _item(_WORKSPACE_SEAL, path, BLOCKED, f"it cannot be read: {exc}", subject=workspace.workspace_id)
    return _classify_seal(
        seal,
        path,
        context,
        kind=_WORKSPACE_SEAL,
        subject=workspace.workspace_id,
        remedy=_WORKSPACE_REMEDY,
        problem=seals._workspace_subject_problem(workspace, seal.seal),
    )


def _job_seal(ref: "JobRef") -> "tuple[LayeredSeal | None, UpgradeItem | None]":
    """Read the seal of one job for planning: the seal, or the item reporting why its documents take no layer.

    ``(None, None)`` for a job without a seal. A job's documents are planned only for a succeeded job that is not
    away whose ``state.json`` binds exactly its seal's base bytes, and whose seal passes the inexpensive checks
    verification applies (a ``job`` seal naming this job, one record per path): a seal of another kind or job
    dropped in place is blocked, and vouches for no release record either.
    """

    from httk.core.project.upgrade import BLOCKED, NOT_APPLICABLE

    from . import seals
    from ._kernel import OWNED
    from .errors import FormatError
    from .introspection import read_state

    path = seals.job_seal_path(ref.path)
    try:
        data = seals._job_seal_bytes(ref.path)
    except FormatError as exc:
        return None, _item(_JOB_SEAL, path, BLOCKED, f"it cannot be read: {exc}", subject=ref.job_key)
    if data is None:
        return None, None
    state = ref.from_state if ref.state == OWNED else ref.state
    if state != "succeeded":
        why = "the job is away; recover it" if state == "away" else f"the job is {state}, not succeeded"
        return None, _item(_JOB_SEAL, path, NOT_APPLICABLE, f"skipped: {why}", subject=ref.job_key)
    try:
        seal = seals._parse_job_seal(data, path)
    except ValueError as exc:
        return None, _item(_JOB_SEAL, path, BLOCKED, f"it cannot be read: {exc}", subject=ref.job_key)
    doc, damage = read_state(ref)
    binding = None if doc is None or doc.seal is None else doc.seal.get("sha256")
    if binding != hashlib.sha256(seal.document.base).hexdigest():
        why = damage or "state.json binds another seal, or none"
        reason = f"it is not the seal the job's manager wrote ({why}); verify the job"
        return None, _item(_JOB_SEAL, path, BLOCKED, reason, subject=ref.job_key, layered=bool(seal.document.layers))
    if (problem := seals._job_subject_problem(seal.seal, ref.path)) is not None:
        return None, _item(
            _JOB_SEAL, path, BLOCKED, problem, subject=ref.job_key, data=data, layered=bool(seal.document.layers)
        )
    return seal, None


def _plan_job_seal(ref: "JobRef", seal: "LayeredSeal", context: "UpgradeContext") -> "UpgradeItem":
    """Classify a job's seal, read and checked by :func:`_job_seal`."""

    from . import seals

    path = seals.job_seal_path(ref.path)
    return _classify_seal(seal, path, context, kind=_JOB_SEAL, subject=ref.job_key, remedy=_JOB_REMEDY, problem=None)


def _plan_job(ref: "JobRef", context: "UpgradeContext") -> list["UpgradeItem"]:
    """Classify one job's seal and its release records; nothing for a job without a seal."""

    seal, item = _job_seal(ref)
    if seal is None:
        return [] if item is None else [item]
    return [_plan_job_seal(ref, seal, context), *_plan_releases(ref, seal, context)]


def _plan_releases(
    ref: "JobRef", seal: "LayeredSeal", context: "UpgradeContext", *, only: str | None = None
) -> list["UpgradeItem"]:
    """Classify a sealed job's release records; only those effective against exactly *seal* may take a layer.

    A record that is not effective only because every key that signed it with authority over the seal lost trust
    (revoked, or no longer trusted) is blocked, not skipped: its moved file is no longer covered, so ``project
    upgrade`` and ``project revoke-key`` fail until the file is released or the job sealed anew.

    A record amending an unsigned seal never takes one, signed or not: the seal has no release authority, and its
    owner refuses to layer any document of a job whose seal nobody signed. With *only*, just the record of that released path is read and classified (the replan of one record after its
    layer); otherwise the job's records are listed.
    """

    from httk.core.project.upgrade import NOT_APPLICABLE

    from . import seals

    if only is None:
        releases = list(seals.read_job_releases(ref.path))
    else:
        found = seals.read_job_release(ref.path, only)
        releases = [] if found is None else [found]
    if not releases:
        return []
    # The authority verification applies: the release authority of the seal under one snapshot (the context's
    # anchors and policy, its project's revoked keys), computed once for the job's records.
    anchors = _planning_anchors(context)
    authorities = seals._authorities(seal, anchors)
    valid, unchecked = seals._job_releases(ref.path, seal, [release.path for release in releases], lambda: authorities)
    effective = {**valid, **unchecked}
    authorized = seals._authorized_anchors(authorities, anchors)
    former = functools.cache(lambda: seals._former_authorities(seal))  # only for records not already effective
    items: list[UpgradeItem] = []
    for release in releases:
        path = seals.job_releases_path(ref.path) / seals.layer_release_document(release.path).partition("/")[2]
        subject = f"{ref.job_key}:{release.path}"
        if (
            authorities is not None
            and effective.get(release.path) != release
            and _lost_trust(ref, seal, release, former)
        ):
            reason = (
                "it no longer covers its moved file: every key that signed it with authority over the seal lost "
                "trust (revoked, or no longer trusted here); release the file anew, or seal the job anew"
            )
            items.append(_item(_JOB_RELEASE, path, _blocked(), reason, subject=subject, layered=bool(release.layers)))
            continue
        if authorities is None or effective.get(release.path) != release:
            reason = (
                "it amends an unsigned seal, and a layer never signs what nobody signed (seal the job anew)"
                if authorities is None
                else "it is not effective against the job's seal (historical, stale or incomplete), so it is not "
                "layered"
            )
            items.append(
                _item(_JOB_RELEASE, path, NOT_APPLICABLE, reason, subject=subject, layered=bool(release.layers))
            )
            continue
        items.append(_classify_release(release, path, context, subject=subject, authorized=authorized))
    return items


def _lost_trust(
    ref: "JobRef", seal: "LayeredSeal", release: "Release", former: Callable[[], frozenset[str] | None]
) -> bool:
    """Return whether an ineffective release record would be effective but for its signers' lost trust.

    It is when it validly amends *seal* for a sealed file that is missing, signed by a key that had release
    authority over the seal (*former*, :func:`httk.workflow.seals._former_authorities`, computed once when first
    needed): only revoking that key, or no longer trusting it, ended the record's effect, so the moved file is no
    longer covered.
    """

    from . import seals

    valid, unchecked = seals._job_releases(ref.path, seal, [release.path], former)
    return {**valid, **unchecked}.get(release.path) == release


def _planning_anchors(context: "UpgradeContext") -> "_Anchors":
    """Return the trust snapshot release records are planned under: the context's anchors and policy, and the
    revoked keys of its project, exactly as verification resolves them from the workspace.

    :param context: The upgrade context.
    :return: The trust snapshot.
    :raises ValueError: If the project's metadata is malformed.
    """

    from httk.core.project.anchor import revoked_project_keys

    from . import seals
    from .projects import read_project

    revoked = () if context.project_root is None else revoked_project_keys(read_project(context.project_root))
    return seals._Anchors(context.trusted_keys, context.accepted_algorithms, revoked)


def _classify_release(
    release: "Release", path: Path, context: "UpgradeContext", *, subject: str, authorized: Sequence[str]
) -> "UpgradeItem":
    """Classify one effective release record, plain or layered, at signature level.

    A record whose base is unsigned never takes a layer: a layer never signs a record nobody signed. The record is
    classified as verification decides it: its trusted signers are only the *authorized* anchors (the release
    authorities the context anchors, ``seals._authorized_anchors``), so a verified trusted
    cosigner that is no release authority never makes an unverifiable record trusted.
    """

    from httk.core.project.layers import LayeredDocument
    from httk.core.project.upgrade import NOT_APPLICABLE

    from . import seals
    from ._util import json_bytes

    document = release.document if release.document is not None else LayeredDocument(b"")
    if not release.signatures:
        return _item(
            _JOB_RELEASE,
            path,
            NOT_APPLICABLE,
            "it is unsigned, and a layer never signs a record nobody signed",
            subject=subject,
            data=document.data,
            layered=bool(document.layers),
        )
    trusted, accepted = tuple(authorized), context.accepted_algorithms
    base = seals._check_body(
        json_bytes(release.body),
        release.body_digest,
        release.signatures,
        release.version,
        trusted_keys=trusted,
        accepted_algorithms=accepted,
    )
    verification = seals._integrity(document, base, trusted_keys=trusted, accepted_algorithms=accepted)
    present = [str(signature.get("key")) for signature in release.signatures] + [
        str(signer.get("key")) for layer in release.layers for signer in layer.signers
    ]
    return _classified(
        _JOB_RELEASE,
        path,
        document,
        context,
        subject=subject,
        verification=verification,
        present=present,
        remedy="move the file back, or record its release anew",
    )


def _replan(ref: "JobRef | None", item: "UpgradeItem", context: "UpgradeContext") -> "UpgradeItem":
    """Classify again only the one job document *item* names, after its layer; a vanished one is blocked.

    Nothing else of the job is read: the other release records, and the project's coverage (checked when the
    item was planned, and unchanged by a layer), are not planned again, so layering every document of a job costs
    one replan per document.
    """

    after: UpgradeItem | None = None
    if ref is not None:
        seal, blocked = _job_seal(ref)
        if seal is None:
            after = blocked
        elif item.kind == _JOB_SEAL:
            after = _plan_job_seal(ref, seal, context)
        else:
            planned = _plan_releases(ref, seal, context, only=item.subject.partition(":")[2])
            after = planned[0] if planned else None
    if after is None:
        return replace(item, status=_blocked(), reason="it is gone", signers=())
    return after


def _apply_job_layer(
    workspace: "Workspace", job_id: str, placement: PurePosixPath, item: "UpgradeItem", context: "UpgradeContext"
) -> "UpgradeItem":
    """Sign the layers of a job's document here and have the job's owner append them (``layer`` requests).

    The current keys are signed over the exact bytes the item was classified
    from, split over several layers when they do not fit in one ``layer``
    request (:func:`~httk.core.project.layers.sign_layers`, budgeted against
    the serialized request, so every layer can be posted); each layer is one
    ``layer`` request, whose compare-and-swap expects the document with every
    earlier layer appended, so they apply only in order and only over those
    bytes. A request the job's owner defers (a manager owns the job) ends the
    run for this document; a rerun continues. The job is located afresh
    before and after: every request an owner applies moves its directory.
    """

    from httk.core.project.anchor import key_fingerprint
    from httk.core.project.layers import LayeredDocument, parse_layered
    from httk.core.project.upgrade import CURRENT

    from . import _kernel, seals
    from .errors import WorkflowError

    def blocked(reason: str) -> "UpgradeItem":
        return replace(item, status=_blocked(), reason=reason, signers=())

    if item.kind == _JOB_SEAL:
        document = seals.LAYER_SEAL_DOCUMENT
    else:
        document = seals.layer_release_document(item.subject.partition(":")[2])
    try:
        ref = _kernel.locate(workspace, job_id, placement_hint=placement)
        data = None if ref is None else seals.job_document_bytes(ref.path, document)
        if ref is None or data is None or hashlib.sha256(data).hexdigest() != item.expected_sha256:
            return blocked("it changed since it was checked; rerun the upgrade")
        current = parse_layered(data, max_base_bytes=seals._layer_document_limit(document), location=item.path)
        if item.kind == _JOB_SEAL:
            seal = seals._parse_job_seal(data, item.path).seal
            if not seal.signatures and not seal.signers:
                return blocked("it is unsigned, and a layer never signs a seal nobody signed")
        keys = context.signing_keys(item.signers)
        for layer in seals._sign_request_layers(current, keys, job_id=job_id, placement=placement, document=document):
            problem = seals.request_job_layer(workspace, ref, document=document, layer=layer.line, expected=data)
            if problem is not None:
                return blocked(f"the layer was not appended: {problem}")
            current = LayeredDocument(current.base, (*current.layers, layer))
            data = current.data
            ref = _kernel.locate(workspace, job_id, placement_hint=placement)
            if ref is None:
                break
    except (OSError, ValueError, WorkflowError) as exc:
        return blocked(f"the layer was not appended: {exc}")
    after = _replan(ref, item, context)
    if after.status != CURRENT:
        return replace(after, status=_blocked(), reason=f"after the layer it is {after.status}: {after.reason}")
    signers = ", ".join(f"{role} {key_fingerprint(key)}" for role, key in item.signers)
    return replace(after, reason=f"added a layer by {signers}")


def _recorded_plain_paths(project_root: Path) -> frozenset[str]:
    """Return the paths the project manifest and the project seal record as plain files.

    :param project_root: The project root.
    :return: The recorded project-relative paths.
    :raises OSError: If one cannot be read.
    :raises ValueError: If one is malformed.
    """

    from httk.core.project.layers import read_base_bytes
    from httk.core.project.sealing import project_seal_path, read_layered_seal

    from .projects import PROJECT_DIRECTORY

    recorded: set[str] = set()
    manifest = project_root / PROJECT_DIRECTORY / "manifest.jsonl.bz2"
    if manifest.is_file():
        try:
            text = bz2.decompress(read_base_bytes(manifest))
        except EOFError as exc:
            raise ValueError(f"{manifest} is truncated") from exc
        for line in text.splitlines():
            value = json.loads(line)
            if isinstance(value, dict) and isinstance(path := value.get("path"), str):
                recorded.add(path)
    seal = project_seal_path(project_root)
    if seal.is_file():
        records = read_layered_seal(seal).seal.records
        recorded.update(str(record["path"]) for record in records if isinstance(record.get("path"), str))
    return frozenset(recorded)


def _plain_covered(items: list["UpgradeItem"], project_root: Path | None) -> list["UpgradeItem"]:
    """Block every upgradeable document the project manifest or project seal records as a plain file.

    A layer would change the bytes they bind. The workspace was not a registered project member when they were
    written; now that it is, a new manifest (or project seal) leaves it to the workspace's own seal chain.
    """

    upgradeable = [item for item in items if item.status == "upgradeable"]
    if project_root is None or not upgradeable:
        return items
    problem = ""
    try:
        recorded: frozenset[str] | None = _recorded_plain_paths(project_root)
    except (OSError, ValueError) as exc:
        recorded, problem = None, str(exc)
    result: list[UpgradeItem] = []
    for item in items:
        if item.status == "upgradeable":
            try:
                relative = item.path.resolve().relative_to(project_root).as_posix()
            except ValueError:
                relative = None
            if recorded is None:
                reason = f"the project manifest or seal cannot be read to check it does not cover this ({problem})"
                item = replace(item, status=_blocked(), reason=reason, signers=())
            elif relative is not None and relative in recorded:
                item = replace(
                    item,
                    status=_blocked(),
                    reason=(
                        "the project manifest or project seal covers it as a plain file, so a layer would break "
                        "them; register the workspace as a project member (`httk workspace register`, or "
                        "`httk project repair`), then write the manifest (`httk project manifest`) or the project "
                        "seal anew, and rerun the upgrade"
                    ),
                    signers=(),
                )
        result.append(item)
    return result

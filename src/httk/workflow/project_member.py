"""The workflow-workspace project-member handler.

Core owns the project verbs — seal, manifest, repair, verify — and delegates a
member's internals to the handler its kind registers (see
:mod:`httk.core.project.members`). A *workflow workspace* is one member kind;
this module is what core calls to seal it, exclude its scratch from a project
manifest, verify it, and check its health, all through
:func:`handler`.
"""

import hashlib
import os
from collections.abc import Sequence
from contextlib import AbstractContextManager
from pathlib import Path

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
    """Implement :class:`httk.core.project.members.ProjectMemberHandler` for a workspace."""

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
        """Return this workspace's id and the SHA-256 of its seal bytes (what a version 1 project seal records).

        :param member_root: This workspace's root directory.
        :return: The workspace id and the hex SHA-256 of its seal file.
        :raises httk.core.project.sealing.SealError: If the workspace is unsealed.
        """

        member_id, path = self.seal_file(member_root)
        return member_id, hashlib.sha256(path.read_bytes()).hexdigest()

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

    def upgrade_seal(self, member_root: Path, *, trusted_keys: Sequence[str]) -> bool:
        """Upgrade this workspace's version 1 seal to version 2 (:func:`httk.workflow.seals.upgrade_workspace_seal`).

        Only the workspace seal is rebuilt, from its own verified content; job
        seals are never rewritten. A version 2 seal is left alone.

        :param member_root: This workspace's root directory.
        :param trusted_keys: The trust anchors the old seal must verify against.
        :return: Whether the seal was rewritten.
        :raises httk.core.project.sealing.SealError: If the workspace is unsealed or its seal cannot be upgraded.
        """

        from . import seals
        from .workspace import Workspace

        return seals.upgrade_workspace_seal(Workspace(member_root), trusted_keys=trusted_keys)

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
    from .models import WORKSPACE_DIRECTORY
    from .registry import _read_global, adopt_workspace

    project = Path(project_root)
    members = list(project_members(project))
    registered = {member.path for member in members}
    on_disk: list[str] = []
    for dirpath, dirnames, _filenames in os.walk(project):
        directory = Path(dirpath)
        if (directory / WORKSPACE_DIRECTORY / "format.json").is_file():
            on_disk.append(directory.relative_to(project).as_posix())
            dirnames[:] = []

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

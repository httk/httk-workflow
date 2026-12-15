"""The seam ``httk serve`` uses to serve a workspace's files and resolve ``--run`` selectors.

*httk-serve* imports this module lazily and only through these functions, so it
needs no private imports and no knowledge of identity formats. The module stays
light: it never imports the collection or storage stack, and the selector
machinery is imported only when :func:`job_run_sources` is called.
"""

import os
from collections.abc import Iterable
from pathlib import Path

from .errors import ResolutionMiss
from .models import WORKSPACE_DIRECTORY
from .registry import LOCAL_REMOTE, WorkspaceBinding, _existing_default_workspace, list_workspaces, resolve_workspace
from .workspace import Workspace

__all__ = ["job_run_sources", "serving_workspace", "workspace_data_name"]


def _local(binding: WorkspaceBinding) -> Path:
    """Return the local root of *binding*, refusing a remote one."""

    if binding.remote != LOCAL_REMOTE:
        raise ValueError(
            f"workspace {binding.name!r} is bound to the remote {binding.remote!r}, so it cannot be served locally"
        )
    assert binding.path is not None
    return Path(binding.path)


def _workspace_binding(value: str, cwd: Path) -> tuple[WorkspaceBinding | None, Path | None]:
    """Resolve an explicit workspace argument to a binding and, when local, its path.

    This is the command line's ``-w`` resolution. A registered name wins, so
    ``./NAME`` picks a same-named directory; failing that, *value* is a
    workspace root directory relative to *cwd*, with no upward discovery.

    :param value: A registered name, ``REMOTE:NAME``, or a workspace root directory.
    :param cwd: Resolve a relative directory and the enclosing project from here.
    :return: ``(binding, path)`` for a registered local name, ``(binding, None)``
        for a remote one, and ``(None, path)`` for a workspace directory.
    :raises httk.workflow.errors.ResolutionMiss: If *value* is neither a
        registered name nor a workspace root directory.
    """

    # A path-like value never reads the registry through resolve_workspace (it
    # fails name validation first), so read it explicitly: a corrupt registry
    # must surface rather than be masked by the path fallback.
    list_workspaces()
    try:
        binding = resolve_workspace(value, project=cwd)
    except ResolutionMiss:
        candidate = cwd / Path(value).expanduser()
        if (candidate / WORKSPACE_DIRECTORY).is_dir():
            return None, candidate
        path_like = value in {".", ".."} or os.sep in value or (os.altsep is not None and os.altsep in value)
        if path_like or candidate.is_dir():
            raise ResolutionMiss(
                f"{value} is neither a registered workspace name nor a workspace directory "
                f"(no {WORKSPACE_DIRECTORY}/ in {candidate})"
            ) from None
        raise
    if binding.remote == LOCAL_REMOTE:
        assert binding.path is not None
        return binding, Path(binding.path)
    return binding, None


def serving_workspace(workspace: str | None, cwd: Path) -> Workspace | None:
    """Return the workspace ``httk serve`` serves, never creating one.

    An explicit *workspace* resolves as the command line's ``-w`` does: a
    registered name wins, else a workspace root directory (relative to *cwd*,
    no upward discovery). Without one, the workspace enclosing *cwd* is used,
    else the project's or per-user default workspace if it already exists.

    :param workspace: A registered workspace name or a workspace root directory, or None.
    :param cwd: The directory relative paths and discovery start from.
    :return: The workspace, or None when *workspace* is None and none is found.
    :raises ValueError: If *workspace* names no workspace, or a remote-bound one.
    """

    if workspace is not None:
        try:
            binding, root = _workspace_binding(workspace, cwd)
        except ResolutionMiss as miss:
            raise ValueError(str(miss)) from None
        if root is None:
            assert binding is not None
            root = _local(binding)  # only a remote binding has no local root, so this raises
        return Workspace(root)
    discovered = Workspace.discover(cwd)
    if discovered is not None:
        return Workspace(discovered)
    default = _existing_default_workspace(cwd)
    if default is None:
        return None
    root = _local(default)
    if not (root / WORKSPACE_DIRECTORY / "format.json").is_file():
        return None
    return Workspace(root)


def workspace_data_name(workspace: Workspace) -> str:
    """Return the ``NAME`` of *workspace* in stored file URLs ``data/NAME/...``.

    :param workspace: The workspace.
    :return: Its registered name, or its root directory's name when it is unregistered.
    """

    root = workspace.root.resolve()
    for binding in list_workspaces():
        if binding.path is not None and Path(binding.path).resolve() == root:
            return binding.name
    return root.name


def job_run_sources(workspace: Workspace, selectors: Iterable[str], *, cwd: Path) -> list[tuple[str, str]]:
    """Return ``(job key, run source id)`` for each job *selectors* name, in resolution order.

    The source id is the one ``httk collect`` stores the job's run under.

    :param workspace: The workspace the selectors resolve in.
    :param selectors: Job selectors, as the job commands accept them.
    :param cwd: The directory relative path selectors resolve from.
    :return: One pair per distinct job.
    :raises ValueError: If a selector is unknown or ambiguous.
    """

    from .introspection import resolve_job_selectors  # lazy: the introspection package pulls in scaffold

    return [
        (ref.job_key, f"{workspace.workspace_id}:{ref.job_id}")
        for ref in resolve_job_selectors(workspace, cwd, selectors)
    ]

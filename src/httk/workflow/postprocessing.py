"""Run one provider-owned postprocess script against one collected job.

Fields: a manifest script name, workspace/job identifiers, an output directory,
the process return code, and captured stdout/stderr.

Postprocess output never lands in the job payload: it is written under a
workspace-level ``postprocess/`` tree, so a finished job may be sealed
immediately and still be postprocessed later without disturbing the bytes the
seal covers. The output root is ``<workspace.root>/postprocess/`` by default,
the workspace setting ``postprocess.directory`` when set (an absolute path
outside the workspace), or a per-invocation override (a relative path
resolves against the current directory; it must also land outside the
workspace); the per-job directory below it mirrors payload
placement as ``<root>/<placement>/<job_key>/<script name>/``.

The script runs with its cwd set to that per-job output directory and receives
``HTTK_WORKFLOW_WORKSPACE_DIR`` and ``HTTK_WORKFLOW_JOB_DIR`` for the workspace
and the immutable payload (read-only from the script's perspective),
``HTTK_WORKFLOW_POSTPROCESS_DIR`` for the output directory, and
``HTTK_WORKFLOW_WORKDIR`` / ``HTTK_WORKFLOW_DATA_DIR`` for the collected job's
result directories when those exist. Those are the only variables exported from
the reserved ``HTTK_WORKFLOW_`` namespace; all others in it are removed before
launch. Scripts resolve only from the registered provider or an explicit
package directory; job payloads and pinned workflow trees are never trusted as
script sources.

Every completed run (any exit status) leaves a receipt
``<output_dir>/.httk-postprocess.json`` naming the script, the workflow, the
job, the run times, the exit status, and the script's declared ``outputs``
patterns as they were at run time. :func:`collect_postprocess` reads
the receipts (it needs no provider) and describes each job's declared output
files as file records; it collects only from the workspace's own
``postprocess/`` tree, never from a ``postprocess.directory`` elsewhere or a
per-invocation override.

The output directory is reused between runs, so a run refuses to start while
files matching the script's currently declared ``outputs`` already exist there
(:class:`FileExistsError`; a script declaring no ``outputs`` is never refused).
Before a run starts (with ``force`` when such files exist) those files and the
earlier receipt are moved aside into the hidden ``<output_dir>/.httk-replaced/``
(same relative paths): a run that exits ``0`` discards them, while a failed run,
a timeout or a launch failure deletes the declared outputs it wrote and moves
the saved files and receipt back, so the earlier run stays collectable. With no
earlier receipt, a failed run leaves its own and a timeout or launch failure
none. A ``.httk-replaced/`` left by an interrupted
run is moved back, with a warning, before the next run of that script starts.
Directories and undeclared files are never moved or deleted. Either way a
later glob cannot silently pick up a stale file an earlier run left.
"""

from __future__ import annotations

import importlib.resources
import json
import logging
import os
import subprocess
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any

from httk.core.digests import sha256_file

from . import _fs
from ._util import content_sha256_or_none, interpreter_first_path, json_bytes, utc_now
from .models import POSTPROCESS_DIRECTORY

if TYPE_CHECKING:
    from httk.core import FileRecord

    from ._kernel import JobRef
    from .collecting import JobRecord
    from .scaffold import ResolvedWorkflow, ScaffoldedJob, WorkflowProvider
    from .workspace import Workspace

_LOGGER = logging.getLogger(__name__)

DEFAULT_POSTPROCESS_TIMEOUT: float = 3600.0

#: The name and format of the receipt every completed postprocess run leaves in its output directory.
RECEIPT_NAME = ".httk-postprocess.json"
RECEIPT_FORMAT = "httk-workflow-postprocess-receipt"
#: The hidden directory a forced run moves the earlier outputs and receipt into until it succeeds.
REPLACED_NAME = ".httk-replaced"
#: The hidden directory a discarded ``.httk-replaced/`` is renamed into before it is removed.
_TRASH_NAME = ".httk-trash"
#: How many existing outputs a refusal names before summarizing the rest.
_REFUSAL_LIMIT = 5
_GLOB_CHARACTERS = frozenset("*?[")


@dataclass(frozen=True)
class PostprocessResult:
    """The captured result of one postprocess invocation.

    :param script: Name the postprocess script.
    :param workspace_id: Identify the workspace of the job.
    :param job_id: Identify the job the script ran on.
    :param output_dir: Locate the per-job output directory the script ran in.
    :param returncode: Carry the script's exit status.
    :param stdout: Carry the script's captured standard output.
    :param stderr: Carry the script's captured standard error.
    :param receipt: Locate the run's receipt.
    :param files: List the absolute paths, sorted, of the files matching the
        declared ``outputs`` after a run that exited ``0``; empty otherwise.
    """

    script: str
    workspace_id: str
    job_id: str
    output_dir: Path
    returncode: int
    stdout: str
    stderr: str
    receipt: Path
    files: tuple[Path, ...]


@dataclass(frozen=True)
class CollectedPostprocess:
    """The declared output files of one job's postprocess run, read from its receipt.

    At most one of *skipped* and *error* is set; when either is, *files* is empty.

    :param script: Name the postprocess script.
    :param record: Carry the job the script ran on.
    :param files: Pair each output-relative POSIX path with its file record, sorted by path.
    :param workflow_id: Identify the workflow the script came from, as the receipt records it.
    :param started_at: Record when the script started.
    :param finished_at: Record when the script exited.
    :param skipped: Explain why there is benignly nothing to collect.
    :param error: Explain why collecting this job's postprocess output failed.
    """

    script: str
    record: JobRecord
    files: tuple[tuple[str, FileRecord], ...] = ()
    workflow_id: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    skipped: str | None = None
    error: str | None = None


def _valid_output_pattern(pattern: str) -> bool:
    """Return whether *pattern* is a declarable ``outputs`` entry (the manifest and receipt rule)."""

    if any(ord(character) < 32 or character == "\x7f" for character in pattern):
        return False
    return "\\" not in pattern and all(
        part and not part.startswith(".") and ("**" not in part or part == "**") for part in pattern.split("/")
    )


def _default_root(workspace_root: Path) -> Path:
    """Return the built-in default postprocess root for one workspace root."""

    return workspace_root / POSTPROCESS_DIRECTORY


def _reject_reserved_root(workspace: Workspace, base: Path) -> None:
    """Refuse a postprocess root inside the control dir or the jobs directory (every job payload lives there)."""

    resolved = base.resolve()
    if resolved.is_relative_to(workspace.control.resolve()):
        raise ValueError(f"postprocess output root must not be inside the workspace control directory: {base}")
    if resolved.is_relative_to(workspace.jobs.resolve()):
        raise ValueError(f"postprocess output root must not be inside a job payload: {base}")


def postprocess_root(workspace: Workspace, override: str | None = None) -> Path:
    """Resolve the output root all this workspace's postprocess output lands in.

    Precedence is the per-invocation *override*, then the ``postprocess.directory``
    application setting, then ``<workspace.root>/postprocess``. The setting must be
    an absolute path outside the workspace; a relative *override* resolves against
    the current directory and must also land outside the workspace.

    :param workspace: The workspace whose postprocess output root to resolve.
    :param override: A per-invocation output root that wins over the setting.
    :return: The resolved absolute output root.
    :raises ValueError: If the root is inside the workspace (other than the default), or the setting is relative.
    """

    raw = override
    if raw is None:
        setting = workspace.read_settings().get("postprocess.directory")
        if not setting:
            return _default_root(workspace.root)
        raw = str(setting)
        if not Path(raw).is_absolute():
            raise ValueError(
                f"postprocess.directory must be an absolute path outside the workspace, got {raw!r} "
                f"(unset it to use the default {_default_root(workspace.root)})"
            )
    base = Path(raw).absolute()
    _reject_reserved_root(workspace, base)  # specific messages first; symlinked placements can lead outside
    if base.resolve().is_relative_to(workspace.root.resolve()):
        raise ValueError(
            f"postprocess output root must be outside the workspace: {base} "
            f"(the default {_default_root(workspace.root)} applies when none is set)"
        )
    return base


def _check_script_name(name: str) -> None:
    if not isinstance(name, str) or not name or name in {".", ".."} or "/" in name or "\\" in name:
        raise ValueError(
            "postprocess script name must be a nonempty single path component "
            "without '/' or '\\' (the manifest table-name rule)"
        )


def _script_path(resolved: ResolvedWorkflow | WorkflowProvider, name: str) -> Path:
    _check_script_name(name)
    scripts = resolved.postprocess_scripts
    if name not in scripts:
        declared = ", ".join(scripts) or "declares no postprocess scripts"
        raise ValueError(f"unknown postprocess script {name!r}; declared scripts: {declared}")
    file = scripts[name].get("file")
    if not isinstance(file, str):  # pragma: no cover - manifests validate this
        raise ValueError(f"postprocess script {name!r} has no file")
    member = PurePosixPath(file)
    if member.is_absolute() or any(part in {"", ".", ".."} for part in member.parts):
        raise ValueError(f"postprocess script {name!r} member must be relative and contain no '.' or '..': {file!r}")
    directory = getattr(resolved, "directory", None)
    if directory is not None:
        root = Path(directory).resolve()
    else:
        package = getattr(resolved, "runner_package", None)
        if package is None:
            raise ValueError(f"postprocess script {name!r} has no trusted package source")
        root = Path(str(importlib.resources.files(package))).resolve()
    script = root.joinpath(*member.parts)
    resolved_script = script.resolve()
    if not resolved_script.is_relative_to(root):
        raise ValueError(f"postprocess script {name!r} member resolves outside provider root: {file!r}")
    if script.is_symlink() or any(
        root.joinpath(*member.parts[:index]).is_symlink() for index in range(1, len(member.parts))
    ):
        raise ValueError(f"postprocess script {name!r} member must not be a symlink: {file!r}")
    return script


def _output_dir(record: JobRecord, name: str, output_root: Path) -> Path:
    """Resolve and create the per-job output directory, refusing a symlink escape."""

    root = output_root
    output_dir = root.joinpath(*record.placement.parts, record.job_key, name)
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    if output_dir.is_symlink() or (output_dir.exists() and not output_dir.is_dir()):
        raise ValueError(f"postprocess output directory is unsafe: {output_dir}")
    output_dir.mkdir(exist_ok=True)
    if output_dir.is_symlink() or not output_dir.resolve().is_relative_to(root.resolve()):
        raise ValueError(f"postprocess output directory is unsafe: {output_dir}")
    return output_dir


def _set_aside(output_dir: Path, matches: Iterable[Path], receipt: Path) -> Path:
    """Move *matches* and the receipt into ``<output_dir>/.httk-replaced/`` at their relative paths; return it.

    The receipt moves first, so an interruption never leaves the earlier receipt beside a partial set of outputs.
    """

    replaced = output_dir / REPLACED_NAME
    if receipt.is_file() or receipt.is_symlink():
        _fs.move_owned(_fs.loc(receipt), _fs.loc(replaced / RECEIPT_NAME), durable=True)
    for path in matches:
        _fs.move_owned(_fs.loc(path), _fs.loc(replaced / path.relative_to(output_dir)), durable=True)
    return replaced


def _discard(output_dir: Path, replaced: Path) -> None:
    """Remove *replaced*: one rename to a hidden trash name first, so an interruption never leaves it half-removed."""

    trash_dir = output_dir / _TRASH_NAME
    _fs.discard(_fs.loc(replaced), trash_dir=trash_dir, durable=True)
    # A trash name an interrupted discard left behind is garbage by construction: remove it too.
    for entry in trash_dir.iterdir():
        if entry.name.startswith("trash."):
            _fs.remove_trashed(_fs.loc(entry))
    _fs.remove_empty_dir(_fs.loc(trash_dir))


def _move_back(output_dir: Path, replaced: Path) -> None:
    """Move every file under *replaced* back over its relative path in *output_dir*, then remove *replaced*."""

    if replaced.is_symlink() or not replaced.is_dir():
        raise ValueError(f"postprocess replace directory is unsafe: {replaced}")
    for directory, _subdirectories, names in os.walk(replaced):
        for file_name in names:
            source = Path(directory, file_name)
            target = output_dir / source.relative_to(replaced)
            if not target.parent.resolve().is_relative_to(output_dir.resolve()):
                # Left in place: the saved file is moved back once the symlinked directory is gone.
                raise ValueError(f"cannot restore {target}: a symlink leads outside {output_dir}")
            _fs.move_owned(_fs.loc(source), _fs.loc(target), durable=True)
    _discard(output_dir, replaced)


def _restore(output_dir: Path, patterns: Iterable[str], saved: Path) -> None:
    """Undo a failed forced run: delete the declared outputs it wrote, then move the saved files and receipt back."""

    for path in _declared_output_files(output_dir, patterns):
        _fs.remove_file(_fs.loc(path), durable=True)
    _move_back(output_dir, saved)


def _refusal(matches: list[Path], receipt: Path) -> str:
    """Return the message refusing to overwrite *matches* (absolute paths), naming an earlier failed run."""

    shown = ", ".join(str(path) for path in matches[:_REFUSAL_LIMIT])
    if len(matches) > _REFUSAL_LIMIT:
        shown += f" and {len(matches) - _REFUSAL_LIMIT} more"
    message = f"Refusing to overwrite: {shown}"
    if receipt.is_file():
        try:
            returncode = _read_receipt(receipt)[1]["returncode"]
        except (OSError, ValueError):
            returncode = 0  # an unusable receipt says nothing about the earlier run
        if returncode != 0:
            message += f"; the earlier run failed (exit status {returncode})"
    return message + "; pass --force (force=True) to replace them"


def run_postprocess_script(
    resolved: ResolvedWorkflow | WorkflowProvider,
    name: str,
    record: JobRecord,
    *,
    output_root: Path | None = None,
    timeout: float | None = DEFAULT_POSTPROCESS_TIMEOUT,
    force: bool = False,
) -> PostprocessResult:
    """Run provider script *name* in the collected job's postprocess directory.

    Files matching the script's declared ``outputs`` that already exist refuse
    the run unless *force* is given; with it they are replaced safely (moved
    aside, and moved back when the run fails). See the module documentation.

    :param resolved: Resolve the script from a registered provider or package.
    :param name: Select the manifest ``[workflow.postprocess.<name>]`` entry.
    :param record: Supply the collected job and its result paths.
    :param output_root: The output root; defaults to ``<workspace.root>/postprocess``.
    :param timeout: Limit the subprocess, or wait indefinitely when ``None``.
    :param force: Replace the existing declared outputs instead of refusing the run.
    :return: Captured process result, including nonzero return codes.
    :raises FileExistsError: If declared outputs already exist and *force* is false; nothing is launched.
    :raises ValueError: If the script cannot be resolved or run, or times out; the
        earlier outputs and receipt are restored.
    """

    script = _script_path(resolved, name)
    if not os.access(script, os.X_OK):
        raise ValueError(f"postprocess script {script} is not executable; chmod +x and give it a shebang line")
    root = _default_root(Path(record.workspace_root)) if output_root is None else output_root
    output_dir = _output_dir(record, name, root).absolute()
    outputs: Any = resolved.postprocess_scripts[name].get("outputs")
    patterns: tuple[str, ...] = () if outputs is None else tuple(outputs)

    environment = dict(os.environ)
    for variable in tuple(environment):
        if variable.startswith("HTTK_WORKFLOW_"):
            environment.pop(variable)
    environment.update(
        {
            "HTTK_WORKFLOW_WORKSPACE_DIR": str(record.workspace_root),
            "HTTK_WORKFLOW_JOB_DIR": str(record.payload),
            "HTTK_WORKFLOW_POSTPROCESS_DIR": str(output_dir),
            # The same interpreter-first PATH a runner and describe get.
            "PATH": interpreter_first_path(environment.get("PATH")),
        }
    )
    if record.workdir is not None:
        environment["HTTK_WORKFLOW_WORKDIR"] = str(record.workdir)
    if record.data is not None:
        environment["HTTK_WORKFLOW_DATA_DIR"] = str(record.data)
    receipt = output_dir / RECEIPT_NAME
    replaced = output_dir / REPLACED_NAME
    if replaced.exists() or replaced.is_symlink():
        # Moving back only, never deleting: an interruption may have fallen in the middle of a restore, when the
        # files already back in place are indistinguishable from what the interrupted run wrote.
        _move_back(output_dir, replaced)
        _LOGGER.warning(
            "restored the earlier %s outputs an interrupted postprocess run had set aside in %s", name, output_dir
        )
    matches = _declared_output_files(output_dir, patterns)
    saved: Path | None = None
    if matches and not force:
        raise FileExistsError(_refusal(matches, receipt))
    if matches or receipt.is_file() or receipt.is_symlink():
        saved = _set_aside(output_dir, matches, receipt)
    started_at = utc_now()
    try:
        try:
            completed = subprocess.run(
                [str(script)],
                cwd=output_dir,
                env=environment,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            raise ValueError(f"cannot run postprocess script {script} for job {record.job_id}: {exc}") from exc
        document = {
            "format": RECEIPT_FORMAT,
            "format_version": 1,
            "script": name,
            "workflow_id": resolved.workflow_id,
            "workspace_id": record.workspace_id,
            "job_id": record.job_id,
            "started_at": started_at,
            "finished_at": utc_now(),
            "returncode": completed.returncode,
            "outputs": None if outputs is None else list(outputs),
        }
        try:
            _fs.write_file(_fs.loc(receipt), json_bytes(document) + b"\n", durable=True)
        except OSError as exc:
            raise ValueError(f"cannot write the postprocess receipt {receipt}: {exc}") from exc
    except BaseException:
        if saved is not None:
            _restore(output_dir, patterns, saved)
        raise
    if saved is not None:
        if completed.returncode == 0:
            _discard(output_dir, saved)
        else:
            _restore(output_dir, patterns, saved)
    return PostprocessResult(
        script=name,
        workspace_id=record.workspace_id,
        job_id=record.job_id,
        output_dir=output_dir,
        returncode=completed.returncode,
        stdout=completed.stdout,
        stderr=completed.stderr,
        receipt=receipt,
        files=tuple(_declared_output_files(output_dir, patterns)) if completed.returncode == 0 else (),
    )


def _producing_provider(
    workspace: Workspace, record: JobRecord, snapshots: list[Path], *, allow_job_tree: bool = False
) -> ResolvedWorkflow | WorkflowProvider:
    """Return the provider of the workflow that produced *record*'s outputs, trusted as ``collect`` trusts it.

    A registration (in-process, or an installed plugin, by the job's short name, then its id) is used; the job's
    workspace installation or own tree (verified against its pin, snapshotted into *snapshots*, which the caller
    removes after the run) only with *allow_job_tree*, as ``collect`` runs a collector from it only with
    ``--allow-job-collector``. Neither is a ``ValueError``.
    """

    from .collecting import _job_provider, _producing_workflow, _registered_provider

    provider = _registered_provider(record)
    if provider is not None:
        return provider
    producing, _name = _producing_workflow(record)
    if not allow_job_tree:
        raise ValueError(
            f"workflow {producing!r} is not registered; use --workflow-dir PACKAGE (or --allow-job-collector with "
            "httk collect) to run the script from the job's installed workflow package"
        )
    provider, reason = _job_provider(workspace, record, producing, snapshots)
    if provider is None:
        raise ValueError(f"workflow {producing!r} cannot run postprocess scripts: {reason}")
    return provider


def _run_for_record(
    workspace: Workspace,
    record: JobRecord,
    name: str,
    *,
    workflow: ResolvedWorkflow | WorkflowProvider | None,
    output_root: Path,
    timeout: float | None,
    force: bool,
) -> PostprocessResult:
    """Run *name* on *record* from *workflow*, or by default from the producing workflow (:func:`_producing_provider`).

    Without *workflow*, an unresolvable producing workflow is a ``ValueError``.
    """

    from .collecting import _remove_snapshots

    snapshots: list[Path] = []
    try:
        selected = workflow or _producing_provider(workspace, record, snapshots)
        return run_postprocess_script(selected, name, record, output_root=output_root, timeout=timeout, force=force)
    finally:
        _remove_snapshots(snapshots)


def postprocess(
    job: str | JobRef | ScaffoldedJob,
    script: str,
    *,
    workspace: Workspace | None = None,
    output_dir: str | os.PathLike[str] | None = None,
    workflow_dir: str | os.PathLike[str] | None = None,
    timeout: float = DEFAULT_POSTPROCESS_TIMEOUT,
    force: bool = False,
) -> PostprocessResult:
    """Run the declared postprocess *script* on one collectable job, as ``httk postprocess SCRIPT JOB`` does.

    :param job: Select the job: a selector string (UUID, key, tag, unique prefix,
        or a path to or inside a job, relative to the current directory) naming
        exactly one job, or a job reference or scaffolded job, found by its id
        wherever its state has moved it since.
    :param script: Name the manifest-declared postprocess script.
    :param workspace: Read the job from this workspace; by default the one
        enclosing the current directory.
    :param output_dir: Override the output root for this run (see
        :func:`~httk.workflow.postprocessing.postprocess_root`).
    :param workflow_dir: Take the script from this workflow package instead of
        the producing workflow's registered provider.
    :param timeout: Limit the script's run time in seconds.
    :param force: Replace the script's existing declared outputs instead of refusing the run.
    :return: The captured result, with
        :attr:`~httk.workflow.postprocessing.PostprocessResult.files` listing the produced files.
    :raises ValueError: If there is no workspace, the job is not found, not
        unique, not in a collectable state or unreadable, the workflow is not
        registered, or the script cannot be resolved or run.
    :raises FileExistsError: If declared outputs already exist and *force* is false.
    """

    from . import _kernel
    from .collecting import COLLECTABLE_STATES, record_of
    from .introspection import resolve_job_selectors
    from .packages import load_workflow_package
    from .scaffold import ScaffoldedJob
    from .workspace import Workspace

    if workspace is None:
        root = Workspace.discover()
        if root is None:
            raise ValueError("no workspace: pass workspace=")
        workspace = Workspace(root)
    if isinstance(job, str):
        refs = resolve_job_selectors(workspace, Path.cwd(), [job])
        if len(refs) != 1:
            raise ValueError(f"job selector {job!r} names {len(refs)} jobs; postprocess takes exactly one")
        ref = refs[0]
    else:
        given = job.ref if isinstance(job, ScaffoldedJob) else job
        found = None
        if given.placement is not None:
            found = _kernel.locate(workspace, given.job_id, placement_hint=given.placement)
        if found is None:  # owned when observed, or moved to another placement since
            found = _kernel.locate(workspace, given.job_id, placement_hint=None, exhaustive=True)
        if found is None:
            raise ValueError(f"job {given.job_id} is not in workspace {workspace.root}")
        ref = found
    if ref.state not in COLLECTABLE_STATES:
        raise ValueError(f"job {ref.job_key} is {ref.state}; not a postprocessable state")
    record = record_of(workspace, ref)
    if record is None:
        raise ValueError(f"job {ref.job_key} has no readable job.json")
    return _run_for_record(
        workspace,
        record,
        script,
        workflow=None if workflow_dir is None else load_workflow_package(Path(workflow_dir), register=False),
        output_root=postprocess_root(workspace, None if output_dir is None else os.fspath(output_dir)),
        timeout=timeout,
        force=force,
    )


def _timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError(f"timestamp must be a string, got {value!r}")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError(f"timestamp has no time zone: {value!r}")
    return parsed


def _read_receipt(path: Path) -> tuple[bytes, dict[str, Any]]:
    """Return the receipt's bytes and validated document; raise ``ValueError`` when it is unusable."""

    data = path.read_bytes()
    try:
        document = json.loads(data)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"postprocess receipt {path} is not JSON: {exc}") from exc
    if (
        not isinstance(document, dict)
        or document.get("format") != RECEIPT_FORMAT
        or document.get("format_version") != 1
    ):
        raise ValueError(f"postprocess receipt {path} is not a {RECEIPT_FORMAT} version 1 document")
    returncode = document.get("returncode")
    outputs = document.get("outputs")
    workflow_id = document.get("workflow_id")
    if (
        not isinstance(returncode, int)
        or isinstance(returncode, bool)
        or not (workflow_id is None or isinstance(workflow_id, str))
        or not (
            outputs is None
            or (
                isinstance(outputs, list)
                and outputs
                and all(isinstance(pattern, str) and _valid_output_pattern(pattern) for pattern in outputs)
            )
        )
    ):
        raise ValueError(f"postprocess receipt {path} has an invalid returncode, workflow_id or outputs")
    try:
        document["started_at"] = _timestamp(document.get("started_at"))
        document["finished_at"] = _timestamp(document.get("finished_at"))
    except ValueError as exc:
        raise ValueError(f"postprocess receipt {path} has an invalid time: {exc}") from exc
    return data, document


def _output_file(output_dir: Path, relative: PurePosixPath) -> Path | None:
    """Return the regular file at *relative* below *output_dir*, or ``None`` when it must not be collected.

    A dot-prefixed component, a symlink in any component, or a path resolving
    outside *output_dir* excludes it.
    """

    if any(part.startswith(".") for part in relative.parts):
        return None
    path = output_dir.joinpath(*relative.parts)
    if any(output_dir.joinpath(*relative.parts[:index]).is_symlink() for index in range(1, len(relative.parts) + 1)):
        return None
    if not path.is_file() or not path.resolve().is_relative_to(output_dir.resolve()):
        return None
    return path


def _declared_output_files(output_dir: Path, patterns: Iterable[str]) -> list[Path]:
    """Return the regular files below *output_dir* matching *patterns*, absolute, sorted and each once.

    A file reached through a symlink, with a dot-prefixed component (the receipt and ``.httk-replaced/`` among
    them), or resolving outside *output_dir* never matches. A trailing ``**`` component matches the files below,
    as ``**/*`` does, on every Python version.
    """

    output_dir = output_dir.absolute()
    found: set[Path] = set()
    for pattern in patterns:
        if pattern == "**" or pattern.endswith("/**"):
            pattern += "/*"
        for candidate in output_dir.glob(pattern):
            relative = PurePosixPath(candidate.relative_to(output_dir).as_posix())
            if (path := _output_file(output_dir, relative)) is not None:
                found.add(path)
    return sorted(found)


def _collect_one(
    record: JobRecord, script: str, root: Path, workspace_root: Path, url_prefix: str
) -> CollectedPostprocess:
    from httk.core import FileRecord, reader_format_for

    output_dir = root.joinpath(*record.placement.parts, record.job_key, script)
    receipt = output_dir / RECEIPT_NAME
    if output_dir.is_symlink() or (output_dir.exists() and not output_dir.resolve().is_relative_to(root.resolve())):
        return CollectedPostprocess(script, record, error=f"postprocess output directory is unsafe: {output_dir}")
    if not receipt.exists():
        return CollectedPostprocess(script, record, skipped=f"not postprocessed with {script}")
    try:
        data, document = _read_receipt(receipt)
    except (OSError, ValueError) as exc:
        return CollectedPostprocess(script, record, error=str(exc))
    times = {
        "workflow_id": document["workflow_id"],
        "started_at": document["started_at"],
        "finished_at": document["finished_at"],
    }
    if document["returncode"] != 0:
        reason = f"postprocess {script} failed (exit {document['returncode']})"
        return CollectedPostprocess(script, record, skipped=reason, **times)
    if document["outputs"] is None:
        return CollectedPostprocess(script, record, skipped=f"{script} declares no outputs", **times)
    matched: dict[str, Path] = {}
    try:
        for pattern in document["outputs"]:
            if _GLOB_CHARACTERS.isdisjoint(pattern) and _output_file(output_dir, PurePosixPath(pattern)) is None:
                error = (
                    f"required postprocess output {output_dir / pattern} is missing, "
                    "not a regular file, or reached through a symlink"
                )
                return CollectedPostprocess(script, record, error=error, **times)
        for path in _declared_output_files(output_dir, document["outputs"]):
            matched[path.relative_to(output_dir.absolute()).as_posix()] = path
        if not matched:
            return CollectedPostprocess(script, record, skipped="no output files", **times)
        files = tuple(
            (
                relative,
                FileRecord(
                    url=f"{url_prefix}/{path.relative_to(workspace_root).as_posix()}",
                    name=path.name,
                    size=path.stat().st_size,
                    sha256=sha256_file(path),
                    format=reader_format_for(path.name),
                    content_sha256=content_sha256_or_none(path),
                ),
            )
            for relative, path in sorted(matched.items())
        )
        unchanged = receipt.read_bytes() == data
    except (OSError, ValueError) as exc:
        return CollectedPostprocess(script, record, error=f"cannot read postprocess output: {exc}", **times)
    if not unchanged:
        return CollectedPostprocess(
            script, record, error="postprocess output changed during collection; rerun collect", **times
        )
    return CollectedPostprocess(script, record, files=files, **times)


def collect_postprocess(
    workspace: Workspace,
    script: str,
    *,
    states: Iterable[str] = ("succeeded",),
    placement: str | PurePosixPath | None = None,
    jobs: Iterable[str] | None = None,
    on_skipped: Callable[[str], None] | None = None,
    steps: Iterable[str] | None = None,
    force: bool = False,
) -> Iterator[CollectedPostprocess]:
    """Describe the declared output files of *script*'s last run on each selected job.

    Jobs are selected exactly as :func:`~httk.workflow.collecting.job_records`
    selects them. Each job's receipt decides what is collected: no receipt, a
    failed run, a script declaring no ``outputs``, or nothing matching skip the
    job; an unusable receipt, a missing literal (required) output, or a receipt
    rewritten while the files were hashed make it an error. Files reached
    through a symlink, or with a dot-prefixed component (the receipt itself
    among them), are never collected. File URLs have the form
    ``data/<workspace name>/<workspace-relative path>`` like job files; nothing
    is read from the provider and nothing is created.

    :param workspace: Read jobs and their postprocess output from this workspace.
    :param script: Name the postprocess script whose output to collect.
    :param states: Select the stopped states to report.
    :param placement: Restrict results to this placement and its descendants.
    :param jobs: Collect only these jobs and their descendants.
    :param on_skipped: Receive the job key of every selected job dropped for an
        unreadable ``job.json``, forwarded to ``job_records``.
    :param steps: Collect only the jobs at one of these steps, as ``job_records`` selects them.
    :param force: Collect unlocked jobs (debug mode) too; without it each is an error.
    :return: A lazy iterator with one item per selected readable job.
    :raises ValueError: If *script* is not a single path component, or the
        postprocess root is not inside the workspace (a ``postprocess.directory``
        setting elsewhere).
    """

    from .collecting import _UNLOCKED_REASON, _workspace_name, job_records

    _check_script_name(script)
    root = postprocess_root(workspace, None)
    workspace_root = workspace.root
    if not root.resolve().is_relative_to(workspace_root.resolve()):
        raise ValueError(
            f"postprocess output can only be collected from the workspace's own {POSTPROCESS_DIRECTORY}/ "
            f"directory, not {root}: unset postprocess.directory and rerun the script"
        )
    url_prefix = f"data/{_workspace_name(workspace)}"
    records = job_records(workspace, states=states, placement=placement, on_skipped=on_skipped, jobs=jobs, steps=steps)
    return (
        CollectedPostprocess(script, record, error=_UNLOCKED_REASON)
        if not force and record.job.get("unlocked") is not None
        else _collect_one(record, script, root, workspace_root, url_prefix)
        for record in records
    )


__all__ = [
    "DEFAULT_POSTPROCESS_TIMEOUT",
    "CollectedPostprocess",
    "PostprocessResult",
    "collect_postprocess",
    "postprocess",
    "postprocess_root",
    "run_postprocess_script",
]

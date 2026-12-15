"""The postprocess command."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from ..collecting import COLLECTABLE_STATES, DEFAULT_COLLECT_STATES, job_records
from ..errors import WorkflowError
from ..introspection import resolve_job_selectors
from ..packages import load_workflow_package
from ..postprocessing import DEFAULT_POSTPROCESS_TIMEOUT, PostprocessResult, _run_for_record, postprocess_root
from ..workspace import Workspace
from ._common import _add_step_option, _leaf, _local_root

#: How much of a failing script's stderr to keep in a report, from its tail.
_STDERR_TAIL_LIMIT = 2000


def _stderr_tail(stderr: str) -> str:
    """Return the trailing portion of *stderr*, bounded to :data:`_STDERR_TAIL_LIMIT`."""

    stripped = stderr.strip()
    if len(stripped) <= _STDERR_TAIL_LIMIT:
        return stripped
    return "…" + stripped[-_STDERR_TAIL_LIMIT:]


def _stderr_last_line(stderr: str) -> str:
    """Return the last non-blank line of *stderr*, or the empty string."""

    lines = [line for line in stderr.splitlines() if line.strip()]
    return lines[-1] if lines else ""


def _result_mapping(result: PostprocessResult, record: Any) -> dict[str, object]:
    mapping: dict[str, object] = {
        "format": "httk-workflow-postprocess",
        "format_version": 2,
        "workspace_id": result.workspace_id,
        "job_id": result.job_id,
        "job_key": record.job_key,
        "script": result.script,
        "returncode": result.returncode,
        "output_dir": str(result.output_dir),
        "files": [str(path) for path in result.files],
    }
    if result.returncode != 0 and result.stderr.strip():
        mapping["stderr"] = _stderr_tail(result.stderr)
    return mapping


def _error_mapping(record: Any, script: str, error: str) -> dict[str, object]:
    return {
        "format": "httk-workflow-postprocess",
        "format_version": 2,
        "workspace_id": record.workspace_id,
        "job_id": record.job_id,
        "job_key": record.job_key,
        "script": script,
        "error": error,
    }


def handle_postprocess(arguments: argparse.Namespace, context: Any) -> int:
    """Run one curated script for each selected collected job."""

    workspace = Workspace(_local_root(arguments, context, action="postprocess"))
    resolved = None
    if arguments.workflow_dir is not None:
        resolved = load_workflow_package(arguments.workflow_dir, register=False)
    output_root = postprocess_root(workspace, arguments.output_dir)
    failed = False

    wanted: set[str] | None = None
    if arguments.jobs:
        if arguments.state or arguments.step or arguments.placement is not None:
            print("job selectors cannot be combined with --state, --step or --placement", file=sys.stderr)
            return 2
        try:
            refs = resolve_job_selectors(workspace, context.cwd, arguments.jobs)
        except (WorkflowError, ValueError) as exc:
            print(f"{exc}", file=sys.stderr)
            return 1
        wanted = set()
        for ref in refs:
            if ref.state not in COLLECTABLE_STATES:
                failed = True
                print(f"{ref.job_key}\t{arguments.script}\tERROR\tjob is {ref.state}; not a postprocessable state")
                continue
            wanted.add(ref.job_id)
        states: tuple[str, ...] = COLLECTABLE_STATES
        placement = None
    else:
        states = tuple(arguments.state or DEFAULT_COLLECT_STATES)
        placement = arguments.placement

    for record in job_records(workspace, states=states, placement=placement, steps=arguments.step):
        if wanted is not None:
            if record.job_id not in wanted:
                continue
            wanted.discard(record.job_id)
        try:
            result = _run_for_record(
                workspace,
                record,
                arguments.script,
                workflow=resolved,
                output_root=output_root,
                timeout=arguments.timeout,
                force=arguments.force,
            )
        except (OSError, ValueError, RuntimeError) as exc:
            failed = True
            error = _error_mapping(record, arguments.script, str(exc))
            if arguments.json:
                print(json.dumps(error, sort_keys=True, separators=(",", ":")))
            else:
                print(f"{record.job_key}\t{arguments.script}\tERROR\t{exc}")
            continue
        failed |= result.returncode != 0
        if arguments.json:
            print(json.dumps(_result_mapping(result, record), sort_keys=True, separators=(",", ":")))
        elif result.returncode != 0:
            line = f"{record.job_key}\t{result.script}\t{result.returncode}\t{result.output_dir}"
            tail = _stderr_last_line(result.stderr)
            print(f"{line}\t{tail}" if tail else line)
        elif not arguments.quiet:
            print(f"{record.job_key}\t{result.script}\t{result.returncode}\t{result.output_dir}")
            for path in result.files:
                print(f"\t{path}")
    if wanted:
        failed = True
        for job_id in sorted(wanted):
            print(f"{job_id}\t{arguments.script}\tERROR\tno collectable record for this job", file=sys.stderr)
    return 1 if failed else 0


def build_postprocess_parser(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    parser = _leaf(
        subparsers,
        "postprocess",
        summary="run a curated workflow postprocess script",
        description="Run a manifest-declared postprocess script against collected jobs",
        handler=handle_postprocess,
    )
    parser.add_argument("script", metavar="SCRIPT", help="declared postprocess script name")
    parser.add_argument(
        "-w",
        "--workspace",
        metavar="WORKSPACE",
        help="the workspace to postprocess (default: the enclosing workspace, this project's workspace, or the per-user default)",
    )
    parser.add_argument("--workflow-dir", metavar="PKG", help="use this workflow package for every job")
    parser.add_argument(
        "-s",
        "--state",
        action="append",
        metavar="STATE",
        choices=COLLECTABLE_STATES,
        help=f"job state to postprocess (repeatable, default: {', '.join(DEFAULT_COLLECT_STATES)})",
    )
    _add_step_option(
        parser,
        help_text="postprocess only jobs at this step: the current activation's, else the initial step (repeatable)",
    )
    parser.add_argument("--placement", metavar="PREFIX", help="postprocess only jobs at or below this placement")
    parser.add_argument(
        "--output-dir",
        metavar="DIR",
        help="output root for this run, outside the workspace (default: the postprocess.directory setting, "
        "or <workspace>/postprocess); a relative path resolves against the current directory",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_POSTPROCESS_TIMEOUT,
        metavar="SECONDS",
        help=f"script timeout (default: {DEFAULT_POSTPROCESS_TIMEOUT:g})",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="replace this script's earlier declared outputs; without it a job whose declared outputs already "
        "exist is refused",
    )
    output = parser.add_mutually_exclusive_group()
    output.add_argument("--json", action="store_true", help="emit one JSON object per job")
    output.add_argument(
        "--quiet", action="store_true", help="print nothing for a job whose script exited 0; failures still print"
    )
    parser.add_argument(
        "jobs",
        nargs="*",
        default=[],
        metavar="JOB",
        help="postprocess only these jobs (UUID, key, tag, unique prefix, or a path to or inside a job); "
        "mutually exclusive with --state/--step/--placement",
    )
    parser.set_defaults(jobs_parser=parser)


__all__ = ["build_postprocess_parser", "handle_postprocess"]

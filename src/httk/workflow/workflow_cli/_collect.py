"""The top-level ``httk collect`` command: workspaces and recognized calculations."""

import argparse
import json
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import datetime
from itertools import chain
from pathlib import Path

from httk.core.cli import CLIContext
from httk.core.project.sealing import SealSignerError

from ..calculations import DirectoryClaim, claims, collect_tree
from ..collecting import (
    _UNLOCKED_REASON,
    COLLECTABLE_STATES,
    DEFAULT_COLLECT_STATES,
    CollectedJob,
    JobRecord,
    _child_runs,
    _remove_snapshots,
    collect,
    job_records,
)
from ..errors import ResolutionMiss, SealError
from ..introspection import selector_is_path
from ..models import POSTPROCESS_DIRECTORY
from ..postprocessing import (
    DEFAULT_POSTPROCESS_TIMEOUT,
    _producing_provider,
    _run_for_record,
    collect_postprocess,
    postprocess_root,
)
from ..provenance import _attempt_times
from ..seals import SealKey, default_workspace_keys, job_releases_path, tree_ledger_keys
from ..storing import _collected_mapping, _record_selection, _stored_runs, store_collected, store_postprocess
from ..workspace import Workspace
from ._common import _LOGGER, _add_step_option, _leaf, _local_root
from ._postprocess import _error_mapping, _result_mapping

CLAIM_FORMAT = "httk-collect-claim"
CLAIM_FORMAT_VERSION = 1
#: Options that only apply to one kind of collect target, with their flags.
_TREE_ONLY = (("dry_run", "--dry-run"), ("prefer", "--prefer"), ("exclude", "--exclude"), ("collector", "--collector"))
_WORKSPACE_ONLY = (
    ("state", "--state"),
    ("step", "--step"),
    ("placement", "--placement"),
    ("job", "--job"),
    ("raw", "--raw"),
    ("allow_job_collector", "--allow-job-collector"),
    ("force", "--force"),
    ("recollect", "--recollect"),
)
#: Options that do not apply with ``--postprocess``, with their flags.
_NOT_POSTPROCESS = (("raw", "--raw"), *_TREE_ONLY)


def _positive_int(value: str) -> int:
    """Parse one positive CLI integer, rejecting bool-like API values elsewhere."""

    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return parsed


def add_records_option(parser: argparse.ArgumentParser) -> None:
    """Declare the repeatable ``--records TYPE=NAME[,NAME...]`` collect option.

    :param parser: The collect parser the option is added to.
    """

    parser.add_argument(
        "--records",
        action="append",
        metavar="TYPE=NAME[,NAME...]",
        help=(
            "with --into, declare and store entries of this type only as these registered records, in order, "
            "converting other values to the first (structures=atomistic-numeric-unitcell-structure stores "
            "float structures, a lossy choice); repeatable, once per type (default: every registered record)"
        ),
    )


def add_validate_option(parser: argparse.ArgumentParser) -> None:
    """Declare the ``--validate`` collect option.

    :param parser: The collect parser the option is added to.
    """

    parser.add_argument(
        "--validate",
        action="store_true",
        help=(
            "validate records with their record class's checks before storing them "
            "(off by default: stores trust their input)"
        ),
    )


def records_option(arguments: argparse.Namespace) -> dict[str, tuple[str, ...]] | None:
    """Parse and validate the ``--records`` options into an ``entry_records`` selection.

    :param arguments: The parsed collect arguments.
    :return: The selection by entry type, or ``None`` when no ``--records`` was given.
    :raises ValueError: If a value is malformed, a type is given twice, ``--into``
        is missing, or the selection names an unknown type or record.
    """

    if not arguments.records:
        return None
    if arguments.into is None:
        raise ValueError("--records only applies with --into")
    selection: dict[str, list[str]] = {}
    for value in arguments.records:
        entry_type, separator, text = value.partition("=")
        names = text.split(",")
        if not separator or not entry_type or not all(names):
            raise ValueError(f"--records must be spelled TYPE=NAME[,NAME...], not {value!r}")
        if entry_type in selection:
            raise ValueError(f"--records names entry type {entry_type!r} twice; list its records in one option")
        selection[entry_type] = names
    return _record_selection(selection)


def _emit_collect_summary(
    *,
    collected: int,
    degraded: int,
    unfulfilled_roles: int,
    storage_errors: int,
    skipped_unreadable: int,
    unclaimed: int | None = None,
    revised: int | None = None,
    already_collected: int | None = None,
    identical: int | None = None,
) -> int:
    """Print the trailing collect-summary line and return the sweep exit code.

    The exit code is ``0`` only when nothing was degraded, no store failed, and
    nothing was skipped for an unreadable ``job.json``; unfulfilled roles alone
    do not fail the sweep, they are reported for triage.

    :param collected: Count the jobs collected without degradation.
    :param degraded: Count the degraded jobs.
    :param unfulfilled_roles: Count the declared output roles left unfulfilled.
    :param storage_errors: Count the jobs a ``--into`` store could not persist.
    :param skipped_unreadable: Count the jobs dropped for an unreadable payload.
    :param unclaimed: Count the directories a collector declined, for a tree sweep.
    :param revised: Count the jobs whose stored entries gained a revision, with ``--into``.
    :param already_collected: Count the jobs skipped because the store already
        holds their latest run, with ``--into`` on a workspace.
    :param identical: Count the jobs whose stored run was kept because only its
        times differed (``--skip-identical``), with ``--into``.
    :return: ``0`` on a fully clean sweep, ``1`` otherwise.
    """

    summary: dict[str, object] = {
        "format": "httk-workflow-collect-summary",
        "format_version": 2,
        "collected": collected,
        "degraded": degraded,
        "unfulfilled_roles": unfulfilled_roles,
        "storage_errors": storage_errors,
        "skipped_unreadable": skipped_unreadable,
    }
    if unclaimed is not None:
        summary["unclaimed"] = unclaimed
    if revised is not None:
        summary["revised"] = revised
    if already_collected is not None:
        summary["already_collected"] = already_collected
    if identical is not None:
        summary["identical"] = identical
    print(json.dumps(summary, sort_keys=True, separators=(",", ":")))
    return 0 if degraded == 0 and storage_errors == 0 and skipped_unreadable == 0 else 1


def _ledger_settings(
    arguments: argparse.Namespace, resolve_keys: Callable[[], Sequence[SealKey]]
) -> tuple[str | None, Sequence[SealKey]]:
    """Resolve the id-ledger path and signing keys for a ``--into`` sweep.

    A ledger is on by default at ``<into>.ids.sqlite`` so entry ids stay stable
    across rebuilds; ``--no-id-ledger`` opts out and ``--id-ledger PATH``
    relocates it. A sweep with no resolvable workspace signing key falls back to
    no ledger with a loud warning rather than failing the collect.

    :param arguments: The parsed collect arguments.
    :param resolve_keys: Resolve the signing keys; it raises
        :class:`~httk.workflow.errors.SealError` or returns none when no key is available.
    :return: The ledger path (or ``None`` when disabled) and the signing keys.
    """

    if arguments.no_id_ledger:
        _LOGGER.warning(
            "--no-id-ledger: entry ids for %s are store-minted and will NOT be stable across rebuilds.",
            arguments.into,
        )
        return None, ()
    try:
        keys = resolve_keys()
    except SealSignerError:
        # A key of seal.keys that cannot sign fails the command: never a silent ledger without the signer it names.
        raise
    except SealError as exc:
        _LOGGER.warning(
            "no signing key is available to seal an id ledger (%s); entry ids for %s are store-minted and will "
            "NOT be stable across rebuilds. Configure seal.keys, or pass --no-id-ledger to silence this.",
            exc,
            arguments.into,
        )
        return None, ()
    if not keys:
        return None, ()
    if not arguments.id_ledger:
        default_path = Path(f"{arguments.into}.ids.sqlite")
        legacy_path = Path(f"{arguments.into}.ids.json")
        if not default_path.exists() and legacy_path.exists():
            raise ValueError(
                f"the id ledger format changed to sqlite: {default_path} does not exist, but a legacy JSON "
                f"ledger {legacy_path} does. Creating a fresh ledger here would re-mint every id from 1. "
                "Migrate the old ledger to sqlite, or pass --id-ledger PATH / --no-id-ledger explicitly."
            )
    return arguments.id_ledger or f"{arguments.into}.ids.sqlite", keys


def _postprocess_outputs(
    arguments: argparse.Namespace,
    workspace: Workspace,
    jobs: Sequence[str] | None,
    stored: Mapping[str, object],
    changed: set[str],
    ledger: tuple[str | None, Sequence[SealKey]],
) -> int:
    """Run each ``--postprocess`` script where the store lacks its output, then store what it produced.

    A job is skipped for a script when the store holds that script's run of it,
    unless ``--rerun-postprocess`` is given or the job's run is in *changed*
    (stored for the first time or revised by this sweep). Otherwise the script
    runs in replace mode from the producing workflow's registered provider; a
    workflow that does not declare it is counted, not reported. Prints the
    error lines, the stored reports and one summary line per script.

    :param arguments: The parsed collect arguments.
    :param workspace: The workspace collected.
    :param jobs: The ``--job`` selectors, resolved against the CLI's directory.
    :param stored: The run source ids the store held before the sweep (the job part stores no postprocess run).
    :param changed: The run source ids this sweep stored for the first time or revised.
    :param ledger: The id-ledger path and keys the job part resolved.
    :return: ``1`` when a script, its collection or its storage failed, else ``0``.
    """

    states = arguments.state or DEFAULT_COLLECT_STATES
    dropped = 0

    def _dropped(_job_key: str) -> None:
        nonlocal dropped
        dropped += 1

    records = list(
        job_records(
            workspace,
            states=states,
            placement=arguments.placement,
            jobs=jobs,
            steps=arguments.step,
            on_skipped=_dropped,
        )
    )
    failed = False

    def _emit(mapping: Mapping[str, object]) -> None:
        print(json.dumps(mapping, sort_keys=True, separators=(",", ":")))

    for script in arguments.postprocess:
        ran: set[str] = set()
        run_errors = declared = not_declared = unresolved = already = 0
        unreadable = dropped
        for record in records:
            source = f"{record.workspace_id}:{record.job_id}"
            if not arguments.rerun_postprocess and source not in changed and f"{source}:postprocess:{script}" in stored:
                already += 1
                continue
            # Resolved here, as _run_for_record would, so an undeclared script is told apart without parsing errors.
            snapshots: list[Path] = []
            try:
                try:
                    provider = _producing_provider(
                        workspace, record, snapshots, allow_job_tree=arguments.allow_job_collector
                    )
                except ValueError as exc:
                    run_errors += 1
                    unresolved += 1
                    _emit(_error_mapping(record, script, str(exc)))
                    continue
                if script not in provider.postprocess_scripts:
                    not_declared += 1
                    continue
                declared += 1
                if not arguments.force and record.job.get("unlocked") is not None:
                    run_errors += 1
                    _emit(_error_mapping(record, script, _UNLOCKED_REASON))
                    continue
                try:
                    result = _run_for_record(
                        workspace,
                        record,
                        script,
                        workflow=provider,
                        output_root=workspace.root / POSTPROCESS_DIRECTORY,
                        timeout=DEFAULT_POSTPROCESS_TIMEOUT,
                        force=True,
                    )
                except (OSError, ValueError, RuntimeError) as exc:
                    run_errors += 1
                    _emit(_error_mapping(record, script, str(exc)))
                    continue
            finally:
                _remove_snapshots(snapshots)
            if result.returncode != 0:
                run_errors += 1
                error = f"postprocess {script} failed (exit {result.returncode}); its earlier output is kept"
                _emit({**_result_mapping(result, record), "error": error})
                continue
            ran.add(record.job_id)
        # A misspelled name: some job's workflow is known not to declare it and none is known to.
        misspelled = bool(not_declared and not declared and not unresolved)
        run_errors += misspelled

        reports: list[dict[str, object]] = []
        if ran:

            def _unreadable(_job_key: str) -> None:
                nonlocal unreadable
                unreadable += 1

            items = [
                item
                for item in collect_postprocess(
                    workspace, script, states=states, jobs=sorted(ran), on_skipped=_unreadable, force=arguments.force
                )
                # A selector also selects descendants; only the jobs the script ran on are collected.
                if item.record.job_id in ran
            ]
            reports = store_postprocess(
                items,
                arguments.into,
                id_base=arguments.id_base,
                id_series=arguments.id_series,
                ledger_path=ledger[0],
                ledger_keys=ledger[1],
                upgrade=arguments.upgrade,
                validate=arguments.validate,
            )
        for report in reports:
            _emit(report)
        # The stored, revised and unchanged counts are disjoint; stored counts runs stored for the first time.
        errors = run_errors + sum("error" in report or "storage_error" in report for report in reports)
        summary: dict[str, object] = {
            "format": "httk-workflow-postprocess-collect-summary",
            "format_version": 2,
            "script": script,
            "ran": len(ran),
            "not_declared": not_declared,
            "already_collected": already,
            "stored": sum(
                report["stored"] is not None and not report["unchanged"] and not report["revised"] for report in reports
            ),
            "revised": sum(bool(report["revised"]) for report in reports),
            "unchanged": sum(bool(report["unchanged"]) for report in reports),
            "skipped": sum("skipped" in report for report in reports),
            "errors": errors,
            "unreadable": unreadable,
        }
        if misspelled:
            summary["error"] = f"no selected job's workflow declares postprocess script {script!r}"
        _emit(summary)
        failed |= bool(errors or unreadable)
    return 1 if failed else 0


def _collect_target(arguments: argparse.Namespace, context: CLIContext) -> tuple[bool, Path]:
    """Resolve what ``httk collect`` collects: ``(is_tree, path)``.

    No PATH resolves a workspace as every workspace command does. A PATH that is
    not a directory is a registered workspace name. A directory is collected as
    the workspace it is the root of, refused when it lies inside a workspace,
    and otherwise walked as a calculation tree.
    """

    if arguments.path is None:
        return False, _local_root(arguments, context, action="collect from")
    if arguments.workspace is not None:
        raise ValueError("give either PATH or --workspace, not both")
    candidate = Path(arguments.path).expanduser()
    if not candidate.is_absolute():
        candidate = Path(context.cwd) / candidate
    if not candidate.is_dir():
        arguments.workspace = arguments.path
        try:
            return False, _local_root(arguments, context, action="collect from")
        except ResolutionMiss:
            raise ValueError(f"PATH is neither a directory nor a registered workspace name: {arguments.path}") from None
    candidate = candidate.resolve()
    enclosing = Workspace.discover(candidate)
    if enclosing is None:
        return True, candidate
    if enclosing == candidate:
        return False, candidate
    raise ValueError(
        f"{arguments.path} is inside workspace {enclosing}; collect {enclosing} (use --placement to narrow)"
    )


def _claim_mapping(claim: DirectoryClaim) -> dict[str, object]:
    return {
        "format": CLAIM_FORMAT,
        "format_version": CLAIM_FORMAT_VERSION,
        "directory": claim.directory,
        "kind": claim.kind,
        "collector": claim.collector,
        "priority": claim.priority,
        "identity": claim.identity,
        "reason": claim.reason,
        "also_matched": list(claim.also_matched),
        "duplicate_of": claim.duplicate_of,
        "consumes": list(claim.consumes),
    }


def handle_collect(arguments: argparse.Namespace, context: CLIContext) -> int:
    """Stream collected summaries of a workspace, a campaign's partitions or a calculation tree, or raw job records.

    When a job seal collection consulted can take current signatures, ``httk project upgrade`` is hinted once on
    stderr after the collection.
    """

    from ..collecting import _observe_seal_verdicts
    from ._seal import print_upgrade_hint

    with _observe_seal_verdicts() as observed:
        code = _collect(arguments, context)
    print_upgrade_hint(observed, context)
    return code


def _collect(arguments: argparse.Namespace, context: CLIContext) -> int:
    """Collect: the whole of :func:`handle_collect` but its upgrade hint."""

    workspaces: list[Workspace] = []
    if arguments.campaign:
        given = (("path", "PATH"), ("workspace", "--workspace"), ("job", "--job"), ("postprocess", "--postprocess"))
        for name, flag in given:
            if getattr(arguments, name) is not None:
                raise ValueError(f"{flag} does not apply with --campaign, which collects the partitions' workspaces")
        tree, root = False, Path(context.cwd)
    else:
        if arguments.partition:
            raise ValueError("--partition applies only with --campaign")
        tree, root = _collect_target(arguments, context)
        workspaces = [] if tree else [Workspace(root)]
    if arguments.postprocess is not None:
        if tree:
            raise ValueError("--postprocess only applies to a workspace, not a calculation tree")
        for name, flag in _NOT_POSTPROCESS:
            if getattr(arguments, name) not in (None, False):
                raise ValueError(f"--postprocess cannot be combined with {flag}")
        if arguments.into is None:
            raise ValueError("--postprocess requires --into: it runs the scripts and stores their output")
        # Refused before anything runs: only the workspace's own postprocess/ tree is collected.
        output_root = postprocess_root(workspaces[0], None)
        if output_root != workspaces[0].root / POSTPROCESS_DIRECTORY:
            raise ValueError(
                f"postprocess.directory sends postprocess output to {output_root}, outside the workspace: "
                "unset postprocess.directory to collect postprocess output"
            )
    elif arguments.rerun_postprocess:
        raise ValueError("--rerun-postprocess only applies with --postprocess")
    refused = _WORKSPACE_ONLY if tree else _TREE_ONLY
    for name, flag in refused:
        if getattr(arguments, name):
            raise ValueError(f"{flag} only applies to {'a workspace' if tree else 'a calculation tree'}")
    if arguments.into is not None and arguments.raw:
        raise ValueError("--into cannot be combined with --raw")
    if arguments.dry_run:
        dry_run_refused = (
            ("into", "--into"),
            ("fail_fast", "--fail-fast"),
            ("degraded", "--degraded"),
            ("batch_size", "--batch-size"),
            ("no_bare_runs", "--no-bare-runs"),
        )
        for name, flag in dry_run_refused:
            if getattr(arguments, name) not in (None, False):
                raise ValueError(f"--dry-run cannot be combined with {flag}")
    if arguments.into is not None and arguments.id_base is None:
        raise ValueError("--id-base is required with --into")
    if arguments.into is None and arguments.no_bare_runs:
        raise ValueError("--no-bare-runs only applies with --into")
    if arguments.into is None and arguments.upgrade:
        raise ValueError("--upgrade only applies with --into")
    if arguments.into is None and arguments.validate:
        raise ValueError("--validate only applies with --into")
    if arguments.into is None and arguments.recollect:
        raise ValueError("--recollect only applies with --into")
    if arguments.into is None and arguments.skip_identical:
        raise ValueError("--skip-identical only applies with --into")
    if arguments.job and arguments.placement:
        raise ValueError("--job cannot be combined with --placement")
    if arguments.degraded and arguments.raw:
        raise ValueError("--degraded filters collected summaries and cannot be combined with --raw")
    selection = records_option(arguments)
    if arguments.campaign:
        from ._campaign import campaign_workspaces

        workspaces = campaign_workspaces(arguments, context)
    skipped = 0
    unclaimed = 0
    already_collected = 0
    stored_before: dict[str, datetime | None] = {}
    skip: Callable[[JobRecord], bool] | None = None
    jobs: list[str] | None = None

    def _already_collected(record: JobRecord) -> bool:
        """Report a job whose latest run the store holds with the job's latest attempt finish time, and count it.

        A job that released files to another job is always collected: its collect re-points their stored URLs.
        So is a job with a child whose run the store lacks: its run gains the edge to the child's run once that
        is stored, which only a store of the job's run adds.
        """
        nonlocal already_collected
        finished = stored_before.get(f"{record.workspace_id}:{record.job_id}")
        if finished is None or finished != max(_attempt_times(record, "finished_at"), default=None):
            return False
        if job_releases_path(record.payload).exists():
            return False
        if any(source not in stored_before for _label, source in _child_runs(record)):
            return False
        already_collected += 1
        return True

    def _skip(_job_key: str) -> None:
        nonlocal skipped
        skipped += 1

    def _unclaimed(_claim: DirectoryClaim) -> None:
        nonlocal unclaimed
        unclaimed += 1

    if tree:
        options = {
            "collectors": arguments.collector or (),
            "prefer": arguments.prefer or (),
            "exclude": arguments.exclude or (),
        }
        if arguments.dry_run:
            for claim in claims(root, **options):
                print(json.dumps(_claim_mapping(claim), sort_keys=True, separators=(",", ":")))
            return 0
        collected_items: Iterable[CollectedJob] = collect_tree(
            root, fail_fast=arguments.fail_fast, on_unclaimed=_unclaimed, on_skipped=_skip, **options
        )

        def resolve_keys() -> Sequence[SealKey]:
            return tree_ledger_keys(root)

    else:
        cwd = Path(context.cwd)
        # The API resolves path selectors against the process directory; the CLI's is context.cwd.
        jobs = (
            None
            if arguments.job is None
            else [
                str(cwd / selector) if selector_is_path(workspaces[0], cwd, selector) else selector
                for selector in arguments.job
            ]
        )
        if arguments.raw:
            records = chain.from_iterable(
                job_records(
                    workspace,
                    states=arguments.state or DEFAULT_COLLECT_STATES,
                    placement=arguments.placement,
                    on_skipped=_skip,
                    jobs=jobs,
                    steps=arguments.step,
                )
                for workspace in workspaces
            )
            collected = 0
            for record in records:
                print(json.dumps(record.as_mapping(), sort_keys=True, separators=(",", ":")))
                collected += 1
            return _emit_collect_summary(
                collected=collected, degraded=0, unfulfilled_roles=0, storage_errors=0, skipped_unreadable=skipped
            )
        if arguments.into is not None:
            stored_before = _stored_runs(arguments.into)
            if not arguments.recollect:
                skip = _already_collected
        # A campaign's partitions are collected one workspace after another, as one sweep.
        collected_items = chain.from_iterable(
            collect(
                workspace,
                states=arguments.state or DEFAULT_COLLECT_STATES,
                placement=arguments.placement,
                allow_job_collector=arguments.allow_job_collector,
                on_skipped=_skip,
                fail_fast=arguments.fail_fast,
                batch_size=64 if arguments.batch_size is None else arguments.batch_size,
                jobs=jobs,
                steps=arguments.step,
                force=arguments.force,
                skip=skip,
            )
            for workspace in workspaces
        )

        def resolve_keys() -> Sequence[SealKey]:
            # A campaign's ledger is the project's: signed as a tree's, with the project's keys.
            return tree_ledger_keys(root) if arguments.campaign else default_workspace_keys(workspaces[0]).keys

    collected = degraded = unfulfilled_roles = storage_errors = revised = identical = 0
    changed: set[str] = set()
    ledger: tuple[str | None, Sequence[SealKey]] = (None, ())
    if arguments.into is not None:
        # --into resolves cross-job provenance in a second storage pass, so it
        # deliberately retains the sweep; ordinary reporting does not.
        items = list(collected_items)
        ledger = _ledger_settings(arguments, resolve_keys)
        reports = store_collected(
            items,
            arguments.into,
            id_base=arguments.id_base,
            id_series=arguments.id_series,
            ledger_path=ledger[0],
            ledger_keys=ledger[1],
            bare_runs=not arguments.no_bare_runs,
            upgrade=arguments.upgrade,
            entry_records=selection,
            validate=arguments.validate,
            skip_identical=arguments.skip_identical,
        )
        for item, report in zip(items, reports):
            degraded += item.missing_collector is not None
            collected += item.missing_collector is None
            unfulfilled_roles += len(item.unfulfilled)
            storage_errors += report.get("storage_error") is not None
            revised += bool(report.get("revised"))
            identical += bool(report.get("identical"))
            source = f"{item.record.workspace_id}:{item.record.job_id}"
            if report.get("stored") is not None and (report.get("revised") or source not in stored_before):
                changed.add(source)
            if not arguments.degraded or item.missing_collector is not None:
                print(json.dumps(report, sort_keys=True, separators=(",", ":")))
    else:
        for item in collected_items:
            degraded += item.missing_collector is not None
            collected += item.missing_collector is None
            unfulfilled_roles += len(item.unfulfilled)
            if not arguments.degraded or item.missing_collector is not None:
                print(json.dumps(_collected_mapping(item), sort_keys=True, separators=(",", ":")))
    status = _emit_collect_summary(
        collected=collected,
        degraded=degraded,
        unfulfilled_roles=unfulfilled_roles,
        storage_errors=storage_errors,
        skipped_unreadable=skipped,
        unclaimed=unclaimed if tree else None,
        revised=revised if arguments.into is not None else None,
        already_collected=already_collected if arguments.into is not None and not tree else None,
        identical=identical if arguments.into is not None else None,
    )
    if arguments.postprocess is not None:
        status = max(status, _postprocess_outputs(arguments, workspaces[0], jobs, stored_before, changed, ledger))
    return status


def build_collect_parser(
    subparsers: "argparse._SubParsersAction[argparse.ArgumentParser]", *, program: str | None = None
) -> None:
    """Declare the top-level ``collect`` command.

    :param subparsers: The subparser action the command is added to.
    :param program: The program name its usage shows, when it is mounted standalone.
    """

    parser = _leaf(
        subparsers,
        "collect",
        summary="collect workspaces and recognized calculations into records",
        description=(
            "Collect finished jobs from an execution workspace (or, with --campaign, from every partition of this "
            "project's campaign), or walk a directory tree and collect the finished calculations that registered "
            "or given collectors recognize"
        ),
        handler=handle_collect,
    )
    if program is not None:
        parser.prog = program
    parser.add_argument(
        "path",
        nargs="?",
        metavar="PATH",
        help=(
            "a workspace root, a registered workspace name, or a directory tree of calculations "
            "(default: the enclosing workspace, this project's workspace, or the per-user default)"
        ),
    )
    parser.add_argument(
        "-w",
        "--workspace",
        metavar="WORKSPACE",
        help="the workspace to collect from (default: the enclosing workspace, this project's workspace, or the per-user default)",
    )
    parser.add_argument(
        "--campaign",
        action="store_true",
        help="collect the partitions of this project's campaign, one workspace after another, as one sweep",
    )
    parser.add_argument(
        "--partition",
        action="append",
        default=[],
        metavar="NAME",
        help="with --campaign: collect only this partition (repeatable, default: all of them)",
    )
    parser.add_argument(
        "-s",
        "--state",
        action="append",
        metavar="STATE",
        choices=COLLECTABLE_STATES,
        help=f"job state to collect (repeatable, default: {', '.join(DEFAULT_COLLECT_STATES)})",
    )
    _add_step_option(
        parser, help_text="collect only jobs at this step: the current activation's, else the initial step (repeatable)"
    )
    parser.add_argument("--placement", metavar="PLACEMENT", help="collect only jobs at or below this placement")
    parser.add_argument(
        "--job",
        action="append",
        metavar="JOB",
        help=(
            "collect only this job and its descendants: UUID, key, tag, unique prefix, or a path to or inside a job "
            "(repeatable)"
        ),
    )
    parser.add_argument(
        "--degraded",
        action="store_true",
        help="print only the degraded per-job lines; the summary still counts the whole sweep",
    )
    parser.add_argument("--raw", action="store_true", help="print raw collect records instead of summaries")
    parser.add_argument(
        "--postprocess",
        action="append",
        metavar="SCRIPT",
        help=(
            "with --into, after the jobs, run this postprocess script on each selected job whose output for it "
            "the store lacks (or whose run changed), replacing its earlier output on disk, and store the declared "
            "outputs as a run fed by the job's run (repeatable; not with postprocess.directory set)"
        ),
    )
    parser.add_argument(
        "--rerun-postprocess",
        action="store_true",
        help="with --postprocess, rerun the scripts on every selected job, also where the store has their output",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help=(
            "also collect unlocked jobs (debug mode), with --into storing them without any mark that they were "
            "unlocked; an unlocked job's own collect hook comes from its runner copy, unverified"
        ),
    )
    parser.add_argument(
        "--allow-job-collector",
        action="store_true",
        help="allow collectors loaded and verified from a pinned workspace workflow tree",
    )
    parser.add_argument(
        "--fail-fast",
        action="store_true",
        help="stop at the first degraded job; disables executable batching (one collector process per job)",
    )
    parser.add_argument(
        "--batch-size",
        type=_positive_int,
        metavar="N",
        help="records retained and executable requests grouped at once (default: 64; ignored with --fail-fast)",
    )
    parser.add_argument(
        "--into",
        metavar="PATH",
        help="save collected entries, runs, and products into a file-backed SQLite store",
    )
    parser.add_argument(
        "--id-base",
        metavar="BASE",
        help="entry-id namespace base (required with --into)",
    )
    parser.add_argument(
        "--id-series",
        metavar="SERIES",
        default="1",
        help="entry-id campaign series (default: 1)",
    )
    parser.add_argument(
        "--recollect",
        action="store_true",
        help=(
            "with --into, collect jobs already in the store again, e.g. after installing a collector they were "
            "first collected without (default: skip a job whose stored run has its latest finish time)"
        ),
    )
    parser.add_argument(
        "--skip-identical",
        action="store_true",
        help="with --into, keep the stored run of a job that finished again with identical results (default: an error)",
    )
    parser.add_argument(
        "--no-bare-runs",
        action="store_true",
        help="with --into, store no run for a job whose workflow has nothing to collect (default: store one)",
    )
    parser.add_argument(
        "--upgrade",
        action="store_true",
        help=(
            "with --into, apply an additive layout upgrade the store needs (new record kinds or families); "
            "keep a backup of the store first"
        ),
    )
    add_records_option(parser)
    add_validate_option(parser)
    parser.add_argument(
        "--no-id-ledger",
        action="store_true",
        help="do not allocate ids through a stable id ledger (ids become unstable across rebuilds)",
    )
    parser.add_argument(
        "--id-ledger",
        metavar="PATH",
        help="id-ledger database location (default: <into>.ids.sqlite; on by default with --into)",
    )
    parser.add_argument(
        "-n",
        "--dry-run",
        action="store_true",
        help="for a calculation tree, print how each directory would be claimed instead of collecting",
    )
    parser.add_argument(
        "--prefer",
        action="append",
        metavar="NAME",
        help="the collector that wins a tie at the highest priority (repeatable, first named first)",
    )
    parser.add_argument(
        "--exclude",
        action="append",
        metavar="PATTERN",
        help="skip tree directories whose root-relative POSIX path matches this glob (repeatable)",
    )
    parser.add_argument(
        "--collector",
        action="append",
        metavar="DIR",
        help="also use the collector package in this directory; it replaces a registered one of its name (repeatable)",
    )

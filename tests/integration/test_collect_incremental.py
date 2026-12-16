"""Incremental ``httk collect --into`` and ``httk collect --postprocess SCRIPT`` (repeatable), with *httk-store*."""

import contextlib
import json
import logging
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import patch

import httk.store  # noqa: F401
import pytest
from test_collect_fallback import _DATA_MANIFEST, _DATA_POSTPROCESS, _POSCAR
from test_postprocess_store import _MANIFEST, _collect, _lines, _postprocess_lines, _setup
from test_workflow_packages import _package

from httk.workflow import Workspace, _store, job_records
from httk.workflow.collecting import _producing_workflow, collect
from httk.workflow.packages import load_workflow_package
from httk.workflow.scaffold import _WORKFLOW_PROVIDERS
from httk.workflow.storing import _open_store, _storage_layout, store_collected
from v3_helpers import RUNNER, cli_owner, run, submit

_MARKED_COLLECT = """from pathlib import Path

from httk.core import DataRecord


def collect(record):
    path = Path(record.workspace_root).parent / "collected.log"
    with open(path, "a", encoding="utf-8") as log:
        log.write(record.job_id + "\\n")
    # A value that differs on every collection, so collecting a job again revises it.
    count = len(path.read_text(encoding="utf-8").splitlines())
    return {"relaxed_structure": DataRecord.from_value("https://example.test/energy", "total", float(count))}
"""
#: A second script name for the same file, with its own output directory.
_TWO_SCRIPTS = _MANIFEST + '\n[workflow.postprocess.extra]\nfile = "scripts/report.sh"\noutputs = ["report.json"]\n'


def _marked(package: Path, name: str = "report", *, text: str = "one", exit_code: int = 0) -> Path:
    """Write script *name*, which logs each run's output directory to ``<name>.log`` beside the package; return it."""

    log = package.parent / f"{name}.log"
    outputs = f"mkdir -p figures\nprintf {text} > report.json\nprintf plot > figures/a.png"
    script = package / "scripts" / f"{name}.sh"
    script.write_text(
        f'#!/bin/sh\necho "$HTTK_WORKFLOW_POSTPROCESS_DIR" >> "{log}"\n{outputs}\nexit {exit_code}\n',
        encoding="utf-8",
    )
    script.chmod(0o755)
    return log


def _count(log: Path) -> int:
    return len(log.read_text(encoding="utf-8").splitlines()) if log.exists() else 0


@contextlib.contextmanager
def _registered(ws: Workspace, *providers: Any) -> Iterator[None]:
    """Register each provider under the workspace installation id its jobs ran."""

    producing = {_producing_workflow(record)[0] for record in job_records(ws)}
    chosen = {
        workflow_id: provider
        for workflow_id in producing
        for provider in providers
        if workflow_id.endswith(provider.workflow_id)
    }
    with patch.dict(_WORKFLOW_PROVIDERS, chosen):
        yield


def _other_workflow(tmp_path: Path, ws: Workspace) -> Any:
    """Install a second workflow declaring no postprocess script into *ws*, run one job of it; return its provider."""

    manifest = _DATA_MANIFEST.replace("tests.fallback.package", "tests.fallback.other").replace(
        'alias = "test-package"', 'alias = "test-other"'
    )
    package = _package(tmp_path / "other", manifest)
    (package / "run").write_text(RUNNER, encoding="utf-8")
    (package / "run").chmod(0o755)
    (package / "collect.py").write_text(_DATA_POSTPROCESS, encoding="utf-8")
    with cli_owner(ws) as owner:
        installed = _store.install(ws, owner, package)
    declarations = {"workflow": installed.provider().declarations["workflow"]}
    submit(ws, installed, {"start": "succeed"}, members={"POSCAR": _POSCAR}, declarations=declarations)
    run(ws)
    return load_workflow_package(package, register=False)


def _finish_again(record: Any) -> None:
    """Move the job's attempt end to a later time, as if it had been reopened and finished again."""

    log = record.payload / "logs" / "runlog.jsonl"
    events = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
    ended = next(event for event in events if event.get("event") == "attempt_ended")
    ended["at"] = "2099" + ended["at"][4:]
    log.write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")


def _summary(lines: list[dict[str, Any]], script: str | None = None) -> dict[str, Any]:
    """Return the job summary, or the postprocess summary of *script*."""

    if script is None:
        return next(line for line in lines if line["format"] == "httk-workflow-collect-summary")
    return next(
        line
        for line in lines
        if line["format"] == "httk-workflow-postprocess-collect-summary" and line["script"] == script
    )


def test_already_collected_jobs_are_skipped_until_they_finish_again_or_recollect(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _package_dir, _provider, ws = _setup(tmp_path, jobs=2, collect=_MARKED_COLLECT)
    store = tmp_path / "store.sqlite"
    hooks = tmp_path / "collected.log"
    assert _collect(ws, store, "--no-id-ledger") == 0
    assert (_summary(_lines(capsys))["collected"], _count(hooks)) == (2, 2)

    # Nothing new: no collector runs and nothing is stored.
    assert _collect(ws, store, "--no-id-ledger") == 0
    (summary,) = _lines(capsys)
    assert (summary["collected"], summary["already_collected"], _count(hooks)) == (0, 2, 2)

    # A job that finished again (a later attempt end in its timeline) is collected again, as a revision.
    record = next(job_records(ws))
    _finish_again(record)
    assert _collect(ws, store, "--no-id-ledger") == 0
    report, summary = _lines(capsys)
    assert report["job_id"] == record.job_id and report["revised"] is True
    assert (summary["collected"], summary["already_collected"], summary["revised"], _count(hooks)) == (1, 1, 1, 3)

    # --recollect collects every job again.
    assert _collect(ws, store, "--no-id-ledger", "--recollect") == 0
    summary = _summary(_lines(capsys))
    assert (summary["collected"], summary["already_collected"], _count(hooks)) == (2, 0, 5)


def test_a_store_created_without_files_still_needs_an_upgrade(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _package_dir, provider, ws = _setup(tmp_path)
    store = tmp_path / "store.sqlite"
    # The shape collect gave a store before it declared the files family up front.
    layout, _failures = _storage_layout(list(collect(ws, allow_job_collector=True)))
    assert "files" not in {getattr(family, "type", None) for family in layout}
    with contextlib.ExitStack() as stack:
        _open_store(stack, store, layout, {}, (), id_base="httk.probe", id_series="1", upgrade=False)

    with _registered(ws, provider):
        assert _collect(ws, store, "--no-id-ledger", "--postprocess", "report") == 2
        assert "needs an additive layout upgrade (new record kinds: files/core-file); rerun with --upgrade" in (
            capsys.readouterr().err
        )
        assert _collect(ws, store, "--no-id-ledger", "--postprocess", "report", "--upgrade") == 0
    assert _summary(_lines(capsys), "report")["stored"] == 1


def test_an_empty_store_file_is_created_with_the_files_family(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _package_dir, provider, ws = _setup(tmp_path)
    store = tmp_path / "store.sqlite"
    store.touch()
    with _registered(ws, provider):
        assert _collect(ws, store, "--no-id-ledger", "--postprocess", "report") == 0
    assert _summary(_lines(capsys), "report")["stored"] == 1


def test_postprocess_runs_only_where_the_store_lacks_its_output(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], caplog: pytest.LogCaptureFixture
) -> None:
    package, provider, ws = _setup(tmp_path, jobs=2)
    log = _marked(package)
    store = tmp_path / "store.sqlite"
    with _registered(ws, provider), caplog.at_level(logging.WARNING):
        assert _collect(ws, store, "--postprocess", "report") == 0
        lines = _lines(capsys)
        assert _summary(lines)["collected"] == 2
        summary = _summary(lines, "report")
        assert (summary["ran"], summary["stored"], summary["errors"], _count(log)) == (2, 2, 0, 2)
        # The id ledger (here: no signing key) is resolved once for both store calls.
        warnings = [record for record in caplog.records if "id ledger" in record.getMessage()]
        assert len(warnings) == 1, warnings

        # The same command again: no job collected, no script run, nothing stored.
        assert _collect(ws, store, "--postprocess", "report") == 0
        lines = _lines(capsys)
        assert _summary(lines)["already_collected"] == 2
        assert [line["format"] for line in lines].count("httk-workflow-postprocess-collected") == 0
        summary = _summary(lines, "report")
        assert (summary["ran"], summary["already_collected"], summary["stored"], _count(log)) == (0, 2, 0, 2)

        # --rerun-postprocess reruns (replacing the output); identical content stores nothing new.
        assert _collect(ws, store, "--postprocess", "report", "--rerun-postprocess") == 0
        summary = _summary(_lines(capsys), "report")
        assert (summary["ran"], summary["unchanged"], summary["stored"], _count(log)) == (2, 2, 0, 4)


def test_repeated_postprocess_handles_every_script_in_order(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    package, provider, ws = _setup(tmp_path, manifest=_TWO_SCRIPTS)
    log = _marked(package)
    store = tmp_path / "store.sqlite"
    with _registered(ws, provider):
        assert _collect(ws, store, "--no-id-ledger", "--postprocess", "report", "--postprocess", "extra") == 0
    summaries = [line for line in _lines(capsys) if line["format"] == "httk-workflow-postprocess-collect-summary"]
    assert [(summary["script"], summary["ran"], summary["stored"]) for summary in summaries] == [
        ("report", 1, 1),
        ("extra", 1, 1),
    ]
    runs = log.read_text(encoding="utf-8").splitlines()
    assert [Path(directory).name for directory in runs] == ["report", "extra"]


def test_undeclared_scripts_and_unregistered_workflows(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    package, provider, ws = _setup(tmp_path)
    log = _marked(package)
    other = _other_workflow(tmp_path, ws)
    store = tmp_path / "store.sqlite"
    with _registered(ws, provider, other):
        # The other workflow's job does not declare report: counted, not reported.
        assert _collect(ws, store, "--no-id-ledger", "--postprocess", "report") == 0
        lines = _postprocess_lines(capsys)
        assert not [line for line in lines if "error" in line]
        summary = _summary(lines, "report")
        assert (summary["ran"], summary["not_declared"], summary["stored"], _count(log)) == (1, 1, 1, 1)

        # No selected job declares a misspelled script: one error naming it.
        assert _collect(ws, store, "--no-id-ledger", "--postprocess", "reprot") == 1
        (summary,) = _postprocess_lines(capsys)
        assert "'reprot'" in summary["error"] and summary["script"] == "reprot"
        assert (summary["not_declared"], summary["errors"]) == (2, 1)

    # Unregistered, a workflow runs (here with --allow-job-collector) from its verified installed tree; one modified
    # since its job ran is an error for that job, and the other job is still handled.
    for record in job_records(ws):
        if (producing := _producing_workflow(record)[0]).endswith(provider.workflow_id):
            installed = _store.lookup(ws, producing)
            assert installed is not None
            (installed.package / "tampered.txt").write_text("x", encoding="utf-8")
    with _registered(ws, other):
        assert _collect(ws, store, "--no-id-ledger", "--postprocess", "report", "--rerun-postprocess") == 1
    error, summary = _postprocess_lines(capsys)
    assert "cannot run postprocess scripts: pinned runner tree was modified" in error["error"]
    assert error["script"] == "report"
    assert (summary["ran"], summary["not_declared"], summary["errors"], _count(log)) == (0, 1, 1, 1)


def test_a_failed_rerun_keeps_the_earlier_output(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    package, provider, ws = _setup(tmp_path)
    _marked(package)
    store = tmp_path / "store.sqlite"
    with _registered(ws, provider):
        assert _collect(ws, store, "--no-id-ledger", "--postprocess", "report") == 0
        capsys.readouterr()
        _marked(package, text="two", exit_code=3)
        assert _collect(ws, store, "--no-id-ledger", "--postprocess", "report", "--rerun-postprocess") == 1
    error, summary = _postprocess_lines(capsys)
    assert error["returncode"] == 3 and "exit 3" in error["error"]
    assert (summary["ran"], summary["errors"], summary["stored"]) == (0, 1, 0)
    record = next(job_records(ws))
    output = ws.root.joinpath("postprocess", *record.placement.parts, record.job_key, "report", "report.json")
    assert output.read_text(encoding="utf-8") == "one"


def test_a_job_finished_again_with_identical_results_fails_unless_skip_identical(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from dataclasses import replace

    from httk.core import Run
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    def runs() -> list[Run]:
        with Backend.sqlite(store) as database:
            searcher = SqlStore(database).searcher()
            return [row.run for row in searcher.results(run=searcher.variable(Run))]

    _package_dir, _provider, ws = _setup(tmp_path)
    store = tmp_path / "store.sqlite"
    assert _collect(ws, store, "--no-id-ledger") == 0
    capsys.readouterr()
    (first,) = runs()
    _finish_again(next(job_records(ws)))

    # Identical results, new times: an error that says how to proceed, nothing written.
    assert _collect(ws, store, "--no-id-ledger") == 1
    report, summary = _lines(capsys)
    assert "finished again with results identical" in report["storage_error"]
    assert "--skip-identical" in report["storage_error"]
    assert (summary["storage_errors"], summary["identical"]) == (1, 0)

    # --skip-identical keeps the stored run and its times; no revision is written.
    assert _collect(ws, store, "--no-id-ledger", "--skip-identical") == 0
    report, summary = _lines(capsys)
    assert report["identical"] is True and report["revised"] is False and report["stored"]["run"] == first.id
    assert (summary["storage_errors"], summary["identical"], summary["revised"]) == (0, 1, 0)
    (kept,) = runs()
    assert kept.finished_at == first.finished_at and kept.immutable_id == first.immutable_id

    # Any other metadata difference stays an error, also with skip_identical.
    item = next(collect(ws, allow_job_collector=True))
    renamed = replace(item, run=replace(item.run, name="renamed"))
    (report,) = store_collected([renamed], str(store), id_base="httk.probe", skip_identical=True)
    assert "run metadata changed since it was stored: metadata conflict" in report["storage_error"]
    assert "--skip-identical" not in report["storage_error"]

    # So does a run whose new times are missing (an unreadable run log): it did not finish again.
    untimed = replace(item, run=replace(item.run, finished_at=None, last_modified=None))
    (report,) = store_collected([untimed], str(store), id_base="httk.probe", skip_identical=True)
    assert "run metadata changed since it was stored: metadata conflict" in report["storage_error"]
    assert "identical" not in report

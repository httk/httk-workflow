"""The ``test_postprocess_store`` tests that need *httk-atomistic*, *httk-serve*, *httk-store*."""

import importlib
import sqlite3
from dataclasses import replace
from pathlib import Path, PurePosixPath

import httk.atomistic
import httk.serve
import httk.store  # noqa: F401
import pytest
from httk.core import DataRecord, FileRecord, Run, RunEdge
from test_postprocess_store import (
    _FILE_COLLECT,
    _FILE_MANIFEST,
    _collect,
    _collect_postprocess,
    _lines,
    _postprocess,
    _postprocess_lines,
    _script,
    _setup,
)

from conftest import configure_identity
from httk.workflow import job_records
from httk.workflow.postprocessing import collect_postprocess
from httk.workflow.storing import store_postprocess


def _runs(store_path: Path) -> list[Run]:
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    with Backend.sqlite(store_path) as database:
        store = SqlStore(database)
        searcher = store.searcher()
        return [row.run for row in searcher.results(run=searcher.variable(Run))]


def _file(store_path: Path, file_id: str) -> FileRecord:
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    with Backend.sqlite(store_path) as database:
        searcher = SqlStore(database).searcher(only_latest=True)
        variable = searcher.variable(FileRecord)
        searcher.add(variable.id == file_id)
        return searcher.results(file=variable).first().file


@pytest.mark.parametrize("ledger", [True, False], ids=["ledger", "no-ledger"])
def test_postprocess_runs_are_stored_unchanged_and_revised(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], ledger: bool
) -> None:
    configure_identity()
    package, provider, ws = _setup(tmp_path)
    store = tmp_path / "store.sqlite"
    flags = () if ledger else ("--no-id-ledger",)

    # A fresh store of jobs that stage no files takes postprocess output without --upgrade.
    assert _collect_postprocess(ws, store, provider, *flags) == 0
    report, summary = _postprocess_lines(capsys)
    assert summary["format"] == "httk-workflow-postprocess-collect-summary"
    assert (summary["stored"], summary["unchanged"], summary["revised"], summary["errors"]) == (1, 0, 0, 0)
    assert (summary["ran"], summary["not_declared"], summary["already_collected"]) == (1, 0, 0)
    assert (tmp_path / "store.sqlite.ids.sqlite").exists() is ledger
    run_id = report["stored"]["run"]
    (job_run,) = [candidate for candidate in _runs(store) if candidate.id != run_id]
    (stored,) = [candidate for candidate in _runs(store) if candidate.id == run_id]
    record = next(job_records(ws))
    assert stored.source_id == f"{record.workspace_id}:{record.job_id}:postprocess:report"
    if ledger:
        with sqlite3.connect(tmp_path / "store.sqlite.ids.sqlite") as connection:
            allocated = dict(connection.execute("SELECT key, id FROM records").fetchall())
        assert allocated[stored.source_id] == run_id
    assert job_run.id is not None
    assert stored.inputs == (*job_run.outputs, RunEdge("job", "runs", job_run.id))
    assert job_run.outputs, "the job run feeds its outputs to the postprocess run"
    assert [(edge.label, edge.entry_type) for edge in stored.outputs] == [
        ("figures/a.png", "files"),
        ("report.json", "files"),
    ]
    assert [edge.entry_id for edge in stored.outputs] == report["stored"]["files"]
    expected = PurePosixPath(
        "data", ws.root.name, "postprocess", *record.placement.parts, record.job_key, "report", "report.json"
    )
    assert _file(store, stored.outputs[1].entry_id).url == expected.as_posix()
    assert stored.started_at is not None and stored.finished_at is not None
    assert stored.workflow_definition_uri == job_run.workflow_definition_uri

    # The same command again neither reruns the script nor stores anything.
    assert _collect_postprocess(ws, store, provider, *flags) == 0
    (summary,) = _postprocess_lines(capsys)
    assert (summary["ran"], summary["already_collected"], summary["stored"]) == (0, 1, 0)

    # A rerun with identical output changes nothing.
    assert _collect_postprocess(ws, store, provider, "--rerun-postprocess", *flags) == 0
    report, summary = _postprocess_lines(capsys)
    assert report["unchanged"] is True and report["stored"]["run"] == run_id
    assert (summary["stored"], summary["unchanged"], summary["ran"]) == (0, 1, 1)
    assert len(_runs(store)) == 2

    # A rerun writing different bytes revises the same run with a new file.
    _script(package, "two")
    assert _collect_postprocess(ws, store, provider, "--rerun-postprocess", *flags) == 0
    revised, summary = _postprocess_lines(capsys)
    assert revised["revised"] is True and revised["stored"]["run"] == run_id and summary["revised"] == 1
    assert revised["stored"]["files"][1] != report["stored"]["files"][1]
    assert revised["stored"]["files"][0] == report["stored"]["files"][0]
    assert len([candidate for candidate in _runs(store) if candidate.id == run_id]) == 2


def test_identical_outputs_of_two_jobs_deduplicate_and_still_revise(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    configure_identity()
    package, provider, ws = _setup(tmp_path, jobs=2)
    store = tmp_path / "store.sqlite"
    assert _collect_postprocess(ws, store, provider) == 0
    *reports, summary = _postprocess_lines(capsys)
    assert summary["stored"] == 2 and summary["errors"] == 0
    first, second = reports
    assert first["stored"]["files"] == second["stored"]["files"]
    assert first["stored"]["run"] != second["stored"]["run"]

    _script(package, "changed")
    rerun = ("--rerun-postprocess", "--job", first["job"].split(":")[1])
    assert _collect_postprocess(ws, store, provider, *rerun) == 0
    report, summary = _postprocess_lines(capsys)
    assert report["job"] == first["job"] and report["revised"] is True
    assert report["stored"]["run"] == first["stored"]["run"]
    assert report["stored"]["files"][1] != second["stored"]["files"][1]
    assert (summary["ran"], summary["revised"], summary["unchanged"]) == (1, 1, 0)


def test_postprocess_collection_errors_exit_one(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    package, provider, ws = _setup(tmp_path)
    store = tmp_path / "store.sqlite"

    # No store yet: refused up front.
    with pytest.raises(ValueError, match="collect the jobs into this store first"):
        store_postprocess([], str(store), id_base="httk.probe")

    # A store without this job's run: a storage error, nothing stored.
    _other_package, _other_provider, other = _setup(tmp_path / "other")
    assert _collect(other, store, "--no-id-ledger") == 0
    _postprocess(provider, ws)
    (report,) = store_postprocess(collect_postprocess(ws, "report"), str(store), id_base="httk.probe")
    assert "has no run in this store" in report["storage_error"] and report["stored"] is None
    assert len(_runs(store)) == 1

    # A missing literal output is an error for that job, and nothing is stored.
    (package / "scripts" / "report.sh").write_text("#!/bin/sh\nrm -f report.json\n", encoding="utf-8")
    capsys.readouterr()
    assert _collect_postprocess(ws, store, provider, "--no-id-ledger") == 1
    report, summary = _postprocess_lines(capsys)
    assert "report.json" in report["error"] and (summary["errors"], summary["stored"], summary["ran"]) == (1, 0, 1)
    assert len(_runs(store)) == 2


def test_stored_postprocess_runs_are_served_with_their_relationships(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    pytest.importorskip("starlette")
    serve = importlib.import_module("httk.serve.optimade")
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]
    from starlette.testclient import TestClient  # pyright: ignore[reportMissingImports]

    _package_dir, provider, ws = _setup(tmp_path)
    store_path = tmp_path / "store.sqlite"
    assert _collect_postprocess(ws, store_path, provider, "--no-id-ledger") == 0
    report, _summary = _postprocess_lines(capsys)
    run_id = report["stored"]["run"]
    (job_run,) = [candidate for candidate in _runs(store_path) if candidate.id != run_id]
    source = f"{report['job']}:postprocess:report"

    with Backend.sqlite(store_path) as database:
        app = serve.create_asgi_app(serve.adapter_from_store(SqlStore(database)), baseurl="http://testserver")
        with TestClient(app, base_url="http://testserver") as client:
            response = client.get("/v1/_httk_runs", params={"filter": f'_httk_source_id="{source}"'})
            assert response.status_code == 200, response.text
            (served,) = response.json()["data"]
            assert served["id"] == run_id
            relationships = served["relationships"]
            assert {"type": "_httk_runs", "id": job_run.id} in [
                {"type": item["type"], "id": item["id"]} for item in relationships["_httk_has_input"]["data"]
            ]
            outputs = relationships["_httk_has_output"]["data"]
            assert {item["type"] for item in outputs} == {"files"}
            assert sorted(item["id"] for item in outputs) == sorted(report["stored"]["files"])

            job = client.get(f"/v1/_httk_runs/{job_run.id}")
            assert job.status_code == 200, job.text
            reverse = job.json()["data"]["relationships"]["_httk_is_input"]["data"]
            assert run_id in [item["id"] for item in reverse]

            file_id = report["stored"]["files"][1]
            served_file = client.get(f"/v1/files/{file_id}")
            assert served_file.status_code == 200, served_file.text
            assert served_file.json()["data"]["attributes"]["url"].startswith(f"data/{ws.root.name}/postprocess/")


def test_output_equal_to_an_earlier_revision_is_a_storage_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    package, provider, ws = _setup(tmp_path)
    store = tmp_path / "store.sqlite"
    run_ids = []
    for text in ("A", "B"):
        _script(package, text)
        assert _collect_postprocess(ws, store, provider, "--no-id-ledger", "--rerun-postprocess") == 0
        report, _summary = _postprocess_lines(capsys)
        run_ids.append(report["stored"]["run"])
    assert run_ids[0] == run_ids[1] and report["revised"] is True

    _script(package, "A")
    assert _collect_postprocess(ws, store, provider, "--no-id-ledger", "--rerun-postprocess") == 1
    report, summary = _postprocess_lines(capsys)
    assert report["storage_error"].startswith("postprocess output equals an earlier revision (")
    assert f"of run {run_ids[0]};" in report["storage_error"]
    assert report["stored"] is None and report["revised"] is False and summary["errors"] == 1
    assert len([candidate for candidate in _runs(store) if candidate.id == run_ids[0]]) == 2


def test_the_id_ledger_is_opened_only_for_a_new_run_and_then_shared(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    configure_identity()
    per_job = _FILE_COLLECT.replace('"total", 1.5', "record.job_id, 1.5")
    _package_dir, provider, ws = _setup(tmp_path, 2, manifest=_FILE_MANIFEST, collect=per_job, unique=True)
    first, second = (f"{record.workspace_id}:{record.job_id}" for record in job_records(ws))
    store = tmp_path / "store.sqlite"
    ledger = tmp_path / "store.sqlite.ids.sqlite"
    assert _collect(ws, store, "--no-id-ledger", "--job", first.split(":")[1]) == 0

    # Nothing postprocessed: every job is skipped and no ledger is created.
    (skipped,) = store_postprocess(
        collect_postprocess(ws, "report", jobs=[first.split(":")[1]]),
        str(store),
        id_base="httk.probe",
        ledger_path=str(ledger),
    )
    assert skipped["skipped"] == "not postprocessed with report" and skipped["stored"] is None
    assert not ledger.exists()

    capsys.readouterr()
    assert _collect_postprocess(ws, store, provider, "--job", first.split(":")[1]) == 0
    report, _summary = _postprocess_lines(capsys)

    def allocated() -> dict[str, str]:
        with sqlite3.connect(ledger) as connection:
            return dict(connection.execute("SELECT key, id FROM records").fetchall())

    assert allocated() == {f"{first}:postprocess:report": report["stored"]["run"]}
    # A later collect of the other job shares that ledger: its record, file and run get ledger ids, no fallback.
    assert _collect(ws, store, "--job", second.split(":")[1]) == 0
    job_report, summary = _lines(capsys)
    assert summary["storage_errors"] == 0
    keys = allocated()
    assert keys[second] == job_report["stored"]["run"]
    assert {keys[f"{second}:relaxed_structure"], keys[f"{second}:report"]} == set(job_report["stored"]["entries"])
    assert all(entry.startswith("httk.probe.") for entry in job_report["stored"]["entries"])


def test_a_revised_job_run_revises_the_postprocess_run(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _package_dir, provider, ws = _setup(tmp_path)
    store = tmp_path / "store.sqlite"
    assert _collect_postprocess(ws, store, provider, "--no-id-ledger") == 0
    first, _summary = _postprocess_lines(capsys)

    # The job's collector now reports another value, so the recollected job run is revised, and that alone
    # reruns the script (no --rerun-postprocess) and revises its run.
    value = DataRecord.from_value("https://example.test/energy", "total", 2.5)
    revised_provider = replace(provider, collector=lambda _record: {"relaxed_structure": value})
    assert _collect_postprocess(ws, store, revised_provider, "--no-id-ledger", "--recollect") == 0
    lines = _lines(capsys)
    assert lines[0]["revised"] is True
    second, summary = (line for line in lines if line["format"].startswith("httk-workflow-postprocess"))
    assert second["revised"] is True and second["stored"]["run"] == first["stored"]["run"]
    assert (summary["ran"], summary["already_collected"]) == (1, 0)

    runs = _runs(store)
    job_runs = sorted((run for run in runs if run.source_id == first["job"]), key=lambda run: str(run.immutable_id))
    postprocess_runs = sorted(
        (run for run in runs if run.id == first["stored"]["run"]), key=lambda run: str(run.immutable_id)
    )
    assert len(job_runs) == 2 and len(postprocess_runs) == 2
    assert job_runs[0].outputs != job_runs[1].outputs
    for job_run, postprocess_run in zip(job_runs, postprocess_runs):
        assert postprocess_run.inputs[:-1] == job_run.outputs


def test_postprocess_collect_selects_jobs_and_counts_unreadable_ones(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _package_dir, provider, ws = _setup(tmp_path, jobs=2)
    store = tmp_path / "store.sqlite"
    chosen = next(job_records(ws))

    assert _collect_postprocess(ws, store, provider, "--no-id-ledger", "--job", chosen.job_id) == 0
    report, summary = _postprocess_lines(capsys)
    assert report["job"] == f"{chosen.workspace_id}:{chosen.job_id}" and summary["ran"] == 1
    assert report["workflow_id"] == provider.workflow_id
    # --step narrows the selection; a job left out for its step is not counted.
    assert _collect_postprocess(ws, store, provider, "--no-id-ledger", "--step", "elsewhere") == 0
    (summary,) = _postprocess_lines(capsys)
    assert (summary["ran"], summary["already_collected"]) == (0, 0)
    step = str(chosen.job["initial_step"])
    assert _collect_postprocess(ws, store, provider, "--no-id-ledger", "--step", step) == 0
    _report, summary = _postprocess_lines(capsys)
    assert (summary["ran"], summary["already_collected"]) == (1, 1)

    # An unreadable job.json fails the job part; the readable job is still handled.
    other = next(record for record in job_records(ws) if record.job_id != chosen.job_id)
    (other.payload / "job.json").write_text("{", encoding="utf-8")
    assert _collect_postprocess(ws, store, provider, "--no-id-ledger") == 1
    lines = _lines(capsys)
    (job_summary,) = (line for line in lines if line["format"] == "httk-workflow-collect-summary")
    assert job_summary["skipped_unreadable"] == 1
    # The postprocess part counts it too, although nothing ran.
    assert (lines[-1]["already_collected"], lines[-1]["errors"], lines[-1]["unreadable"]) == (1, 0, 1)


def test_a_postprocess_file_identical_to_a_job_file_shares_its_row(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _package_dir, provider, ws = _setup(tmp_path, manifest=_FILE_MANIFEST, collect=_FILE_COLLECT)
    store = tmp_path / "store.sqlite"
    assert _collect(ws, store, "--no-id-ledger") == 0
    capsys.readouterr()
    (job_run,) = _runs(store)
    (job_file,) = [edge.entry_id for edge in job_run.outputs if edge.entry_type == "files"]
    assert _collect_postprocess(ws, store, provider, "--no-id-ledger") == 0
    report, _summary = _postprocess_lines(capsys)
    # figures/a.png holds the same bytes ("plot") as the job's report.txt: R2 dedups onto the job file's row.
    plot_id = report["stored"]["files"][0]
    assert plot_id == job_file
    assert "/postprocess/" not in str(_file(store, plot_id).url)


def test_an_unavailable_id_ledger_fails_the_whole_call(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    from httk.core.crypto import ed25519_generate_seed
    from httk.store import IdLedger  # pyright: ignore[reportMissingImports]

    configure_identity()
    _package_dir, provider, ws = _setup(tmp_path, 2)
    store = tmp_path / "store.sqlite"
    assert _collect(ws, store, "--no-id-ledger") == 0
    capsys.readouterr()

    ledger = tmp_path / "store.sqlite.ids.sqlite"
    with IdLedger.create(
        ledger, bases={"runs": "httk.probe.runs"}, series="1", keys=[("test", ed25519_generate_seed())]
    ):
        assert _collect_postprocess(ws, store, provider) == 2
    captured = capsys.readouterr()
    assert "id ledger lock is already held" in captured.err
    # The jobs were already collected; no postprocess report or summary is printed.
    assert "httk-workflow-postprocess" not in captured.out

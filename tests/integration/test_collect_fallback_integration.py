"""The ``test_collect_fallback`` tests that need *httk-atomistic*, *httk-store*."""

import json
from dataclasses import replace
from pathlib import Path

import httk.atomistic
import httk.store  # noqa: F401
import pytest
from httk.core import Run
from httk.core.cli import CLIContext
from httk.core.storage import content_id
from test_collect_fallback import (
    _DATA_MANIFEST,
    _FAKE_POSTPROCESS,
    _finished,
    _stored_run,
    _stored_run_id,
    _synthetic_item,
)

from conftest import register_ws
from httk.workflow import job_records
from httk.workflow.workflow_cli import command


def test_collect_into_remaps_a_structure_view_content_id(tmp_path: Path) -> None:
    from httk.atomistic import (  # pyright: ignore[reportMissingImports]
        Cell,
        Species,
        UnitcellStructure,
        UnitcellStructureView,
    )
    from httk.atomistic.entries.structures import StructureEntry  # pyright: ignore[reportMissingImports]
    from httk.core import RunEdge
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    from httk.workflow import store_collected

    workspace, _ = _finished(tmp_path)
    record = next(job_records(workspace))
    view = UnitcellStructureView(
        UnitcellStructure(
            Cell([[1, 0, 0], [0, 1, 0], [0, 0, 1]]),
            [[0, 0, 0]],
            [Species("Si", ("Si",), (1,))],
            ["Si"],
        )
    )
    view_content_id = content_id(view)
    item = _synthetic_item(
        record,
        "structure",
        {"structure": view},
        Run(
            artifacts=(RunEdge("structure", "structures", view_content_id),),
            outputs=(RunEdge("structure", "structures", view_content_id),),
            source_id="ws:structure",
        ),
    )
    reports = store_collected([item], str(tmp_path / "structure.sqlite"), id_base="httk.probe", id_series="1")
    assert "storage_error" not in reports[0]

    with Backend.sqlite(tmp_path / "structure.sqlite") as database:
        store = SqlStore(database)
        fetched = store.fetch_entry(StructureEntry, view_content_id, eager=True)
        stored_run = _stored_run(store, _stored_run_id(reports, 0))
    assert fetched is not None and isinstance(fetched.id, str)
    assert fetched.id.startswith("httk.probe-1-")
    assert stored_run.artifacts[0].entry_id == fetched.id
    assert stored_run.outputs[0].entry_id == fetched.id


def test_collect_into_remaps_cross_job_edges_and_products(tmp_path: Path) -> None:
    from httk.core import DataRecord, DataRecordEntry, ProductLink, RunEdge
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    from httk.workflow import store_collected

    workspace, _ = _finished(tmp_path)
    record = next(job_records(workspace))
    first = DataRecord.from_value("https://example.test/cross-job", "first", 1)
    second = DataRecord.from_value("https://example.test/cross-job", "second", 2)
    first_content_id = content_id(first)
    second_content_id = content_id(second)
    first_item = _synthetic_item(
        record,
        "first",
        {"first": first},
        Run(outputs=(RunEdge("first", "records", first_content_id),), source_id="ws:first"),
    )
    second_item = _synthetic_item(
        record,
        "second",
        {"second": second},
        Run(
            inputs=(RunEdge("from_first", "records", first_content_id),),
            outputs=(RunEdge("second", "records", second_content_id),),
            source_id="ws:second",
        ),
        products=(
            ProductLink(
                "records",
                first_content_id,
                "records",
                second_content_id,
                "derived",
            ),
        ),
    )
    path = tmp_path / "cross-job.sqlite"
    reports = store_collected([first_item, second_item], str(path), id_base="httk.probe", id_series="1")

    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        first_fetched = store.fetch_entry(DataRecordEntry, first_content_id, eager=True)
        second_fetched = store.fetch_entry(DataRecordEntry, second_content_id, eager=True)
        second_run = _stored_run(store, _stored_run_id(reports, 1))
        product_searcher = store.searcher()
        product_variable = product_searcher.variable(ProductLink)
        product_searcher.add(product_variable.source_id == first_fetched.id)
        product_searcher.add(product_variable.target_id == second_fetched.id)
        product = next(iter(product_searcher.results(product=product_variable))).product
    assert first_fetched is not None and second_fetched is not None
    assert second_run.inputs[0].entry_id == first_fetched.id
    assert second_run.outputs[0].entry_id == second_fetched.id
    assert product.source_id == first_fetched.id
    assert product.target_id == second_fetched.id
    assert product.label == "derived"


def test_collect_into_resolves_cross_job_edges_from_an_earlier_invocation(tmp_path: Path) -> None:
    from httk.core import DataRecord, DataRecordEntry, RunEdge
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    from httk.workflow import store_collected

    workspace, _ = _finished(tmp_path)
    record = next(job_records(workspace))
    first = DataRecord.from_value("https://example.test/earlier", "first", 1)
    second = DataRecord.from_value("https://example.test/earlier", "second", 2)
    first_content_id = content_id(first)
    second_content_id = content_id(second)
    first_item = _synthetic_item(
        record,
        "first",
        {"first": first},
        Run(outputs=(RunEdge("first", "records", first_content_id),), source_id="ws:first"),
    )
    second_item = _synthetic_item(
        record,
        "second",
        {"second": second},
        Run(
            inputs=(RunEdge("from_first", "records", first_content_id),),
            outputs=(RunEdge("second", "records", second_content_id),),
            source_id="ws:second",
        ),
    )
    path = tmp_path / "earlier.sqlite"
    store_collected([first_item], str(path), id_base="httk.probe", id_series="1")
    reports = store_collected([second_item], str(path), id_base="httk.probe", id_series="1")

    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        first_fetched = store.fetch_entry(DataRecordEntry, first_content_id, eager=True)
        second_run = _stored_run(store, _stored_run_id(reports, 0))
    assert first_fetched is not None
    assert second_run.inputs[0].entry_id == first_fetched.id


def test_collect_into_preserves_an_existing_public_id_reference(tmp_path: Path) -> None:
    from httk.core import DataRecord, DataRecordEntry, RunEdge
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    from httk.workflow import store_collected

    workspace, _ = _finished(tmp_path)
    record = next(job_records(workspace))
    public_id = "httk.manual-1-7"
    existing = replace(DataRecord.from_value("https://example.test/public", "existing", 1), id=public_id)
    existing_content_id = content_id(existing)
    first_item = _synthetic_item(
        record,
        "existing",
        {"existing": existing},
        Run(outputs=(RunEdge("existing", "records", public_id),), source_id="ws:existing"),
    )
    second = DataRecord.from_value("https://example.test/public", "second", 2)
    second_item = _synthetic_item(
        record,
        "second",
        {"second": second},
        Run(
            inputs=(RunEdge("existing", "records", public_id),),
            outputs=(RunEdge("second", "records", content_id(second)),),
            source_id="ws:second",
        ),
    )
    path = tmp_path / "public-id.sqlite"
    store_collected([first_item], str(path), id_base="httk.probe", id_series="1")
    reports = store_collected([second_item], str(path), id_base="httk.probe", id_series="1")

    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        existing_fetched = store.fetch_entry(DataRecordEntry, existing_content_id, eager=True)
        second_run = _stored_run(store, _stored_run_id(reports, 0))
    assert existing_fetched is not None and existing_fetched.id == public_id
    assert second_run.inputs[0].entry_id == public_id


def test_collect_into_preserves_a_loose_external_reference(tmp_path: Path) -> None:
    from httk.core import DataRecord, RunEdge
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    from httk.workflow import store_collected

    workspace, _ = _finished(tmp_path)
    record = next(job_records(workspace))
    output = DataRecord.from_value("https://example.test/external", "output", 1)
    item = _synthetic_item(
        record,
        "external",
        {"output": output},
        Run(
            inputs=(RunEdge("structure", "structures", "structures/si"),),
            outputs=(RunEdge("output", "records", content_id(output)),),
            source_id="ws:external",
        ),
    )
    path = tmp_path / "external-reference.sqlite"
    reports = store_collected([item], str(path), id_base="httk.probe", id_series="1")

    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        stored_run = _stored_run(store, _stored_run_id(reports, 0))
    assert "storage_error" not in reports[0]
    assert stored_run.inputs[0].entry_id == "structures/si"


def test_collect_into_leaves_outputs_when_a_provenance_reference_is_unknown(tmp_path: Path) -> None:
    from httk.core import DataRecord, DataRecordEntry, RunEdge
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    from httk.workflow import store_collected

    workspace, _ = _finished(tmp_path)
    record = next(job_records(workspace))
    unknown_content_id = "0" * 64
    bad = DataRecord.from_value("https://example.test/unresolved", "bad", 1)
    good = DataRecord.from_value("https://example.test/unresolved", "good", 2)
    bad_item = _synthetic_item(
        record,
        "bad",
        {"bad": bad},
        Run(
            inputs=(RunEdge("missing", "records", unknown_content_id),),
            outputs=(RunEdge("bad", "records", content_id(bad)),),
            source_id="ws:bad",
        ),
    )
    good_item = _synthetic_item(
        record,
        "good",
        {"good": good},
        Run(outputs=(RunEdge("good", "records", content_id(good)),), source_id="ws:good"),
    )
    path = tmp_path / "unresolved.sqlite"
    reports = store_collected([bad_item, good_item], str(path), id_base="httk.probe", id_series="1")

    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        bad_fetched = store.fetch_entry(DataRecordEntry, content_id(bad), eager=True)
        good_fetched = store.fetch_entry(DataRecordEntry, content_id(good), eager=True)
        good_run = _stored_run(store, _stored_run_id(reports, 1))
    error = reports[0].get("storage_error")
    assert isinstance(error, str)
    assert "unresolved provenance reference records/" in error
    assert "stored" not in reports[0]
    assert bad_fetched is not None
    assert good_fetched is not None and good_run.outputs[0].entry_id == good_fetched.id


def test_collect_into_stores_product_of_edges_with_minted_ids_and_they_join(tmp_path: Path) -> None:
    from httk.core import DataRecord, DataRecordEntry, RunEdge
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    from httk.workflow import store_collected

    workspace, _ = _finished(tmp_path)
    record = next(job_records(workspace))
    structure = DataRecord.from_value("https://example.test/structure", "structure", {"formula": "Ca"})
    structure_content_id = content_id(structure)
    energy = DataRecord.from_value(
        "https://example.test/energy",
        "energy",
        -1.5,
        product_of=[RunEdge("structure", "records", structure_content_id)],
    )
    item = _synthetic_item(
        record,
        "product",
        {"structure": structure, "energy": energy},
        Run(
            outputs=(
                RunEdge("structure", "records", structure_content_id),
                RunEdge("energy", "records", content_id(energy)),
            ),
            source_id="ws:product",
        ),
    )
    path = tmp_path / "product-of.sqlite"
    reports = store_collected([item], str(path), id_base="httk.probe", id_series="1")
    assert "storage_error" not in reports[0], reports[0]
    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        stored_structure = store.fetch_entry(DataRecordEntry, structure_content_id, eager=True)
        assert stored_structure is not None and isinstance(stored_structure.id, str)
        search = store.searcher()
        subject = search.variable(DataRecord)
        product = search.variable(DataRecord)
        search.add(product.links.product_of == subject)
        search.add(subject.name == "structure")
        rows = list(search.results(subject=subject, product=product))
        assert [(row.subject.id, row.product.value) for row in rows] == [(stored_structure.id, -1.5)]
        # The edge holds the store-minted id, not the pre-store content id.
        assert rows[0].product.product_of[0].entry_id == stored_structure.id
        run = _stored_run(store, _stored_run_id(reports, 0))
        assert {edge.entry_id for edge in run.outputs} == {stored_structure.id, rows[0].product.id}


def test_collect_into_round_trips_records_and_runs_when_data_is_available(tmp_path: Path, capsys) -> None:
    from httk.core import DataRecord, DataRecordEntry, Run
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    workspace, _ = _finished(tmp_path)
    context = CLIContext("httk", tmp_path)
    workspace_name = register_ws(context, workspace.root, "collect-into")
    store_path = tmp_path / "results.sqlite"
    assert (
        command(
            [
                "collect",
                "--workspace",
                workspace_name,
                "--allow-job-collector",
                "--into",
                str(store_path),
                "--id-base",
                "httk.collect",
            ],
            context,
        )
        == 0
    )
    lines = capsys.readouterr().out.splitlines()
    report = json.loads(lines[0])
    summary = json.loads(lines[-1])
    assert summary["format"] == "httk-workflow-collect-summary"
    assert summary["collected"] == 1 and summary["degraded"] == 0 and summary["storage_errors"] == 0
    assert report["stored"]["entries"]
    assert report["stored"]["run"]
    with Backend.sqlite(store_path) as database:
        store = SqlStore(database)
        entry = store.fetch_entry(
            DataRecordEntry,
            content_id(DataRecord.from_value("https://example.test/energy", "total", 1.5)),
            eager=True,
        )
        searcher = store.searcher()
        variable = searcher.variable(Run)
        searcher.add(variable.id == report["stored"]["run"])
        run = next(iter(searcher.results(run=variable))).run
    assert isinstance(entry, DataRecord)
    assert run is not None
    assert run.id == report["stored"]["run"]
    assert run.outputs[0].entry_id == report["stored"]["entries"][0]


def test_collect_into_twice_is_idempotent(tmp_path: Path, capsys) -> None:
    from httk.core import Run
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    workspace, _ = _finished(tmp_path)
    context = CLIContext("httk", tmp_path)
    workspace_name = register_ws(context, workspace.root, "collect-twice")
    store_path = tmp_path / "results.sqlite"
    argv = [
        "collect",
        "--workspace",
        workspace_name,
        "--allow-job-collector",
        "--into",
        str(store_path),
        "--id-base",
        "httk.collect",
    ]

    assert command(argv, context) == 0
    first = json.loads(capsys.readouterr().out.splitlines()[0])["stored"]
    # A job the store already holds is not collected again.
    assert command(argv, context) == 0
    (summary,) = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert (summary["collected"], summary["already_collected"]) == (0, 1)
    # Re-collection is stateless and de-duplicated on the stable ids, so a second
    # store into the same file exits clean and stores the very same entries.
    assert command([*argv, "--recollect"], context) == 0
    second = json.loads(capsys.readouterr().out.splitlines()[0])["stored"]
    assert first == second

    # The run is present exactly once — the re-store neither errored nor forked it.
    with Backend.sqlite(store_path) as database:
        store = SqlStore(database)
        searcher = store.searcher()
        variable = searcher.variable(Run)
        searcher.add(variable.id == first["run"])
        run = next(iter(searcher.results(run=variable))).run
    assert run is not None


def test_collect_into_requires_id_base_and_honors_id_series(tmp_path: Path, capsys) -> None:

    workspace, _ = _finished(tmp_path)
    context = CLIContext("httk", tmp_path)
    workspace_name = register_ws(context, workspace.root, "collect-id-options")
    store_path = tmp_path / "results.sqlite"

    assert command(["collect", "--workspace", workspace_name, "--into", str(store_path)], context) == 2
    assert "--id-base is required with --into" in capsys.readouterr().err

    assert (
        command(
            [
                "collect",
                "--workspace",
                workspace_name,
                "--allow-job-collector",
                "--into",
                str(store_path),
                "--id-base",
                "httk.options",
                "--id-series",
                "batch7",
            ],
            context,
        )
        == 0
    )
    report = json.loads(capsys.readouterr().out.splitlines()[0])
    assert report["stored"]["entries"][0].startswith("httk.options-batch7-")
    assert report["stored"]["run"].startswith("httk.options-batch7-")


def test_collect_into_a_store_with_a_different_layout_teaches(
    tmp_path: Path, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    from httk.core.register import entries, register_entry_record, resolve_entry_family, resolve_entry_record
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    workspace, _ = _finished(tmp_path)
    context = CLIContext("httk", tmp_path)
    workspace_name = register_ws(context, workspace.root, "collect-mismatch")
    store_path = tmp_path / "results.sqlite"
    # A store declaring a record kind this installation no longer registers cannot absorb
    # this sweep: dropping a record kind is not additive. (A store that merely lacks record
    # kinds or families this sweep needs takes an --upgrade instead.)
    original = entries._entry_records
    monkeypatch.setattr(entries, "_entry_records", dict(original))
    register_entry_record(
        name="test-x-record",
        family="records",
        record="test_calculations:XRecord",
        definition_id="https://schemas.httk.org/defs/v0.1/entrytypes/records",
    )
    with Backend.sqlite(store_path) as database:
        SqlStore(
            database,
            entry_records={
                resolve_entry_family("records"): tuple(
                    resolve_entry_record(name) for name in ("core-data-record", "core-total-energy", "test-x-record")
                )
            },
        )
    monkeypatch.setattr(entries, "_entry_records", original)

    assert (
        command(
            [
                "collect",
                "--workspace",
                workspace_name,
                "--allow-job-collector",
                "--into",
                str(store_path),
                "--id-base",
                "httk.collect",
            ],
            context,
        )
        == 2
    )
    err = capsys.readouterr().err
    assert str(store_path) in err
    assert "test-x-record" in err
    assert "Restore the missing entry registration and package" in err
    assert "collect into a new store file" in err


def test_collect_into_reports_an_unknown_entry_type_per_job(tmp_path: Path, capsys) -> None:

    manifest = _DATA_MANIFEST.replace('entry_type = "records"', 'entry_type = "fake_entries"')
    workspace, _ = _finished(tmp_path, manifest=manifest, collect=_FAKE_POSTPROCESS)
    context = CLIContext("httk", tmp_path)
    workspace_name = register_ws(context, workspace.root, "collect-unknown")
    # A storage failure is a nonzero exit under the honest exit-code policy: the
    # per-job storage_error is reported, and the sweep no longer claims success.
    assert (
        command(
            [
                "collect",
                "--workspace",
                workspace_name,
                "--allow-job-collector",
                "--into",
                str(tmp_path / "unknown.sqlite"),
                "--id-base",
                "httk.collect",
            ],
            context,
        )
        == 1
    )
    lines = capsys.readouterr().out.splitlines()
    report = json.loads(lines[0])
    assert "fake_entries" in report["storage_error"]
    summary = json.loads(lines[-1])
    assert summary["storage_errors"] == 1 and summary["collected"] == 1

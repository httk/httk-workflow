"""The ``test_calculations`` tests that need *httk-analyse*, *httk-atomistic*, *httk-serve*, *httk-store*."""

import importlib
from pathlib import Path
from typing import Any, cast

import httk.analyse
import httk.atomistic
import httk.serve
import httk.store  # noqa: F401
import pytest
from httk.core.storage import content_id
from test_calculations import (
    _AVERAGE,
    _AVERAGE_IRI,
    _POSCAR,
    _RELAXED,
    _TOTAL_ENERGY,
    AppendedRecord,
    _calculation,
    _collector,
    _energy_store,
    _expected_records_layout,
    _load_poscar,
    _no_registered_collectors,  # noqa: F401  (fixtures)
    _parent_tree,
    _register_records,
    _store_value,
)

from httk.workflow import collect_tree, store_collected
from httk.workflow.calculations import content_digest


def test_a_calculation_directory_is_collected_with_its_input(tmp_path: Path) -> None:
    package = _collector(tmp_path / "pkg")
    calculation = _calculation(tmp_path / "tree" / "si", POSCAR=_POSCAR)

    items = list(collect_tree(tmp_path / "tree", collectors=(package,)))

    assert len(items) == 1
    item = items[0]
    identity = content_digest(calculation, ["INPUT"])
    assert item.missing_collector is None
    assert item.record.workspace_id == "tests.calc" and item.record.job_id == identity
    assert item.record.workdir == calculation
    assert item.run.source_id == f"tests.calc:{identity}"
    assert item.run.workflow_definition_uri is None
    assert item.identity_stable is True
    structure = item.inputs["initial_structure"]
    assert [(edge.label, edge.entry_type, edge.entry_id) for edge in item.run.inputs] == [
        ("initial_structure", "structures", content_id(structure))
    ]
    energy = item.outputs["total_energy"]
    assert energy.value == -1.5  # type: ignore[attr-defined]
    assert [(edge.label, edge.entry_id) for edge in energy.product_of] == [  # type: ignore[attr-defined]
        ("initial_structure", content_id(structure))
    ]
    assert [(link.source_id, link.target_id) for link in item.products] == [(content_id(structure), content_id(energy))]


def test_store_collected_stores_the_input_the_run_names(tmp_path: Path) -> None:
    from httk.atomistic.entries.structures import StructureEntry  # pyright: ignore[reportMissingImports]
    from httk.core import Run
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    package = _collector(tmp_path / "pkg")
    _calculation(tmp_path / "tree" / "si", POSCAR=_POSCAR)
    (item,) = collect_tree(tmp_path / "tree", collectors=(package,))

    (report,) = store_collected([item], str(tmp_path / "store.sqlite"), id_base="httk.probe")

    assert "storage_error" not in report and report["revised"] is False
    stored = report["stored"]
    assert isinstance(stored, dict)
    with Backend.sqlite(tmp_path / "store.sqlite") as database:
        store = SqlStore(database)
        structure = store.fetch_entry(StructureEntry, content_id(item.inputs["initial_structure"]), eager=True)
        searcher = store.searcher()
        variable = searcher.variable(Run)
        searcher.add(variable.id == stored["run"])
        run = next(iter(searcher.results(run=variable))).run
    assert structure is not None and structure.id in stored["entries"]
    assert [(edge.label, edge.entry_type, edge.entry_id) for edge in run.inputs] == [
        ("initial_structure", "structures", structure.id)
    ]


def test_a_recollected_changed_calculation_is_a_revision(tmp_path: Path) -> None:
    from httk.core import TotalEnergyRecord
    from httk.core.crypto import ed25519_generate_seed
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    package = _collector(tmp_path / "pkg")
    tree = tmp_path / "tree"
    _calculation(tree / "calc")
    path = tmp_path / "store.sqlite"
    options: dict[str, Any] = {
        "id_base": "httk.probe",
        "ledger_path": str(tmp_path / "store.sqlite.ids.sqlite"),
        "ledger_keys": [("test", ed25519_generate_seed())],
    }

    def sweep() -> dict[str, object]:
        (report,) = store_collected(list(collect_tree(tree, collectors=(package,))), str(path), **options)
        assert "storage_error" not in report
        return report

    first = sweep()
    (tree / "calc" / "ENERGY").write_text("-3.0", encoding="utf-8")
    second = sweep()
    third = sweep()

    assert (first["revised"], second["revised"], third["revised"]) == (False, True, False)
    assert first["stored"] == second["stored"] == third["stored"]
    stored = first["stored"]
    assert isinstance(stored, dict)
    (record_id,) = stored["entries"]
    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        searcher = store.searcher(only_latest=True)
        variable = searcher.variable(TotalEnergyRecord)
        searcher.add(variable.id == record_id)
        latest = next(iter(searcher.results(entry=variable))).entry
        assert latest.total_energy == -3.0
        assert [revision.total_energy for revision in store.history(latest)] == [-1.5, -3.0]

    # Reverting to an earlier revision's content is an idempotent no-op replace in
    # the store: no row is written, so the sweep does not report a revision (and the
    # lineage keeps its latest row).
    (tree / "calc" / "ENERGY").write_text("-1.5", encoding="utf-8")
    assert sweep()["revised"] is False
    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        searcher = store.searcher(only_latest=True)
        variable = searcher.variable(TotalEnergyRecord)
        searcher.add(variable.id == record_id)
        latest = next(iter(searcher.results(entry=variable))).entry
        assert [revision.total_energy for revision in store.history(latest)] == [-1.5, -3.0]


def test_a_changed_job_never_revises_an_entry_it_shares_through_an_alias(tmp_path: Path) -> None:
    from httk.core import TotalEnergyRecord
    from httk.core.crypto import ed25519_generate_seed
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    package = _collector(tmp_path / "pkg")
    tree = tmp_path / "tree"
    # Different inputs (two calculations), identical energy records: b is aliased to a's id.
    _calculation(tree / "a", "input a")
    _calculation(tree / "b", "input b")
    path = tmp_path / "store.sqlite"
    options: dict[str, Any] = {
        "id_base": "httk.probe",
        "ledger_path": str(tmp_path / "store.sqlite.ids.sqlite"),
        "ledger_keys": [("test", ed25519_generate_seed())],
    }
    first = store_collected(list(collect_tree(tree, collectors=(package,))), str(path), **options)
    ids = [cast(dict[str, list[str]], report["stored"])["entries"] for report in first]
    assert ids[0] == ids[1]
    (record_id,) = ids[0]

    (tree / "b" / "ENERGY").write_text("-3.0", encoding="utf-8")
    a, b = store_collected(list(collect_tree(tree, collectors=(package,))), str(path), **options)

    # b's change is refused loudly, exactly as before revisions existed, rather than
    # rewriting the entry a still names.
    assert a["revised"] is False and "storage_error" not in a
    assert b["revised"] is False
    assert f"entry id {record_id!r}" in str(b["storage_error"]) and "belongs to" in str(b["storage_error"])
    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        searcher = store.searcher(only_latest=True)
        variable = searcher.variable(TotalEnergyRecord)
        searcher.add(variable.id == record_id)
        latest = next(iter(searcher.results(entry=variable))).entry
        assert latest.total_energy == -1.5
        assert len(store.history(latest)) == 1


def test_an_unstorable_input_type_is_a_storage_error(tmp_path: Path) -> None:
    from dataclasses import replace

    package = _collector(tmp_path / "pkg")
    _calculation(tmp_path / "tree" / "calc")
    (item,) = collect_tree(tmp_path / "tree", collectors=(package,))
    odd = type("Odd", (), {"type": "httk_no_such_entry_type", "id": "x"})()
    item = replace(item, inputs={"initial_structure": odd})

    (report,) = store_collected([item], str(tmp_path / "store.sqlite"), id_base="httk.probe")

    assert "cannot store entry type 'httk_no_such_entry_type'" in str(report["storage_error"])


def test_an_unchanged_relaxation_is_not_its_own_product(tmp_path: Path) -> None:
    package = _collector(tmp_path / "pkg", extra=_RELAXED)
    _calculation(tmp_path / "tree" / "si", POSCAR=_POSCAR, CONTCAR=_POSCAR)

    (item,) = collect_tree(tmp_path / "tree", collectors=(package,))

    assert item.missing_collector is None and item.products_unlinked == ()
    structure = content_id(item.inputs["initial_structure"])
    assert content_id(item.outputs["relaxed_structure"]) == structure
    assert [(edge.label, edge.entry_id) for edge in item.run.inputs] == [("initial_structure", structure)]
    assert ("relaxed_structure", structure) in [(edge.label, edge.entry_id) for edge in item.run.outputs]
    # The other curation still links: the energy is a product of the structure.
    assert [(link.label, link.source_id) for link in item.products] == [("total_energy", structure)]

    from httk.core import Run
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    (report,) = store_collected([item], str(tmp_path / "store.sqlite"), id_base="httk.probe")
    assert "storage_error" not in report
    stored = report["stored"]
    assert isinstance(stored, dict)
    with Backend.sqlite(tmp_path / "store.sqlite") as database:
        searcher = SqlStore(database).searcher()
        variable = searcher.variable(Run)
        searcher.add(variable.id == stored["run"])
        run = next(iter(searcher.results(run=variable))).run
    (source,) = run.inputs
    assert {edge.label: edge.entry_id for edge in run.outputs}["relaxed_structure"] == source.entry_id


def test_a_total_energy_is_stored_as_a_typed_record(tmp_path: Path) -> None:
    from httk.atomistic.entries.structures import StructureEntry  # pyright: ignore[reportMissingImports]
    from httk.core import DataRecord, Run, TotalEnergyRecord
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    path, (report,) = _energy_store(tmp_path, POSCAR=_POSCAR, MOMENT="2.5")

    assert "storage_error" not in report
    stored = cast(dict[str, Any], report["stored"])
    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        searcher = store.searcher()
        energies = list(searcher.results(entry=searcher.variable(TotalEnergyRecord)))
        searcher = store.searcher()
        variable = searcher.variable(DataRecord)
        generic = [row.entry for row in searcher.results(entry=variable)]
        searcher = store.searcher()
        run_variable = searcher.variable(Run)
        searcher.add(run_variable.id == stored["run"])
        run = next(iter(searcher.results(run=run_variable))).run
        structure = store.fetch_entry(StructureEntry, content_id(_load_poscar(tmp_path)), eager=True)
    (energy,) = [row.entry for row in energies]
    assert energy.total_energy == -1.5
    # Only the custom, unmapped definition stays a generic record.
    assert [(record.definition_id, record.value) for record in generic] == [("https://example.test/defs/moment", 2.5)]
    assert [(edge.label, edge.entry_id) for edge in energy.product_of] == [("initial_structure", structure.id)]
    outputs = {edge.label: edge.entry_id for edge in run.outputs}
    assert outputs["total_energy"] == energy.id and outputs["moment"] == generic[0].id
    assert energy.id in stored["entries"]


def test_an_unregistered_record_dataclass_is_a_storage_error(tmp_path: Path) -> None:
    from dataclasses import dataclass, replace

    @dataclass(frozen=True)
    class LooseRecord:
        value: float
        id: str | None = None

        @property
        def type(self) -> str:
            return "records"

    package = _collector(tmp_path / "pkg")
    _calculation(tmp_path / "tree" / "calc")
    (item,) = collect_tree(tmp_path / "tree", collectors=(package,))
    item = replace(item, outputs={"total_energy": LooseRecord(1.0)})

    (report,) = store_collected([item], str(tmp_path / "store.sqlite"), id_base="httk.probe")

    assert "LooseRecord is not a registered record of the 'records' entry family" in str(report["storage_error"])
    assert report.get("stored") is None


def test_a_store_that_predates_typed_records_upgrades_unless_it_holds_generic_values(tmp_path: Path) -> None:
    from httk.core import DataRecord, DataRecordEntry, Run, RunEntry
    from httk.store import EntryIdScheme, SqliteStore  # pyright: ignore[reportMissingImports]

    from httk.workflow.storing import _storage_layout

    package = _collector(tmp_path / "pkg")
    _calculation(tmp_path / "tree" / "calc")
    items = list(collect_tree(tmp_path / "tree", collectors=(package,)))

    def old_store(name: str, *values: DataRecord) -> Path:
        # A store declared before typed records: its records family holds DataRecord only.
        path = tmp_path / name
        old = {DataRecordEntry: (DataRecord,), RunEntry: (Run,)}
        with SqliteStore(path, entry_records=old, entry_ids=EntryIdScheme("x", "1")) as store:
            for value in values:
                store.save(value)
        return path

    # Without generic total energies, appending the typed record is an ordinary additive upgrade.
    empty = old_store("empty.sqlite", DataRecord.from_value("https://example.test/defs/other", "other", 1))
    with pytest.raises(
        ValueError, match=r"needs an additive layout upgrade \(new record kinds: [^)]*\); rerun with --upgrade"
    ) as refusal:
        store_collected(items, str(empty), id_base="httk.probe")
    # The installed packages decide which other kinds are new; the typed energies always are.
    assert "records/core-total-energy" in str(refusal.value)
    assert "records/core-average-total-energy" in str(refusal.value)
    (report,) = store_collected(items, str(empty), id_base="httk.probe", upgrade=True)
    assert "storage_error" not in report and report["stored"] is not None

    # With them, the typed record would strand those rows: rebuild, even with --upgrade.
    held = old_store("held.sqlite", DataRecord.from_value(_TOTAL_ENERGY, "_httk_total_energy", -1.0))
    for upgrade in (False, True):
        with pytest.raises(
            ValueError, match=f"holds generic DataRecord rows.*\\({_TOTAL_ENERGY}\\).*keeping the id ledger"
        ):
            store_collected(items, str(held), id_base="httk.probe", upgrade=upgrade)

    # A store with the typed backing that still holds a generic total energy is refused once too.
    mixed = tmp_path / "mixed.sqlite"
    layout, _failures = _storage_layout(items)
    with SqliteStore(mixed, entry_records=layout, entry_ids=EntryIdScheme("x", "1")) as store:
        store.save(DataRecord.from_value(_TOTAL_ENERGY, "_httk_total_energy", -1.0))
    with pytest.raises(ValueError, match=f"holds generic DataRecord rows of definitions .*\\({_TOTAL_ENERGY}\\)"):
        store_collected(items, str(mixed), id_base="httk.probe")


def test_a_value_the_typed_record_refuses_fails_only_its_job(tmp_path: Path) -> None:
    from dataclasses import replace

    from httk.core import DataRecord

    package = _collector(tmp_path / "pkg")
    _calculation(tmp_path / "tree" / "bad", "bad")
    _calculation(tmp_path / "tree" / "good", "good")
    bad, good = collect_tree(tmp_path / "tree", collectors=(package,))
    listed = DataRecord.from_value(_TOTAL_ENERGY, "_httk_total_energy", [-1.0, -2.0])
    bad = replace(bad, outputs={"total_energy": listed})

    bad_report, good_report = store_collected([bad, good], str(tmp_path / "store.sqlite"), id_base="httk.probe")

    assert str(bad_report["storage_error"]).startswith("cannot store role 'total_energy': ")
    assert "storage_error" not in good_report and good_report["stored"] is not None


def test_a_store_lacking_only_an_appended_core_record_upgrades_with_upgrade(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from httk.core.register import entries, register_entry_record

    from httk.workflow import storing

    path, (report,) = _energy_store(tmp_path)
    assert "storage_error" not in report

    # A later core record appended to the pinned order is an additive change, not a rebuild.
    monkeypatch.setattr(entries, "_entry_records", dict(entries._entry_records))
    register_entry_record(
        name="test-appended-record",
        family="records",
        record=f"{AppendedRecord.__module__}:AppendedRecord",
        definition_id="https://schemas.httk.org/defs/v0.1/entrytypes/records",
    )
    monkeypatch.setattr(storing, "_CORE_RECORDS_ORDER", (*storing._CORE_RECORDS_ORDER, "test-appended-record"))
    _calculation(tmp_path / "tree" / "calc2", "second input", "-2.5")
    items = list(collect_tree(tmp_path / "tree", collectors=(tmp_path / "pkg",)))

    with pytest.raises(ValueError, match="new record kinds: records/test-appended-record.*--upgrade") as refusal:
        store_collected(items, str(path), id_base="httk.probe")
    assert "holds generic DataRecord rows" not in str(refusal.value)

    old, new = store_collected(items, str(path), id_base="httk.probe", upgrade=True)
    assert "storage_error" not in old and "storage_error" not in new
    # The earlier calculation keeps its ids; the new one gets ids of its own.
    assert old["stored"] == report["stored"]
    old_ids = set(cast(dict[str, Any], old["stored"])["entries"])
    new_ids = set(cast(dict[str, Any], new["stored"])["entries"])
    assert new_ids and not new_ids & old_ids


def test_a_store_keeps_its_record_order_when_an_earlier_named_record_appears(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from httk.store.backend.sql import SqlStore  # pyright: ignore[reportMissingImports]

    _register_records(monkeypatch, "test-x-record")
    path, (first,) = _energy_store(tmp_path)
    assert "storage_error" not in first

    # "test-a-record" sorts before the stored "test-x-record"; it must still be appended.
    _register_records(monkeypatch, "test-a-record")
    items = list(collect_tree(tmp_path / "tree", collectors=(tmp_path / "pkg",)))
    with pytest.raises(ValueError, match=r"new record kinds: records/test-a-record\).*--upgrade"):
        store_collected(items, str(path), id_base="httk.probe")

    # An upgrade interrupted before its restamp resumes on the next --upgrade.
    class Crash(Exception):
        pass

    def crash(self: object, name: str, connection: Any) -> None:
        if name == "restamp-schemas":
            connection.commit()
            raise Crash(name)

    monkeypatch.setattr(SqlStore, "_after_upgrade_step", crash)
    with pytest.raises(Crash):
        store_collected(items, str(path), id_base="httk.probe", upgrade=True)
    monkeypatch.setattr(SqlStore, "_after_upgrade_step", lambda self, name, connection: None)

    (report,) = store_collected(items, str(path), id_base="httk.probe", upgrade=True)
    assert "storage_error" not in report and report["stored"] == first["stored"]


def test_a_persisted_record_registered_to_another_family_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from httk.core.register import entries

    _register_records(monkeypatch, "test-x-record")
    package = _collector(tmp_path / "pkg")
    _calculation(tmp_path / "tree" / "calc")
    items = list(collect_tree(tmp_path / "tree", collectors=(package,)))
    path = tmp_path / "store.sqlite"
    assert all("storage_error" not in report for report in store_collected(items, str(path), id_base="httk.probe"))

    reference, _family, definition_id = entries.entry_record_info("test-x-record")
    entries._entry_records["test-x-record"] = (reference, "runs", definition_id)
    with pytest.raises(ValueError, match="belongs to registered family 'runs', not 'records'"):
        store_collected([], str(path), id_base="httk.probe")


def test_storage_layout_keeps_persisted_families_for_narrow_and_empty_sweeps(tmp_path: Path) -> None:
    from httk.atomistic import StructureEntry  # pyright: ignore[reportMissingImports]
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    package = _collector(tmp_path / "pkg")
    calculation = _calculation(tmp_path / "tree" / "calc", POSCAR=_POSCAR)
    (first,) = collect_tree(tmp_path / "tree", collectors=(package,))
    path = tmp_path / "store.sqlite"
    (initial_report,) = store_collected([first], str(path), id_base="httk.probe")
    assert "storage_error" not in initial_report

    original_structure = first.inputs["initial_structure"]
    (calculation / "POSCAR").unlink()
    (energy_only,) = collect_tree(tmp_path / "tree", collectors=(package,))
    (energy_report,) = store_collected([energy_only], str(path), id_base="httk.probe")
    assert "storage_error" not in energy_report

    assert store_collected([], str(path), id_base="httk.probe") == []
    _calculation(tmp_path / "tree" / "degraded", "degraded", FAIL="")
    degraded = next(
        item
        for item in collect_tree(tmp_path / "tree", collectors=(package,))
        if item.record.workdir_path is not None and item.record.workdir_path.name == "degraded"
    )
    (degraded_report,) = store_collected([degraded], str(path), id_base="httk.probe")
    assert degraded.missing_collector is not None and "storage_error" not in degraded_report

    with Backend.sqlite(path) as database:
        stored = SqlStore(database).fetch_entry(StructureEntry, content_id(original_structure), eager=True)
    assert stored is not None and stored.id in cast(dict[str, Any], initial_report["stored"])["entries"]


def test_the_collected_store_serves_the_total_energy(tmp_path: Path) -> None:
    pytest.importorskip("starlette")
    serve = importlib.import_module("httk.serve.optimade")
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]
    from starlette.testclient import TestClient  # pyright: ignore[reportMissingImports]

    path, (report,) = _energy_store(tmp_path, MOMENT="2.5")
    assert "storage_error" not in report

    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        app = serve.create_asgi_app(serve.adapter_from_store(store), baseurl="http://testserver")
        with TestClient(app, base_url="http://testserver") as client:
            info = client.get("/v1/info/_httk_records")
            assert info.status_code == 200, info.text
            assert info.json()["data"]["properties"]["_httk_total_energy"]["$id"] == _TOTAL_ENERGY
            filtered = client.get("/v1/_httk_records", params={"filter": "_httk_total_energy < 0"})
            assert filtered.status_code == 200, filtered.text
            assert [row["attributes"]["_httk_total_energy"] for row in filtered.json()["data"]] == [-1.5]


def test_a_parent_run_links_its_consumed_runs_in_the_store(tmp_path: Path) -> None:
    from httk.core import Run
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    tree, collectors = _parent_tree(tmp_path)
    items = list(collect_tree(tree, collectors=collectors))
    path = tmp_path / "store.sqlite"

    reports = store_collected(items, str(path), id_base="httk.probe")

    assert all("storage_error" not in report for report in reports)
    run_ids = [cast(dict[str, Any], report["stored"])["run"] for report in reports]
    with Backend.sqlite(path) as database:
        searcher = SqlStore(database).searcher()
        variable = searcher.variable(Run)
        searcher.add(variable.id == run_ids[2])
        parent = next(iter(searcher.results(run=variable))).run
    # The parent's run names each consumed directory's run as an artifact, by relative path.
    runs = [edge for edge in parent.artifacts if edge.entry_type == "runs"]
    assert sorted((edge.label, edge.entry_type, edge.entry_id) for edge in runs) == [
        ("d1", "runs", run_ids[0]),
        ("d2", "runs", run_ids[1]),
    ]


def test_an_average_total_energy_is_stored_typed_and_served(tmp_path: Path) -> None:
    pytest.importorskip("starlette")
    serve = importlib.import_module("httk.serve.optimade")
    from httk.core import AverageTotalEnergyRecord, DataRecord, TotalEnergyRecord
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]
    from starlette.testclient import TestClient  # pyright: ignore[reportMissingImports]

    package = _collector(tmp_path / "pkg", extra=_AVERAGE)
    _calculation(tmp_path / "tree" / "md", AVERAGE="-12.25")
    path = tmp_path / "store.sqlite"
    (report,) = store_collected(
        list(collect_tree(tmp_path / "tree", collectors=(package,))), str(path), id_base="httk.probe"
    )
    assert "storage_error" not in report

    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        records = {family.name: family.records for family in store.entry_layout}["records"]
        assert records == _expected_records_layout()
        assert records[:3] == (DataRecord, TotalEnergyRecord, AverageTotalEnergyRecord)
        searcher = store.searcher()
        (row,) = searcher.results(entry=searcher.variable(AverageTotalEnergyRecord))
        assert row.entry.average_total_energy == -12.25
        searcher = store.searcher()
        assert list(searcher.results(entry=searcher.variable(DataRecord))) == []
        app = serve.create_asgi_app(serve.adapter_from_store(store), baseurl="http://testserver")
        with TestClient(app, base_url="http://testserver") as client:
            info = client.get("/v1/info/_httk_records")
            assert info.status_code == 200, info.text
            assert info.json()["data"]["properties"]["_httk_average_total_energy"]["$id"] == _AVERAGE_IRI
            filtered = client.get("/v1/_httk_records", params={"filter": "_httk_average_total_energy < -12"})
            assert filtered.status_code == 200, filtered.text
            assert [row["attributes"]["_httk_average_total_energy"] for row in filtered.json()["data"]] == [-12.25]


def test_a_two_record_store_upgrades_to_take_average_energies(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from httk.core.register import entries

    from httk.workflow import storing

    # A store created before the average total energy existed: two core records.
    registry, order = entries._entry_records, storing._CORE_RECORDS_ORDER
    older = {name: value for name, value in registry.items() if name != "core-average-total-energy"}
    monkeypatch.setattr(entries, "_entry_records", older)
    monkeypatch.setattr(storing, "_CORE_RECORDS_ORDER", ("core-data-record", "core-total-energy"))
    package = _collector(tmp_path / "pkg", extra=_AVERAGE)
    _calculation(tmp_path / "tree" / "static")
    path = tmp_path / "store.sqlite"
    (old,) = store_collected(
        list(collect_tree(tmp_path / "tree", collectors=(package,))), str(path), id_base="httk.probe"
    )
    assert "storage_error" not in old

    monkeypatch.setattr(entries, "_entry_records", registry)
    monkeypatch.setattr(storing, "_CORE_RECORDS_ORDER", order)
    _calculation(tmp_path / "tree" / "zmd", "molecular dynamics", "-2.0", AVERAGE="-12.25")
    items = list(collect_tree(tmp_path / "tree", collectors=(package,)))
    with pytest.raises(ValueError, match=r"new record kinds: records/core-average-total-energy\).*--upgrade"):
        store_collected(items, str(path), id_base="httk.probe")

    static, md = store_collected(items, str(path), id_base="httk.probe", upgrade=True)

    assert "storage_error" not in static and "storage_error" not in md
    # The typed total energy and its run keep their ids; the new calculation gets its own.
    assert static["stored"] == old["stored"]
    old_ids = set(cast(dict[str, Any], old["stored"])["entries"])
    new_ids = set(cast(dict[str, Any], md["stored"])["entries"])
    assert len(new_ids) == 2 and not new_ids & old_ids


def test_a_collected_temperature_is_stored_typed_and_filterable(tmp_path: Path) -> None:
    pytest.importorskip("starlette")
    serve = importlib.import_module("httk.serve.optimade")
    from httk.core import DataRecord
    from httk.core.definition_ids import TEMPERATURE
    from httk.core.property_records import TemperatureRecord
    from httk.store import SqliteStore  # pyright: ignore[reportMissingImports]
    from starlette.testclient import TestClient  # pyright: ignore[reportMissingImports]

    (report,) = _store_value(tmp_path, DataRecord.from_value(TEMPERATURE, "_httk_temperature", 300.0))
    assert "storage_error" not in report

    with SqliteStore(tmp_path / "store.sqlite") as store:
        searcher = store.searcher()
        (row,) = searcher.results(entry=searcher.variable(TemperatureRecord))
        assert row.entry.temperature == 300.0
        searcher = store.searcher()
        assert list(searcher.results(entry=searcher.variable(DataRecord))) == []
        app = serve.create_asgi_app(serve.adapter_from_store(store), baseurl="http://testserver")
        with TestClient(app, base_url="http://testserver") as client:
            for value, expected in ((250, [300.0]), (350, [])):
                filtered = client.get("/v1/_httk_records", params={"filter": f"_httk_temperature > {value}"})
                assert filtered.status_code == 200, filtered.text
                assert [item["attributes"]["_httk_temperature"] for item in filtered.json()["data"]] == expected


def test_an_analysis_kind_is_stored_typed_when_installed(tmp_path: Path) -> None:
    records = importlib.import_module("httk.analyse.property_records")
    from httk.core import DataRecord
    from httk.store import SqliteStore  # pyright: ignore[reportMissingImports]

    iri = "https://schemas.httk.org/defs/v0.1/properties/mechanics/bulk_modulus"
    (report,) = _store_value(tmp_path, DataRecord.from_value(iri, "_httk_bulk_modulus", 97.5))
    assert "storage_error" not in report

    with SqliteStore(tmp_path / "store.sqlite") as store:
        searcher = store.searcher()
        (row,) = searcher.results(entry=searcher.variable(records.BulkModulusRecord))
        assert row.entry.bulk_modulus == 97.5


def test_generic_rows_of_a_now_typed_core_kind_require_a_rebuild(tmp_path: Path) -> None:
    from httk.core import DataRecord
    from httk.core.definition_ids import TEMPERATURE
    from httk.core.property_records import TemperatureRecord
    from httk.store import EntryIdScheme, SqliteStore  # pyright: ignore[reportMissingImports]

    from httk.workflow.storing import _storage_layout

    # A store declared before TemperatureRecord existed, holding a generic temperature.
    package = _collector(tmp_path / "pkg")
    _calculation(tmp_path / "tree" / "calc")
    layout, _failures = _storage_layout(list(collect_tree(tmp_path / "tree", collectors=(package,))))
    older = {family: tuple(r for r in records if r is not TemperatureRecord) for family, records in layout.items()}
    path = tmp_path / "old.sqlite"
    with SqliteStore(path, entry_records=older, entry_ids=EntryIdScheme("x", "1")) as store:
        store.save(DataRecord.from_value(TEMPERATURE, "_httk_temperature", 300.0))

    for upgrade in (False, True):
        with pytest.raises(
            ValueError, match=f"holds generic DataRecord rows.*\\({TEMPERATURE}\\).*keeping the id ledger"
        ):
            _store_value(tmp_path, DataRecord.from_value(TEMPERATURE, "_httk_temperature", 1.0), path, upgrade=upgrade)


def test_a_store_already_typed_but_holding_a_generic_temperature_is_refused(tmp_path: Path) -> None:
    from httk.core import DataRecord
    from httk.core.definition_ids import TEMPERATURE
    from httk.core.property_records import TemperatureRecord
    from httk.store import EntryIdScheme, SqliteStore  # pyright: ignore[reportMissingImports]

    from httk.workflow.storing import _storage_layout

    # Collected while TemperatureRecord was declared but not yet used for collected values.
    package = _collector(tmp_path / "pkg")
    _calculation(tmp_path / "tree" / "calc")
    layout, _failures = _storage_layout(list(collect_tree(tmp_path / "tree", collectors=(package,))))
    assert any(TemperatureRecord in records for records in layout.values())
    path = tmp_path / "typed.sqlite"
    with SqliteStore(path, entry_records=layout, entry_ids=EntryIdScheme("x", "1")) as store:
        store.save(DataRecord.from_value(TEMPERATURE, "_httk_temperature", 300.0))

    with pytest.raises(ValueError, match=f"holds generic DataRecord rows of definitions .*\\({TEMPERATURE}\\)"):
        _store_value(tmp_path, DataRecord.from_value(TEMPERATURE, "_httk_temperature", 1.0), path)

"""The recognized-calculation walker: collect_tree, claims and content_digest."""

import bz2
import datetime
import gzip
import logging
import os
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Annotated, Any, ClassVar, cast

import pytest
from httk.core.register import codes
from httk.core.register.codes import register_collector
from httk.core.storage import IdentitySkip, Indexed, StorageInfo, Unique, content_id

from conftest import TestProfile as _TestProfile
from httk.workflow import (
    AmbiguousClaimError,
    DirectoryClaim,
    IdentityCollisionError,
    Workspace,
    claims,
    collect_tree,
    store_collected,
)
from httk.workflow.calculations import content_digest

_MANIFEST = """
[workflow]
name = "{name}"
description = "a finished test calculation"

[workflow.recognize]
file = "recognize.py"
priority = {priority}
requires = {requires}

[workflow.inputs.structure]
role = "initial_structure"
entry_type = "structures"

[workflow.outputs.total_energy]
role = "total_energy"
entry_type = "records"
ref = "https://schemas.httk.org/defs/v0.1/properties/core/total_energy"
product_of = "initial_structure"

[workflow.collect]
file = "collect.py"
"""

_RECOGNIZE = """
from pathlib import Path

from httk.workflow.calculations import content_digest
from httk.workflow.hookapi import Claim, Unclaimed


def recognize(directory):
    with Path(__file__).with_name("calls.log").open("a", encoding="utf-8") as log:
        log.write(directory.name + "\\n")
    if (directory / "DECLINE").exists():
        return Unclaimed("declined on request")
    if (directory / "BOOM").exists():
        raise RuntimeError("boom")
    if (directory / "ODD").exists():
        return "not a claim"
    return Claim(content_digest(directory, ["INPUT"]))
"""

_COLLECT = """
from httk.core import DataRecord

TOTAL_ENERGY = "https://schemas.httk.org/defs/v0.1/properties/core/total_energy"


def collect(record):
    workdir = record.workdir
    if (workdir / "FAIL").exists():
        raise RuntimeError("cannot read the energy")
    energy = float(record.result_file("ENERGY").read_text(encoding="utf-8"))
    result = {"total_energy": DataRecord.from_value(TOTAL_ENERGY, "_httk_total_energy", energy)}
    if (workdir / "POSCAR").exists():
        import httk.core

        result["initial_structure"] = httk.core.load(workdir / "POSCAR", precision=1e-3)
    if (workdir / "AVERAGE").exists():
        average = float((workdir / "AVERAGE").read_text(encoding="utf-8"))
        result["average_total_energy"] = DataRecord.from_value(
            "https://schemas.httk.org/defs/v0.1/properties/core/average_total_energy",
            "_httk_average_total_energy",
            average,
        )
    if (workdir / "MOMENT").exists():
        moment = float((workdir / "MOMENT").read_text(encoding="utf-8"))
        result["moment"] = DataRecord.from_value("https://example.test/defs/moment", "moment", moment)
    if (workdir / "CONTCAR").exists():
        import httk.core

        result["relaxed_structure"] = httk.core.load(workdir / "CONTCAR", precision=1e-3)
    return result
"""

_TOTAL_ENERGY = "https://schemas.httk.org/defs/v0.1/properties/core/total_energy"
_POSCAR = "Si\n1.0\n5 0 0\n0 5 0\n0 0 5\nSi\n1\nDirect\n0 0 0\n"


def _collector(
    root: Path,
    name: str = "tests.calc",
    *,
    priority: int = 1,
    requires: tuple[str, ...] = ("INPUT", "ENERGY"),
    recognize: str = _RECOGNIZE,
    extra: str = "",
) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    markers = "[" + ", ".join(f'"{marker}"' for marker in requires) + "]"
    manifest = _MANIFEST.format(name=name, priority=priority, requires=markers) + extra
    (root / "httk_workflow.toml").write_text(manifest, encoding="utf-8")
    (root / "recognize.py").write_text(recognize, encoding="utf-8")
    (root / "collect.py").write_text(_COLLECT, encoding="utf-8")
    return root


def _calls(package: Path) -> list[str]:
    log = package / "calls.log"
    return log.read_text(encoding="utf-8").split() if log.exists() else []


def _calculation(directory: Path, input_text: str = "input", energy: str = "-1.5", **extra: str) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "INPUT").write_text(input_text, encoding="utf-8")
    (directory / "ENERGY").write_text(energy, encoding="utf-8")
    for name, text in extra.items():
        (directory / name).write_text(text, encoding="utf-8")
    return directory


@pytest.fixture(autouse=True)
def _no_registered_collectors(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(codes, "_collectors", {})


def test_a_calculation_directory_is_collected_with_its_input(tmp_path: Path) -> None:
    pytest.importorskip("httk.atomistic")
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


def test_a_nested_tree_is_collected_in_sorted_walk_order(tmp_path: Path) -> None:
    package = _collector(tmp_path / "pkg")
    tree = tmp_path / "tree"
    _calculation(tree / "b1", "one")
    _calculation(tree / "b1" / "sub", "two")
    _calculation(tree / "a" / "mid" / "c", "three")
    (tree / "a" / "plain.txt").write_text("not a calculation", encoding="utf-8")

    items = list(collect_tree(tree, collectors=(package,)))

    assert [item.record.workdir_path.as_posix() for item in items if item.record.workdir_path] == [
        "a/mid/c",
        "b1",
        "b1/sub",
    ]
    assert [item.record.placement.as_posix() for item in items] == ["a/mid", ".", "b1"]
    assert all(item.missing_collector is None and "initial_structure" not in item.inputs for item in items)
    assert all(item.run.inputs == () for item in items)


def test_the_root_itself_is_a_candidate(tmp_path: Path) -> None:
    package = _collector(tmp_path / "pkg")
    tree = _calculation(tmp_path / "tree")

    (item,) = collect_tree(tree, collectors=(package,))

    assert item.record.workdir_path is not None and item.record.workdir_path.as_posix() == "."
    assert item.record.workdir == tree.resolve()


def test_markers_gate_the_hook_case_insensitively_through_compression(tmp_path: Path) -> None:
    exact = _collector(tmp_path / "exact")
    glob = _collector(tmp_path / "glob", "tests.glob", requires=("*.out",))
    tree = tmp_path / "tree"
    (tree / "missing").mkdir(parents=True)
    (tree / "missing" / "INPUT").write_text("only the input", encoding="utf-8")
    lower = tree / "lower"
    lower.mkdir()
    (lower / "input").write_text("lower", encoding="utf-8")
    (lower / "energy.gz").write_bytes(gzip.compress(b"-2"))
    compressed = tree / "compressed"
    compressed.mkdir()
    (compressed / "INPUT").write_text("compressed", encoding="utf-8")
    (compressed / "x.out.bz2").write_bytes(bz2.compress(b"output"))
    upper = tree / "upper"
    upper.mkdir()
    (upper / "INPUT").write_text("upper", encoding="utf-8")
    (upper / "RUN.OUT").write_text("output", encoding="utf-8")

    outcomes = list(claims(tree, collectors=(exact, glob)))

    assert [(item.directory, item.collector) for item in outcomes] == [
        ("compressed", "tests.glob"),
        ("lower", "tests.calc"),
        ("upper", "tests.glob"),
    ]
    assert "missing" not in _calls(exact) + _calls(glob)
    assert _calls(exact) == ["lower"]


def test_the_highest_priority_wins_and_ties_need_prefer(tmp_path: Path) -> None:
    low = _collector(tmp_path / "low", "tests.low", priority=1)
    high = _collector(tmp_path / "high", "tests.high", priority=5)
    tie = _collector(tmp_path / "tie", "tests.tie", priority=5)
    tree = _calculation(tmp_path / "tree" / "calc").parent

    (outcome,) = claims(tree, collectors=(low, high))
    assert outcome == DirectoryClaim(
        "calc",
        "claimed",
        "tests.high",
        5,
        content_digest(tree / "calc", ["INPUT"]),
        also_matched=("tests.low",),
    )

    with pytest.raises(AmbiguousClaimError, match=r"calc: collectors tests\.high, tests\.tie .*priority 5.*prefer"):
        list(claims(tree, collectors=(low, high, tie)))
    (outcome,) = claims(tree, collectors=(low, high, tie), prefer=("tests.nothing", "tests.tie"))
    assert outcome.collector == "tests.tie" and outcome.also_matched == ("tests.high", "tests.low")
    (item,) = collect_tree(tree, collectors=(low, high, tie), prefer=("tests.tie",))
    assert item.record.workspace_id == "tests.tie"


def test_declined_and_failing_hooks_are_reported_unclaimed(tmp_path: Path) -> None:
    package = _collector(tmp_path / "pkg")
    tree = tmp_path / "tree"
    _calculation(tree / "boom", BOOM="")
    _calculation(tree / "declined", DECLINE="")
    _calculation(tree / "odd", ODD="")

    outcomes = list(claims(tree, collectors=(package,)))

    assert [(item.directory, item.kind, item.collector) for item in outcomes] == [
        ("boom", "unclaimed", "tests.calc"),
        ("declined", "unclaimed", "tests.calc"),
        ("odd", "unclaimed", "tests.calc"),
    ]
    assert outcomes[0].reason == "recognize failed: boom"
    assert outcomes[1].reason == "declined on request"
    assert outcomes[2].reason == "recognize returned str"
    assert list(collect_tree(tree, collectors=(package,))) == []


def test_copies_deduplicate_and_different_content_collides(tmp_path: Path) -> None:
    package = _collector(tmp_path / "pkg")
    tree = tmp_path / "tree"
    _calculation(tree / "orig")
    _calculation(tree / "copy1")

    items = list(collect_tree(tree, collectors=(package,)))
    assert [item.record.workdir_path.as_posix() for item in items if item.record.workdir_path] == ["copy1"]
    outcomes = list(claims(tree, collectors=(package,)))
    assert [(item.directory, item.duplicate_of) for item in outcomes] == [("copy1", None), ("orig", "copy1")]

    (tree / "orig" / "ENERGY").write_text("-7.0", encoding="utf-8")
    with pytest.raises(IdentityCollisionError, match=r"copy1 and orig both claim tests\.calc:.*exclude"):
        list(collect_tree(tree, collectors=(package,)))
    (item,) = collect_tree(tree, collectors=(package,), exclude=("copy*",))
    assert item.record.workdir_path is not None and item.record.workdir_path.as_posix() == "orig"


def test_a_nested_workspace_is_reported_and_not_descended(tmp_path: Path) -> None:
    package = _collector(tmp_path / "pkg")
    tree = tmp_path / "tree"
    workspace = Workspace.initialize(tree / "ws")
    _calculation(workspace.root / "calc")
    _calculation(tree / "zcalc")

    outcomes = list(claims(tree, collectors=(package,)))

    assert [(item.directory, item.kind) for item in outcomes] == [("ws", "workspace"), ("zcalc", "claimed")]
    assert outcomes[0].collector is None
    assert _calls(package) == ["zcalc"]
    items = list(collect_tree(tree, collectors=(package,)))
    assert [item.record.workspace_id for item in items] == ["tests.calc"]


def test_symlinked_and_dot_directories_are_not_visited(tmp_path: Path) -> None:
    package = _collector(tmp_path / "pkg")
    tree = tmp_path / "tree"
    _calculation(tree / ".hidden")
    outside = _calculation(tmp_path / "outside")
    tree.joinpath("link").symlink_to(outside, target_is_directory=True)

    assert list(claims(tree, collectors=(package,))) == []
    assert _calls(package) == []


def test_a_collect_hook_failure_degrades_or_fails_fast(tmp_path: Path) -> None:
    package = _collector(tmp_path / "pkg")
    tree = tmp_path / "tree"
    _calculation(tree / "bad", FAIL="")

    (item,) = collect_tree(tree, collectors=(package,))
    assert item.missing_collector == "bad: cannot read the energy"
    assert item.unfulfilled == ("total_energy",) and item.identity_stable is True

    with pytest.raises(ValueError, match="bad: cannot read the energy"):
        list(collect_tree(tree, collectors=(package,), fail_fast=True))


def test_a_local_collector_overrides_a_registered_one(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fixtures = tmp_path / "importable"
    registered = _collector(fixtures / "calcfixtures" / "collectors" / "calc")
    monkeypatch.syspath_prepend(str(fixtures))
    register_collector("tests.calc", package="calcfixtures:collectors/calc")
    tree = tmp_path / "tree"
    _calculation(tree / "calc")

    (outcome,) = claims(tree)
    assert outcome.kind == "claimed" and outcome.collector == "tests.calc"
    assert _calls(registered) == ["calc"]

    declining = (
        'from httk.workflow.hookapi import Unclaimed\n\ndef recognize(directory):\n    return Unclaimed("local")\n'
    )
    local = _collector(tmp_path / "local", recognize=declining)
    (outcome,) = claims(tree, collectors=(local,))
    assert (outcome.kind, outcome.reason) == ("unclaimed", "local")
    assert _calls(registered) == ["calc"]


def test_a_broken_registered_collector_is_logged_and_skipped(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    register_collector("tests.broken", package="calcfixtures_absent:collectors/broken")
    package = _collector(tmp_path / "pkg")
    tree = tmp_path / "tree"
    _calculation(tree / "calc")

    with caplog.at_level(logging.WARNING, logger="httk.workflow.calculations"):
        outcomes = list(claims(tree, collectors=(package,)))

    assert [item.collector for item in outcomes] == ["tests.calc"]
    assert "skipping registered collector tests.broken" in caplog.text


def test_sweep_arguments_are_validated(tmp_path: Path) -> None:
    package = _collector(tmp_path / "pkg")
    with pytest.raises(ValueError, match="not a directory"):
        list(claims(tmp_path / "absent", collectors=(package,)))
    with pytest.raises(ValueError, match="two collector packages are named"):
        list(claims(tmp_path, collectors=(package, package)))
    runner = tmp_path / "runner"
    runner.mkdir()
    (runner / "httk_workflow.toml").write_text('[workflow]\nname = "x"\n\n[workflow.runner]\nsteps = ["start"]\n')
    (runner / "run").write_text("")
    with pytest.raises(ValueError, match="no \\[workflow.recognize\\]"):
        list(claims(tmp_path, collectors=(runner,)))


def test_content_digest_frames_presence_compression_and_order(tmp_path: Path) -> None:
    plain = tmp_path / "plain"
    plain.mkdir()
    (plain / "x").write_bytes(b"content")
    (plain / "y").write_bytes(b"")
    packed = tmp_path / "packed"
    packed.mkdir()
    (packed / "x.gz").write_bytes(gzip.compress(b"content"))
    (packed / "y").write_bytes(b"")
    empty = tmp_path / "empty"
    empty.mkdir()
    (empty / "x").write_bytes(b"content")

    assert content_digest(plain, ["x", "y"]) == content_digest(packed, ["y", "x", "x"])
    assert content_digest(plain, ["x", "y"]) != content_digest(empty, ["x", "y"])
    assert content_digest(plain, ["x"]) == content_digest(empty, ["x"])


def test_unclaimed_directories_are_reported_while_collecting(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    package = _collector(tmp_path / "pkg")
    tree = tmp_path / "tree"
    _calculation(tree / "declined", DECLINE="")
    _calculation(tree / "kept")
    seen: list[DirectoryClaim] = []

    with caplog.at_level(logging.WARNING, logger="httk.workflow.calculations"):
        items = list(collect_tree(tree, collectors=(package,), on_unclaimed=seen.append))

    assert [item.record.workdir_path for item in items] == [PurePosixPath("kept")]
    assert [(claim.directory, claim.reason) for claim in seen] == [("declined", "declined on request")]
    assert "declined: not collected by tests.calc: declined on request" in caplog.text


def test_store_collected_stores_the_input_the_run_names(tmp_path: Path) -> None:
    pytest.importorskip("httk.store")
    pytest.importorskip("httk.atomistic")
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
    pytest.importorskip("httk.store")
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
    pytest.importorskip("httk.store")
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


def test_a_recognize_hook_import_error_propagates(tmp_path: Path) -> None:
    hook = "def recognize(directory):\n    import httk_no_such_module_for_this_test  # noqa: F401\n"
    package = _collector(tmp_path / "pkg", recognize=hook)
    _calculation(tmp_path / "tree" / "calc")

    with pytest.raises(ImportError, match="httk_no_such_module_for_this_test"):
        list(collect_tree(tmp_path / "tree", collectors=(package,)))


def test_an_unstorable_input_type_is_a_storage_error(tmp_path: Path) -> None:
    pytest.importorskip("httk.store")
    from dataclasses import replace

    package = _collector(tmp_path / "pkg")
    _calculation(tmp_path / "tree" / "calc")
    (item,) = collect_tree(tmp_path / "tree", collectors=(package,))
    odd = type("Odd", (), {"type": "httk_no_such_entry_type", "id": "x"})()
    item = replace(item, inputs={"initial_structure": odd})

    (report,) = store_collected([item], str(tmp_path / "store.sqlite"), id_base="httk.probe")

    assert "cannot store entry type 'httk_no_such_entry_type'" in str(report["storage_error"])


_RELAXED = """
[workflow.outputs.relaxed_structure]
role = "relaxed_structure"
entry_type = "structures"
product_of = "initial_structure"
"""


def test_an_unchanged_relaxation_is_not_its_own_product(tmp_path: Path) -> None:
    pytest.importorskip("httk.atomistic")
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

    pytest.importorskip("httk.store")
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


def test_only_tree_sweep_lines_name_a_directory(tmp_path: Path) -> None:
    from httk.workflow import collect
    from httk.workflow.storing import _collected_mapping
    from test_collect_fallback import _finished

    package = _collector(tmp_path / "pkg")
    _calculation(tmp_path / "tree" / "deep" / "calc")
    (item,) = collect_tree(tmp_path / "tree", collectors=(package,))
    assert _collected_mapping(item)["directory"] == "deep/calc"

    workspace, _ = _finished(tmp_path / "workspace")
    assert "directory" not in _collected_mapping(next(collect(workspace)))


_MOMENT = """
[workflow.outputs.moment]
role = "moment"
entry_type = "records"
"""


def _energy_store(tmp_path: Path, **files: str) -> tuple[Path, list[dict[str, object]]]:
    """Collect one fixture calculation into a new store and return the store and its reports."""

    package = _collector(tmp_path / "pkg", extra=_MOMENT)
    _calculation(tmp_path / "tree" / "calc", **files)
    items = list(collect_tree(tmp_path / "tree", collectors=(package,)))
    path = tmp_path / "store.sqlite"
    return path, store_collected(items, str(path), id_base="httk.probe")


def test_a_total_energy_is_stored_as_a_typed_record(tmp_path: Path) -> None:
    pytest.importorskip("httk.store")
    pytest.importorskip("httk.atomistic")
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


def _load_poscar(tmp_path: Path) -> object:
    import httk.core

    return httk.core.load(str(tmp_path / "tree" / "calc" / "POSCAR"), precision=1e-3)


def test_an_unregistered_record_dataclass_is_a_storage_error(tmp_path: Path) -> None:
    pytest.importorskip("httk.store")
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
    pytest.importorskip("httk.store")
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
    pytest.importorskip("httk.store")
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
    pytest.importorskip("httk.store")
    from httk.core.register import entries, register_entry_record

    from httk.workflow import storing

    path, (report,) = _energy_store(tmp_path)
    assert "storage_error" not in report

    # A later core record appended to the pinned order is an additive change, not a rebuild.
    monkeypatch.setattr(entries, "_entry_records", dict(entries._entry_records))
    register_entry_record(
        name="test-appended-record",
        family="records",
        record=f"{__name__}:AppendedRecord",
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


def test_a_typed_record_that_cannot_carry_collected_values_is_reported(caplog: pytest.LogCaptureFixture) -> None:
    from httk.core import TotalEnergyRecord

    from httk.workflow.storing import _typed_record_classes

    class TwoProperties:
        __httk_property_definitions__: ClassVar[dict[str, object]] = {"a": object(), "b": object()}

        @classmethod
        def from_data_record(cls, record: object) -> object:
            return record

    with caplog.at_level(logging.WARNING, logger="httk.workflow.storing"):
        typed = _typed_record_classes((TotalEnergyRecord, TwoProperties))

    assert list(typed.values()) == [TotalEnergyRecord]
    assert "typed record" in caplog.text and "TwoProperties" in caplog.text


def _register_records(monkeypatch: pytest.MonkeyPatch, *names: str) -> None:
    """Register test records of the ``records`` family on a copy of the core registry."""

    from httk.core.register import entries, register_entry_record

    # monkeypatch restores the original registry, however many copies are layered.
    monkeypatch.setattr(entries, "_entry_records", dict(entries._entry_records))
    for name in names:
        register_entry_record(
            name=name,
            family="records",
            record=f"{__name__}:{_TEST_RECORDS[name]}",
            definition_id="https://schemas.httk.org/defs/v0.1/entrytypes/records",
        )


def test_a_store_keeps_its_record_order_when_an_earlier_named_record_appears(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("httk.store")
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
    pytest.importorskip("httk.store")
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
    pytest.importorskip("httk.atomistic")
    pytest.importorskip("httk.store")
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
    pytest.importorskip("httk.store")
    pytest.importorskip("starlette")
    serve = pytest.importorskip("httk.serve.optimade")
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


_PARENT_RECOGNIZE = """
from httk.workflow.calculations import content_digest
from httk.workflow.hookapi import Claim


def recognize(directory):
    consumes = tuple((directory / "PARENT").read_text(encoding="utf-8").split())
    return Claim(content_digest(directory, ["PARENT"]), consumes=consumes)
"""


def _parent_tree(tmp_path: Path, consumes: str = "d1 d2", **child_files: str) -> tuple[Path, tuple[Path, Path]]:
    """A ``p`` calculation consuming ``p/d1`` and ``p/d2``, and an unrelated ``z`` calculation."""

    child = _collector(tmp_path / "child")
    parent = _collector(
        tmp_path / "parent", "tests.parent", priority=5, requires=("PARENT",), recognize=_PARENT_RECOGNIZE
    )
    tree = tmp_path / "tree"
    _calculation(tree / "p", "parent input", PARENT=consumes)
    _calculation(tree / "p" / "d1", "first displacement")
    _calculation(tree / "p" / "d2", "second displacement", **child_files)
    _calculation(tree / "z", "unrelated")
    return tree, (child, parent)


def test_a_parent_follows_the_directories_it_consumes_and_names_their_runs(tmp_path: Path) -> None:
    tree, collectors = _parent_tree(tmp_path)

    items = list(collect_tree(tree, collectors=collectors))

    assert [(item.record.workspace_id, _collected_directory(item)) for item in items] == [
        ("tests.calc", "p/d1"),
        ("tests.calc", "p/d2"),
        ("tests.parent", "p"),
        ("tests.calc", "z"),
    ]
    d1, d2, parent, _z = items
    assert parent.missing_collector is None
    assert parent.child_runs == (("d1", d1.run.source_id), ("d2", d2.run.source_id))
    (claim,) = [claim for claim in claims(tree, collectors=collectors) if claim.directory == "p"]
    assert claim.consumes == ("p/d1", "p/d2")


def _collected_directory(item: Any) -> str:
    return item.record.workdir_path.as_posix()


def test_a_parent_run_links_its_consumed_runs_in_the_store(tmp_path: Path) -> None:
    pytest.importorskip("httk.store")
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


@pytest.mark.parametrize(
    ("consumes", "child_files", "exclude", "reason"),
    [
        ("d1 d2 d3", {}, (), "p/d3 does not exist"),
        ("d1 d2", {}, ("p/d2",), "p/d2 was not collected"),
        ("d1 d2", {"DECLINE": ""}, (), "p/d2 was declined by tests.calc: declined on request"),
    ],
)
def test_a_consumed_directory_that_is_not_collected_degrades_the_parent(
    tmp_path: Path, consumes: str, child_files: dict[str, str], exclude: tuple[str, ...], reason: str
) -> None:
    tree, collectors = _parent_tree(tmp_path, consumes, **child_files)

    (parent,) = [
        item
        for item in collect_tree(tree, collectors=collectors, exclude=exclude)
        if item.record.workspace_id == "tests.parent"
    ]

    assert parent.missing_collector is not None and reason in parent.missing_collector
    assert parent.missing_collector.startswith("p: consumed directories not collected: ")
    assert parent.identity_stable is True


def test_a_failed_part_degrades_its_parent_and_a_copied_part_links(tmp_path: Path) -> None:
    tree, collectors = _parent_tree(tmp_path, FAIL="")

    d1, d2, parent, _z = collect_tree(tree, collectors=collectors)

    assert d2.missing_collector == "p/d2: cannot read the energy"
    assert parent.missing_collector == (
        "p: consumed directories not collected: consumed calculation p/d2 failed: p/d2: cannot read the energy"
    )
    # Only the collected part is named, so no link points at a run that is not stored.
    assert parent.child_runs == (("d1", d1.run.source_id),)

    # A consumed copy of an earlier directory is not collected again; it links to that run.
    copy = tmp_path / "copy"
    tree, collectors = _parent_tree(copy)
    for name in ("INPUT", "ENERGY"):
        (tree / "p" / "d2" / name).write_text((tree / "p" / "d1" / name).read_text())
    items = list(collect_tree(tree, collectors=collectors))
    assert [_collected_directory(item) for item in items] == ["p/d1", "p", "z"]
    assert items[1].child_runs == (("d1", items[0].run.source_id), ("d2", items[0].run.source_id))


@pytest.mark.parametrize("consumes", [("../x",), ("/abs",), ("a", "a"), ("a//b",), ("",), ("./a",)])
def test_claim_consumes_is_validated(consumes: tuple[str, ...]) -> None:
    from httk.workflow.hookapi import Claim

    with pytest.raises(ValueError, match="consume"):
        Claim("id", consumes=consumes)
    assert Claim("id", consumes=("a/b", "c")).consumes == ("a/b", "c")


_AVERAGE = """
[workflow.outputs.average_total_energy]
role = "average_total_energy"
entry_type = "records"
"""
_AVERAGE_IRI = "https://schemas.httk.org/defs/v0.1/properties/core/average_total_energy"


def _expected_records_layout() -> tuple[type, ...]:
    """The ``records`` layout of a new store: the pinned core records, then every other registered record by name."""

    from httk.core.register import known_entry_records, resolve_entry_record

    pinned = ("core-data-record", "core-total-energy", "core-average-total-energy")
    names = (*pinned, *sorted(set(known_entry_records("records")) - set(pinned)))
    layout = tuple(resolve_entry_record(name) for name in names)
    assert len(set(layout)) == len(layout)
    return layout


def test_an_average_total_energy_is_stored_typed_and_served(tmp_path: Path) -> None:
    pytest.importorskip("httk.store")
    pytest.importorskip("starlette")
    serve = pytest.importorskip("httk.serve.optimade")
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
    pytest.importorskip("httk.store")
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


def test_claims_scale_to_wide_trees(tmp_path: Path, test_profile: _TestProfile) -> None:
    empty, calculations = test_profile.scale(normal=(200, 5), extended=(5000, 50))
    package = _collector(tmp_path / "pkg")
    tree = tmp_path / "tree"
    for index in range(empty):
        os.makedirs(tree / f"e{index:05d}" / "sub")
    for index in range(calculations):
        _calculation(tree / f"c{index:05d}", f"input {index}")

    outcomes = [item for item in claims(tree, collectors=(package,)) if item.kind == "claimed"]

    assert len(outcomes) == calculations


@dataclass(frozen=True)
class AppendedRecord:
    """A test-registered record appended to the ``records`` family."""

    __httk_storage__: ClassVar[StorageInfo] = StorageInfo(
        storage_name="test_appended_record", identity_name="test_appended_record"
    )

    note: str
    id: Annotated[str | None, IdentitySkip(), Indexed()] = field(default=None, compare=False)
    immutable_id: Annotated[str | None, IdentitySkip(), Unique()] = field(default=None, compare=False)
    last_modified: Annotated[datetime.datetime | None, IdentitySkip()] = field(default=None, compare=False)

    @property
    def type(self) -> str:
        """Return the entry type."""
        return "records"


@dataclass(frozen=True)
class XRecord:
    """A test-registered third-party record of the ``records`` family."""

    __httk_storage__: ClassVar[StorageInfo] = StorageInfo(storage_name="test_x_record", identity_name="test_x_record")

    note: str
    id: Annotated[str | None, IdentitySkip(), Indexed()] = field(default=None, compare=False)
    immutable_id: Annotated[str | None, IdentitySkip(), Unique()] = field(default=None, compare=False)
    last_modified: Annotated[datetime.datetime | None, IdentitySkip()] = field(default=None, compare=False)

    @property
    def type(self) -> str:
        """Return the entry type."""
        return "records"


@dataclass(frozen=True)
class ARecord:
    """A test-registered record whose name sorts before ``XRecord``'s."""

    __httk_storage__: ClassVar[StorageInfo] = StorageInfo(storage_name="test_a_record", identity_name="test_a_record")

    note: str
    id: Annotated[str | None, IdentitySkip(), Indexed()] = field(default=None, compare=False)
    immutable_id: Annotated[str | None, IdentitySkip(), Unique()] = field(default=None, compare=False)
    last_modified: Annotated[datetime.datetime | None, IdentitySkip()] = field(default=None, compare=False)

    @property
    def type(self) -> str:
        """Return the entry type."""
        return "records"


_TEST_RECORDS = {"test-x-record": "XRecord", "test-a-record": "ARecord"}


def _store_value(tmp_path: Path, value: object, path: Path | None = None, **options: Any) -> list[dict[str, object]]:
    """Collect one fixture calculation with *value* as an extra output and store it."""

    from dataclasses import replace

    package = _collector(tmp_path / "pkg")
    _calculation(tmp_path / "tree" / "calc")
    (item,) = collect_tree(tmp_path / "tree", collectors=(package,))
    item = replace(item, outputs={**item.outputs, "extra": value})
    return store_collected([item], str(path or tmp_path / "store.sqlite"), id_base="httk.probe", **options)


def test_a_collected_temperature_is_stored_typed_and_filterable(tmp_path: Path) -> None:
    pytest.importorskip("httk.store")
    pytest.importorskip("starlette")
    serve = pytest.importorskip("httk.serve.optimade")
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
    pytest.importorskip("httk.store")
    records = pytest.importorskip("httk.analyse.property_records")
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
    pytest.importorskip("httk.store")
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
    pytest.importorskip("httk.store")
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


def test_every_plain_typed_kind_carries_collected_values_without_warnings(caplog: pytest.LogCaptureFixture) -> None:
    from httk.core.property_records import TemperatureRecord
    from httk.core.register import known_entry_records, resolve_entry_record

    from httk.workflow.storing import _typed_record_classes

    records = [resolve_entry_record(name) for name in known_entry_records("records")]
    with caplog.at_level(logging.WARNING, logger="httk.workflow.storing"):
        typed = _typed_record_classes(records)

    assert "is not used for collected values" not in caplog.text
    plain = {r for r in records if getattr(getattr(r, "__httk_typed_record__", None), "derivation", True) is None}
    assert TemperatureRecord in plain and plain <= set(typed.values())
    # Derived (statistics) kinds carry no generic definition, so they are never mapped.
    derived = {r for r in records if getattr(getattr(r, "__httk_typed_record__", None), "derivation", None)}
    assert not derived & set(typed.values())

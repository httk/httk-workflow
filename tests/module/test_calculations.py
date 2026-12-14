"""The recognized-calculation walker: collect_tree, claims and content_digest."""

import bz2
import datetime
import gzip
import logging
import os
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Annotated, Any, ClassVar

import pytest
from httk.core.register import codes
from httk.core.register.codes import register_collector
from httk.core.storage import IdentitySkip, Indexed, StorageInfo, Unique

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


def test_a_recognize_hook_import_error_propagates(tmp_path: Path) -> None:
    hook = "def recognize(directory):\n    import httk_no_such_module_for_this_test  # noqa: F401\n"
    package = _collector(tmp_path / "pkg", recognize=hook)
    _calculation(tmp_path / "tree" / "calc")

    with pytest.raises(ImportError, match="httk_no_such_module_for_this_test"):
        list(collect_tree(tmp_path / "tree", collectors=(package,)))


_RELAXED = """
[workflow.outputs.relaxed_structure]
role = "relaxed_structure"
entry_type = "structures"
product_of = "initial_structure"
"""


def test_only_tree_sweep_lines_name_a_directory(tmp_path: Path) -> None:
    from test_collect_fallback import _finished

    from httk.workflow import collect
    from httk.workflow.storing import _collected_mapping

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


def _load_poscar(tmp_path: Path) -> object:
    import httk.core

    return httk.core.load(str(tmp_path / "tree" / "calc" / "POSCAR"), precision=1e-3)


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

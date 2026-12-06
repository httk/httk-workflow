"""Workspace collection of a job's inputs and of file-entry URLs.

A declared input staged as a file (``destination``) is loaded by the framework
into an entry with a run input edge; a collect hook may hand over the inputs it
read instead (a :class:`~httk.workflow.hookapi.Collected` in process, or the
``"inputs"`` member of an executable response). File entries get
``data/<workspace name>/<workspace-relative path>`` URLs.
"""

import hashlib
import importlib.util
import io
import json
import logging
import sqlite3
from collections.abc import Mapping, Sequence
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import pytest
from httk.core import DataRecord, FileRecord
from httk.core.cli import CLIContext

from conftest import register_ws
from httk.workflow import Workspace, _store, collect
from httk.workflow import scaffold as scaffold_module
from httk.workflow.collecting import StructureInput, _prefixed_url
from httk.workflow.workflow_cli import command
from test_collect_fallback import _DATA_MANIFEST
from test_workflow_packages import _package
from v3_helpers import RUNNER, cli_owner, job_mapping, run, submit_mapping, workspace

_WORKFLOW = "tests.inputs.package"
_MANIFEST = (
    _DATA_MANIFEST.replace("tests.fallback.package", _WORKFLOW)
    + """
[workflow.outputs.report]
entry_type = "files"
role = "report"
"""
)
_POSCAR = "Si\n5.43\n0 0.5 0.5\n0.5 0 0.5\n0.5 0.5 0\nSi\n2\nDirect\n0 0 0\n0.25 0.25 0.25\n"
_DIGEST = "0" * 64
_DECLARED = {
    "inputs": {
        "structure": {
            "destination": "POSCAR",
            "entry_type": "structures",
            "required": True,
            "role": "initial_structure",
        }
    }
}
# Built with the bare workspace-relative path, as workflow packages' hooks do.
_COLLECT = """from httk.core import DataRecord, FileRecord
from httk.core.digests import sha256_file


def outputs(record):
    path = record.workdir / "report.txt"
    return {
        "relaxed_structure": DataRecord.from_value("https://example.test/energy", "total", 1.5),
        "report": FileRecord(
            url=(record.payload_path / "run" / "report.txt").as_posix(),
            name="report.txt",
            size=path.stat().st_size,
            sha256=sha256_file(path),
        ),
    }


def collect(record):
    return outputs(record)
"""
_COLLECT_HANDING_OVER = (
    _COLLECT
    + """

from httk.core import load
from httk.workflow.hookapi import Collected


def collect(record):
    return Collected(outputs(record), {"initial_structure": load(str(record.payload / "files" / "POSCAR"))})
"""
)


@pytest.fixture(autouse=True)
def _unregister() -> Any:
    yield
    scaffold_module._WORKFLOW_PROVIDERS.pop(_WORKFLOW, None)


def _finished(
    tmp_path: Path,
    *,
    collect_hook: str = _COLLECT,
    manifest: str = _MANIFEST,
    declared: Mapping[str, object] = _DECLARED,
    members: Mapping[str, str] | None = None,
    staged_files: Sequence[Mapping[str, object]] | None = None,
) -> Workspace:
    """Install the package and run one job with a staged POSCAR and a report file to success."""

    pytest.importorskip("httk.atomistic")
    package = _package(tmp_path / "package", manifest)
    (package / "run").write_text(RUNNER, encoding="utf-8")
    (package / "run").chmod(0o755)
    (package / "collect.py").write_text(collect_hook, encoding="utf-8")
    ws = workspace(tmp_path / "workspace")
    with cli_owner(ws) as owner:
        installed = _store.install(ws, owner, package)
    declarations = {"workflow": installed.provider().declarations["workflow"]}
    mapping = job_mapping(
        installed,
        {"start": "succeed"},
        declarations=declarations,
        declared=declared,
        parameters={"files": {"start": {"report.txt": "hello"}}},
    )
    if staged_files is not None:
        mapping["staged_files"] = list(staged_files)
    submit_mapping(ws, mapping, members={"files/POSCAR": _POSCAR} if members is None else members)
    run(ws)
    scaffold_module._WORKFLOW_PROVIDERS.pop(_WORKFLOW, None)
    return ws


def test_a_staged_input_becomes_an_entry_that_the_product_links_to(tmp_path: Path) -> None:
    ws = _finished(tmp_path)

    item = next(collect(ws, allow_job_collector=True))

    assert item.missing_collector is None and item.products_unlinked == ()
    # Assembling the run keeps every run_record field, the job's name and times among them.
    assert item.run.name == "demo job"
    assert item.run.started_at is not None and item.run.finished_at is not None
    structure = item.inputs["initial_structure"]
    assert getattr(structure, "type", None) == "structures"
    assert [(edge.label, edge.entry_type) for edge in item.run.inputs] == [("initial_structure", "structures")]
    (product,) = item.products
    assert (product.source_type, product.source_id) == ("structures", item.run.inputs[0].entry_id)
    assert product.label == "relaxed_structure"
    # The file entry's URL is data/<workspace name>/<workspace-relative path>; unregistered, the name is the root's.
    report = item.outputs["report"]
    assert isinstance(report, FileRecord)
    relative = f"{item.record.payload_path.as_posix()}/run/report.txt"
    assert report.url == f"data/workspace/{relative}"

    register_ws(CLIContext("httk", tmp_path), ws.root, "named")
    named = next(collect(ws, allow_job_collector=True))
    assert getattr(named.outputs["report"], "url", None) == f"data/named/{relative}"


def test_only_normalized_relative_urls_are_prefixed(caplog: pytest.LogCaptureFixture) -> None:
    for url in ("https://example.org/a.txt", "/srv/files/a.txt"):
        value = FileRecord(url=url, name="a.txt", sha256=_DIGEST)
        assert _prefixed_url("ws:job", "report", value, "data/ws") is value
    record = DataRecord.from_value("https://example.test/energy", "total", 1.5)
    assert _prefixed_url("ws:job", "energy", record, "data/ws") is record
    prefixed = _prefixed_url("ws:job", "report", FileRecord(url="jobs/a.txt", name="a.txt", sha256=_DIGEST), "data/ws")
    assert getattr(prefixed, "url", None) == "data/ws/jobs/a.txt"
    assert not caplog.records
    for url in ("jobs/../a.txt", "./a.txt", "jobs//a.txt", "data/ws/jobs/a.txt"):
        value = FileRecord(url=url, name="a.txt", sha256=_DIGEST)
        assert _prefixed_url("ws:job", "report", value, "data/ws") is value
    assert len(caplog.records) == 4 and "ws:job" in caplog.text and "'report'" in caplog.text


def test_a_destination_with_a_directory_is_read_where_it_was_staged(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    manifest = _MANIFEST.replace('destination = "POSCAR"', 'destination = "inputs/POSCAR"')
    declared = {"inputs": {"structure": {**_DECLARED["inputs"]["structure"], "destination": "inputs/POSCAR"}}}
    ws = _finished(tmp_path, manifest=manifest, declared=declared, members={"inputs/POSCAR": _POSCAR})

    item = next(collect(ws, allow_job_collector=True))

    assert [edge.label for edge in item.run.inputs] == ["initial_structure"] and item.products_unlinked == ()

    # A declared input that was not staged is reported, not silently dropped.
    absent = _finished(tmp_path / "absent", manifest=manifest, declared=declared, members={})
    item = next(collect(absent, allow_job_collector=True))
    assert item.run.inputs == () and len(item.products_unlinked) == 1
    assert "not collecting input 'initial_structure'" in caplog.text and "inputs/POSCAR is not staged" in caplog.text


def test_a_staged_input_that_is_a_symlink_is_not_loaded(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    ws = _finished(tmp_path, members={})
    payload = next(iter(collect(ws, allow_job_collector=True))).record.payload
    (payload / "files").mkdir(exist_ok=True)
    (tmp_path / "outside").write_text(_POSCAR, encoding="utf-8")
    (payload / "files" / "POSCAR").symlink_to(tmp_path / "outside")

    item = next(collect(ws, allow_job_collector=True))

    assert item.run.inputs == () and "cannot read files/POSCAR" in caplog.text and "is a symlink" in caplog.text


def test_a_staged_input_is_loaded_from_the_bytes_it_hashed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from httk.core.loading import load_source
    from httk.core.storage import content_id

    from httk.workflow.introspection import _reading

    ws = _finished(tmp_path)
    germanium = _POSCAR.replace("Si", "Ge").replace("5.43", "5.66").encode()
    read: list[str] = []

    def patched(job: Path, relative: Any, keep: int) -> tuple[int, str, bytes | None]:
        read.append(str(relative))
        return len(germanium), hashlib.sha256(germanium).hexdigest(), germanium

    monkeypatch.setattr(_reading, "digest_job_file", patched)
    item = next(collect(ws, allow_job_collector=True))

    assert read == ["files/POSCAR"]
    expected = load_source(io.BytesIO(germanium), "POSCAR")
    assert content_id(expected) != content_id(load_source(io.BytesIO(_POSCAR.encode()), "POSCAR"))
    value = item.inputs["initial_structure"]
    assert isinstance(value, StructureInput) and content_id(value.main) == content_id(expected)
    assert value.alternative.source_file.sha256 == hashlib.sha256(germanium).hexdigest()
    assert item.run.inputs[0].entry_id == content_id(value.alternative)


def test_an_optional_unstaged_input_is_skipped_at_info(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    optional = {"inputs": {"structure": {**_DECLARED["inputs"]["structure"], "required": False}}}
    ws = _finished(tmp_path, declared=optional, members={})
    caplog.set_level(logging.INFO)
    item = next(collect(ws, allow_job_collector=True))
    assert item.run.inputs == ()
    (message,) = [record for record in caplog.records if "is not staged" in record.getMessage()]
    assert message.levelno == logging.INFO


def _file_edge(item: Any, label: str) -> FileRecord:
    """Return the ``FileRecord`` input under *label*, asserting the run's edge names it as a file."""

    from httk.core.storage import content_id

    value = item.inputs[label]
    assert isinstance(value, FileRecord)
    assert [(edge.entry_type, edge.entry_id) for edge in item.run.inputs if edge.label == label] == [
        ("files", content_id(value))
    ]
    return value


def test_a_compressed_structure_input_is_recorded_as_its_stored_file(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    manifest = _MANIFEST.replace('destination = "POSCAR"', 'destination = "POSCAR.gz"')
    compressed = {"inputs": {"structure": {**_DECLARED["inputs"]["structure"], "destination": "POSCAR.gz"}}}
    ws = _finished(tmp_path, manifest=manifest, declared=compressed, members={"files/POSCAR.gz": "not gzip"})

    item = next(collect(ws, allow_job_collector=True))

    # Not decompressed: the digest is of the stored bytes, the format that of the uncompressed name.
    value = _file_edge(item, "initial_structure")
    assert (value.name, value.format, value.size) == ("POSCAR.gz", "vasp-poscar", 8)
    assert value.sha256 == hashlib.sha256(b"not gzip").hexdigest()
    assert "files/POSCAR.gz is recorded as a file only: it is compressed" in caplog.text
    # It does not decompress either, so no content digest, with a warning.
    assert value.content_sha256 is None and "POSCAR.gz does not decompress" in caplog.text


def test_a_structure_input_over_the_read_limit_is_recorded_as_its_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    from httk.workflow import collecting

    ws = _finished(tmp_path)
    monkeypatch.setattr(collecting, "READ_FILE_LIMIT", 16)

    item = next(collect(ws, allow_job_collector=True))

    # The hash streams without a bound; only loading is bounded.
    value = _file_edge(item, "initial_structure")
    assert value.size == len(_POSCAR) and value.sha256 == hashlib.sha256(_POSCAR.encode()).hexdigest()
    assert "is recorded as a file only: it is larger than 16 bytes" in caplog.text


def test_an_input_collect_does_not_read_is_recorded_as_its_file(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    declared = {
        "inputs": {
            "trajectory": {"destination": "XDATCAR", "entry_type": "trajectories", "required": True, "role": "frames"},
            # Untyped, so optional: a file the runner reads, recorded under its role.
            "topology": {"destination": "topol.top", "required": False, "role": "topology"},
            # A port has no destination: a value handed to the job, not a staged file.
            "born": {"port": "born", "required": False, "role": "born"},
        }
    }
    caplog.set_level(logging.INFO)
    ws = _finished(tmp_path, declared=declared, members={"files/XDATCAR": "frames\n", "files/topol.top": "top\n"})

    item = next(collect(ws, allow_job_collector=True))

    assert sorted(edge.label for edge in item.run.inputs) == ["frames", "topology"]
    assert _file_edge(item, "frames").sha256 == hashlib.sha256(b"frames\n").hexdigest()
    assert str(_file_edge(item, "topology").url).endswith("/files/topol.top")
    assert "collect does not read 'trajectories' entries" in caplog.text


def test_read_file_reads_job_files_safely(tmp_path: Path) -> None:
    ws = _finished(tmp_path)
    record = next(iter(collect(ws, allow_job_collector=True))).record
    assert record.read_file("files/POSCAR") == _POSCAR.encode()
    assert record.read_file("run/report.txt") == b"hello"
    (record.payload / "run" / "link.txt").symlink_to(record.payload / "run" / "report.txt")
    for relative, limit, message in (
        ("files/absent", 1 << 20, "has no file files/absent"),
        ("run/link.txt", 1 << 20, "cannot read run/link.txt"),
        ("files/POSCAR", 4, "cannot read files/POSCAR"),
        ("../job.json", 1 << 20, "cannot read ../job.json"),
    ):
        with pytest.raises(ValueError, match=message):
            record.read_file(relative, limit=limit)


def _stored(store: Any, kind: type, entry_id: str) -> Any:
    searcher = store.searcher()
    variable = searcher.variable(kind)
    searcher.add(variable.id == entry_id)
    return next(iter(searcher.results(entry=variable))).entry


def test_into_stores_the_input_and_the_prefixed_file(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    pytest.importorskip("httk.store")
    from httk.core import Run
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    ws = _finished(tmp_path)
    context = CLIContext("httk", tmp_path)
    name = register_ws(context, ws.root, "stored")
    store_path = tmp_path / "results.sqlite"
    argv = ["collect", "--workspace", name, "--allow-job-collector", "--into", str(store_path)]
    argv += ["--id-base", "httk.inputs"]
    # The URL prefix is fixed at collect time; mapping it is a serving option.
    assert command([*argv, "--data-path", "https://example.org/files"], context) == 2
    assert "unrecognized arguments: --data-path" in capsys.readouterr().err
    assert command(argv, context) == 0
    report = json.loads(capsys.readouterr().out.splitlines()[0])
    assert "products_unlinked" not in report and len(report["products"]) == 1
    stored = report["stored"]
    with Backend.sqlite(store_path) as database:
        store = SqlStore(database)
        stored_run = _stored(store, Run, stored["run"])
        edges = {edge.label: edge for edge in (*stored_run.inputs, *stored_run.outputs)}
        assert stored_run.name == "demo job" and stored_run.finished_at is not None
        assert edges["initial_structure"].entry_type == "structures"
        assert edges["initial_structure"].entry_id in stored["entries"]
        assert edges["report"].entry_id in stored["entries"]
        file_entry = _stored(store, FileRecord, edges["report"].entry_id)
        product = _stored(store, DataRecord, edges["relaxed_structure"].entry_id)
    # The product names the stored input structure.
    assert [(edge.label, edge.entry_id) for edge in getattr(product, "product_of", ())] == [
        ("initial_structure", edges["initial_structure"].entry_id)
    ]
    assert file_entry.url.startswith("data/stored/jobs/succeeded/")


def test_a_python_hook_hands_over_its_inputs(tmp_path: Path) -> None:
    ws = _finished(tmp_path, collect_hook=_COLLECT_HANDING_OVER)

    item = next(collect(ws, allow_job_collector=True))

    assert item.missing_collector is None and item.products_unlinked == ()
    # The hook's input keeps the role; the staged file is still recorded, by its path, and not loaded.
    assert [(edge.label, edge.entry_type) for edge in item.run.inputs] == [
        ("initial_structure", "structures"),
        ("files/POSCAR", "files"),
    ]
    assert not isinstance(item.inputs["initial_structure"], (FileRecord, StructureInput))
    assert _file_edge(item, "files/POSCAR").sha256 == hashlib.sha256(_POSCAR.encode()).hexdigest()
    assert len(item.products) == 1


def test_an_executable_hook_hands_over_inputs_in_its_response(tmp_path: Path) -> None:
    source = Path(__file__).parents[1] / "src"
    hook = (
        "#!/usr/bin/env python3\n"
        f"import sys; sys.path.insert(0, {str(source)!r})\n"
        "from httk.workflow.hookapi import Collected, collect_main\n"
        "collect_main(lambda record: Collected(\n"
        "    {'relaxed_structure': {'value': 1.5}},\n"
        "    {'initial_structure': {'entry': {\n"
        "        'type': 'files', 'url': record['payload_path'] + '/files/POSCAR', 'name': 'POSCAR',\n"
        f"        'sha256': {_DIGEST!r}}}}}}},\n"
        "))\n"
    )
    manifest = _MANIFEST.replace('[workflow.collect]\nfile = "collect.py"', '[workflow.collect]\nfile = "collect"')
    # Without a ref, a value output needs no property definition.
    manifest = manifest.replace('ref = "https://example.test/records"\n', "")
    manifest = manifest.replace(
        '[workflow.inputs.structure]\ndestination = "POSCAR"\nentry_type = "structures"',
        '[workflow.inputs.structure]\ndestination = "POSCAR"\nentry_type = "files"',
    )
    package = _package(tmp_path / "package", manifest)
    (package / "collect").write_text(hook, encoding="utf-8")
    (package / "collect").chmod(0o755)
    ws = _finished(tmp_path, collect_hook=_COLLECT, manifest=manifest)

    item = next(collect(ws, allow_job_collector=True))

    assert item.missing_collector is None, item.missing_collector
    value = item.inputs["initial_structure"]
    assert isinstance(value, FileRecord)
    assert value.url == f"data/workspace/{item.record.payload_path.as_posix()}/files/POSCAR"
    assert [(edge.label, edge.entry_type) for edge in item.run.inputs] == [
        ("initial_structure", "files"),
        ("files/POSCAR", "files"),
    ]
    assert item.products_unlinked == () and len(item.products) == 1


def test_an_input_role_the_declaration_does_not_know_degrades_the_job(tmp_path: Path) -> None:
    hook = _COLLECT + (
        "\n\nfrom httk.workflow.hookapi import Collected\n\n\n"
        "def collect(record):\n"
        "    return Collected(outputs(record), {'mystery': DataRecord.from_value('https://example.test/x', 'x', 1)})\n"
    )
    ws = _finished(tmp_path, collect_hook=hook)

    item = next(collect(ws, allow_job_collector=True))

    assert item.missing_collector is not None and "unknown input role 'mystery'" in item.missing_collector


def test_a_run_stored_before_run_names_and_times_teaches_a_rebuild(tmp_path: Path) -> None:
    pytest.importorskip("httk.store")
    from httk.workflow import store_collected

    ws = _finished(tmp_path)
    item = next(collect(ws, allow_job_collector=True))
    path = str(tmp_path / "store.sqlite")
    # A store written before runs carried a name and times holds the same run content without them.
    untimed = replace(item, run=replace(item.run, name=None, started_at=None, finished_at=None))
    assert "storage_error" not in store_collected([untimed], path, id_base="httk.t")[0]

    (report,) = store_collected([item], path, id_base="httk.t")
    assert report["storage_error"] == (
        f"could not store job {item.record.job_id}: run stored before run names and times existed; "
        "rebuild the store from the workspace (collect into a new file) to name and time it"
    )

    # Any other metadata change is a storage error that says what happened.
    other = str(tmp_path / "other.sqlite")
    store_collected([item], other, id_base="httk.t")
    moved = replace(item, run=replace(item.run, finished_at=datetime(2030, 1, 1, tzinfo=UTC)))
    (report,) = store_collected([moved], other, id_base="httk.t")
    assert "run metadata changed since it was stored: " in str(report["storage_error"])


_DIAMOND = _POSCAR.replace("5.43", "3.567")
_FILES_MANIFEST = _MANIFEST.replace(
    '[workflow.inputs.structure]\ndestination = "POSCAR"\nentry_type = "structures"',
    '[workflow.inputs.structure]\ndestination = "POSCAR"\nentry_type = "files"',
)
_FILES_DECLARED = {"inputs": {"structure": {**_DECLARED["inputs"]["structure"], "entry_type": "files"}}}


def _structure_input(item: Any) -> StructureInput:
    value = item.inputs["initial_structure"]
    assert isinstance(value, StructureInput)
    return value


def test_a_files_input_is_recorded_as_its_file_not_loaded(tmp_path: Path) -> None:
    from httk.core.storage import content_id

    first, second = (
        next(
            collect(
                _finished(tmp_path / name, manifest=_FILES_MANIFEST, declared=_FILES_DECLARED), allow_job_collector=True
            )
        )
        for name in ("a", "b")
    )

    value = first.inputs["initial_structure"]
    assert isinstance(value, FileRecord)
    assert value.url == f"data/workspace/{first.record.payload_path.as_posix()}/files/POSCAR"
    assert (value.name, value.size, value.format) == ("POSCAR", len(_POSCAR), "vasp-poscar")
    assert value.sha256 == hashlib.sha256(_POSCAR.encode()).hexdigest()
    assert [(edge.label, edge.entry_type, edge.entry_id) for edge in first.run.inputs] == [
        ("initial_structure", "files", content_id(value))
    ]
    # The same bytes staged by another job, at another path, are the same file entry.
    other = second.inputs["initial_structure"]
    assert isinstance(other, FileRecord) and other.url != value.url
    assert content_id(other) == content_id(value)


def test_a_staged_structure_records_its_exact_file_as_an_alternative(tmp_path: Path) -> None:
    pytest.importorskip("httk.atomistic")
    from fractions import Fraction

    from httk.atomistic import UnitcellStructureRecord, UnitcellStructureView  # pyright: ignore[reportMissingImports]
    from httk.core.storage import content_id

    item = next(collect(_finished(tmp_path, members={"files/POSCAR": _DIAMOND}), allow_job_collector=True))

    value = _structure_input(item)
    # One reading, the written scale 3.567 as written, in both the main and the alternative.
    main: Any = UnitcellStructureView(cast(Any, value.main))
    exact: Any = UnitcellStructureView(value.alternative)
    assert main.cell.basis.fractions[0][1] == exact.cell.basis.fractions[0][1] == Fraction(3567, 2000)
    assert replace(value.alternative, source_file=None) == UnitcellStructureRecord.from_structure(main)
    source = value.alternative.source_file
    assert source.sha256 == hashlib.sha256(_DIAMOND.encode()).hexdigest() and source.format == "vasp-poscar"
    assert source.url == f"data/workspace/{item.record.payload_path.as_posix()}/files/POSCAR"
    assert value.kind == f"file_{content_id(source)[:16]}"
    assert content_id(value.alternative) != content_id(UnitcellStructureRecord.from_structure(main))
    # The run's edge, and the product link drawn from it, name the alternative.
    assert [(edge.entry_type, edge.entry_id) for edge in item.run.inputs] == [
        ("structures", content_id(value.alternative))
    ]
    (product,) = item.products
    assert product.source_id == content_id(value.alternative)


# P3 with one B site at {xy}.
_TRIGONAL_CIF = """data_test
_cell_length_a 3.567
_cell_length_b 3.567
_cell_length_c 4.1
_cell_angle_alpha 90
_cell_angle_beta 90
_cell_angle_gamma 120
_symmetry_space_group_name_H-M 'P 3'
loop_
_symmetry_equiv_pos_as_xyz
x,y,z
-y,x-y,z
-x+y,-x,z
loop_
_atom_site_label
_atom_site_type_symbol
_atom_site_fract_x
_atom_site_fract_y
_atom_site_fract_z
B1 B {xy} 0.25
"""


def _cif_job(tmp_path: Path, cif: str) -> Any:
    """Collect one job whose structure input is staged as ``x.cif``."""

    manifest = _MANIFEST.replace('destination = "POSCAR"', 'destination = "x.cif"')
    declared = {"inputs": {"structure": {**_DECLARED["inputs"]["structure"], "destination": "x.cif"}}}
    ws = _finished(tmp_path, manifest=manifest, declared=declared, members={"files/x.cif": cif})
    return next(collect(ws, allow_job_collector=True))


def test_a_staged_cif_records_its_coordinates_as_written(tmp_path: Path) -> None:
    pytest.importorskip("httk.atomistic")
    from fractions import Fraction

    from httk.atomistic import UnitcellStructureView  # pyright: ignore[reportMissingImports]

    # A general position, its orbit three sites, each coordinate as written in the main and the alternative.
    cif = _TRIGONAL_CIF.format(xy="0.1234 0.5678")
    value = _structure_input(_cif_job(tmp_path, cif))

    main: Any = UnitcellStructureView(cast(Any, value.main))
    exact: Any = UnitcellStructureView(value.alternative)
    assert main.sites.reduced_coords.to_fractions() == exact.sites.reduced_coords.to_fractions()
    assert exact.sites.reduced_coords.to_fractions() == [
        [Fraction(1234, 10000), Fraction(5678, 10000), Fraction(1, 4)],
        [Fraction(4322, 10000), Fraction(5556, 10000), Fraction(1, 4)],
        [Fraction(4444, 10000), Fraction(8766, 10000), Fraction(1, 4)],
    ]
    assert exact.cell.lengths[0] == Fraction(3567, 1000)
    source = value.alternative.source_file
    assert source.format == "cif" and source.sha256 == hashlib.sha256(cif.encode()).hexdigest()


def test_a_changed_reading_of_the_same_file_records_a_new_main_and_alternative(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("httk.store")
    import httk.core.loading
    from httk.core import Run
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    from httk.workflow import store_collected

    path = str(tmp_path / "store.sqlite")
    ws = _finished(tmp_path, members={"files/POSCAR": _DIAMOND})
    first = next(collect(ws, allow_job_collector=True))
    (report,) = store_collected([first], path, id_base="httk.t")
    main_id, alternative_id = _structure_ids(report)

    # The same file read differently, as after a reader fix: here, with the scale 3.567 read as 3.5671.
    load_source = httk.core.loading.load_source

    def reread(source: Any, name: str, **options: Any) -> Any:
        return load_source(io.BytesIO(source.read().replace(b"3.567", b"3.5671")), name, **options)

    monkeypatch.setattr(httk.core.loading, "load_source", reread)
    second = next(collect(ws, allow_job_collector=True))
    kind = _structure_input(first).kind
    assert _structure_input(second).kind == kind
    assert _structure_input(second).alternative != _structure_input(first).alternative
    (again,) = store_collected([second], path, id_base="httk.t")

    # Another reading is another structure: a new main, with the same file's alternative under it.
    assert "storage_error" not in again, again["storage_error"]
    new_main_id, new_alternative_id = _structure_ids(again)
    assert again["revised"] is True and new_main_id != main_id
    assert new_alternative_id == f"{new_main_id}~{kind}"
    run_id = cast(Any, again["stored"])["run"]
    assert run_id == cast(Any, report["stored"])["run"]
    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        # The job's run is revised: its new revision's edge names the new alternative.
        run = _stored(store, Run, run_id)
        assert [revision.inputs[0].entry_id for revision in store.history(run)] == [alternative_id, new_alternative_id]
        # The earlier reading stays as it was stored.
        old = _rows(store, main_id)
        assert set(old) == {main_id, alternative_id}
        assert [revision.immutable_id for revision in store.history(old[alternative_id])] == [f"{alternative_id}~1"]


def _rows(store: Any, main_id: str) -> dict[str, Any]:
    """Map the main id and each ``<main id>~<kind>`` of a structure group to its stored record."""

    from httk.atomistic import UnitcellStructureRecord  # pyright: ignore[reportMissingImports]

    searcher = store.searcher(only_main_alt=False)
    variable = searcher.variable(UnitcellStructureRecord)
    searcher.add(variable.id == main_id)
    # An immutable id is <id>~<n> for a main and <id>~<kind>~<n> for an alternative.
    return {row.entry.immutable_id.rsplit("~", 1)[0]: row.entry for row in searcher.results(entry=variable)}


def _structure_ids(report: Mapping[str, Any]) -> tuple[str, str]:
    """Return the stored main id and ``<main id>~<kind>`` id of a report's staged structure."""

    entries = report["stored"]["entries"]
    (alternative_id,) = [entry for entry in entries if "~" in entry]
    main_id = alternative_id.split("~")[0]
    assert main_id in entries
    return main_id, alternative_id


def _input_edge(store: Any, report: Mapping[str, Any]) -> str:
    """Return the entry id the input edge of a report's stored run names."""

    from httk.core import Run

    (edge,) = _stored(store, Run, report["stored"]["run"]).inputs
    return edge.entry_id


def test_into_stores_the_main_and_the_file_alternative_the_run_names(tmp_path: Path) -> None:
    pytest.importorskip("httk.store")
    from httk.atomistic import UnitcellStructureRecord  # pyright: ignore[reportMissingImports]
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    from httk.workflow import store_collected

    path = str(tmp_path / "store.sqlite")
    first = next(collect(_finished(tmp_path / "a", members={"files/POSCAR": _DIAMOND}), allow_job_collector=True))
    (report,) = store_collected([first], path, id_base="httk.t")
    assert "storage_error" not in report
    kind = _structure_input(first).kind
    main_id, alternative_id = _structure_ids(report)
    assert alternative_id == f"{main_id}~{kind}"
    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        rows = _rows(store, main_id)
        assert set(rows) == {main_id, alternative_id}
        assert rows[main_id].source_file is None
        assert rows[alternative_id].source_file.sha256 == hashlib.sha256(_DIAMOND.encode()).hexdigest()
        assert _input_edge(store, report) == alternative_id

    # Collecting the same job again changes nothing: no new row, no new revision.
    (again,) = store_collected([first], path, id_base="httk.t")
    assert "storage_error" not in again and again["revised"] is False
    assert again["stored"] == report["stored"]
    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        searcher = store.searcher(only_latest=False, only_main_alt=False)
        variable = searcher.variable(UnitcellStructureRecord)
        assert sorted(row.entry.immutable_id for row in searcher.results(entry=variable)) == [
            f"{main_id}~1",
            f"{alternative_id}~1",
        ]

    # Other bytes of the same structure: the same main, a second alternative, each run naming its own.
    padded = _DIAMOND.replace("3.567", "3.5670")
    second = next(collect(_finished(tmp_path / "b", members={"files/POSCAR": padded}), allow_job_collector=True))
    (other,) = store_collected([second], path, id_base="httk.t")
    assert "storage_error" not in other, other
    assert _structure_input(second).kind != kind
    other_alternative = f"{main_id}~{_structure_input(second).kind}"
    assert _structure_ids(other) == (main_id, other_alternative)
    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        assert set(_rows(store, main_id)) == {main_id, alternative_id, other_alternative}
        assert _input_edge(store, report) == alternative_id
        assert _input_edge(store, other) == other_alternative


def test_identical_staged_bytes_at_other_paths_store_one_alternative_and_one_file(tmp_path: Path) -> None:
    pytest.importorskip("httk.store")
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    from httk.workflow import store_collected

    path = str(tmp_path / "store.sqlite")
    items = [
        next(collect(_finished(tmp_path / name, members={"files/POSCAR": _DIAMOND}), allow_job_collector=True))
        for name in ("a", "b")
    ]
    reports = [store_collected([item], path, id_base="httk.t")[0] for item in items]
    assert all("storage_error" not in report for report in reports), reports
    main_id, alternative_id = _structure_ids(reports[0])
    assert _structure_ids(reports[1]) == (main_id, alternative_id)
    with Backend.sqlite(path) as database:
        store = SqlStore(database)
        assert set(_rows(store, main_id)) == {main_id, alternative_id}
        searcher = store.searcher()
        variable = searcher.variable(FileRecord)
        searcher.add(variable.sha256 == hashlib.sha256(_DIAMOND.encode()).hexdigest())
        (staged,) = [row.entry for row in searcher.results(entry=variable)]
        # The first collected location is kept.
        assert staged.url == f"data/workspace/{items[0].record.payload_path.as_posix()}/files/POSCAR"
        assert _input_edge(store, reports[0]) == _input_edge(store, reports[1])


def _staged_jobs(tmp_path: Path, *contents: str) -> tuple[Workspace, str]:
    """Run one ``job new --command true --files DIR`` job per INCAR content, staging INCAR, KPOINTS, POTCAR."""

    context = CLIContext("httk", tmp_path)
    ws = workspace(tmp_path / "workspace")
    name = register_ws(context, ws.root, "staged")
    for index, incar in enumerate(contents):
        directory = tmp_path / f"inputs{index}"
        directory.mkdir()
        for file_name, text in (("INCAR", incar), ("KPOINTS", f"kpoints {index}\n"), ("POTCAR", "potcar\n")):
            (directory / file_name).write_text(text, encoding="utf-8")
        argv = ["job", "new", "--workspace", name, "--command", "true", "--files", str(directory)]
        assert command([*argv, "--tag", f"staged{index}"], context) == 0
    run(ws)
    return ws, name


def test_files_staged_with_job_new_are_the_runs_file_inputs(tmp_path: Path) -> None:
    from httk.workflow._job import JobDefinition

    ws, _ = _staged_jobs(tmp_path, "ENCUT = 520\n")

    (item,) = collect(ws, allow_job_collector=True)

    assert item.run_only and item.missing_collector is None
    job = JobDefinition.from_path(item.record.payload / "job.json")
    assert job.as_mapping()["staged_files"] == [
        {"path": f"files/{name}", "size": len(data), "sha256": hashlib.sha256(data).hexdigest()}
        for name, data in (("INCAR", b"ENCUT = 520\n"), ("KPOINTS", b"kpoints 0\n"), ("POTCAR", b"potcar\n"))
    ]
    assert sorted(edge.label for edge in item.run.inputs) == ["files/INCAR", "files/KPOINTS", "files/POTCAR"]
    incar = _file_edge(item, "files/INCAR")
    assert (incar.name, incar.sha256) == ("INCAR", hashlib.sha256(b"ENCUT = 520\n").hexdigest())
    assert incar.url == f"data/staged/{item.record.payload_path.as_posix()}/files/INCAR"
    # The POTCAR format is registered by the optional httk-atomistic; without it the file has no format.
    potcar_format = "vasp-potcar" if importlib.util.find_spec("httk.atomistic") else None
    assert _file_edge(item, "files/POTCAR").format == potcar_format


def test_a_staged_file_deleted_during_the_job_is_recorded_as_lost(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    ws, _ = _staged_jobs(tmp_path, "ENCUT = 520\n")
    (item,) = collect(ws, allow_job_collector=True)
    (item.record.payload / "files" / "KPOINTS").unlink()
    _unseal(item)
    caplog.set_level(logging.INFO)

    (item,) = collect(ws, allow_job_collector=True)

    _assert_lost(item, "files/KPOINTS", b"kpoints 0\n")
    assert any("files/KPOINTS was deleted during the job" in record.getMessage() for record in caplog.records)


def _assert_lost(item: Any, label: str, staged: bytes) -> None:
    """Assert *label* is recorded as lost: no URL, the staging digest, a ``files`` edge."""

    lost = _file_edge(item, label)
    assert lost.url is None
    assert (lost.sha256, lost.size) == (hashlib.sha256(staged).hexdigest(), len(staged))


def _reseal(tmp_path: Path, item: Any, *, signed: bool) -> None:
    """Replace the job's seal with one describing the payload as it is now, signed by a fresh key or unsigned."""

    import base64

    from httk.core.crypto import ed25519_generate_seed
    from httk.core.project.sealing import resolve_seal_keys

    from httk.workflow.seals import seal_payload

    seed = tmp_path / "seal.seed"
    if signed and not seed.exists():
        seed.write_text(base64.b64encode(ed25519_generate_seed()).decode("ascii"), encoding="utf-8")
    keys = resolve_seal_keys([str(seed)], project_root=tmp_path).keys if signed else ()
    record = item.record
    seal_payload(record.payload, job_id=record.job_id, job_key=record.job_key, keys=keys, durable=False)


def _unseal(item: Any) -> None:
    (item.record.payload / ".httk-job" / "seal.json").unlink()


def _counting_digests(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record the payload-relative path of every staged file collect hashes."""

    from httk.workflow.introspection import _reading

    digested: list[str] = []
    original = _reading.digest_job_file

    def counting(job: Path, relative: Any, keep: int) -> Any:
        digested.append(str(relative))
        return original(job, relative, keep)

    monkeypatch.setattr(_reading, "digest_job_file", counting)
    return digested


@pytest.mark.parametrize("signed", [False, True])
def test_a_sealed_unchanged_staged_file_is_recorded_without_hashing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, signed: bool
) -> None:
    ws, _ = _staged_jobs(tmp_path, "ENCUT = 520\n")
    (item,) = collect(ws, allow_job_collector=True)
    _reseal(tmp_path, item, signed=signed)
    caplog.set_level(logging.INFO)
    digested = _counting_digests(monkeypatch)

    (item,) = collect(ws, allow_job_collector=True)

    assert digested == []
    assert "job seal" not in caplog.text
    incar = _file_edge(item, "files/INCAR")
    assert incar.url == f"data/staged/{item.record.payload_path.as_posix()}/files/INCAR"
    assert (incar.sha256, incar.size) == (hashlib.sha256(b"ENCUT = 520\n").hexdigest(), 12)


@pytest.mark.parametrize("signed", [False, True])
def test_a_staged_file_the_seal_records_changed_is_lost(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, signed: bool
) -> None:
    ws, _ = _staged_jobs(tmp_path, "ENCUT = 520\n")
    (item,) = collect(ws, allow_job_collector=True)
    (item.record.payload / "files" / "INCAR").write_text("ENCUT = 600\n", encoding="utf-8")
    _reseal(tmp_path, item, signed=signed)
    digested = _counting_digests(monkeypatch)

    (item,) = collect(ws, allow_job_collector=True)

    assert digested == []
    _assert_lost(item, "files/INCAR", b"ENCUT = 520\n")
    # The mutated bytes are recorded nowhere: no input or output names them.
    mutated = hashlib.sha256(b"ENCUT = 600\n").hexdigest()
    assert all(getattr(value, "sha256", None) != mutated for value in (*item.inputs.values(), *item.outputs.values()))


@pytest.mark.parametrize("tampered", ["unsigned body", "signed body", "signature"])
def test_an_invalid_seal_is_not_used_and_the_file_is_hashed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tampered: str
) -> None:
    import base64

    ws, _ = _staged_jobs(tmp_path, "ENCUT = 520\n")
    (item,) = collect(ws, allow_job_collector=True)
    _reseal(tmp_path, item, signed=tampered != "unsigned body")
    seal = item.record.payload / ".httk-job" / "seal.json"
    document = json.loads(seal.read_text(encoding="utf-8"))
    if tampered == "signature":
        document["signatures"][0]["signature"] = base64.b64encode(b"\0" * 64).decode("ascii")
    else:
        # A tampered body claims the INCAR changed; it no longer matches its digest, so it is not believed.
        (incar,) = [entry for entry in document["records"] if entry["path"] == "files/INCAR"]
        incar["sha256"] = "f" * 64
    seal.write_text(json.dumps(document), encoding="utf-8")
    digested = _counting_digests(monkeypatch)

    (item,) = collect(ws, allow_job_collector=True)

    assert sorted(digested) == ["files/INCAR", "files/KPOINTS", "files/POTCAR"]
    assert _file_edge(item, "files/INCAR").url is not None


def test_an_unsealed_staged_file_that_changed_is_lost(tmp_path: Path) -> None:
    ws, _ = _staged_jobs(tmp_path, "ENCUT = 520\n")
    (item,) = collect(ws, allow_job_collector=True)
    (item.record.payload / "files" / "INCAR").write_text("ENCUT = 600\n", encoding="utf-8")
    _unseal(item)

    (item,) = collect(ws, allow_job_collector=True)

    _assert_lost(item, "files/INCAR", b"ENCUT = 520\n")
    assert _file_edge(item, "files/KPOINTS").url is not None


def test_a_changed_structure_input_is_lost_and_not_loaded(tmp_path: Path) -> None:
    staged = [_entry("files/POSCAR", _POSCAR.encode())]
    ws = _finished(tmp_path, staged_files=staged)
    item = next(collect(ws, allow_job_collector=True))
    assert isinstance(item.inputs["initial_structure"], StructureInput)
    (item.record.payload / "files" / "POSCAR").write_text(_POSCAR.replace("5.43", "5.50"), encoding="utf-8")
    _unseal(item)

    item = next(collect(ws, allow_job_collector=True))

    _assert_lost(item, "initial_structure", _POSCAR.encode())
    # No main or alternative entry: the product links to the staged bytes by their digest.
    assert [edge.entry_type for edge in item.run.inputs] == ["files"]
    assert [(product.source_type, product.source_id) for product in item.products] == [
        ("files", item.run.inputs[0].entry_id)
    ]


def test_a_staged_file_without_a_digest_is_hashed_as_it_is(tmp_path: Path) -> None:
    members = {"files/POSCAR": _POSCAR, "files/extra": "extra\n"}
    ws = _finished(tmp_path, members=members, staged_files=[{"path": "files/extra"}])
    item = next(collect(ws, allow_job_collector=True))
    (item.record.payload / "files" / "extra").write_text("changed\n", encoding="utf-8")

    item = next(collect(ws, allow_job_collector=True))

    extra = _file_edge(item, "files/extra")
    assert extra.url is not None and extra.sha256 == hashlib.sha256(b"changed\n").hexdigest()


def test_identical_staged_files_of_two_jobs_store_one_file_row(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    pytest.importorskip("httk.store")
    from httk.core import Run
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    _, name = _staged_jobs(tmp_path, "ENCUT = 520\n", "ENCUT = 520\n")
    store_path = tmp_path / "results.sqlite"
    argv = ["collect", "--workspace", name, "--allow-job-collector", "--into", str(store_path), "--id-base", "httk.t"]
    capsys.readouterr()

    assert command(argv, CLIContext("httk", tmp_path)) == 0

    *reports, summary = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert summary["collected"] == 2 and all(report["stored"] for report in reports), reports
    with closing(sqlite3.connect(store_path)) as connection:
        rows = dict(connection.execute("SELECT sha256, id FROM core_file").fetchall())
    # Six staged files, four contents: one row each for the shared INCAR and POTCAR, two differing KPOINTS.
    incar, potcar = (hashlib.sha256(text.encode()).hexdigest() for text in ("ENCUT = 520\n", "potcar\n"))
    kpoints = {hashlib.sha256(f"kpoints {index}\n".encode()).hexdigest() for index in (0, 1)}
    assert set(rows) == {incar, potcar, *kpoints}
    with Backend.sqlite(store_path) as database:
        runs = [_stored(SqlStore(database), Run, report["stored"]["run"]) for report in reports]
    for label, digest in (("files/INCAR", incar), ("files/POTCAR", potcar)):
        assert [edge.entry_id for run in runs for edge in run.inputs if edge.label == label] == [rows[digest]] * 2


def test_a_lost_input_is_stored_and_a_later_identical_copy_fills_its_location(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    pytest.importorskip("httk.store")
    from httk.core import Run
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    context = CLIContext("httk", tmp_path)
    ws, name = _staged_jobs(tmp_path, "ENCUT = 520\n")
    (first,) = collect(ws, allow_job_collector=True)
    # The job changed its INCAR: its (unsigned) seal records the changed bytes.
    (first.record.payload / "files" / "INCAR").write_text("ENCUT = 600\n", encoding="utf-8")
    _reseal(tmp_path, first, signed=False)
    store_path = tmp_path / "results.sqlite"
    argv = ["collect", "--workspace", name, "--allow-job-collector", "--into", str(store_path), "--id-base", "httk.t"]
    incar = hashlib.sha256(b"ENCUT = 520\n").hexdigest()

    def file_rows() -> list[tuple[str, str | None]]:
        with closing(sqlite3.connect(store_path)) as connection:
            return connection.execute("SELECT id, url FROM core_file WHERE sha256 = ?", (incar,)).fetchall()

    def stored_reports() -> list[dict[str, Any]]:
        assert command(argv, context) == 0
        *reports, _summary = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
        assert all(report["stored"] for report in reports), reports
        return reports

    capsys.readouterr()
    # Stored alone, the lost INCAR is a row without a location.
    (lost_report,) = stored_reports()
    ((lost_id, lost_url),) = file_rows()
    assert lost_url is None

    # A second job stages the same bytes and leaves them alone.
    directory = tmp_path / "again"
    directory.mkdir()
    for file_name, text in (("INCAR", "ENCUT = 520\n"), ("KPOINTS", "kpoints 1\n"), ("POTCAR", "potcar\n")):
        (directory / file_name).write_text(text, encoding="utf-8")
    job_new = ["job", "new", "--workspace", name, "--command", "true", "--files", str(directory)]
    assert command([*job_new, "--tag", "again"], context) == 0
    run(ws)
    capsys.readouterr()
    reports = stored_reports()

    second = next(item for item in collect(ws, allow_job_collector=True) if item.record.job_key.startswith("again"))
    # One row, now at the second job's copy.
    assert file_rows() == [(lost_id, f"data/{name}/{second.record.payload_path.as_posix()}/files/INCAR")]
    with Backend.sqlite(store_path) as database:
        runs = [_stored(SqlStore(database), Run, report["stored"]["run"]) for report in reports]
    assert len(runs) == 2
    assert [edge.entry_id for run in runs for edge in run.inputs if edge.label == "files/INCAR"] == [lost_id] * 2
    assert lost_report["stored"]["run"] in {report["stored"]["run"] for report in reports}


def test_a_declared_inputs_destination_is_not_recorded_twice(tmp_path: Path) -> None:
    # A file staged with --file at a declared input's destination is that input, recorded once under its role.
    members = {"files/POSCAR": _POSCAR, "files/extra": "extra\n"}
    ws = _finished(tmp_path, members=members, staged_files=[{"path": "files/POSCAR"}, {"path": "files/extra"}])

    item = next(collect(ws, allow_job_collector=True))

    assert sorted(edge.label for edge in item.run.inputs) == ["files/extra", "initial_structure"]
    assert isinstance(item.inputs["initial_structure"], StructureInput)


def _entry(path: str, data: bytes) -> dict[str, object]:
    return {"path": path, "size": len(data), "sha256": hashlib.sha256(data).hexdigest()}


def test_job_new_records_the_digest_of_every_staged_file_and_declared_input(tmp_path: Path) -> None:
    from httk.workflow._job import JobDefinition
    from httk.workflow.scaffold import new_job

    pytest.importorskip("httk.atomistic")
    from httk.core import load

    context = CLIContext("httk", tmp_path)
    ws = workspace(tmp_path / "workspace")
    name = register_ws(context, ws.root, "digests")
    with cli_owner(ws) as owner:
        _store.install(ws, owner, _package(tmp_path / "package", _MANIFEST))
    directory = tmp_path / "inputs"
    directory.mkdir()
    (directory / "INCAR").write_text("ENCUT = 520\n", encoding="utf-8")
    (tmp_path / "Si.vasp").write_text(_POSCAR, encoding="utf-8")
    argv = ["job", "new", "--workspace", name, _WORKFLOW, "--files", str(directory)]
    assert command([*argv, "--input", f"structure={tmp_path / 'Si.vasp'}", "--tag", "copied"], context) == 0
    # A loaded structure is written with httk.core.save; its destination is hashed as written.
    new_job(ws, _WORKFLOW, inputs={"structure": load(str(tmp_path / "Si.vasp"))}, tag="saved")
    assert command(["job", "new", "--workspace", name, "--command", "true", "--tag", "plain"], context) == 0

    copied = JobDefinition.from_path(next((ws.root / "jobs").rglob("copied--*")) / "job.json")
    assert copied.as_mapping()["staged_files"] == [
        _entry("files/INCAR", b"ENCUT = 520\n"),
        # The structure input's destination also records the file it was given as, by name, size and digest.
        {
            **_entry("files/POSCAR", _POSCAR.encode()),
            "original": {
                "name": "Si.vasp",
                "size": len(_POSCAR),
                "sha256": hashlib.sha256(_POSCAR.encode()).hexdigest(),
            },
        },
    ]
    saved = next((ws.root / "jobs").rglob("saved--*"))
    written = (saved / "files" / "POSCAR").read_bytes()
    assert JobDefinition.from_path(saved / "job.json").as_mapping()["staged_files"] == [_entry("files/POSCAR", written)]
    # Nothing staged: the member is omitted.
    plain = next((ws.root / "jobs").rglob("plain--*")) / "job.json"
    assert "staged_files" not in json.loads(plain.read_text(encoding="utf-8"))


def test_a_command_file_placeholder_names_the_workdir_copy(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    context = CLIContext("httk", tmp_path)
    ws = workspace(tmp_path / "workspace")
    name = register_ws(context, ws.root, "placeholder")
    source = tmp_path / "INCAR"
    source.write_text("a\n", encoding="utf-8")
    argv = ["job", "new", "--workspace", name, "--command", "sed -i s/a/b/ {INCAR}"]
    # A file staged into the workdir would itself be the copy the command rewrites.
    refused = ["job", "new", "--workspace", name, "--command", "true", "--file", f"run/INCAR={source}"]
    assert command(refused, context) == 2
    assert "stages into the workdir run/" in capsys.readouterr().err
    assert command([*argv, "--file", f"INCAR={source}"], context) == 0
    run(ws)

    (item,) = collect(ws, allow_job_collector=True)

    assert (item.record.payload / "run" / "INCAR").read_text(encoding="utf-8") == "b\n"
    assert (item.record.payload / "files" / "INCAR").read_text(encoding="utf-8") == "a\n"
    incar = _file_edge(item, "files/INCAR")
    assert incar.url is not None and incar.sha256 == hashlib.sha256(b"a\n").hexdigest()

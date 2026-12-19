"""Workspace collection of a job's inputs and of file-entry URLs.

A declared input staged as a file (``destination``) is loaded by the framework
into an entry with a run input edge; a collect hook may hand over the inputs it
read instead (a :class:`~httk.workflow.hookapi.Collected` in process, or the
``"inputs"`` member of an executable response). File entries get
``data/<workspace name>/<workspace-relative path>`` URLs.
"""

import hashlib
import json
import logging
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import httk.core
import pytest
from httk.core import DataRecord, FileRecord
from httk.core.cli import CLIContext
from test_collect_fallback import _DATA_MANIFEST
from test_workflow_packages import _package

from conftest import register_ws
from httk.workflow import Workspace, _store, collect
from httk.workflow import scaffold as scaffold_module
from httk.workflow.collecting import StructureInput, _prefixed_url
from httk.workflow.workflow_cli import command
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


def _file_edge(item: Any, label: str) -> FileRecord:
    """Return the ``FileRecord`` input under *label*, asserting the run's edge names it as a file."""

    from httk.core.storage import content_id

    value = item.inputs[label]
    assert isinstance(value, FileRecord)
    assert [(edge.entry_type, edge.entry_id) for edge in item.run.inputs if edge.label == label] == [
        ("files", content_id(value))
    ]
    return value


def _stored(store: Any, kind: type, entry_id: str) -> Any:
    searcher = store.searcher()
    variable = searcher.variable(kind)
    searcher.add(variable.id == entry_id)
    return next(iter(searcher.results(entry=variable))).entry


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


def test_files_staged_with_job_new_are_the_runs_file_inputs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from httk.workflow._job import JobDefinition

    # Without httk-atomistic no reader is registered for these files; its POTCAR format is tested in integration.
    monkeypatch.setattr(httk.core, "reader_format_for", lambda name: None)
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
    assert _file_edge(item, "files/POTCAR").format is None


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
    from httk.core.project.sealing import resolve_signing_keys

    from httk.workflow.seals import seal_payload

    seed = tmp_path / "seal.seed"
    if signed and not seed.exists():
        seed.write_text(base64.b64encode(ed25519_generate_seed()).decode("ascii"), encoding="utf-8")
    keys = resolve_signing_keys([str(seed)], project_root=tmp_path).keys if signed else ()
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


def _entry(path: str, data: bytes) -> dict[str, object]:
    return {"path": path, "size": len(data), "sha256": hashlib.sha256(data).hexdigest()}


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

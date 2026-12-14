"""The installed-workflow collector fallback (``allow_job_collector``) and ``collect --into``."""

import json
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from httk.core import ProductLink, Run
from httk.core.cli import CLIContext
from httk.core.storage import content_id
from test_workflow_packages import _MANIFEST, _package

from conftest import register_ws
from httk.workflow import Workspace, _kernel, _store, collect, job_records
from httk.workflow import collecting as collecting_module
from httk.workflow import scaffold as scaffold_module
from httk.workflow.collecting import CollectedJob, JobRecord
from httk.workflow.introspection import explain_job
from httk.workflow.workflow_cli import command
from v3_helpers import RUNNER, cli_owner, run, submit, workspace

_DATA_MANIFEST = _MANIFEST.replace("tests.package", "tests.fallback.package").replace(
    'entry_type = "structures"\nref = "https://example.test/structures"\ndescription = "The output structure."',
    'entry_type = "records"\nref = "https://example.test/records"\ndescription = "The output record."',
)
_DATA_POSTPROCESS = """from httk.core import DataRecord


def collect(record):
    return {"relaxed_structure": DataRecord.from_value("https://example.test/energy", "total", 1.5)}
"""
_CHAIN_POSTPROCESS = """from httk.core import DataRecord


def collect(record):
    return {
        "relaxed_structure": DataRecord.from_value("https://example.test/structure", "relaxed", 1.5),
        "total_energy": DataRecord.from_value("https://example.test/energy", "energy", -2.5),
    }
"""
_FAKE_POSTPROCESS = """class FakeEntry:
    type = "fake_entries"
    id = "fake-1"


def collect(record):
    return {"relaxed_structure": FakeEntry()}
"""
_POSCAR = "silicon\n1.0\n"


def _finished(
    tmp_path: Path, *, manifest: str = _DATA_MANIFEST, collect: str = _DATA_POSTPROCESS
) -> tuple[Workspace, _store.Installed]:
    """Install the package into a fresh workspace and run one of its jobs to success."""

    package = _package(tmp_path / "package", manifest)
    (package / "run").write_text(RUNNER, encoding="utf-8")
    (package / "run").chmod(0o755)
    (package / "collect.py").write_text(collect, encoding="utf-8")
    ws = workspace(tmp_path / "workspace")
    with cli_owner(ws) as owner:
        installed = _store.install(ws, owner, package)
    # A job carries its workflow's declaration, as job creation embeds it from the manifest.
    declarations = {"workflow": installed.provider().declarations["workflow"]}
    submit(ws, installed, {"start": "succeed"}, members={"POSCAR": _POSCAR}, declarations=declarations)
    run(ws)
    return ws, installed


def _synthetic_item(
    record: JobRecord,
    job_id: str,
    outputs: Mapping[str, object],
    run: Run,
    products: tuple[ProductLink, ...] = (),
) -> CollectedJob:
    return CollectedJob(
        workflow_id="tests.synthetic",
        outputs=outputs,
        unfulfilled=(),
        run=run,
        products=tuple(products),
        record=replace(record, job_id=job_id, job_key=f"job--{job_id}"),
    )


def _stored_run(store: Any, entry_id: str) -> Run:
    searcher = store.searcher()
    variable = searcher.variable(Run)
    searcher.add(variable.id == entry_id)
    return next(iter(searcher.results(run=variable))).run


def _stored_run_id(reports: list[dict[str, object]], index: int) -> str:
    stored = reports[index].get("stored")
    assert isinstance(stored, Mapping)
    run_id = stored.get("run")
    assert isinstance(run_id, str)
    return run_id


def test_collect_degraded_filters_to_the_degraded_lines_only(tmp_path: Path, capsys) -> None:
    """--degraded prints only degraded lines while the summary counts the whole sweep (item 9)."""

    workspace, _ = _finished(tmp_path)
    context = CLIContext("httk", workspace.root)
    name = register_ws(context, workspace.root, "degraded")

    # Without --allow-job-collector the pinned-tree collector is not run, so the
    # one job degrades: --degraded therefore prints its single line.
    assert command(["collect", "--workspace", name, "--degraded"], context) == 1
    lines = capsys.readouterr().out.splitlines()
    summary = json.loads(lines[-1])
    assert summary["format"] == "httk-workflow-collect-summary" and summary["degraded"] == 1
    assert len(lines) == 2 and json.loads(lines[0])["missing_collector"] is not None

    # Allowed, the job collects cleanly, so --degraded filters it out entirely
    # while the summary still reports the whole sweep.
    assert command(["collect", "--workspace", name, "--degraded", "--allow-job-collector"], context) == 0
    lines = capsys.readouterr().out.splitlines()
    summary = json.loads(lines[-1])
    assert summary["collected"] == 1 and summary["degraded"] == 0
    assert len(lines) == 1


def test_collect_uses_the_installed_workflow_collector_when_allowed(tmp_path: Path) -> None:
    workspace, installed = _finished(tmp_path)
    record = next(job_records(workspace))

    without = next(collect(workspace))
    assert without.outputs == {} and without.missing_collector is not None
    assert "allow_job_collector=True" in without.missing_collector

    with_fallback = next(collect(workspace, allow_job_collector=True))
    assert with_fallback.missing_collector is None
    assert set(with_fallback.outputs) == {"relaxed_structure"}
    assert with_fallback.run.outputs[0].entry_id == content_id(with_fallback.outputs["relaxed_structure"])
    # The job pinned the installed tree it ran; the fallback verified that same tree.
    assert record.runner_provenance == {
        "id": installed.id,
        "tree_sha256": installed.record["tree_sha256"],
        "source": "installed",
        "workflow_present": False,
    }


def test_fallback_uses_pinned_manifest_curation_for_output_products(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = (
        _DATA_MANIFEST
        + '''

[workflow.outputs.total_energy]
entry_type = "records"
product_of = "relaxed_structure"
role = "total_energy"
'''
    )
    workspace, _ = _finished(tmp_path, manifest=manifest, collect=_CHAIN_POSTPROCESS)
    scaffold_module._WORKFLOW_PROVIDERS.pop("tests.fallback.package", None)

    item = next(collect(workspace, allow_job_collector=True))

    assert item.missing_collector is None
    assert len(item.products) == 1
    product = item.products[0]
    assert product.source_type == "records"
    assert product.source_id == content_id(item.outputs["relaxed_structure"])
    assert product.target_type == "records"
    assert product.target_id == content_id(item.outputs["total_energy"])
    assert product.label == "total_energy"
    # The same curation is record content: the energy record carries a ``product_of`` edge
    # naming the relaxed structure, and the run's output edge names the record as amended.
    from httk.core import DataRecord

    energy = item.outputs["total_energy"]
    assert isinstance(energy, DataRecord)
    assert [(edge.label, edge.entry_type) for edge in energy.product_of] == [("relaxed_structure", "records")]
    assert energy.product_of[0].entry_id == content_id(item.outputs["relaxed_structure"])
    assert any(edge.entry_id == content_id(energy) for edge in item.run.outputs)


def test_collect_degrades_a_tampered_pinned_tree_loudly(tmp_path: Path) -> None:
    workspace, installed = _finished(tmp_path)
    runner = installed.package
    runner.chmod(0o755)
    (runner / "collect.py").chmod(0o644)
    (runner / "collect.py").write_text(_DATA_POSTPROCESS + "\n# tampered\n", encoding="utf-8")

    item = next(collect(workspace, allow_job_collector=True))
    assert item.outputs == {}
    assert item.missing_collector is not None
    assert "pinned runner tree was modified" in item.missing_collector
    # An installation (and pin) an older httk digested differently is refused the same way, naming the remedy.
    assert "made by an older httk whose tree digest differed: reinstall it with `httk workflow install" in (
        item.missing_collector
    )
    assert item.missing_collector.endswith(
        "must then be restarted ('httk job restart JOB') or deleted ('httk job delete JOB') and created again"
    )


def test_collect_degrades_a_pinned_tree_with_the_wrong_manifest_id(tmp_path: Path) -> None:
    workspace, installed = _finished(tmp_path)
    runner = installed.package
    runner.chmod(0o755)
    (runner / "httk_workflow.toml").chmod(0o644)
    manifest = (
        (runner / "httk_workflow.toml")
        .read_text(encoding="utf-8")
        .replace("tests.fallback.package", "tests.other.package")
    )
    (runner / "httk_workflow.toml").write_text(manifest, encoding="utf-8")

    item = next(collect(workspace, allow_job_collector=True))
    assert item.outputs == {}
    assert item.missing_collector is not None
    # Digest verification deliberately precedes manifest parsing: a modified
    # manifest is tampering, not a trusted wrong-id diagnostic.
    assert "pinned runner tree was modified" in item.missing_collector


def test_collect_degrades_a_reinstalled_workflow(tmp_path: Path) -> None:
    workspace, original = _finished(tmp_path)
    (tmp_path / "package" / "collect.py").write_text(_DATA_POSTPROCESS + "\n# changed\n", encoding="utf-8")
    with cli_owner(workspace) as owner:
        reinstalled = _store.install(workspace, owner, tmp_path / "package")

    item = next(collect(workspace, allow_job_collector=True))
    assert item.outputs == {}
    assert item.missing_collector is not None
    reason = item.missing_collector
    assert "reinstalled since the job ran" in reason
    assert f"digest {str(reinstalled.record['tree_sha256'])[:12]}" in reason
    assert f"pinned {str(original.record['tree_sha256'])[:12]}" in reason
    assert reason.endswith(
        "reinstall the tree it ran with (impossible when an older httk made the pin), or delete the job "
        "('httk job delete JOB') and create it again so it runs on the installed tree"
    )
    assert "unlock" not in reason
    assert "pinned runner tree was modified" not in reason

    # job why reports the mismatch for the succeeded job, which is otherwise left alone.
    (ref,) = _kernel.list_jobs(workspace, "succeeded")
    diagnosis = explain_job(workspace, ref)
    assert diagnosis.summary == "this job succeeded; nothing is left to run"
    (check,) = (check for check in diagnosis.checks if check.name == "workflow pin")
    assert check.satisfied is False
    assert str(original.record["tree_sha256"])[:12] in check.detail
    assert "collect refuses this job until it reruns on the installed tree" in check.detail
    assert any("reinstall the tree it ran with" in hint and "'httk job delete JOB'" in hint for hint in diagnosis.hints)


def test_collect_degrades_an_unknown_language_fallback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    workspace, _ = _finished(tmp_path)
    record = next(job_records(workspace))
    scaffold_module._WORKFLOW_PROVIDERS.pop(str(record.job["workflow"]), None)
    parameters = record.job["parameters"]
    assert isinstance(parameters, Mapping)
    record = replace(
        record,
        job={
            **record.job,
            "parameters": {**parameters, "workflow_language": "missing", "workflow_realization": "language"},
        },
    )
    monkeypatch.setattr(collecting_module, "job_records", lambda *_args, **_kwargs: iter((record,)))

    item = next(collecting_module.collect(workspace))
    assert item.outputs == {}
    assert item.missing_collector is not None
    assert "missing" in item.missing_collector


@pytest.mark.parametrize("parameter", ("workflow_language", "workflow_collect"))
def test_native_parameters_do_not_trigger_language_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, parameter: str
) -> None:
    workspace, _ = _finished(tmp_path)
    record = next(job_records(workspace))
    workflow_id = str(record.job["workflow"])
    monkeypatch.delitem(scaffold_module._WORKFLOW_PROVIDERS, workflow_id, raising=False)
    parameters = record.job["parameters"]
    assert isinstance(parameters, Mapping)
    record = replace(record, job={**record.job, "parameters": {parameter: "cwl"}})
    monkeypatch.setattr(collecting_module, "job_records", lambda *_args, **_kwargs: iter((record,)))

    without = next(collecting_module.collect(workspace))
    assert without.outputs == {}
    assert without.missing_collector is not None
    assert "no provider" in without.missing_collector

    with_fallback = next(collecting_module.collect(workspace, allow_job_collector=True))
    assert with_fallback.missing_collector is None
    assert set(with_fallback.outputs) == {"relaxed_structure"}


def test_malformed_provenance_document_degrades_only_its_job(tmp_path: Path) -> None:
    from httk.workflow.models import JOB_STATE_DIRECTORY

    workspace, _ = _finished(tmp_path)
    record = next(job_records(workspace))
    declarations = record.payload / JOB_STATE_DIRECTORY / "declarations"
    declarations.mkdir(parents=True, exist_ok=True)
    # An observed provenance edge missing its 'id' makes run_record raise; the
    # sweep must degrade this job rather than abort on runner-written data.
    (declarations / "provenance.json").write_text(json.dumps({"inputs": {"x": {"type": "a"}}}), encoding="utf-8")

    items = list(collect(workspace, allow_job_collector=True))

    assert len(items) == 1
    assert items[0].missing_collector is not None
    assert "provenance declaration is unusable" in items[0].missing_collector
    assert "declarations/provenance.json" in items[0].missing_collector


def test_degraded_job_reports_all_declared_roles_as_unfulfilled(tmp_path: Path) -> None:
    workspace, _ = _finished(tmp_path)
    without = next(collect(workspace))
    assert without.missing_collector is not None
    # A degraded job produced nothing, so every declared role is unfulfilled and
    # can be told apart from a complete collection that declared no outputs.
    assert without.unfulfilled == ("relaxed_structure",)


def test_unlinked_product_of_is_reported_but_unfulfilled_roles_are_not(tmp_path: Path) -> None:
    # relaxed_structure is a product of the input role initial_structure, which
    # has no edge in the observed provenance, so its skipped link surfaces.
    # total_energy also declares a product but is never produced: it belongs in
    # unfulfilled, and must NOT be double-reported as an unlinked product.
    manifest = (
        _DATA_MANIFEST
        + '''

[workflow.outputs.total_energy]
entry_type = "records"
product_of = "relaxed_structure"
role = "total_energy"
'''
    )
    workspace, _ = _finished(tmp_path, manifest=manifest)
    scaffold_module._WORKFLOW_PROVIDERS.pop("tests.fallback.package", None)

    item = next(collect(workspace, allow_job_collector=True))

    assert item.missing_collector is None
    assert item.products == ()
    assert item.unfulfilled == ("total_energy",)
    assert item.products_unlinked == (
        "relaxed_structure -> initial_structure (source edge absent in observed provenance)",
    )

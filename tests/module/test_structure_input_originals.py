"""The original file of a structure input: recorded by ``job new`` in ``job.json``, stored by ``collect --into``.

A file given for a declared ``structures`` input is recorded by name, size and SHA-256 (``staged_files[].original``),
and by its path only relative to an explicit ``source_root``; collection stores it as a bytes-less file entry and an
import record of the structure it was read as. No absolute path of this machine is recorded anywhere.
"""

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest
from test_collect_inputs import _COLLECT, _MANIFEST, _WORKFLOW
from test_workflow_packages import _package

from httk.workflow import collect, new_job
from httk.workflow import scaffold as scaffold_module
from httk.workflow._job import JobDefinition
from httk.workflow.errors import FormatError
from v3_helpers import RUNNER, run, workspace


@pytest.fixture(autouse=True)
def _unregister() -> Any:
    yield
    scaffold_module._WORKFLOW_PROVIDERS.pop(_WORKFLOW, None)


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _job_json(jobs: Path, tag: str) -> tuple[bytes, dict[str, dict[str, Any]]]:
    """Return a job's ``job.json`` bytes and its ``staged_files`` entries by path."""

    data = (next(jobs.rglob(f"{tag}--*")) / "job.json").read_bytes()
    return data, {entry["path"]: entry for entry in json.loads(data).get("staged_files", [])}


def _definition(original: object | None = None) -> dict[str, Any]:
    """Return a minimal job.json mapping with one staged file, carrying *original* when given."""

    entry: dict[str, object] = {"path": "files/POSCAR", "size": 3, "sha256": "a" * 64}
    if original is not None:
        entry["original"] = original
    return {
        "format": "httk-workflow-job",
        "format_version": 3,
        "id": "00000000-0000-4000-8000-000000000001",
        "tag": None,
        "name": "job",
        "placement": "",
        "workflow": {"id": "local:tests.x", "name": "tests.x"},
        "initial_step": "start",
        "priority": 500,
        "claim": {"pool": "default", "required_capabilities": []},
        "retry_policy": {"retry_on": []},
        "resources": {},
        "step_resources": {},
        "parameters": {},
        "declarations": {},
        "declared": {},
        "environment": {},
        "parent": None,
        "seal_succeeded": None,
        "staged_files": [entry],
    }


def test_job_json_validates_the_original_strictly() -> None:
    # A job.json written before the member existed loads unchanged, its digest that of its bytes.
    old = JobDefinition.from_mapping(_definition())
    assert JobDefinition.from_bytes(old.encode()).digest == old.digest
    good = {"name": "x.cif", "size": 0, "sha256": "b" * 64}
    assert JobDefinition.from_mapping(_definition(good)).staged_files[0]["original"] == good
    JobDefinition.from_mapping(_definition({**good, "path": "a/x.cif"}))
    for bad in (
        {"name": "x.cif", "size": 0},
        {**good, "url": "x"},
        {**good, "sha256": "B" * 64},
        {**good, "size": -1},
        {**good, "name": "a/x.cif"},
        {**good, "path": "/abs/x.cif"},
        {**good, "path": "../x.cif"},
        {**good, "path": "a//x.cif"},
    ):
        with pytest.raises(FormatError):
            JobDefinition.from_mapping(_definition(bad))


def _collected(tmp_path: Path, given: Path, source_root: Path | None) -> Any:
    """Create one job of the collecting package from *given*, run it to success and collect it."""

    package = _package(tmp_path / "package", _MANIFEST)
    (package / "run").write_text(RUNNER, encoding="utf-8")
    (package / "run").chmod(0o755)
    (package / "collect.py").write_text(_COLLECT, encoding="utf-8")
    ws = workspace(tmp_path / "workspace")
    new_job(
        ws,
        str(package),
        install=True,
        inputs={"structure": given},
        parameters={"script": {"start": "succeed"}, "files": {"start": {"report.txt": "hello"}}},
        source_root=source_root,
    )
    run(ws)
    scaffold_module._WORKFLOW_PROVIDERS.pop(_WORKFLOW, None)
    return _only(collect(ws, allow_job_collector=True))


def _only(items: Any) -> Any:
    (item,) = items
    return item

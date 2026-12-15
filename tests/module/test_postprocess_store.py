"""``httk collect --postprocess``: postprocess executions stored and served as provenance runs."""

import json
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from httk.core.cli import CLIContext
from test_collect_fallback import _DATA_MANIFEST, _DATA_POSTPROCESS, _POSCAR
from test_workflow_packages import _package

from httk.workflow import Workspace, _store, job_records
from httk.workflow.collecting import _producing_workflow
from httk.workflow.packages import load_workflow_package
from httk.workflow.postprocessing import run_postprocess_script
from httk.workflow.scaffold import _WORKFLOW_PROVIDERS
from httk.workflow.workflow_cli import collect_command
from v3_helpers import RUNNER, cli_owner, run, submit, workspace

_MANIFEST = (
    _DATA_MANIFEST
    + '\n[workflow.postprocess.report]\nfile = "scripts/report.sh"\noutputs = ["report.json", "figures/*.png"]\n'
)


def _script(package: Path, text: str = "one") -> None:
    script = package / "scripts" / "report.sh"
    script.write_text(
        f"#!/bin/sh\nmkdir -p figures\nprintf '{text}' > report.json\nprintf plot > figures/a.png\n", encoding="utf-8"
    )
    script.chmod(0o755)


def _setup(
    tmp_path: Path,
    jobs: int = 1,
    *,
    manifest: str = _MANIFEST,
    collect: str = _DATA_POSTPROCESS,
    unique: bool = False,
) -> tuple[Path, Any, Workspace]:
    """Run *jobs* jobs of a package with a records collector and a ``report`` script declaring outputs.

    Each job writes ``report.txt`` (``plot``, or ``plot <n>`` when *unique*) into its workdir, which
    *collect* may return as a file.
    """

    package = _package(tmp_path / "package", manifest)
    (package / "run").write_text(RUNNER, encoding="utf-8")
    (package / "run").chmod(0o755)
    (package / "collect.py").write_text(collect, encoding="utf-8")
    (package / "scripts").mkdir()
    _script(package)
    ws = workspace(tmp_path / "workspace")
    with cli_owner(ws) as owner:
        installed = _store.install(ws, owner, package)
    declarations = {"workflow": installed.provider().declarations["workflow"]}
    for index in range(jobs):
        submit(
            ws,
            installed,
            {"start": "succeed"},
            members={"POSCAR": _POSCAR},
            declarations=declarations,
            parameters={"files": {"start": {"report.txt": f"plot {index}" if unique else "plot"}}},
        )
    run(ws)
    return package, load_workflow_package(package, register=False), ws


def _postprocess(provider: Any, ws: Workspace) -> None:
    for record in job_records(ws):
        assert run_postprocess_script(provider, "report", record, force=True).returncode == 0


def _lines(capsys: pytest.CaptureFixture[str]) -> list[dict[str, Any]]:
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


def _postprocess_lines(capsys: pytest.CaptureFixture[str]) -> list[dict[str, Any]]:
    """Return the postprocess part's lines (error lines, reports and summaries), dropping the job part's."""

    return [line for line in _lines(capsys) if line["format"].startswith("httk-workflow-postprocess")]


def _into(ws: Workspace, store: Path, *extra: str) -> int:
    argv = [str(ws.root), "--into", str(store), "--id-base", "httk.probe", *extra]
    return collect_command(argv, CLIContext("httk", ws.root.parent))


def _collect(ws: Workspace, store: Path, *extra: str) -> int:
    """Collect the jobs (with the installed package's collector) into *store*."""

    return _into(ws, store, "--allow-job-collector", *extra)


def _collect_postprocess(ws: Workspace, store: Path, provider: Any, *extra: str) -> int:
    """Collect the jobs into *store*, then run ``report`` from *provider*, registered meanwhile, and store its output."""

    # Registered under the id the jobs ran (the workspace installation's), as httk postprocess resolves it.
    producing = {_producing_workflow(record)[0] for record in job_records(ws)}
    with patch.dict(_WORKFLOW_PROVIDERS, dict.fromkeys(producing, provider)):
        return _collect(ws, store, "--postprocess", "report", *extra)


_FILE_MANIFEST = _MANIFEST + '\n[workflow.outputs.report]\nentry_type = "files"\nrole = "report"\n'
_FILE_COLLECT = """from httk.core import DataRecord, FileRecord
from httk.core.digests import sha256_file


def collect(record):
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
"""


@pytest.mark.parametrize(
    "extra",
    [["--raw"], ["--dry-run"], ["--prefer", "x"], ["--exclude", "x"], ["--collector", "x"]],
)
def test_postprocess_refuses_sweep_options(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], extra: list[str]
) -> None:
    ws = Workspace.initialize(tmp_path / "ws")
    assert collect_command([str(ws.root), "--postprocess", "report", *extra], CLIContext("httk", tmp_path)) == 2
    assert f"--postprocess cannot be combined with {extra[0]}" in capsys.readouterr().err


def test_postprocess_refuses_a_calculation_tree(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (tmp_path / "tree").mkdir()
    assert collect_command([str(tmp_path / "tree"), "--postprocess", "report"], CLIContext("httk", tmp_path)) == 2
    assert "--postprocess only applies to a workspace" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["--postprocess", "report"], "--postprocess requires --into"),
        (["--rerun-postprocess"], "--rerun-postprocess only applies with --postprocess"),
        (["--recollect"], "--recollect only applies with --into"),
    ],
)
def test_postprocess_and_recollect_usage_errors(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], argv: list[str], message: str
) -> None:
    ws = Workspace.initialize(tmp_path / "ws")
    assert collect_command([str(ws.root), *argv], CLIContext("httk", tmp_path)) == 2
    assert message in capsys.readouterr().err


def test_postprocess_is_refused_up_front_with_postprocess_directory_set(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _package_dir, provider, ws = _setup(tmp_path)
    ws.set_setting("postprocess.directory", str(tmp_path / "analysis"))
    store = tmp_path / "store.sqlite"
    assert _collect_postprocess(ws, store, provider) == 2
    assert "unset postprocess.directory" in capsys.readouterr().err
    # Nothing ran: no job was stored and no script left output anywhere.
    assert not store.exists()
    assert not (tmp_path / "analysis").exists() and not (ws.root / "postprocess").exists()

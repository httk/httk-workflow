"""The ``test_unique_tags`` tests that need *httk-atomistic*."""

from pathlib import Path

import httk.atomistic  # noqa: F401
import pytest
from httk.core.cli import CLIContext
from test_input_moves import _unregister  # noqa: F401  (fixture)
from test_job_creation import workspace_at
from test_workflow_cli_packages import _POSCAR, _cli_package

from conftest import register_ws
from httk.workflow.workflow_cli import command


def test_a_cli_batch_counts_skips_and_reports_a_refusal(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    context = CLIContext("httk", tmp_path)
    workspace_at(tmp_path / "ws")
    name = register_ws(context, tmp_path / "ws", "batch")
    structures = tmp_path / "structures"
    structures.mkdir()
    for file in ("one.vasp", "two.vasp"):
        (structures / file).write_text(_POSCAR, encoding="utf-8")
    package = _cli_package(tmp_path / "package")
    argv = ["job", "new", "--workspace", name, "--install", str(package)]
    argv += ["--input-from", "structure", str(structures)]
    assert command(argv, context) == 0
    capsys.readouterr()
    assert command([*argv, "--duplicate-tag", "skip"], context) == 0
    captured = capsys.readouterr()
    assert captured.out == "" and "submitted 0 jobs (2 skipped)" in captured.err
    assert command(argv, context) == 2
    err = capsys.readouterr().err
    assert "submitted and reported 0 of 2 jobs before failing" in err and "pass --duplicate-tag allow" in err

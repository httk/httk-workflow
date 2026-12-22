"""The ``test_postprocess_replace`` tests that need *httk-store* (``httk collect --into``)."""

from pathlib import Path

import httk.store  # noqa: F401
import pytest
from httk.core.cli import CLIContext
from test_postprocess_replace import _SCRIPT, _setup

import v3_helpers as v3
from attempt_fixtures import package
from httk.workflow import _store, postprocess, scaffold
from httk.workflow.collecting import _producing_workflow
from httk.workflow.workflow_cli import collect_command


def test_an_unregistered_installation_runs_only_through_collect_with_allow_job_collector(
    tmp_path: Path, capsys
) -> None:
    _package, _provider, workspace, (ref,), (record,) = _setup(tmp_path)
    with pytest.raises(ValueError, match="is not registered; use --workflow-dir PACKAGE"):
        postprocess(ref, "report", workspace=workspace)

    argv = [str(workspace.root), "--into", str(tmp_path / "store.sqlite"), "--id-base", "httk.probe", "--no-id-ledger"]
    argv += ["--postprocess", "report"]
    assert collect_command(argv, CLIContext("httk", tmp_path)) == 1
    assert "is not registered; use --workflow-dir PACKAGE" in capsys.readouterr().out
    assert collect_command([*argv, "--allow-job-collector"], CLIContext("httk", tmp_path)) == 0
    capsys.readouterr()
    output = workspace.root.joinpath("postprocess", *record.placement.parts, record.job_key, "report", "report.txt")
    assert output.read_text(encoding="utf-8") == "new"

    # An installed tree modified since the job ran is refused, with the reason.
    installed = _store.lookup(workspace, _producing_workflow(record)[0])
    assert installed is not None
    (installed.package / "tampered.txt").write_text("x", encoding="utf-8")
    assert collect_command([*argv, "--allow-job-collector", "--rerun-postprocess"], CLIContext("httk", tmp_path)) == 1
    assert "cannot run postprocess scripts: pinned runner tree was modified" in capsys.readouterr().out


def test_a_jobs_own_embedded_tree_runs_only_with_allow_job_collector(tmp_path: Path, capsys) -> None:
    extra = '\n[workflow.postprocess.report]\nfile = "scripts/report.sh"\noutputs = ["report.*", "figures/*"]\n'
    source = package(tmp_path / "pkg", "tests.embedded.postprocess", list(v3.STEPS), runner=v3.RUNNER, extra=extra)
    (source / "scripts").mkdir()
    (source / "scripts" / "report.sh").write_text(_SCRIPT, encoding="utf-8")
    (source / "scripts" / "report.sh").chmod(0o755)
    workspace = v3.workspace(tmp_path / "workspace")
    job = scaffold.new_job(workspace, source, embed_workflow=True, parameters={"script": {"start": "succeed"}})
    v3.run(workspace)

    with pytest.raises(ValueError, match="is not registered; use --workflow-dir PACKAGE"):
        postprocess(job, "report", workspace=workspace)

    argv = [str(workspace.root), "--into", str(tmp_path / "store.sqlite"), "--id-base", "httk.probe", "--no-id-ledger"]
    argv += ["--postprocess", "report"]
    assert collect_command(argv, CLIContext("httk", tmp_path)) == 1
    assert "is not registered; use --workflow-dir PACKAGE" in capsys.readouterr().out
    assert collect_command([*argv, "--allow-job-collector"], CLIContext("httk", tmp_path)) == 0
    output = workspace.root.joinpath("postprocess", *job.placement.parts, job.job_key, "report", "report.txt")
    assert output.read_text(encoding="utf-8") == "new"

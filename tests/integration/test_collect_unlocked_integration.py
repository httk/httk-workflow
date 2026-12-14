"""The ``test_collect_unlocked`` tests that need *httk-atomistic*, *httk-store*."""

import json
from pathlib import Path

import httk.atomistic
import httk.store  # noqa: F401
import pytest
from httk.core.cli import CLIContext
from test_collect_unlocked import _unlocked

from conftest import register_ws
from httk.workflow.collecting import _UNLOCKED_REASON
from httk.workflow.workflow_cli import command


def test_collect_into_stores_an_unlocked_job_only_with_force(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    workspace, _ref = _unlocked(tmp_path)
    context = CLIContext("httk", tmp_path)
    name = register_ws(context, workspace.root, "unlocked")
    into = ["--allow-job-collector", "--into", str(tmp_path / "results.sqlite"), "--id-base", "httk.collect"]

    assert command(["collect", "--workspace", name, *into], context) == 1
    report, summary = (json.loads(line) for line in capsys.readouterr().out.splitlines())
    assert report["missing_collector"] == _UNLOCKED_REASON and report["skipped"] == "degraded"
    assert report["stored"] is None and report["unlocked"] is True and summary["degraded"] == 1

    assert command(["collect", "--workspace", name, "--force", *into], context) == 0
    report, summary = (json.loads(line) for line in capsys.readouterr().out.splitlines())
    assert report["unlocked"] is True and report["stored"]["run"] and summary["collected"] == 1

    assert command(["collect", "--workspace", name, "--raw"], context) == 0
    raw = json.loads(capsys.readouterr().out.splitlines()[0])
    assert raw["job"]["unlocked"]["reason"] == "debug"

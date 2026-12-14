"""The ``test_campaigns`` tests that need *httk-store*."""

import json
from pathlib import Path

import httk.store  # noqa: F401
import pytest
from httk.core.cli import CLIContext
from test_campaigns import _campaign_project, _run_one

from httk.workflow.workflow_cli import command

pytestmark = [pytest.mark.timing, pytest.mark.xdist_group("campaign-manager-timing")]


def test_campaign_collect_into_skips_degraded_jobs_and_exits_nonzero(tmp_path: Path, capsys) -> None:
    """Campaign collect passes --into and --allow-job-collector through, stores no
    empty Run for a degraded job, and exits nonzero with an aggregated summary."""

    root, workspaces = _campaign_project(tmp_path, "explicit")
    # The workflow declares an output but has no collector, so every job degrades.
    for partition in ("north", "south"):
        _run_one(
            tmp_path, workspaces[partition], partition, manifest='\n[workflow.outputs.energy]\nentry_type = "records"\n'
        )

    store = tmp_path / "campaign.sqlite"
    context = CLIContext("httk", root)
    assert (
        command(
            [
                "collect",
                "--campaign",
                "--allow-job-collector",
                "--into",
                str(store),
                "--id-base",
                "httk.campaign",
            ],
            context,
        )
        == 1
    )

    lines = capsys.readouterr().out.splitlines()
    reports = [json.loads(line) for line in lines[:-1]]
    summary = json.loads(lines[-1])
    assert len(reports) == 2
    assert all(report["stored"] is None and report["skipped"] == "degraded" for report in reports)
    assert summary["format"] == "httk-workflow-collect-summary"
    assert summary["degraded"] == 2 and summary["collected"] == 0 and summary["storage_errors"] == 0

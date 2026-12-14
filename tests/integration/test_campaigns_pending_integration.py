"""The ``test_campaigns_pending`` tests that need *httk-atomistic*."""

from pathlib import Path

import httk.atomistic  # noqa: F401
import pytest
from httk.core.cli import CLIContext
from test_campaigns_pending import _campaign_project, _relax, _structures

from attempt_fixtures import every_job, package
from httk.workflow.campaigns import assign_partition
from httk.workflow.models import parse_job_key
from httk.workflow.workflow_cli import command

pytestmark = [pytest.mark.timing, pytest.mark.xdist_group("campaign-manager-timing")]


def test_job_new_campaign_round_robin_numbers_the_batch_from_the_index(tmp_path: Path, capsys) -> None:
    root, workspaces = _campaign_project(tmp_path, "round-robin")
    source = package(
        tmp_path / "relax", "tests.relax", ["start"], extra='\n[workflow.inputs.structure]\ndestination = "POSCAR"\n'
    )
    structures = tmp_path / "structures"
    structures.mkdir()
    for name in ("a.POSCAR", "b.POSCAR", "c.POSCAR"):
        (structures / name).write_text("silicon\n1.0\n2 0 0\n0 2 0\n0 0 2\nSi\n1\nDirect\n0 0 0\n", encoding="utf-8")
    argv = ["job", "new", str(source), "--campaign", "--campaign-index", "1", "--input-from", "structure"]
    argv += [str(structures / name) for name in ("a.POSCAR", "b.POSCAR", "c.POSCAR")]

    assert command(argv, CLIContext("httk", root)) == 2
    assert "httk workflow install" in capsys.readouterr().err
    assert every_job(workspaces["north"]) == every_job(workspaces["south"]) == []
    assert command([*argv, "--install"], CLIContext("httk", root)) == 0
    assert len(capsys.readouterr().out.splitlines()) == 3
    # Positions 1, 2 and 3 of the sorted partitions (north, south): south, north, south.
    assert len(every_job(workspaces["north"])) == 1
    assert len(every_job(workspaces["south"])) == 2


def test_job_new_campaign_refuses_a_taken_tag_in_any_partition_before_submitting(tmp_path: Path, capsys) -> None:
    root, workspaces = _campaign_project(tmp_path, "round-robin")
    source = _relax(tmp_path)
    structures = _structures(tmp_path, ("a.POSCAR", "b.POSCAR", "c.POSCAR"))
    context = CLIContext("httk", root)
    # South already holds the job b.POSCAR becomes; round-robin from 0 sends a and c north, b south.
    single = ["job", "new", source, "--campaign", "--install", "--partition", "south"]
    assert command([*single, "--input-from", "structure", str(structures / "b.POSCAR")], context) == 0
    capsys.readouterr()
    batch = ["job", "new", source, "--campaign", "--install", "--input-from", "structure"]
    batch += [str(structures / name) for name in ("a.POSCAR", "b.POSCAR", "c.POSCAR")]

    assert command(batch, context) == 2
    assert "already exists in placement" in capsys.readouterr().err
    assert every_job(workspaces["north"]) == []
    assert len(every_job(workspaces["south"])) == 1
    # The idempotent rerun creates the rest.
    assert command([*batch, "--duplicate-tag", "skip"], context) == 0
    assert (len(every_job(workspaces["north"])), len(every_job(workspaces["south"]))) == (2, 1)


def test_job_new_campaign_hashes_each_composed_batch_tag(tmp_path: Path, capsys) -> None:
    root, workspaces = _campaign_project(tmp_path, "hash")
    names = tuple(f"s{index}.POSCAR" for index in range(8))
    structures = _structures(tmp_path, names)
    argv = ["job", "new", _relax(tmp_path), "--campaign", "--install", "--tag", "run7"]
    assert command([*argv, "--input-from", "structure", str(structures)], CLIContext("httk", root)) == 0
    capsys.readouterr()
    landed = {partition: every_job(workspace) for partition, workspace in workspaces.items()}
    assert sum(len(refs) for refs in landed.values()) == len(names)
    for partition, refs in landed.items():
        for ref in refs:
            tag = parse_job_key(ref.job_key)[0]
            assert tag is not None and tag.startswith("run7-")
            assert assign_partition(tag, project=root) == partition

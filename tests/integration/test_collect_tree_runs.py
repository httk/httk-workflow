"""Collecting a job tree stores one run per job, linked parent to children.

A parent that calls another workflow leaves a run for itself and one for every
child, each naming its own workflow declaration, even though neither workflow
has anything else to collect; the parent's run names each child's run as an
artifact. ``--no-bare-runs`` opts out of the runs of workflows with nothing to
collect.
"""

import json
from pathlib import Path
from typing import Any

import httk.store  # noqa: F401
import pytest
from httk.core import Run
from httk.core.cli import CLIContext

import v3_helpers as v3
from conftest import register_ws
from httk.workflow import Workspace, _kernel, _store
from httk.workflow.packages import load_workflow_package
from httk.workflow.workflow_cli import command
from v3_helpers import RUNNER, cli_owner, submit, workspace

_DECLARATIONS = "https://example.org/httk/tests/declarations"


def _package(root: Path, name: str, steps: list[str], runner: str) -> Path:
    """Write one workflow package with a declaration and no collector."""

    root.mkdir(parents=True)
    (root / "httk_workflow.toml").write_text(
        f'[workflow]\nname = "{name}"\ndeclaration_uri = "{_DECLARATIONS}/{name}"\n\n'
        f'[workflow.runner]\nentry = "run.py"\nsteps = {json.dumps(steps)}\n',
        encoding="utf-8",
    )
    (root / "run.py").write_text(runner, encoding="utf-8")
    (root / "run.py").chmod(0o755)
    load_workflow_package(root)
    return root


def _collect(tmp_path: Path, workspace: Workspace, store: Path, *extra: str) -> None:
    context = CLIContext("httk", tmp_path)
    name = f"tree-runs-{workspace.workspace_id[:8]}"
    try:
        register_ws(context, workspace.root, name)
    except ValueError:
        pass  # registered by an earlier collect of this test
    arguments = ["collect", "--workspace", name, "--into", str(store), "--id-base", "httk.probe", "--no-id-ledger"]
    assert command([*arguments, *extra], context) == 0


def _runs(path: Path) -> list[Run]:
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    with Backend.sqlite(path) as database:
        searcher = SqlStore(database).searcher()
        variable = searcher.variable(Run)
        return [row.run for row in searcher.results(run=variable)]


@pytest.fixture
def tree(tmp_path: Path) -> tuple[Workspace, Any]:
    child = _package(tmp_path / "child", "tests.tree_runs.child", ["start"], RUNNER)
    parent = _package(tmp_path / "parent", "tests.tree_runs.parent", ["start", "done"], RUNNER)
    ws = workspace(tmp_path / "workspace")
    with cli_owner(ws) as owner:
        child_installed = _store.install(ws, owner, child)
        parent_installed = _store.install(ws, owner, parent)
    # Each job carries its own workflow's declaration, as job creation and calls embed it.
    called = {
        "workflow": {"id": child_installed.id, "name": child_installed.name},
        "declarations": {"workflow": child_installed.provider().declarations["workflow"]},
    }
    spawn = {
        "children": [{"label": f"child-{index}", "script": {"start": "succeed"}, **called} for index in range(2)],
        "next_step": "done",
    }
    job = submit(
        ws,
        parent_installed,
        {"start": "spawn", "done": "succeed"},
        parameters={"spawn": spawn},
        declarations={"workflow": parent_installed.provider().declarations["workflow"]},
    )
    v3.run(ws)
    assert len(list(_kernel.list_jobs(ws, "succeeded"))) == 3
    return ws, job


def test_a_called_tree_collects_one_linked_run_per_job(tmp_path: Path, tree: tuple[Workspace, Any]) -> None:
    workspace, job = tree
    store = tmp_path / "runs.sqlite"
    _collect(tmp_path, workspace, store)

    runs = _runs(store)
    by_declaration: dict[str | None, list[Run]] = {}
    for run in runs:
        by_declaration.setdefault(run.workflow_declaration_uri, []).append(run)
    assert sorted(by_declaration, key=str) == [
        f"{_DECLARATIONS}/tests.tree_runs.child",
        f"{_DECLARATIONS}/tests.tree_runs.parent",
    ]
    (parent,) = by_declaration[f"{_DECLARATIONS}/tests.tree_runs.parent"]
    children = by_declaration[f"{_DECLARATIONS}/tests.tree_runs.child"]
    assert len(children) == 2
    assert parent.source_id == f"{workspace.workspace_id}:{job.job_id}"
    # The parent's run names each child's run as an artifact, by spawn label.
    assert sorted((edge.label, edge.entry_type) for edge in parent.artifacts) == [
        ("child-0", "runs"),
        ("child-1", "runs"),
    ]
    assert {edge.entry_id for edge in parent.artifacts} == {child.id for child in children}

    # Collecting again converges on the same runs rather than duplicating them.
    _collect(tmp_path, workspace, store)
    assert len(_runs(store)) == 3


def test_bare_runs_can_be_opted_out_of(tmp_path: Path, tree: tuple[Workspace, Any]) -> None:
    workspace, _job = tree
    store = tmp_path / "none.sqlite"
    _collect(tmp_path, workspace, store, "--no-bare-runs")
    assert _runs(store) == []


def _latest_runs(path: Path) -> list[Run]:
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    with Backend.sqlite(path) as database:
        searcher = SqlStore(database).searcher(only_latest=True)
        variable = searcher.variable(Run)
        return [row.run for row in searcher.results(run=variable)]


@pytest.mark.parametrize("ledger", [False, True], ids=["no-ledger", "ledger"])
def test_a_parent_collected_before_its_children_is_revised_not_duplicated(
    tmp_path: Path, tree: tuple[Workspace, Any], ledger: bool
) -> None:
    from httk.core.crypto import ed25519_generate_seed

    from httk.workflow import collect, store_collected

    workspace, job = tree
    items = list(collect(workspace))
    parent = next(item for item in items if item.child_runs)
    store = tmp_path / "revised.sqlite"
    options: dict[str, Any] = {"id_base": "httk.probe", "id_series": "1"}
    if ledger:
        options |= {"ledger_path": str(tmp_path / "ids.sqlite"), "ledger_keys": [("test", ed25519_generate_seed())]}

    first = store_collected([parent], str(store), **options)
    assert not any("storage_error" in report for report in first)
    (alone,) = _runs(store)
    assert alone.artifacts == ()

    second = store_collected(items, str(store), **options)
    assert not any("storage_error" in report for report in second)
    source = f"{workspace.workspace_id}:{job.job_id}"
    revisions = [run for run in _runs(store) if run.source_id == source]
    # Two revisions of one lineage: same entry id, the latest names both children.
    assert len(revisions) == 2 and {run.id for run in revisions} == {alone.id}
    (latest,) = [run for run in _latest_runs(store) if run.source_id == source]
    assert sorted(edge.label for edge in latest.artifacts) == ["child-0", "child-1"]
    assert len(_latest_runs(store)) == 3


def test_an_incremental_collect_revises_a_parent_once_its_children_are_stored(
    tmp_path: Path, tree: tuple[Workspace, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    workspace, job = tree
    store = tmp_path / "incremental.sqlite"
    source = f"{workspace.workspace_id}:{job.job_id}"

    def summary() -> dict[str, Any]:
        return json.loads(capsys.readouterr().out.splitlines()[-1])

    # The parent alone (it is at step done, its children at start): no child edges yet.
    _collect(tmp_path, workspace, store, "--step", "done")
    assert summary()["collected"] == 1
    (alone,) = _latest_runs(store)
    assert alone.artifacts == ()

    # Unchanged since, the parent is still collected again: its children's runs are new to the store.
    _collect(tmp_path, workspace, store)
    second = summary()
    assert (second["collected"], second["revised"], second["already_collected"]) == (3, 1, 0)
    (latest,) = [run for run in _latest_runs(store) if run.source_id == source]
    assert sorted(edge.label for edge in latest.artifacts) == ["child-0", "child-1"]
    assert latest.id == alone.id

    _collect(tmp_path, workspace, store)
    assert summary()["already_collected"] == 3


def test_a_child_that_fails_to_store_keeps_its_edge_on_the_parent(
    tmp_path: Path, tree: tuple[Workspace, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    from test_collect_incremental import _finish_again

    from httk.workflow import job_records

    workspace, job = tree
    store = tmp_path / "edges.sqlite"
    _collect(tmp_path, workspace, store)
    source = f"{workspace.workspace_id}:{job.job_id}"
    (before,) = [run for run in _latest_runs(store) if run.source_id == source]
    assert sorted(edge.label for edge in before.artifacts) == ["child-0", "child-1"]

    # child-0 finished again with identical results: its store fails without --skip-identical.
    parent = next(record for record in job_records(workspace) if record.job_id == job.job_id)
    child = next(record for record in job_records(workspace) if record.job_id == parent.children["child-0"]["job_id"])
    _finish_again(child)
    capsys.readouterr()
    context = CLIContext("httk", tmp_path)
    argv = ["collect", str(workspace.root), "--into", str(store), "--id-base", "httk.probe", "--no-id-ledger"]
    assert command([*argv, "--recollect"], context) == 1
    *reports, _summary = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    by_job = {report["job_id"]: report for report in reports}
    assert "--skip-identical" in by_job[child.job_id]["storage_error"]
    # The parent still names both children's runs: it is not revised and keeps its edges.
    assert by_job[job.job_id]["revised"] is False
    (after,) = [run for run in _latest_runs(store) if run.source_id == source]
    assert after.artifacts == before.artifacts and after.immutable_id == before.immutable_id

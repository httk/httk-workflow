"""``httk workflow upgrade``: installing again the git URI an installation tracks."""

import json
import shutil
from pathlib import Path

import pytest
from httk.core.cli import CLIContext

from conftest import Remote, fake_remote, register_ws
from httk.workflow import Workspace, _store, git_workflows
from httk.workflow.projects import initialize_project
from httk.workflow.scaffold import new_job
from httk.workflow.workflow_cli import command
from test_git_workflows import _commit, _git, _parent_and_child, _repository, _store_workspace
from test_workflow_packages import _package

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="git is not available")


def _installed_at(workspace: Workspace) -> dict[str, object]:
    return {found.id: found.record["installed_at"] for found in _store.list_installed(workspace)}


def _tracks(workspace: Workspace) -> dict[str, object]:
    return {found.id: found.record["tracks"] for found in _store.list_installed(workspace)}


def test_upgrade_installs_a_new_commit_of_the_tracked_default_branch_and_keeps_an_unchanged_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root, first = _repository(tmp_path / "repo", {"relax": "tests.git.relax"})
    context, name, workspace = _store_workspace(tmp_path)
    base = f"git+file://{root}#relax"
    assert command(["install", "--workspace", name, base], context) == 0
    old = f"git+file://{root}@{first}#relax"
    assert _tracks(workspace) == {old: base}
    capsys.readouterr()

    installed = _installed_at(workspace)
    assert command(["upgrade", "--workspace", name], context) == 0
    captured = capsys.readouterr()
    assert captured.out == f"{old}\ttests.git.relax\tunchanged\n"
    assert "notice:" not in captured.err
    assert _installed_at(workspace) == installed

    second = _commit(root, "two")
    new = f"git+file://{root}@{second}#relax"
    assert command(["upgrade", "--workspace", name, "--json"], context) == 0
    (row,) = json.loads(capsys.readouterr().out)
    assert (row["id"], row["status"], row["tracks"], row["reference"]) == (new, "installed", base, None)
    # The old installation stays for the jobs that use it; the new one is what the short name selects.
    assert _tracks(workspace) == {old: base, new: base}
    assert _installed_at(workspace)[old] == installed[old]
    newest = _store.lookup(workspace, "tests.git.relax")
    assert newest is not None and newest.id == new

    # Both installations track one URI: it is installed again once.
    assert command(["upgrade", "--workspace", name], context) == 0
    assert capsys.readouterr().out == f"{new}\ttests.git.relax\tunchanged\n"


def test_upgrade_follows_a_branch_keeps_a_tag_and_selects_by_name_at_ref(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root, first = _repository(tmp_path / "repo", {"relax": "tests.git.relax"})
    _git(root, "tag", "wf-v1")
    context, name, workspace = _store_workspace(tmp_path)
    tag = f"git+file://{root}@wf-v1#relax"
    assert command(["install", "--workspace", name, tag], context) == 0
    # job new --install records what it was given, too.
    second = _commit(root, "two")
    git_workflows._reset_fetched_workflow_cache()
    branch = f"git+file://{root}@main#relax"
    on_branch = f"git+file://{root}@{second}#relax"
    assert new_job(workspace, branch, install=True).workflow == on_branch
    found = _store.lookup(workspace, on_branch)
    assert found is not None and (found.record["tracks"], found.record["reference"]) == (branch, "main")
    capsys.readouterr()

    third = _commit(root, "three")
    git_workflows._reset_fetched_workflow_cache()
    assert command(["upgrade", "--workspace", name, "tests.git.relax@main"], context) == 0
    assert capsys.readouterr().out == f"git+file://{root}@{third}#relax\ttests.git.relax\tinstalled\n"
    # The tag still names the first commit.
    assert command(["upgrade", "--workspace", name, "tests.git.relax@wf-v1"], context) == 0
    assert capsys.readouterr().out == f"git+file://{root}@{first}#relax\ttests.git.relax\tunchanged\n"
    newest = _store.lookup(workspace, "tests.git.relax")
    assert newest is not None and newest.id == f"git+file://{root}@{third}#relax"


def test_upgrade_keeps_an_installed_commit_whatever_reached_it_first(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root, _ = _repository(tmp_path / "repo", {"relax": "tests.git.relax"})
    context, name, workspace = _store_workspace(tmp_path)
    branch = f"git+file://{root}@main#relax"
    assert command(["install", "--workspace", name, branch], context) == 0
    second = _commit(root, "two")
    _git(root, "tag", "wf-v1")
    tip = f"git+file://{root}@{second}#relax"
    tag = f"git+file://{root}@wf-v1#relax"
    assert command(["install", "--workspace", name, tag], context) == 0
    installed = _installed_at(workspace)
    capsys.readouterr()

    # The branch and the tag both resolve to the tag's installation: kept as it is, never reinstalled.
    for _ in range(2):
        assert command(["upgrade", "--workspace", name], context) == 0
        assert capsys.readouterr().out == f"{tip}\ttests.git.relax\tunchanged\n"
        assert _installed_at(workspace) == installed
        assert _tracks(workspace)[tip] == tag

    # A commit pinned on purpose stays pinned.
    assert command(["install", "--workspace", name, tip], context) == 0
    installed = _installed_at(workspace)
    capsys.readouterr()
    assert command(["upgrade", "--workspace", name], context) == 0
    assert capsys.readouterr().out == f"{tip}\ttests.git.relax\tunchanged\n"
    assert _installed_at(workspace) == installed
    found = _store.lookup(workspace, tip)
    assert found is not None and (found.record["tracks"], found.record["reference"]) == (None, None)
    # A short name selects every installation of it that tracks a URI, though the newest tracks none.
    assert command(["upgrade", "--workspace", name, "tests.git.relax"], context) == 0
    assert capsys.readouterr().out == f"{tip}\ttests.git.relax\tunchanged\n"


def test_upgrade_keeps_an_installation_made_without_its_calls(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    base, first = _parent_and_child(tmp_path / "plugin")
    context, name, workspace = _store_workspace(tmp_path)
    parent = f"{base}#parent"
    assert command(["install", "--workspace", name, "--no-calls", parent], context) == 0
    found = _store.lookup(workspace, "tests.git.parent")
    assert found is not None and found.record["calls"] == {"child": "tests.git.child"}
    capsys.readouterr()

    assert command(["upgrade", "--workspace", name], context) == 0, capsys.readouterr().err
    assert capsys.readouterr().out == f"{base}@{first}#parent\ttests.git.parent\tunchanged\n"
    second = _commit(tmp_path / "plugin", "two")
    assert command(["upgrade", "--workspace", name, "--no-calls"], context) == 0, capsys.readouterr().err
    assert capsys.readouterr().out == f"{base}@{second}#parent\ttests.git.parent\tinstalled\n"
    assert [found.name for found in _store.list_installed(workspace)] == ["tests.git.parent"] * 2


def test_upgrade_leaves_what_tracks_nothing_and_refuses_to_select_it(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root, first = _repository(tmp_path / "repo", {"relax": "tests.git.relax"})
    context, name, workspace = _store_workspace(tmp_path)
    pinned = f"git+file://{root}@{first}#relax"
    assert command(["install", "--workspace", name, pinned, str(_package(tmp_path / "package"))], context) == 0
    assert set(_tracks(workspace).values()) == {None}
    capsys.readouterr()

    assert command(["upgrade", "--workspace", name], context) == 0
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "notice: left as installed: " in captured.err
    assert pinned in captured.err and "local:tests.package" in captured.err

    assert command(["upgrade", "--workspace", name, "tests.git.relax", "tests.missing"], context) == 1
    err = capsys.readouterr().err
    assert f"tests.git.relax: {pinned} tracks no branch or tag" in err
    assert "tests.missing: is not installed" in err


def test_upgrade_installs_a_plugin_repository_together(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    base, _ = _parent_and_child(tmp_path / "plugin")
    context, name, workspace = _store_workspace(tmp_path)
    assert command(["install", "--workspace", name, base], context) == 0
    assert set(_tracks(workspace).values()) == {base}
    second = _commit(tmp_path / "plugin", "two")
    capsys.readouterr()

    assert command(["upgrade", "--workspace", name], context) == 0, capsys.readouterr().err
    parent, child = f"{base}@{second}#parent", f"{base}@{second}#child"
    assert capsys.readouterr().out.splitlines() == [
        f"{child}\ttests.git.child\tinstalled",
        f"{parent}\ttests.git.parent\tinstalled",
    ]
    upgraded = _store.lookup(workspace, parent)
    assert upgraded is not None and upgraded.record["calls"] == {"child": child}
    assert len(_store.list_installed(workspace)) == 4  # the first commit's installations remain


def test_install_refuses_a_tracks_uri_of_another_source(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    root, first = _repository(tmp_path / "repo", {"relax": "tests.git.relax"})
    context, name, workspace = _store_workspace(tmp_path)
    pinned = f"git+file://{root}@{first}#relax"
    for tracks in (f"git+file://{root}#other", pinned):
        assert command(["install", "--workspace", name, "--tracks", tracks, pinned], context) == 1
        assert "does not name a branch or tag of the pinned source" in capsys.readouterr().err
    assert _store.list_installed(workspace) == []


def test_upgrade_on_a_remote_workspace_runs_there(
    tmp_path: Path, remote: Remote, capsys: pytest.CaptureFixture[str]
) -> None:
    root, first = _repository(tmp_path / "repo", {"relax": "tests.git.relax"})
    project = tmp_path / "project"
    initialize_project(project, name="remote-upgrade")
    fake_remote(project)
    workspace = Workspace.initialize(remote.root / "runs" / "workspace")
    context = CLIContext("httk", project)
    register_ws(context, workspace.root, "station")
    branch = f"git+file://{root}@main#relax"
    assert command(["install", "--workspace", "cluster:station", branch], context) == 0
    # The far side records the URI given here, though it installs the commit resolved here.
    (installed,) = _store.list_installed(workspace)
    assert installed.id == f"git+file://{root}@{first}#relax"
    assert (installed.record["tracks"], installed.record["reference"]) == (branch, "main")
    capsys.readouterr()

    second = _commit(root, "two")
    assert command(["upgrade", "--workspace", "cluster:station"], context) == 0, capsys.readouterr().err
    assert capsys.readouterr().out == f"git+file://{root}@{second}#relax\ttests.git.relax\tinstalled\n"
    assert len(_store.list_installed(workspace)) == 2

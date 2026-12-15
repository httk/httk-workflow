"""The light ``httk.workflow.serving`` seam that ``httk serve`` imports."""

from pathlib import Path

import pytest
from httk.core.project import initialize_project

import v3_helpers as v3
from httk.workflow.adapters import add_remote
from httk.workflow.configuration import data_home
from httk.workflow.registry import create_workspace, default_workspace, list_workspaces, register_workspace
from httk.workflow.serving import job_run_sources, serving_workspace, workspace_data_name


def test_an_explicit_name_or_directory_resolves(tmp_path: Path) -> None:
    named = v3.workspace(tmp_path / "named")
    register_workspace("runs", named.root)
    loose = v3.workspace(tmp_path / "loose")

    by_name = serving_workspace("runs", tmp_path)
    by_directory = serving_workspace("loose", tmp_path)
    assert by_name is not None and by_name.root == named.root
    assert by_directory is not None and by_directory.workspace_id == loose.workspace_id
    absolute = serving_workspace(str(loose.root), Path("/"))
    assert absolute is not None and absolute.root == loose.root


def test_an_unknown_or_remote_workspace_is_refused(tmp_path: Path) -> None:
    project = tmp_path / "project"
    initialize_project(project, name="serving")
    add_remote("cluster", template="local", project=project)

    with pytest.raises(ValueError, match="bound to the remote 'cluster', so it cannot be served locally"):
        serving_workspace("cluster:runs", project)
    with pytest.raises(ValueError, match="unknown workspace: missing"):
        serving_workspace("missing", tmp_path)
    (tmp_path / "plain").mkdir()
    with pytest.raises(ValueError, match="neither a registered workspace name nor a workspace directory"):
        serving_workspace("plain", tmp_path)


def test_without_a_name_the_enclosing_workspace_is_discovered(tmp_path: Path) -> None:
    ws = v3.workspace(tmp_path / "ws")
    nested = ws.root / "deep" / "er"
    nested.mkdir(parents=True)

    found = serving_workspace(None, nested)
    assert found is not None and found.root == ws.root


def test_without_a_name_no_default_is_created(tmp_path: Path) -> None:
    assert serving_workspace(None, tmp_path) is None
    assert list_workspaces() == []
    assert not (data_home() / "workspace").exists()


def test_without_a_name_an_existing_default_is_used(tmp_path: Path) -> None:
    binding = default_workspace()
    assert binding.path is not None

    found = serving_workspace(None, tmp_path)
    assert found is not None and found.root == Path(binding.path).resolve()


def test_without_a_name_a_registered_default_whose_root_is_gone_is_none(tmp_path: Path) -> None:
    create_workspace("default", tmp_path / "gone")
    (tmp_path / "gone" / ".httk-workspace" / "format.json").unlink()

    assert serving_workspace(None, tmp_path) is None


def test_the_data_name_is_the_registered_name_else_the_root_name(tmp_path: Path) -> None:
    ws = v3.workspace(tmp_path / "root-name")
    assert workspace_data_name(ws) == "root-name"
    register_workspace("registered", ws.root)
    assert workspace_data_name(ws) == "registered"


def test_job_run_sources_pair_each_job_key_with_its_collect_source_id(tmp_path: Path) -> None:
    ws = v3.workspace(tmp_path / "ws")
    installed = v3.install(ws, tmp_path / "package")
    ref = v3.submit(ws, installed, {"start": "succeed"}, tag="silicon")

    assert job_run_sources(ws, ["silicon"], cwd=ws.root) == [(ref.job_key, f"{ws.workspace_id}:{ref.job_id}")]
    with pytest.raises(ValueError):
        job_run_sources(ws, ["missing"], cwd=ws.root)

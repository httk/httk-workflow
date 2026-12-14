"""The ``test_compat_cwl`` tests that need *httk-atomistic*, *httk-store*."""

import json
from pathlib import Path

import httk.atomistic
import httk.store  # noqa: F401
from httk.core import FileEntry, FileRecord
from httk.core.cli import CLIContext
from httk.core.storage import content_id
from test_compat_cwl import _ECHO_TOOL, NEEDS_CWL, _drive, _package, package, workspace  # noqa: F401  (fixtures)

from attempt_fixtures import new_job
from conftest import register_ws
from httk.workflow import Workspace, collect
from httk.workflow.workflow_cli import command


@NEEDS_CWL
def test_cwl_collect_into_round_trips_a_file_record(tmp_path: Path, workspace: Workspace, capsys) -> None:  # noqa: F811
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    package = _package(tmp_path / "collect-into", "echo.cwl", _ECHO_TOOL, "message", "spoken")  # noqa: F811
    new_job(workspace, package, inputs={"message": "hello"})
    _drive(workspace)
    context = CLIContext("httk", tmp_path)
    workspace_name = register_ws(context, workspace.root, "language-collect-into")
    # The URL names the registered workspace, so collect after registering, as the CLI does.
    item = next(collect(workspace))
    value = item.outputs["spoken"]
    assert isinstance(value, FileRecord) and str(value.url).startswith("data/language-collect-into/jobs/")
    store_path = tmp_path / "results.sqlite"
    assert (
        command(
            [
                "collect",
                "--workspace",
                workspace_name,
                "--into",
                str(store_path),
                "--id-base",
                "httk.cwl",
            ],
            context,
        )
        == 0
    )
    report = json.loads(capsys.readouterr().out.splitlines()[0])
    assert report["outputs"]["spoken"]["type"] == "files"
    assert report["stored"]["entries"]
    assert report["stored"]["run"]
    with Backend.sqlite(store_path) as database:
        store = SqlStore(database)
        entry = store.fetch_entry(FileEntry, content_id(value), eager=True)
    assert isinstance(entry, FileRecord)
    assert entry.id == report["stored"]["entries"][0]

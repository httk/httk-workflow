"""The ``test_input_moves`` tests that need *httk-store*."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

import httk.store  # noqa: F401
import pytest
from httk.core.cli import CLIContext
from test_collect_inputs import _stored
from test_input_moves import (
    _moved,
    _origin,
    _unregister,  # noqa: F401  (fixtures)
    _workspace,
)

from conftest import register_ws
from httk.workflow.workflow_cli import command
from v3_helpers import find, run


def test_a_stored_file_is_repointed_when_collected_again_after_the_move(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from httk.core import Run
    from httk.store import Backend, SqlStore  # pyright: ignore[reportMissingImports]

    ws = _workspace(tmp_path)
    context = CLIContext("httk", tmp_path)
    name = register_ws(context, ws.root, "moves")
    origin = _origin(ws)
    store_path = tmp_path / "results.sqlite"
    argv = ["collect", "--workspace", name, "--allow-job-collector", "--into", str(store_path), "--id-base", "httk.t"]

    def stored() -> list[dict[str, Any]]:
        capsys.readouterr()
        assert command(argv, context) == 0
        *reports, _summary = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
        assert all(report["stored"] for report in reports), reports
        return reports

    def rows() -> list[tuple[str, str | None]]:
        with closing(sqlite3.connect(store_path)) as connection:
            return connection.execute("SELECT id, url FROM core_file").fetchall()

    stored()
    ((file_id, url),) = rows()
    assert url is not None and url.endswith("/run/traj.dat")

    # Collected again while the receiver is queued: the row loses its old location, and gets no transient one.
    receiver = _moved(ws, origin)
    stored()
    assert rows() == [(file_id, None)]

    # The receiver's own collect fills the location in; the origin's relocation then finds it settled.
    run(ws)
    reports = stored()

    receiver_path = find(ws, receiver).path.relative_to(ws.root).as_posix()
    new_url = f"data/{name}/{receiver_path}/files/trajectory.dat"
    assert rows() == [(file_id, new_url)]
    with Backend.sqlite(store_path) as database:
        store = SqlStore(database)
        runs = {report["job_key"].split("--")[0]: _stored(store, Run, report["stored"]["run"]) for report in reports}
    assert [edge.entry_id for edge in runs["origin"].outputs if edge.label == "frames"] == [file_id]
    assert [edge.entry_id for edge in runs["receiver"].inputs if edge.label == "trajectory"] == [file_id]

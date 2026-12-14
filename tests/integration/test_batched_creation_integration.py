"""The ``test_batched_creation`` tests that need *httk-atomistic* (the ``--input-from structure`` readers of ``cli_structures``)."""

import errno
from pathlib import Path

import httk.atomistic  # noqa: F401
import pytest
from test_batched_creation import (
    _fresh,  # noqa: F401  (fixtures)
    cli_structures,
    failing_staging,
    failing_submission,
)
from test_input_moves import _unregister  # noqa: F401  (fixture)
from test_job_creation import ready
from test_sync_publication import Events, durable_workspace

from httk.workflow.workflow_cli import command

pytestmark = pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="names descriptors through /proc")


def test_the_cli_job_new_batches_its_items(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    ws = durable_workspace(tmp_path / "ws", "syncfs")
    context, argv = cli_structures(tmp_path, ws, 3)
    events = Events(monkeypatch)
    assert command(argv, context) == 0
    assert "submitted 3 jobs" in capsys.readouterr().err
    # One batch: the prime and one commit, not N + 1.
    assert len(ready(ws)) == 3 and events.kinds().count("syncfs") == 2


def test_the_cli_count_agrees_with_the_note_on_a_job_named_but_not_reported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    ws = durable_workspace(tmp_path / "ws", "syncfs")
    context, argv = cli_structures(tmp_path, ws, 3)
    failing_submission(monkeypatch, at=2, after=True)
    assert command(argv, context) == 2
    err = capsys.readouterr().err
    assert "submitted and reported 1 of 3 jobs before failing" in err
    assert "httk: 1 job(s) of this command were reported as submitted; s1--" in err
    assert "was submitted too, though not reported" in err
    assert len(ready(ws)) == 2


def test_the_cli_names_the_error_that_closed_a_batch_whose_commit_failed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    ws = durable_workspace(tmp_path / "ws", "syncfs")
    context, argv = cli_structures(tmp_path, ws, 3)
    failing_staging(monkeypatch, at=3)
    Events(monkeypatch, syncfs_failures=[None, errno.EIO])
    assert command(argv, context) == 2
    err = capsys.readouterr().err
    assert "the 2 jobs of this batch (s0--" in err and "were not submitted, nothing was published" in err
    assert "httk: the batch was closed early by: ValueError: a bad item" in err
    assert ready(ws) == []

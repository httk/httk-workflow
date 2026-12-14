"""The ``test_collect_command`` tests that need *httk-store*."""

from pathlib import Path

import httk.store  # noqa: F401
import pytest
from httk.core.cli import CLIContext
from test_calculations import _calculation, _collector
from test_collect_command import (
    _lines,
    _no_registered_collectors,  # noqa: F401  (fixtures)
)

from conftest import configure_identity
from httk.workflow.workflow_cli import command


def test_a_tree_is_collected_and_stored_with_a_ledger(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    configure_identity()
    package = _collector(tmp_path / "pkg")
    tree = tmp_path / "tree"
    _calculation(tree / "a")
    _calculation(tree / "b", "other", DECLINE="")
    context = CLIContext("httk", tmp_path)

    assert command(["collect", "tree", "--collector", str(package)], context) == 0
    *items, summary = _lines(capsys)
    assert [(item["workflow"], item["directory"]) for item in items] == [("tests.calc", "a")]
    assert (summary["collected"], summary["unclaimed"]) == (1, 1) and "revised" not in summary

    store = tmp_path / "into.sqlite"
    argv = ["collect", "tree", "--collector", str(package), "--into", str(store), "--id-base", "httk.probe"]
    assert command(argv, context) == 0
    *reports, summary = _lines(capsys)
    assert (tmp_path / "into.sqlite.ids.sqlite").exists()
    assert reports[0]["revised"] is False and summary["revised"] == 0
    assert reports[0]["directory"] == "a"
    (tree / "a" / "ENERGY").write_text("-4.0", encoding="utf-8")
    assert command(argv, context) == 0
    *reports, summary = _lines(capsys)
    assert reports[0]["revised"] is True and summary["revised"] == 1

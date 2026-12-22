"""The ``test_seal_formats`` tests that need *httk-store* (``httk collect --into``)."""

import logging
from pathlib import Path

import httk.store  # noqa: F401
import pytest
from httk.core.cli import CLIContext
from httk.core.project.sealing import SealSignerError
from test_seal_formats import _IDENTITY_SEED, _install_identity, _stored_seal_keys

from httk.workflow import seals
from httk.workflow.workflow_cli import collect_command
from v3_helpers import workspace


def test_the_default_keys_below_a_v1_project_leave_the_roles_out_and_explicit_refs_fail(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Fable MINOR-2: the default ``project,identity`` below an httk v1 project (``ht.project``) is no failure:
    ``httk collect`` sweeps without the roles the legacy project stops, with a WARNING naming the import; refs the
    user named (``--keys``, ``seal.keys``) still fail."""

    _install_identity("local", _IDENTITY_SEED)
    legacy = tmp_path / "legacy"
    ws = workspace(legacy / "work")  # created before the tree became a v1 project's
    (legacy / "ht.project").mkdir()
    tree = legacy / "calculations"
    tree.mkdir()
    argv = [str(tree), "--into", str(tmp_path / "store.sqlite"), "--id-base", "httk.probe"]
    with caplog.at_level(logging.WARNING, logger="httk.workflow"):
        assert collect_command(argv, CLIContext("httk", legacy)) == 0
    assert "seal key 'project' cannot be read" in caplog.text and "httk project import-v1" in caplog.text
    with pytest.raises(SealSignerError, match="import-v1"):
        seals.default_workspace_keys(ws, ["project", "identity"])
    with pytest.raises(SealSignerError, match="import-v1"):
        seals.default_workspace_keys(_stored_seal_keys(ws, "project,identity"))

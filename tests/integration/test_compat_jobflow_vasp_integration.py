"""The ``test_compat_jobflow`` tests that need *httk-workflow-vasp*'s ``httk.codes.vasp.launch``."""

import shlex
import sys
from pathlib import Path

import httk.codes.vasp.launch  # noqa: F401
import pytest
from test_compat_jobflow import NEEDS_JOBFLOW, _collected_value, _drive, _jobflow_package, _set_pythonpath

from attempt_fixtures import new_job
from httk.workflow import Workspace


@NEEDS_JOBFLOW
def test_jobflow_vasp_variant_dispatch_runs_the_ncl_command(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("HTTK_WORKFLOW_LAUNCH", "HTTK_VASP_COMMAND", "HTTK_VASP_NCL_COMMAND", "HTTK_VASP_GAMMA_COMMAND"):
        monkeypatch.delenv(name, raising=False)
    programs = {}
    for variant in ("standard", "ncl"):
        script = tmp_path / f"vasp_{variant}.py"
        script.write_text(f"open('{variant}.marker', 'w').close()\n", encoding="utf-8")
        programs[variant] = shlex.join([sys.executable, str(script)])
    package = _jobflow_package(
        tmp_path / "dispatch-package",
        """import os
import shlex
import subprocess
from jobflow import job

@job
def run_vasp():
    with open("INCAR", "w") as stream:
        stream.write("LSORBIT = .TRUE.\\n")
    subprocess.run(shlex.split(os.environ["ATOMATE2_VASP_CMD"]), check=True)
    return sorted(name for name in os.listdir(".") if name.endswith(".marker"))

class Maker:
    def make(self):
        return run_vasp()
""",
    )
    _set_pythonpath(monkeypatch, package)
    workspace = Workspace.initialize(tmp_path / "workspace")
    workspace.configure_settings({"vasp.command": programs["standard"], "vasp.ncl_command": programs["ncl"]})
    job = new_job(workspace, package)
    _drive(workspace)
    assert _collected_value(workspace, job.job_id) == ["ncl.marker"]


def test_dispatcher_detection_does_not_import_the_vasp_package() -> None:
    probe = (
        "import sys; from httk.workflow.compat.jobflow import jobflow_runner as r; "
        "print(r._dispatcher_installed(), 'httk.codes.vasp' in sys.modules)"
    )
    import subprocess

    result = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, check=True)
    installed, imported = result.stdout.split()
    assert installed == "True"
    assert imported == "False"

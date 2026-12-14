"""The ``test_compat_jobflow`` tests that need *httk-atomistic*."""

import importlib.util
from pathlib import Path

import httk.atomistic  # noqa: F401
import pytest
from test_compat_jobflow import NEEDS_JOBFLOW, _collected_value, _drive, _jobflow_package, _set_pythonpath

from attempt_fixtures import new_job
from httk.workflow import Workspace


@NEEDS_JOBFLOW
def test_jobflow_httk_structure_input_reaches_make_as_pymatgen(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("pymatgen")
    atomistic = importlib.import_module("httk.atomistic")
    import httk.core

    poscar = tmp_path / "POSCAR"
    poscar.write_text("Si\n1.0\n5.43 0 0\n0 5.43 0\n0 0 5.43\nSi\n2\nDirect\n0 0 0\n0.25 0.25 0.25\n", encoding="utf-8")
    structure = atomistic.UnitcellStructureView(httk.core.load(str(poscar), format="vasp-poscar", precision=1e-4))
    package = _jobflow_package(
        tmp_path / "httk-structure-package",
        """from jobflow import job

@job
def formula(structure):
    return [type(structure).__name__, structure.composition.formula]

class Maker:
    def make(self, structure):
        return formula(structure)
""",
        inputs='[workflow.inputs.structure]\nentry_type = "structures"\n',
    )
    _set_pythonpath(monkeypatch, package)
    workspace = Workspace.initialize(tmp_path / "workspace")
    job = new_job(workspace, package, inputs={"structure": structure})
    _drive(workspace)
    assert _collected_value(workspace, job.job_id) == ["Structure", "Si2"]


def test_jobflow_httk_structure_with_site_moments_is_refused(tmp_path: Path) -> None:
    atomistic = importlib.import_module("httk.atomistic")
    structure = atomistic.UnitcellStructure(
        [[3, 0, 0], [0, 3, 0], [0, 0, 3]],
        [[0, 0, 0]],
        species_at_sites=["Fe"],
        site_moments=atomistic.CollinearSiteMoments([2]),
    )
    package = _jobflow_package(tmp_path / "moments-package", "", inputs='[workflow.inputs.structure]\n')
    workspace = Workspace.initialize(tmp_path / "workspace")
    with pytest.raises(ValueError, match="site moments.*magmom"):
        new_job(workspace, package, inputs={"structure": structure})

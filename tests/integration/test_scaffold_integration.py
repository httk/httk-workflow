"""The ``test_scaffold`` tests that need *httk-atomistic*."""

import json
from pathlib import Path

import httk.atomistic
import httk.core
import pytest
from test_scaffold import _POSCAR, _context, structure, workspace  # noqa: F401  (fixtures)

from conftest import register_ws
from httk.workflow import Workspace
from httk.workflow.scaffold import JOB_SCAFFOLD_FORMAT
from httk.workflow.workflow_cli import command

pytestmark = pytest.mark.usefixtures("relax_workflow")


def test_the_command_scaffolds_a_whole_structure_directory(
    tmp_path: Path,
    workspace: Workspace,  # noqa: F811
    capsys: pytest.CaptureFixture[str],
) -> None:
    ws_name = register_ws(_context(tmp_path), workspace.root, "cli-workspace")
    directory = tmp_path / "structures"
    directory.mkdir()
    for name in ("a.vasp", "b.vasp"):
        (directory / name).write_text(_POSCAR, encoding="utf-8")
    assert (
        command(
            [
                "job",
                "new",
                "--workspace",
                ws_name,
                "test-relax",
                "--input-from",
                "structure",
                str(directory),
                "--json",
            ],
            _context(tmp_path),
        )
        == 0
    )
    reports = json.loads(capsys.readouterr().out)
    assert [report["tag"] for report in reports] == ["a", "b"]
    assert {report["format"] for report in reports} == {JOB_SCAFFOLD_FORMAT}
    assert {report["workflow"]["id"] for report in reports} == {"local:tests.relax"}


def test_parameter_from_single_structure_file(
    tmp_path: Path,
    workspace: Workspace,  # noqa: F811
    structure: Path,  # noqa: F811
    capsys: pytest.CaptureFixture[str],
) -> None:
    name = register_ws(_context(tmp_path), workspace.root, "parameter-cli")
    assert (
        command(
            [
                "job",
                "new",
                "--workspace",
                name,
                "test-relax",
                "--input-from",
                "structure",
                str(structure),
                "--json",
            ],
            _context(tmp_path),
        )
        == 0
    )
    report = json.loads(capsys.readouterr().out)[0]
    assert report["tag"] == "poscar"
    assert (Path(report["payload_path"]) / "files" / "POSCAR").is_file()


def test_parameter_from_cif_is_written_as_a_poscar_when_domain_plugins_are_available(
    tmp_path: Path,
    workspace: Workspace,  # noqa: F811
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert httk.core.has_writer_for("POSCAR")
    cif = tmp_path / "silicon.cif"
    cif.write_text(
        "data_si\n"
        "_cell_length_a 2\n_cell_length_b 2\n_cell_length_c 2\n"
        "_symmetry_space_group_name_h-m 'P 1'\n"
        "_cell_angle_alpha 90\n_cell_angle_beta 90\n_cell_angle_gamma 90\n"
        "loop_\n_space_group_symop_operation_xyz\n'x,y,z'\n"
        "loop_\n_atom_site_label\n_atom_site_type_symbol\n"
        "_atom_site_fract_x\n_atom_site_fract_y\n_atom_site_fract_z\n"
        "Si1 Si 0 0 0\n",
        encoding="utf-8",
    )
    register_ws(_context(tmp_path), workspace.root, "cif")
    assert (
        command(
            [
                "job",
                "new",
                "--workspace",
                "cif",
                "test-relax",
                "--input-from",
                "structure",
                str(cif),
                "--json",
            ],
            _context(tmp_path),
        )
        == 0
    )
    report = json.loads(capsys.readouterr().out)[0]
    poscar = Path(report["payload_path"]) / "files" / "POSCAR"
    assert poscar.is_file()
    assert httk.core.load(str(poscar)) is not None

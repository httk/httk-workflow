"""CLI coverage for directory workflow packages."""

import json
from pathlib import Path

import pytest
from httk.core.cli import CLIContext

from conftest import fake_remote, register_ws
from httk.workflow import TaskManager, Workspace, _kernel, _store, job_records, scaffold
from httk.workflow.packages import load_workflow_package
from httk.workflow.projects import initialize_project
from httk.workflow.scaffold import new_job
from httk.workflow.workflow_cli import command
from test_workflow_packages import _MANIFEST, _package

_POSCAR = """silicon
1.0
2.0 0.0 0.0
0.0 2.0 0.0
0.0 0.0 2.0
Si
2
Direct
0.0000000000 0.0000000000 0.0000000000
0.5000000000 0.5000000000 0.5000000000
"""

_SUCCESS_RUNNER = """#!/usr/bin/env python3
import json
import os
from pathlib import Path

context = json.loads(os.environ["HTTK_WORKFLOW_CONTEXT"])
control = Path(os.environ["HTTK_WORKFLOW_CONTROL_DIR"])
temporary = control / "outcome.tmp.package"
temporary.mkdir()
(temporary / "outcome.json").write_text(json.dumps({
    "format": "httk-workflow-outcome",
    "format_version": 2,
    "job_id": context["job_id"],
    "activation_id": context["activation_id"],
    "attempt_id": context["attempt_id"],
    "action": "succeed",
}))
os.rename(temporary, control / "outcome.ready")
"""


def test_workflow_describe_reports_manifest_step_drift(tmp_path: Path, capsys) -> None:
    src = str(Path(__file__).parents[1] / "src")
    manifest = _MANIFEST.replace("tests.package", "tests.drift").replace(
        'steps = ["start"]', 'steps = ["start", "gone"]'
    )
    package = _package(tmp_path / "drift", manifest)
    # A native runner entry that actually implements only 'start' — so its
    # --describe disagrees with the manifest's declared ["start", "gone"].
    (package / "run").write_text(
        "#!/usr/bin/env python3\n"
        f"import sys\nsys.path.insert(0, {src!r})\n"
        "from httk.workflow import Runner\n"
        "run = Runner('tests.drift')\n"
        "@run.step\n"
        "def start(a):\n    a.succeed()\n"
        "raise SystemExit(run.main())\n",
        encoding="utf-8",
    )
    (package / "run").chmod(0o755)
    context = _context(tmp_path)
    assert command(["show", str(package)], context) == 0
    out = capsys.readouterr().out
    assert "WARNING: step drift" in out and "gone" in out

    assert command(["show", "--json", str(package)], context) == 0
    described = json.loads(capsys.readouterr().out)[0]
    assert "gone" in described["manifest_step_drift"]


def _cli_package(root: Path) -> Path:
    manifest = _MANIFEST.replace("tests.package", "tests.cli.package").replace("test-package", "cli-package")
    manifest += '\n[workflow.postprocess.report]\nfile = "scripts/report.sh"\ndescription = "write a report"\n'
    package = _package(root, manifest)
    scripts = package / "scripts"
    scripts.mkdir()
    (scripts / "report.sh").write_text("#!/bin/sh\n", encoding="utf-8")
    return package.resolve()


def _context(tmp_path: Path) -> CLIContext:
    return CLIContext("httk", tmp_path)


def _workspace(tmp_path: Path, context: CLIContext) -> str:
    root = tmp_path / "workspace"
    Workspace.initialize(root)
    return register_ws(context, root, "cli")


def test_job_new_accepts_workflow_dir_and_batches_parameter_sources(tmp_path: Path, capsys) -> None:
    pytest.importorskip("httk.atomistic")
    context = _context(tmp_path)
    workspace = _workspace(tmp_path, context)
    package = _cli_package(tmp_path / "package")
    structures = tmp_path / "structures"
    structures.mkdir()
    for name in ("one.vasp", "two.vasp"):
        (structures / name).write_text(_POSCAR, encoding="utf-8")

    assert (
        command(
            [
                "job",
                "new",
                "--workspace",
                workspace,
                "--install",
                str(package),
                "--input-from",
                "structure",
                str(structures),
                "--parameter",
                "kpoint_density=30.0",
                "--placement",
                "project/screening",
                "--json",
            ],
            context,
        )
        == 0
    )
    reports = json.loads(capsys.readouterr().out)
    assert len(reports) == 2
    for report in reports:
        assert report["workflow"] == {"id": "local:tests.cli.package", "name": "tests.cli.package"}
        assert report["placement"] == "project/screening"
        job = json.loads((Path(report["payload_path"]) / "job.json").read_text(encoding="utf-8"))
        # The declared 'label' default is applied for the name nobody supplied,
        # and the undeclared 'kpoint_density' is kept (it only warns on stderr).
        assert job["parameters"] == {"kpoint_density": 30.0, "label": "test"}


def test_job_new_batch_reconciles_structure_names_and_reports_skips_and_count(tmp_path: Path, capsys) -> None:
    pytest.importorskip("httk.atomistic")
    context = _context(tmp_path)
    workspace = _workspace(tmp_path, context)
    package = _cli_package(tmp_path / "package")
    structures = tmp_path / "structures"
    structures.mkdir()
    # POSCAR.Si2O registers no reader of its own but is a structure name, so the
    # scanner keeps it and reads it as POSCAR — matching the SDK's structure_files.
    (structures / "POSCAR.Si2O").write_text(_POSCAR, encoding="utf-8")
    (structures / "mp-1.vasp").write_text(_POSCAR, encoding="utf-8")
    for index in range(7):
        (structures / f"notes-{index}.txt").write_text("skip me", encoding="utf-8")

    assert (
        command(
            [
                "job",
                "new",
                "--workspace",
                workspace,
                "--install",
                str(package),
                "--input-from",
                "structure",
                str(structures),
            ],
            context,
        )
        == 0
    )
    captured = capsys.readouterr()
    # Two jobs were submitted, one per structure the reconciled scanner kept.
    assert len(captured.out.splitlines()) == 2
    # One skip note names the unreadable files, truncated with a (+K more) tail.
    assert "skipped 7 of 9 files in" in captured.err
    assert "notes-0.txt" in captured.err and "(+2 more)" in captured.err
    # And one submission count closes the batch.
    assert "submitted 2 jobs" in captured.err


def test_job_new_batch_tag_prefixes_each_derived_tag(tmp_path: Path, capsys) -> None:
    pytest.importorskip("httk.atomistic")
    context = _context(tmp_path)
    workspace = _workspace(tmp_path, context)
    package = _cli_package(tmp_path / "package")
    structures = tmp_path / "structures"
    structures.mkdir()
    (structures / "POSCAR.Si2O").write_text(_POSCAR, encoding="utf-8")
    (structures / "mp-1.vasp").write_text(_POSCAR, encoding="utf-8")

    assert (
        command(
            [
                "job",
                "new",
                "--workspace",
                workspace,
                "--install",
                str(package),
                "--tag",
                "run7",
                "--input-from",
                "structure",
                str(structures),
            ],
            context,
        )
        == 0
    )
    keys = [line.split("\t")[0] for line in capsys.readouterr().out.splitlines()]
    # --tag prefixes each derived structure tag rather than replacing it.
    assert keys and all("run7-" in key for key in keys)


def test_job_new_batch_tag_prefix_stays_within_the_tag_syntax(tmp_path: Path, capsys) -> None:
    pytest.importorskip("httk.atomistic")
    context = _context(tmp_path)
    workspace = _workspace(tmp_path, context)
    package = _cli_package(tmp_path / "package")
    structures = tmp_path / "structures"
    structures.mkdir()
    # A near-cap derived tag and a prefix ending in '-' would otherwise compose an
    # over-long tag or a forbidden '--'; re-sanitizing lands both jobs instead of
    # dying partway with an untaught FormatError.
    (structures / (("x" * 48) + ".vasp")).write_text(_POSCAR, encoding="utf-8")
    (structures / "mp-1.vasp").write_text(_POSCAR, encoding="utf-8")

    assert (
        command(
            [
                "job",
                "new",
                "--workspace",
                workspace,
                "--install",
                str(package),
                "--tag",
                "run-",
                "--input-from",
                "structure",
                str(structures),
            ],
            context,
        )
        == 0
    )
    keys = [line.split("\t")[0] for line in capsys.readouterr().out.splitlines()]
    assert len(keys) == 2
    for key in keys:
        tag = key.rsplit("--", 1)[0]
        assert "--" not in tag and 0 < len(tag) <= 48


_CIF = """data_NaCl
_cell_length_a 5.64
_cell_length_b 5.64
_cell_length_c 5.64
_cell_angle_alpha 90
_cell_angle_beta 90
_cell_angle_gamma 90
_symmetry_space_group_name_H-M 'P 1'
loop_
_symmetry_equiv_pos_as_xyz
x,y,z
loop_
_atom_site_label
_atom_site_type_symbol
_atom_site_fract_x
_atom_site_fract_y
_atom_site_fract_z
Na1 Na 0 0 0
Cl1 Cl 0.5 0.5 0.5
"""


def test_job_new_input_converts_a_structure_to_its_destination_format(tmp_path: Path, capsys) -> None:
    pytest.importorskip("httk.atomistic")
    from httk.atomistic import UnitcellStructureView  # pyright: ignore[reportMissingImports]
    from httk.core import load

    context = _context(tmp_path)
    workspace = _workspace(tmp_path, context)
    argv = ["job", "new", "--workspace", workspace, "--install", str(_cli_package(tmp_path / "package"))]
    (tmp_path / "NaCl.cif").write_text(_CIF, encoding="utf-8")
    (tmp_path / "Si.vasp").write_text(_POSCAR, encoding="utf-8")
    (tmp_path / "two.cif").write_text(_CIF + _CIF.replace("data_NaCl", "data_other"), encoding="utf-8")
    assert command([*argv, "--input", f"structure={tmp_path / 'NaCl.cif'}", "--tag", "cif"], context) == 0
    assert command([*argv, "--input", f"structure={tmp_path / 'Si.vasp'}", "--tag", "same"], context) == 0
    jobs = tmp_path / "workspace" / "jobs"
    # A CIF given for the POSCAR destination is converted, never copied: it loads back to the same structure.
    written = next(jobs.rglob("cif--*")) / "files" / "POSCAR"
    given, staged = UnitcellStructureView(load(str(tmp_path / "NaCl.cif"))), UnitcellStructureView(load(str(written)))
    assert (given.cell, given.sites) == (staged.cell, staged.sites)
    assert [s.chemical_symbols for s in given.species] == [s.chemical_symbols for s in staged.species]
    # A file already in the destination's format is copied byte for byte.
    assert (next(jobs.rglob("same--*")) / "files" / "POSCAR").read_text(encoding="utf-8") == _POSCAR
    # A structure that cannot be converted is refused, not copied.
    capsys.readouterr()
    assert command([*argv, "--input", f"structure={tmp_path / 'two.cif'}", "--tag", "two"], context) == 2
    err = capsys.readouterr().err
    assert "is not in the format of its destination 'POSCAR' and cannot be converted" in err and "2 structures" in err
    assert not list(jobs.rglob("two--*"))


_MCIF = """data_cartesian
_cell_length_a 2
_cell_length_b 3
_cell_length_c 4
_cell_angle_alpha 90
_cell_angle_beta 90
_cell_angle_gamma 90
loop_
_atom_site_label
_atom_site_type_symbol
_atom_site_fract_x
_atom_site_fract_y
_atom_site_fract_z
Fe1 Fe 0 0 0
loop_
_atom_site_moment.label
_atom_site_moment.Cartn_x
_atom_site_moment.Cartn_y
_atom_site_moment.Cartn_z
Fe1 1 2 3
loop_
_space_group_symop_magn_operation.xyz
x,y,z,+1
"""


def test_job_new_input_recompresses_bytes_and_refuses_what_the_destination_cannot_hold(tmp_path: Path, capsys) -> None:
    pytest.importorskip("httk.atomistic")
    import gzip

    import httk.core
    from httk.atomistic import (  # pyright: ignore[reportMissingImports]
        Cell,
        Sites,
        Species,
        Trajectory,
        UnitcellStructure,
    )

    from httk.workflow.scaffold import _structure_format

    # One name rule: CONTCAR.* is a POSCAR, an archive never is.
    assert _structure_format("CONTCAR.relaxed") == ("vasp-poscar", None)
    assert _structure_format("POSCAR.tar.gz") == (None, "gzip")
    context = _context(tmp_path)
    workspace = _workspace(tmp_path, context)
    argv = ["job", "new", "--workspace", workspace, "--install", str(_cli_package(tmp_path / "package"))]
    jobs = tmp_path / "workspace" / "jobs"
    # The same format, compressed: the bytes are decompressed, never loaded, so selective dynamics stays.
    selective = _POSCAR.replace("Direct\n", "Selective dynamics\nDirect\n").replace("0000\n", "0000 T T F\n")
    (tmp_path / "POSCAR.gz").write_bytes(gzip.compress(selective.encode()))
    assert command([*argv, "--input", f"structure={tmp_path / 'POSCAR.gz'}", "--tag", "gz"], context) == 0
    assert (next(jobs.rglob("gz--*")) / "files" / "POSCAR").read_text(encoding="utf-8") == selective

    charged = _CIF.replace("Na1 Na ", "Na1 Na1+ ").replace("Cl1 Cl ", "Cl1 Cl1- ")
    (tmp_path / "charged.cif").write_text(charged, encoding="utf-8")
    (tmp_path / "moments.mcif").write_text(_MCIF, encoding="utf-8")
    frame = UnitcellStructure(
        Cell([[2, 0, 0], [0, 2, 0], [0, 0, 2]]), Sites([[0, 0, 0]]), [Species.from_object("Al")], ["Al"]
    )
    httk.core.save(Trajectory([frame, frame], {}, []), tmp_path / "traj.jsonl")
    for given, reason in (("charged.cif", "charges"), ("moments.mcif", "site moments"), ("traj.jsonl", "Trajectory")):
        capsys.readouterr()
        assert command([*argv, "--input", f"structure={tmp_path / given}", "--tag", "refused"], context) == 2
        err = capsys.readouterr().err
        assert "is not in the format of its destination 'POSCAR' and cannot be converted" in err, err
        assert reason in err and "Traceback" not in err, err
    assert not list(jobs.rglob("refused--*"))


def test_job_new_batch_reports_partial_progress_before_failing(tmp_path: Path, capsys) -> None:
    pytest.importorskip("httk.atomistic")
    context = _context(tmp_path)
    workspace = _workspace(tmp_path, context)
    package = _cli_package(tmp_path / "package")
    structures = tmp_path / "structures"
    structures.mkdir()
    (structures / "one.vasp").write_text(_POSCAR, encoding="utf-8")
    (structures / "two.vasp").write_text(_POSCAR, encoding="utf-8")

    # A shared, undeclared input makes every item fail as the batch streams.
    assert (
        command(
            [
                "job",
                "new",
                "--workspace",
                workspace,
                "--install",
                str(package),
                "--input",
                "bad=1",
                "--input-from",
                "structure",
                str(structures),
            ],
            context,
        )
        == 2
    )
    assert "of 2 jobs before failing" in capsys.readouterr().err


@pytest.mark.usefixtures("relax_workflow")
def test_job_new_accepts_a_package_directory_and_rejects_workflow_selection_errors(tmp_path: Path, capsys) -> None:
    context = _context(tmp_path)
    workspace = _workspace(tmp_path, context)
    package = _cli_package(tmp_path / "package")
    structure = tmp_path / "POSCAR"
    structure.write_text(_POSCAR, encoding="utf-8")

    assert (
        command(
            [
                "job",
                "new",
                "--workspace",
                workspace,
                "--install",
                str(package),
                "--input",
                f"structure={structure}",
            ],
            context,
        )
        == 0
    )
    assert (
        command(
            ["job", "new", "--workspace", workspace, "test-relax", str(package)],
            context,
        )
        == 2
    )
    assert "unrecognized arguments" in capsys.readouterr().err
    assert command(["job", "new", "--workspace", workspace], context) == 2
    assert "give the workflow as SOURCE" in capsys.readouterr().err

    # A directory without httk_workflow.toml is read as a workflow name, as workflow install reads it.
    empty = tmp_path / "not-a-package"
    empty.mkdir()
    assert command(["job", "new", "--workspace", workspace, str(empty)], context) == 2
    assert "is not installed in the workspace" in capsys.readouterr().err


def test_workflow_describe_is_read_only_and_resolves_id_alias_and_directory(tmp_path: Path, capsys) -> None:
    context = _context(tmp_path)
    package = _cli_package(tmp_path / "package")
    before = tmp_path / "describe-workspace"
    assert command(["show", str(package)], context) == 0
    text = capsys.readouterr().out
    assert "workflow: tests.cli.package" in text
    assert "source: directory" in text
    assert "* start" in text
    assert "inputs:" in text and "initial_structure" in text
    assert "parameters:" in text and "label" in text
    assert "outputs:" in text and "relaxed_structure" in text
    assert "postprocess scripts:" in text and "report: scripts/report.sh — write a report" in text
    assert "generated from manifest" in text
    assert "instantiate hook: yes (instantiate.py)" in text
    assert "collect hook: yes (collect.py), kind=python" in text
    assert not before.exists()

    assert command(["show", "--json", str(package)], context) == 0
    directory = json.loads(capsys.readouterr().out)[0]
    assert directory["build"] == {"present": False}
    assert directory["hooks"] == {
        "instantiate": {"present": True, "file": "instantiate.py", "kind": "python", "packaged": False},
        "collect": {"present": True, "file": "collect.py", "kind": "python", "packaged": False},
    }
    assert directory["postprocess"] == {
        "report": {"file": "scripts/report.sh", "description": "write a report", "outputs": None}
    }

    provider = load_workflow_package(package)
    try:
        assert command(["show", "--json", "tests.cli.package"], context) == 0
        by_id = json.loads(capsys.readouterr().out)[0]
        assert by_id["format"] == "httk-workflow-workflow-description"
        assert by_id["format_version"] == 2
        assert by_id["source"]["kind"] == "registered-directory"
        assert by_id["workflow"] == provider.workflow_id

        assert command(["show", "--json", "cli-package"], context) == 0
        by_alias = json.loads(capsys.readouterr().out)[0]
        assert by_alias["workflow"] == "tests.cli.package"
    finally:
        scaffold._WORKFLOW_PROVIDERS.pop(provider.workflow_id, None)


def test_workflow_describe_reports_build_registration(tmp_path: Path, capsys) -> None:
    package = _package(
        tmp_path / "build",
        _MANIFEST
        + '\n[workflow.build]\ncommand = "python build.py"\nplatform = "linux x86_64"\nartifacts = ["build"]\n',
    )
    context = _context(tmp_path)
    assert command(["show", "--json", str(package)], context) == 0
    described = json.loads(capsys.readouterr().out)[0]
    assert described["build"] == {
        "present": True,
        "command": "python build.py",
        "platform": "linux x86_64",
        "artifacts": ["build"],
    }
    assert command(["show", str(package)], context) == 0
    assert "build: yes" in capsys.readouterr().out


def test_workflow_describe_renders_time_resources_as_durations(tmp_path: Path, capsys) -> None:
    package = _package(
        tmp_path / "timed",
        _MANIFEST
        + '\n[workflow.resources]\nmaxtime = "1-0"\nprocs = 4\n'
        + '\n[workflow.steps.start.resources]\nmaxtime = "90"\n',
    )
    context = _context(tmp_path)
    assert command(["show", "--json", str(package)], context) == 0
    described = json.loads(capsys.readouterr().out)[0]
    assert described["resources"] == {"maxtime": 86400, "procs": 4}
    assert described["step_resources"] == {"start": {"maxtime": 5400}}
    assert command(["show", str(package)], context) == 0
    text = capsys.readouterr().out
    assert 'resources: {"maxtime": "1-00:00:00", "procs": 4}' in text
    assert 'step_resources: {"start": {"maxtime": "01:30:00"}}' in text


@pytest.mark.usefixtures("relax_workflow")
def test_workflow_describe_reports_packaged_and_missing_hooks_honestly(tmp_path: Path, capsys) -> None:
    context = _context(tmp_path)
    assert command(["show", "--json", "test-relax"], context) == 0
    packaged = json.loads(capsys.readouterr().out)[0]
    assert packaged["hooks"]["collect"] == {"present": True, "file": None, "kind": None, "packaged": True}
    assert packaged["hooks"]["instantiate"] == {"present": False, "file": None, "kind": None, "packaged": True}
    assert packaged["inputs"]["structure"]["role"] == "initial_structure"
    assert packaged["inputs"]["structure"]["entry_type"] == "structures"
    assert packaged["postprocess"] == {
        "report": {"file": "scripts/report", "description": "write a report", "outputs": None}
    }
    assert command(["show", "test-relax"], context) == 0
    described = capsys.readouterr().out
    assert "report: scripts/report" in described

    no_hooks = _package(
        tmp_path / "no-hooks",
        _MANIFEST.replace('[workflow.instantiate]\nfile = "instantiate.py"\n\n', "").replace(
            '[workflow.collect]\nfile = "collect.py"\n\n', ""
        ),
    )
    assert command(["show", "--json", str(no_hooks)], context) == 0
    directory = json.loads(capsys.readouterr().out)[0]
    assert directory["hooks"] == {
        "instantiate": {"present": False, "file": None, "kind": None, "packaged": False},
        "collect": {"present": False, "file": None, "kind": None, "packaged": False},
    }
    assert directory["postprocess"] == {}
    assert command(["show", str(no_hooks)], context) == 0
    assert "postprocess scripts:\n  -" in capsys.readouterr().out


def test_workflow_describe_renders_environment(tmp_path: Path, capsys) -> None:
    package = _package(
        tmp_path / "describe-environment",
        _MANIFEST
        + '\n[workflow.environment.command]\ntype = "string"\nsetting = "tool.command"\ndefault = "echo"\ndescription = "The command."\n',
    )
    context = _context(tmp_path)
    assert load_workflow_package(package, register=False).environment
    assert command(["show", str(package)], context) == 0
    output = capsys.readouterr().out
    assert "environment:" in output
    assert "command: type=string, setting=tool.command, default=echo, description=The command." in output
    assert "\nsettings: tool.command\noutputs:" in output
    assert command(["show", "--json", str(package)], context) == 0
    (description,) = json.loads(capsys.readouterr().out)
    assert description["settings"] == ["tool.command"]


def test_directory_package_runs_and_job_records_retain_the_tree_pin(tmp_path: Path) -> None:
    package = _cli_package(tmp_path / "package")
    (package / "run").write_text(_SUCCESS_RUNNER, encoding="utf-8")
    (package / "run").chmod(0o755)
    structure = tmp_path / "POSCAR"
    structure.write_text(_POSCAR, encoding="utf-8")
    workspace = Workspace.initialize(tmp_path / "workspace")
    job = new_job(workspace, package, inputs={"structure": structure}, install=True)

    with TaskManager(workspace, heartbeat_interval=0.01) as manager:
        manager.run_until_idle(timeout=120.0)

    records = list(job_records(workspace))
    assert len(records) == 1
    record = records[0]
    assert record.job_id == job.job_id
    assert record.job["workflow"] == "local:tests.cli.package"
    # The run pins the installed tree it ran, the sources-only digest of the package.
    assert record.runner_provenance == {
        "id": "local:tests.cli.package",
        "tree_sha256": _store.source_digest(package),
        "source": "installed",
        "workflow_present": False,
    }


def test_workflow_dir_install_reinstalls_an_edited_package_only(tmp_path: Path) -> None:
    package = _cli_package(tmp_path / "package")
    workspace = Workspace.initialize(tmp_path / "workspace")

    def installed() -> _store.Installed:
        with _kernel.register_owner(workspace, kind="cli", label="t", allocation=None, advertised={}) as owner:
            return scaffold._installed(workspace, package, owner=owner, install=True, step=None)

    # .git is never installed, so it never counts as an edit (a symlink in it neither).
    (package / ".git").mkdir()
    (package / ".git" / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
    (package / ".git" / "link").symlink_to("HEAD")
    first = installed()
    assert installed().record == first.record  # unchanged: reused, not installed again
    (package / "run").write_text(_SUCCESS_RUNNER, encoding="utf-8")
    edited = installed()
    assert edited.id == first.id and edited.record["tree_sha256"] == _store.source_digest(package)
    assert edited.record["tree_sha256"] != first.record["tree_sha256"]
    assert (edited.package / "run").read_text(encoding="utf-8") == _SUCCESS_RUNNER


def _compiled_cli_package(root: Path, *, build_command: str = "./build.sh") -> Path:
    package = _package(
        root,
        _MANIFEST + f'\n[workflow.build]\ncommand = "{build_command}"\nartifacts = ["out"]\n',
    )
    (package / "build.sh").write_text(
        "#!/bin/sh\nmkdir -p out\nprintf compiler-output\nprintf artifact > out/result\n", encoding="utf-8"
    )
    (package / "build.sh").chmod(0o755)
    return package


def _installed(tmp_path: Path, context: CLIContext, package: Path, capsys, *options: str) -> str:
    """Register a workspace, install *package* into it through the CLI, and return the workspace name."""

    name = register_ws(context, Workspace.initialize(tmp_path / "workspace").root, "store")
    assert command(["install", "--workspace", name, *options, str(package)], context) == 0
    capsys.readouterr()
    return name


def test_workflow_build_registers_and_lists_an_installed_package(tmp_path: Path, capsys) -> None:
    context = _context(tmp_path)
    name = _installed(tmp_path, context, _compiled_cli_package(tmp_path / "package"), capsys, "--no-build")

    assert command(["build", "--workspace", name, "--list"], context) == 0
    assert capsys.readouterr().out == ""
    assert command(["build", "--workspace", name, "tests.package"], context) == 0
    out = capsys.readouterr().out
    assert "local:tests.package:" in out and "platform probe" in out and "tag=any" in out
    assert command(["build", "--workspace", name, "--list"], context) == 0
    assert capsys.readouterr().out.startswith("local:tests.package\tany\t")


def test_workflow_build_refuses_uninstalled_and_buildless_workflows_and_reports_failures(
    tmp_path: Path, capsys
) -> None:
    context = _context(tmp_path)
    name = _installed(tmp_path, context, _package(tmp_path / "buildless"), capsys)
    assert command(["build", "--workspace", name, "tests.package"], context) == 1
    assert "[workflow.build]" in capsys.readouterr().err
    assert command(["build", "--workspace", name, str(tmp_path / "buildless")], context) == 1
    assert "is not installed" in capsys.readouterr().err

    failed = _compiled_cli_package(tmp_path / "failed", build_command="./missing.sh")
    failed_manifest = (
        (failed / "httk_workflow.toml").read_text(encoding="utf-8").replace("tests.package", "tests.failed")
    )
    (failed / "httk_workflow.toml").write_text(failed_manifest, encoding="utf-8")
    assert command(["install", "--workspace", name, "--no-build", str(failed)], context) == 0
    capsys.readouterr()
    assert command(["build", "--workspace", name, "tests.failed"], context) == 1
    assert "missing.sh" in capsys.readouterr().err


def test_workflow_build_json_is_one_report(tmp_path: Path, capfd) -> None:
    context = _context(tmp_path)
    name = _installed(tmp_path, context, _compiled_cli_package(tmp_path / "package-json"), capfd, "--no-build")
    assert command(["build", "--workspace", name, "--json", "tests.package"], context) == 0
    captured = capfd.readouterr()
    (report,) = json.loads(captured.out)
    assert report["platform_tag"] == "any" and report["workflow"] == "local:tests.package"
    assert "compiler-output" in captured.err


def test_workflow_install_list_show_and_uninstall_a_workspace_store(tmp_path: Path, capfd) -> None:
    context = _context(tmp_path)
    workspace = Workspace.initialize(tmp_path / "workspace")
    name = register_ws(context, workspace.root, "store")
    package = _compiled_cli_package(tmp_path / "package")

    assert command(["install", "--workspace", name, "--json", str(package)], context) == 0
    captured = capfd.readouterr()
    (row,) = json.loads(captured.out)  # the build's output went to stderr
    assert "compiler-output" in captured.err
    assert row["id"] == "local:tests.package" and row["builds"] == ["any"]
    assert row["source"] == str(package.resolve()) and row["tree_sha256"] == _store.source_digest(package)

    assert command(["list", "--workspace", name], context) == 0
    assert capfd.readouterr().out == f"local:tests.package\ttests.package\t{package.resolve()}\n"
    assert command(["show", "--workspace", name, "--json", "tests.package"], context) == 0
    (described,) = json.loads(capfd.readouterr().out)
    assert described["workflow"] == "local:tests.package" and described["source"]["kind"] == "workspace"
    assert described["source"]["id"] == "local:tests.package" and described["build"]["present"] is True
    assert (described["described_from"], described["workspace"]) == ("workspace", name)
    assert command(["show", "--workspace", name, "tests.package"], context) == 0
    shown = capfd.readouterr().out
    assert shown.startswith(f"tests.package:\ndescribed from: workspace {name}\n")
    assert "source: workspace installation local:tests.package" in shown
    # What the workspace does not hold is described as this machine resolves it.
    assert command(["show", "--workspace", name, "tests.missing"], context) == 1
    assert "tests.missing" in capfd.readouterr().err

    job = new_job(workspace, "tests.package", inputs={"structure": tmp_path / "package" / "run"})
    assert command(["uninstall", "--workspace", name, "--check", "tests.package"], context) == 0
    captured = capfd.readouterr()
    assert f"unfinished job {job.job_key} uses local:tests.package" in captured.err
    assert captured.out == "local:tests.package\ttests.package\n"
    assert command(["list", "--workspace", name, "--json"], context) == 0
    assert json.loads(capfd.readouterr().out) == []
    assert command(["uninstall", "--workspace", name, "tests.package"], context) == 1
    assert "is not installed" in capfd.readouterr().err


def test_workflow_install_over_an_id_unfinished_jobs_use_warns_and_installs(tmp_path: Path, capfd) -> None:
    context = _context(tmp_path)
    package = _package(tmp_path / "package", _MANIFEST)
    name = _installed(tmp_path, context, package, capfd)
    assert "warning:" not in capfd.readouterr().err  # a first install warns about nothing
    job = new_job(Workspace(tmp_path / "workspace"), "tests.package", inputs={"structure": package / "run"})
    (package / "run").write_text((package / "run").read_text(encoding="utf-8") + "\n# changed\n", encoding="utf-8")

    assert command(["install", "--workspace", name, str(package)], context) == 0
    captured = capfd.readouterr()
    assert (
        f"warning: reinstalling local:tests.package while 1 unfinished jobs use it: {job.job_key}; running "
        "attempts lose the old tree and later steps run the new one"
    ) in captured.err
    installed = _store.lookup(Workspace(tmp_path / "workspace"), "local:tests.package")
    assert installed is not None and installed.record["tree_sha256"] == _store.source_digest(package)


def test_workflow_install_refuses_a_sealed_workspace(tmp_path: Path, capsys, monkeypatch: pytest.MonkeyPatch) -> None:
    from httk.workflow.workflow_cli import _common

    context = _context(tmp_path)
    name = register_ws(context, Workspace.initialize(tmp_path / "workspace").root, "sealed")

    def sealed(_workspace: Workspace) -> None:
        raise RuntimeError("the workspace is sealed; `httk workspace unseal` it first")

    monkeypatch.setattr(_common, "require_cli_modifiable", sealed)
    assert command(["install", "--workspace", name, str(_package(tmp_path / "package"))], context) == 2
    assert "the workspace is sealed" in capsys.readouterr().err


def test_workflow_install_on_a_remote_workspace_pushes_the_package_and_installs_it_there(
    tmp_path: Path, remote, capsys
) -> None:
    project = tmp_path / "project"
    initialize_project(project, name="remote-install")
    fake_remote(project)
    workspace = Workspace.initialize(remote.root / "runs" / "workspace")
    context = _context(project)
    register_ws(context, workspace.root, "station")
    package = _package(tmp_path / "package")

    assert command(["install", "--workspace", "cluster:station", str(package)], context) == 0
    assert capsys.readouterr().out == "local:tests.package\ttests.package\n"
    (installed,) = _store.list_installed(workspace)
    assert installed.id == "local:tests.package"
    # The pushed copy is consumed by the far side's install.
    assert not list((workspace.control / "tmp").glob("push.*"))
    assert command(["list", "--workspace", "cluster:station", "--json"], context) == 0
    assert [row["id"] for row in json.loads(capsys.readouterr().out)] == ["local:tests.package"]
    assert command(["uninstall", "--workspace", "cluster:station", "tests.package"], context) == 0
    assert _store.list_installed(workspace) == []

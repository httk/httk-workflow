"""The ``test_workflow_cli_packages`` tests that need *httk-atomistic*."""

import json
from pathlib import Path

import httk.atomistic  # noqa: F401
from test_workflow_cli_packages import _CIF, _MCIF, _POSCAR, _cli_package, _context, _workspace

from httk.workflow.workflow_cli import command


def test_job_new_accepts_workflow_dir_and_batches_parameter_sources(tmp_path: Path, capsys) -> None:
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


def test_job_new_input_converts_a_structure_to_its_destination_format(tmp_path: Path, capsys) -> None:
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


def test_job_new_input_recompresses_bytes_and_refuses_what_the_destination_cannot_hold(tmp_path: Path, capsys) -> None:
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

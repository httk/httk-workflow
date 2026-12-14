"""The ``test_examples`` tests that need *httk-atomistic*, *httk-store*."""

import json
import re
import sys
from pathlib import Path

import httk.atomistic
import httk.store  # noqa: F401
from test_examples import (  # noqa: F401  (fixtures)
    _QUICKSTART,
    _RELAX_URI,
    _WORKFLOWS_VASP,
    _assert_pinned_relax,
    _documented_commands,
    _environment,
    _finished,
    _output,
    _output_text,
    _point_examples_at,
    _run,
    _workflows_vasp,
    console_scripts,
    work,
)


def test_the_documented_quickstart_commands_produce_a_finished_relaxation(
    work: Path,  # noqa: F811
    console_scripts: Path,  # noqa: F811
) -> None:
    prefix = _workflows_vasp()
    commands = [line.replace(" --remote local", "") for line in _documented_commands(_QUICKSTART)]

    # The page really is eight commands, including identity and workspace setup.
    assert sum(1 for line in commands if line.startswith("httk")) == 8
    assert 'httk setup --name "Your Name" --email you@example.org' in commands
    assert "httk project init --name quickstart ." in commands
    assert any(line.startswith(f"httk job new '{_RELAX_URI}'") for line in commands)
    commands = [line.replace(_WORKFLOWS_VASP, prefix) for line in commands]

    completed = _run(
        ["bash", "-e", "-c", "\n".join(commands)],
        cwd=work,
        environment=_environment(console_scripts),
    )

    kind, payload, postprocess_svg = _finished(work / "workspace")
    assert kind == "succeeded"
    # The result lives once in the persistent workdir, with no data copy.
    assert not (payload / "data").exists()
    result = payload / "run"
    assert _output_text(result, "OUTCAR").startswith(" fake vasp")
    assert _output_text(result, "CONTCAR").splitlines()[0] == "relaxed by the mock vasp"
    assert _output(result, "INCAR").is_file() and _output(result, "KPOINTS").is_file()
    assert (payload / "files" / "POSCAR").read_text(encoding="utf-8").splitlines()[0] == "silicon"

    # And the last documented command printed one collected record and the sweep summary.
    # Earlier commands also print JSON (e.g. workspace set), so only the tail is the collect output.
    records = [json.loads(line) for line in completed.stdout.splitlines() if line.startswith("{") and line != "{"]
    assert len(records) >= 2
    records = records[-2:]
    assert records[0]["format"] == "httk-workflow-collected"
    _assert_pinned_relax(records[0]["workflow"], prefix)
    assert records[0]["missing_collector"] is None
    assert set(records[0]["outputs"]) == {"relaxed_structure", "total_energy"}
    assert records[0]["job_key"].startswith("silicon--")
    assert records[1]["format"] == "httk-workflow-collect-summary"
    assert records[1]["collected"] == 1 and records[1]["degraded"] == 0
    assert (work / "results.sqlite").is_file()
    # Postprocess output lives outside the (now sealable) payload.
    assert postprocess_svg.is_file()
    assert not postprocess_svg.is_relative_to(payload)


def test_the_quickstart_script_runs_the_same_path(work: Path, tmp_path: Path) -> None:  # noqa: F811
    prefix = _workflows_vasp()
    _point_examples_at(work, prefix)
    # No console scripts on PATH at all: the script's documented module fallback is
    # what runs, which is the form a checkout without an install uses.
    empty = tmp_path / "no-scripts"
    empty.mkdir()
    python3 = empty / "python3"
    python3.write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n', encoding="utf-8")
    python3.chmod(0o755)
    completed = _run(
        ["bash", str(work / "examples" / "quickstart.sh")],
        cwd=work,
        environment=_environment(empty),
    )

    kind, payload, postprocess_svg = _finished(work / "workspace")
    assert kind == "succeeded"
    assert not (payload / "data").exists()
    assert _output(payload / "run", "OUTCAR").is_file()
    assert (work / "results.sqlite").is_file()
    assert postprocess_svg.is_file()
    assert not postprocess_svg.is_relative_to(payload)
    workflows = re.findall(r'"workflow":"([^"]*)"', completed.stdout)
    assert workflows
    for workflow in workflows:
        _assert_pinned_relax(workflow, prefix)


def test_the_python_api_tour_runs(work: Path, tmp_path: Path) -> None:  # noqa: F811
    prefix = _workflows_vasp()
    _point_examples_at(work, prefix)
    empty = tmp_path / "no-scripts"
    empty.mkdir()
    completed = _run(
        [sys.executable, str(work / "examples" / "example.py")],
        cwd=work,
        environment=_environment(empty),
    )

    kind, payload, _svg = _finished(work / "example-workflow-workspace")
    assert kind == "succeeded"
    assert not (payload / "data").exists()
    assert _output(payload / "run", "CONTCAR").is_file()
    lines = completed.stdout.splitlines()
    assert lines[0].startswith("workspace ")
    succeeded = [line for line in lines if line.startswith("succeeded silicon--")]
    assert len(succeeded) == 1
    _assert_pinned_relax(succeeded[0].rsplit("(", 1)[1].rstrip(")"), prefix)
    assert "  workdir OUTCAR" in lines or "  workdir OUTCAR.zst" in lines

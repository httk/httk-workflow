"""Postprocess refusal, safe ``force`` replacement, produced-file listing and :func:`httk.workflow.postprocess`."""

import json
import logging
from dataclasses import replace
from pathlib import Path, PurePosixPath
from unittest.mock import patch

import pytest
from httk.core.cli import CLIContext
from test_workflow_cli_packages import _POSCAR, _cli_package

import v3_helpers as v3
from attempt_fixtures import package
from conftest import register_ws, time_limit
from httk.workflow import ScaffoldedJob, _store, job_records, postprocess, scaffold
from httk.workflow.collecting import _producing_workflow
from httk.workflow.packages import MANIFEST_NAME, load_workflow_package
from httk.workflow.postprocessing import _declared_output_files, run_postprocess_script
from httk.workflow.scaffold import _WORKFLOW_PROVIDERS
from httk.workflow.workflow_cli import collect_command, command

# Every launch appends to the undeclared launched.log; the environment steers what one run writes and returns.
_SCRIPT = """#!/bin/sh
set -e
echo run >> launched.log
mkdir -p figures
printf '%s' "${POSTPROCESS_TEXT:-new}" > report.txt
printf '%s' "${POSTPROCESS_TEXT:-new}" > figures/a.png
if [ -n "${POSTPROCESS_EXTRA:-}" ]; then printf extra > "figures/$POSTPROCESS_EXTRA"; fi
sleep "${POSTPROCESS_SLEEP:-0}"
exit "${POSTPROCESS_EXIT:-0}"
"""


def _setup(tmp_path: Path, jobs: int = 1, outputs: str = '["report.*", "figures/*"]'):
    """Return the package, its provider, the workspace, the submitted refs and the finished records."""

    package = _cli_package(tmp_path / "package")
    manifest = package / MANIFEST_NAME
    manifest.write_text(manifest.read_text(encoding="utf-8") + f"outputs = {outputs}\n", encoding="utf-8")
    (package / "run").write_text(v3.RUNNER, encoding="utf-8")
    (package / "run").chmod(0o755)
    script = package / "scripts" / "report.sh"
    script.write_text(_SCRIPT, encoding="utf-8")
    script.chmod(0o755)
    provider = load_workflow_package(package, register=False)
    workspace = v3.workspace(tmp_path / "workspace")
    with v3.cli_owner(workspace) as owner:
        installed = _store.install(workspace, owner, package)
    refs = [
        v3.submit(workspace, installed, {"start": "succeed"}, members={"POSCAR": _POSCAR}, tag=f"job{index}")
        for index in range(jobs)
    ]
    v3.run(workspace)
    records = {record.job_id: record for record in job_records(workspace)}
    return package, provider, workspace, refs, [records[ref.job_id] for ref in refs]


def _snapshot(directory: Path) -> dict[str, bytes]:
    return {
        path.relative_to(directory).as_posix(): path.read_bytes() for path in directory.rglob("*") if path.is_file()
    }


def test_a_second_run_is_refused_and_leaves_everything_untouched(tmp_path: Path) -> None:
    _package, provider, _workspace, _refs, (record,) = _setup(tmp_path)
    first = run_postprocess_script(provider, "report", record)
    assert first.returncode == 0
    before = _snapshot(first.output_dir)

    with pytest.raises(FileExistsError) as refused:
        run_postprocess_script(provider, "report", record)

    message = str(refused.value)
    assert message.startswith("Refusing to overwrite: ")
    assert str(first.output_dir / "figures" / "a.png") in message and str(first.output_dir / "report.txt") in message
    assert message.endswith("; pass --force (force=True) to replace them") and "failed" not in message
    # Not launched: launched.log still has one line; the receipt and files are byte-identical.
    assert _snapshot(first.output_dir) == before
    assert (first.output_dir / "launched.log").read_text(encoding="utf-8") == "run\n"


def test_refusal_names_at_most_five_paths_and_an_earlier_failure(tmp_path: Path, monkeypatch) -> None:
    _package, provider, _workspace, _refs, (record,) = _setup(tmp_path)
    monkeypatch.setenv("POSTPROCESS_EXIT", "3")
    failed = run_postprocess_script(provider, "report", record)
    assert failed.returncode == 3 and failed.files == ()
    for index in range(5):
        (failed.output_dir / "figures" / f"more{index}.png").write_text("x", encoding="utf-8")

    with pytest.raises(FileExistsError) as refused:
        run_postprocess_script(provider, "report", record)

    message = str(refused.value)
    assert message.count(str(failed.output_dir)) == 5 and " and 2 more" in message
    assert "the earlier run failed (exit status 3)" in message


def test_force_replaces_the_declared_outputs_only(tmp_path: Path, monkeypatch) -> None:
    _package, provider, _workspace, _refs, (record,) = _setup(tmp_path)
    monkeypatch.setenv("POSTPROCESS_EXTRA", "old.png")
    first = run_postprocess_script(provider, "report", record)
    old_receipt = first.receipt.read_bytes()
    (first.output_dir / "notes.txt").write_text("mine", encoding="utf-8")
    monkeypatch.setenv("POSTPROCESS_TEXT", "second")
    monkeypatch.delenv("POSTPROCESS_EXTRA")

    result = run_postprocess_script(provider, "report", record, force=True)

    output_dir = result.output_dir
    assert result.returncode == 0
    assert (output_dir / "report.txt").read_text(encoding="utf-8") == "second"
    # A file only the earlier run wrote is not carried over into the new run.
    assert not (output_dir / "figures" / "old.png").exists()
    assert result.receipt.read_bytes() != old_receipt
    assert not (output_dir / ".httk-replaced").exists()
    assert (output_dir / "notes.txt").read_text(encoding="utf-8") == "mine"
    assert (output_dir / "launched.log").read_text(encoding="utf-8") == "run\nrun\n"
    assert result.files == (output_dir / "figures" / "a.png", output_dir / "report.txt")
    assert all(path.is_absolute() for path in result.files)


@pytest.mark.parametrize("failure", ["exit", pytest.param("timeout", marks=pytest.mark.timing)])
def test_a_failed_forced_run_restores_the_earlier_outputs(tmp_path: Path, monkeypatch, failure: str) -> None:
    _package, provider, _workspace, _refs, (record,) = _setup(tmp_path)
    first = run_postprocess_script(provider, "report", record)
    (first.output_dir / "notes.txt").write_text("mine", encoding="utf-8")
    before = _snapshot(first.output_dir)
    monkeypatch.setenv("POSTPROCESS_TEXT", "broken")
    monkeypatch.setenv("POSTPROCESS_EXTRA", "partial.png")

    if failure == "exit":
        monkeypatch.setenv("POSTPROCESS_EXIT", "7")
        result = run_postprocess_script(provider, "report", record, force=True)
        assert result.returncode == 7 and result.files == ()
    else:
        monkeypatch.setenv("POSTPROCESS_SLEEP", f"{2 * time_limit(1):g}")
        with pytest.raises(ValueError, match="report.*job"):
            run_postprocess_script(provider, "report", record, force=True, timeout=0.5)

    after = _snapshot(first.output_dir)
    # The failed run's launched.log line is the one undeclared change; everything declared is the earlier run's.
    assert after.pop("launched.log") == b"run\nrun\n"
    assert after == {name: data for name, data in before.items() if name != "launched.log"}
    assert not (first.output_dir / "figures" / "partial.png").exists()
    assert not (first.output_dir / ".httk-replaced").exists()


def test_an_interrupted_replace_is_restored_before_the_refusal_check(tmp_path: Path, caplog) -> None:
    _package, provider, _workspace, _refs, (record,) = _setup(tmp_path)
    first = run_postprocess_script(provider, "report", record)
    before = _snapshot(first.output_dir)
    # Simulate a crash mid-run: outputs and receipt set aside, one partial output already rewritten.
    saved = first.output_dir / ".httk-replaced"
    (saved / "figures").mkdir(parents=True)
    first.receipt.rename(saved / ".httk-postprocess.json")
    (first.output_dir / "figures" / "a.png").rename(saved / "figures" / "a.png")
    (first.output_dir / "report.txt").rename(saved / "report.txt")
    (first.output_dir / "report.txt").write_text("partial", encoding="utf-8")

    with (
        caplog.at_level(logging.WARNING, logger="httk.workflow.postprocessing"),
        pytest.raises(FileExistsError, match="^Refusing to overwrite: "),
    ):
        run_postprocess_script(provider, "report", record)

    assert _snapshot(first.output_dir) == before
    assert not saved.exists()
    assert "interrupted postprocess run" in caplog.text


def test_a_script_declaring_no_outputs_is_never_refused(tmp_path: Path) -> None:
    _package, provider, _workspace, _refs, (record,) = _setup(tmp_path)
    undeclared = replace(
        provider, postprocess_scripts={"report": {**provider.postprocess_scripts["report"], "outputs": None}}
    )
    assert run_postprocess_script(undeclared, "report", record).returncode == 0
    result = run_postprocess_script(undeclared, "report", record)
    assert result.returncode == 0 and result.files == ()
    assert (result.output_dir / "launched.log").read_text(encoding="utf-8") == "run\nrun\n"


def test_a_trailing_double_star_matches_files_only(tmp_path: Path) -> None:
    (tmp_path / "a" / "b").mkdir(parents=True)
    (tmp_path / "a" / "one.txt").write_text("1", encoding="utf-8")
    (tmp_path / "a" / "b" / "two.txt").write_text("2", encoding="utf-8")
    (tmp_path / "a" / ".hidden").write_text("h", encoding="utf-8")
    (tmp_path / ".httk-replaced").mkdir()
    (tmp_path / ".httk-replaced" / "x.txt").write_text("x", encoding="utf-8")
    expected = [tmp_path / "a" / "b" / "two.txt", tmp_path / "a" / "one.txt"]
    assert _declared_output_files(tmp_path, ["a/**"]) == expected
    assert _declared_output_files(tmp_path, ["**", "a/*.txt"]) == expected


# -- the CLI -------------------------------------------------------------------


def test_postprocess_cli_lists_files_quiet_json_and_refusals(tmp_path: Path, capsys) -> None:
    package, _provider, workspace, _refs, (done, fresh) = _setup(tmp_path, jobs=2)
    context = CLIContext("httk", tmp_path)
    name = register_ws(context, workspace.root, "postprocess-replace")
    base = ["postprocess", "report", "--workspace", name, "--workflow-dir", str(package)]

    assert command([*base, done.job_id], context) == 0
    lines = capsys.readouterr().out.splitlines()
    output_dir = Path(lines[0].split("\t")[3])
    assert lines[0].split("\t")[:3] == [done.job_key, "report", "0"]
    assert lines[1:] == [f"\t{output_dir / 'figures' / 'a.png'}", f"\t{output_dir / 'report.txt'}"]

    # The processed job is refused on its own ERROR line; the other one still runs, quietly.
    assert command([*base, "--quiet"], context) == 1
    out = capsys.readouterr().out.splitlines()
    assert len(out) == 1
    assert out[0].startswith(f"{done.job_key}\treport\tERROR\tRefusing to overwrite: ")
    assert workspace.root.joinpath(
        "postprocess", *fresh.placement.parts, fresh.job_key, "report", "report.txt"
    ).is_file()

    assert command([*base, "--json", "--force", done.job_id], context) == 0
    mapping = json.loads(capsys.readouterr().out)
    assert mapping["format_version"] == 2
    assert mapping["files"] == [str(output_dir / "figures" / "a.png"), str(output_dir / "report.txt")]

    assert command([*base, "--quiet", "--json"], context) == 2
    assert "not allowed with" in capsys.readouterr().err


# -- httk.workflow.postprocess() ----------------------------------------------


def test_postprocess_function_takes_a_selector_a_job_ref_or_a_scaffolded_job(tmp_path: Path, monkeypatch) -> None:
    package, provider, workspace, (ref,), (record,) = _setup(tmp_path)

    by_tag = postprocess("job0", "report", workspace=workspace, workflow_dir=package)
    assert by_tag.returncode == 0 and by_tag.job_id == record.job_id
    assert [path.name for path in by_tag.files] == ["a.png", "report.txt"]

    # The submitted ref is stale (the job has moved to succeeded since); it is found by id.
    assert ref.state == "ready"
    by_ref = postprocess(ref, "report", workspace=workspace, workflow_dir=package, force=True)
    assert by_ref.output_dir == by_tag.output_dir and by_ref.returncode == 0

    scaffolded = ScaffoldedJob(
        job_id=ref.job_id,
        job_key=ref.job_key,
        tag="job0",
        placement=record.placement,
        payload=ref.path,
        ref=ref,
        workflow=provider.workflow_id,
        workflow_name="cli-package",
        initial_step="start",
    )
    with pytest.raises(FileExistsError):
        postprocess(scaffolded, "report", workspace=workspace, workflow_dir=package)
    output_root = tmp_path / "elsewhere"
    elsewhere = postprocess(scaffolded, "report", workspace=workspace, workflow_dir=package, output_dir=output_root)
    assert elsewhere.output_dir.is_relative_to(output_root)

    # The workspace defaults to the one enclosing the current directory.
    monkeypatch.chdir(workspace.root)
    assert postprocess(record.job_id, "report", workflow_dir=package, force=True).returncode == 0
    monkeypatch.chdir(tmp_path)
    with pytest.raises(ValueError, match="no workspace"):
        postprocess(record.job_id, "report", workflow_dir=package)


def test_postprocess_function_refuses_unknown_and_unfinished_jobs(tmp_path: Path) -> None:
    package, _provider, workspace, _refs, _records = _setup(tmp_path)
    with pytest.raises(ValueError):
        postprocess("no-such-job", "report", workspace=workspace, workflow_dir=package)
    with v3.cli_owner(workspace) as owner:
        installed = _store.install(workspace, owner, package)
    pending = v3.submit(workspace, installed, {"start": "succeed"}, members={"POSCAR": _POSCAR}, tag="pending")
    with pytest.raises(ValueError, match="is ready; not a postprocessable state"):
        postprocess(pending, "report", workspace=workspace, workflow_dir=package)
    with pytest.raises(ValueError, match="is ready; not a postprocessable state"):
        postprocess("pending", "report", workspace=workspace, workflow_dir=package)
    # Without workflow_dir the producing workflow must be registered.
    with pytest.raises(ValueError, match="is not registered"):
        postprocess("job0", "report", workspace=workspace)


def test_a_restore_never_writes_through_a_symlink_out_of_the_output_directory(tmp_path: Path) -> None:
    _package, provider, _workspace, _refs, (record,) = _setup(tmp_path)
    first = run_postprocess_script(provider, "report", record)
    saved = first.output_dir / ".httk-replaced"
    (saved / "sub").mkdir(parents=True)
    (saved / "sub" / "b.txt").write_text("kept", encoding="utf-8")
    outside = tmp_path / "outside"
    outside.mkdir()
    (first.output_dir / "sub").symlink_to(outside, target_is_directory=True)

    with pytest.raises(ValueError, match="symlink leads outside"):
        run_postprocess_script(provider, "report", record)

    assert list(outside.iterdir()) == []
    assert (saved / "sub" / "b.txt").read_text(encoding="utf-8") == "kept"


def test_an_unmatched_earlier_receipt_is_restored_when_the_run_fails(tmp_path: Path, monkeypatch) -> None:
    _package, provider, _workspace, _refs, (record,) = _setup(tmp_path)
    first = run_postprocess_script(provider, "report", record)
    before = first.receipt.read_bytes()
    # The declared outputs changed since: nothing matches, so the run is not refused.
    changed = replace(
        provider,
        postprocess_scripts={"report": {**provider.postprocess_scripts["report"], "outputs": ("figures/*.csv",)}},
    )
    monkeypatch.setenv("POSTPROCESS_EXTRA", "x.csv")
    monkeypatch.setenv("POSTPROCESS_EXIT", "5")

    assert run_postprocess_script(changed, "report", record).returncode == 5

    assert first.receipt.read_bytes() == before
    assert not (first.output_dir / "figures" / "x.csv").exists()
    assert not (first.output_dir / ".httk-replaced").exists()


def test_postprocess_function_finds_a_job_ref_with_a_stale_placement(tmp_path: Path) -> None:
    package, _provider, workspace, (ref,), (record,) = _setup(tmp_path)
    moved = replace(ref, placement=PurePosixPath("elsewhere"))
    result = postprocess(moved, "report", workspace=workspace, workflow_dir=package)
    assert result.returncode == 0 and result.job_id == record.job_id


def test_a_forced_run_clears_trash_an_interrupted_discard_left(tmp_path: Path) -> None:
    _package, provider, _workspace, _refs, (record,) = _setup(tmp_path)
    first = run_postprocess_script(provider, "report", record)
    stale = first.output_dir / ".httk-trash" / "trash.stale"
    stale.mkdir(parents=True)
    (stale / "junk").write_text("old", encoding="utf-8")

    assert run_postprocess_script(provider, "report", record, force=True).returncode == 0

    assert not (first.output_dir / ".httk-trash").exists()


def test_a_workflow_registered_by_its_short_name_postprocesses_an_installed_job(tmp_path: Path, capsys) -> None:
    _package, provider, workspace, (ref,), (record,) = _setup(tmp_path)
    assert _producing_workflow(record)[0].startswith("local:")

    # Registered (as an installed plugin is) under its bare short name, never the job's local: id.
    with patch.dict(_WORKFLOW_PROVIDERS, {provider.workflow_id: provider}):
        result = postprocess(ref, "report", workspace=workspace)
        assert result.returncode == 0 and [path.name for path in result.files] == ["a.png", "report.txt"]
        context = CLIContext("httk", tmp_path)
        name = register_ws(context, workspace.root, "postprocess-registered")
        assert command(["postprocess", "report", "--workspace", name, "--force", "job0"], context) == 0
        assert capsys.readouterr().out.split("\t")[:3] == [record.job_key, "report", "0"]


def test_an_unregistered_installation_runs_only_through_collect_with_allow_job_collector(
    tmp_path: Path, capsys
) -> None:
    _package, _provider, workspace, (ref,), (record,) = _setup(tmp_path)
    with pytest.raises(ValueError, match="is not registered; use --workflow-dir PACKAGE"):
        postprocess(ref, "report", workspace=workspace)

    argv = [str(workspace.root), "--into", str(tmp_path / "store.sqlite"), "--id-base", "httk.probe", "--no-id-ledger"]
    argv += ["--postprocess", "report"]
    assert collect_command(argv, CLIContext("httk", tmp_path)) == 1
    assert "is not registered; use --workflow-dir PACKAGE" in capsys.readouterr().out
    assert collect_command([*argv, "--allow-job-collector"], CLIContext("httk", tmp_path)) == 0
    capsys.readouterr()
    output = workspace.root.joinpath("postprocess", *record.placement.parts, record.job_key, "report", "report.txt")
    assert output.read_text(encoding="utf-8") == "new"

    # An installed tree modified since the job ran is refused, with the reason.
    installed = _store.lookup(workspace, _producing_workflow(record)[0])
    assert installed is not None
    (installed.package / "tampered.txt").write_text("x", encoding="utf-8")
    assert collect_command([*argv, "--allow-job-collector", "--rerun-postprocess"], CLIContext("httk", tmp_path)) == 1
    assert "cannot run postprocess scripts: pinned runner tree was modified" in capsys.readouterr().out


def test_a_jobs_own_embedded_tree_runs_only_with_allow_job_collector(tmp_path: Path, capsys) -> None:
    extra = '\n[workflow.postprocess.report]\nfile = "scripts/report.sh"\noutputs = ["report.*", "figures/*"]\n'
    source = package(tmp_path / "pkg", "tests.embedded.postprocess", list(v3.STEPS), runner=v3.RUNNER, extra=extra)
    (source / "scripts").mkdir()
    (source / "scripts" / "report.sh").write_text(_SCRIPT, encoding="utf-8")
    (source / "scripts" / "report.sh").chmod(0o755)
    workspace = v3.workspace(tmp_path / "workspace")
    job = scaffold.new_job(workspace, source, embed_workflow=True, parameters={"script": {"start": "succeed"}})
    v3.run(workspace)

    with pytest.raises(ValueError, match="is not registered; use --workflow-dir PACKAGE"):
        postprocess(job, "report", workspace=workspace)

    argv = [str(workspace.root), "--into", str(tmp_path / "store.sqlite"), "--id-base", "httk.probe", "--no-id-ledger"]
    argv += ["--postprocess", "report"]
    assert collect_command(argv, CLIContext("httk", tmp_path)) == 1
    assert "is not registered; use --workflow-dir PACKAGE" in capsys.readouterr().out
    assert collect_command([*argv, "--allow-job-collector"], CLIContext("httk", tmp_path)) == 0
    output = workspace.root.joinpath("postprocess", *job.placement.parts, job.job_key, "report", "report.txt")
    assert output.read_text(encoding="utf-8") == "new"

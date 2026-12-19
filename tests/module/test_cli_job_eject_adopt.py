"""The ``job eject`` and ``job adopt`` verbs."""

import json
import os
import shutil
import uuid
from pathlib import Path
from typing import Any

import pytest
from httk.core.cli import CLIContext
from httk.core.identity import add_identity, identity_public_key, initialize_identity, resolve_operator_identity
from test_moving import assert_in, claim_root, find, io_workers, single, tree  # noqa: F401 (io_workers: fixture)

from httk.workflow import Workspace, _fs, _kernel
from httk.workflow.registry import create_workspace
from httk.workflow.seals import seal_workspace
from httk.workflow.workflow_cli import command
from v3_helpers import cli_owner


def registered(tmp_path: Path, label: str) -> tuple[Workspace, str]:
    name = f"{label}-{uuid.uuid4()}"
    create_workspace(name, tmp_path / label)
    workspace = Workspace(tmp_path / label, durable=False)
    workspace.set_policy({"visibility_deadline_seconds": 0.05})
    return workspace, name


def context(cwd: Path) -> CLIContext:
    return CLIContext("httk", cwd)


def test_eject_and_adopt_round_trip(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    source, source_name = registered(tmp_path, "a")
    target, target_name = registered(tmp_path, "b")
    plan = tree(source)
    root_id = str(plan[0][0]["id"])
    # A trusted transfer keeps a runner copy (an untrusted exchange bundle may not carry one).
    planted = find(source, root_id)
    assert planted is not None
    (planted.path / "workflow").mkdir()
    (planted.path / "workflow" / "run").write_text("mine", encoding="utf-8")
    # A relative destination is taken from the working directory.
    argv = ["job", "eject", "--workspace", source_name, root_id, "out", "--tree", "--json"]
    assert command(argv, context(tmp_path)) == 0
    report = json.loads(capsys.readouterr().out)
    bundle = Path(report["destination"])
    assert bundle.parent == tmp_path / "out" and len(report["members"]) == 4
    assert find(source, root_id) is None
    assert command(["job", "adopt", "--workspace", target_name, str(bundle)], context(tmp_path)) == 0
    captured = capsys.readouterr()
    assert len(captured.out.splitlines()) == 4
    assert "not installed" in captured.err
    assert_in(target, plan)
    adopted = find(target, root_id)
    assert adopted is not None and (adopted.path / "workflow" / "run").read_text(encoding="utf-8") == "mine"
    # A second adoption finds no bundle there any more.
    assert command(["job", "adopt", "--workspace", target_name, str(bundle)], context(tmp_path)) == 1


def test_eject_records_configured_owner_key(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _, identity = initialize_identity("Test Operator", "operator@example.test")
    source, source_name = registered(tmp_path, "owner-key")
    mapping, _, _ = single(source)
    assert (
        command(
            ["job", "eject", "--workspace", source_name, str(mapping["id"]), str(tmp_path / "out"), "--json"],
            context(tmp_path),
        )
        == 0
    )
    destination = Path(json.loads(capsys.readouterr().out)["destination"])
    manifest = json.loads((destination / "bundle.json").read_bytes())
    assert manifest["owner_key"] == identity_public_key(identity.seed_path)


def test_eject_records_explicit_non_default_identity_key(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    initialize_identity("Default Operator", "default@example.test")
    add_identity("secondary", "Second Operator", "second@example.test")
    expected_key = identity_public_key(resolve_operator_identity("secondary").seed_path)
    source, source_name = registered(tmp_path, "operator")
    mapping, _, _ = single(source)
    assert (
        command(
            [
                "job",
                "eject",
                "--workspace",
                source_name,
                str(mapping["id"]),
                str(tmp_path / "out"),
                "--operator",
                "secondary",
                "--json",
            ],
            context(tmp_path),
        )
        == 0
    )
    destination = Path(json.loads(capsys.readouterr().out)["destination"])
    assert json.loads((destination / "bundle.json").read_bytes())["owner_key"] == expected_key


def test_eject_operator_without_key_leaves_job_in_place(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    source, source_name = registered(tmp_path, "owner-key")
    mapping, _, _ = single(source)
    original = find(source, mapping["id"])
    assert original is not None
    assert (
        command(
            [
                "job",
                "eject",
                "--workspace",
                source_name,
                str(mapping["id"]),
                str(tmp_path / "out"),
                "--operator",
                "No Key <no-key@example.test>",
            ],
            context(tmp_path),
        )
        != 0
    )
    assert "has no signing key" in capsys.readouterr().err
    after = find(source, mapping["id"])
    assert after is not None and (after.path, after.state) == (original.path, original.state)
    assert not list((source.control / "requests").glob("*.json"))


def test_eject_hold_rejects_operator_without_moving_or_posting_request(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    source, source_name = registered(tmp_path, "hold-operator")
    mapping, _, _ = single(source)
    original = find(source, mapping["id"])
    assert original is not None
    assert (
        command(
            [
                "job",
                "eject",
                "--workspace",
                source_name,
                str(mapping["id"]),
                "--hold",
                "--operator",
                "someone",
            ],
            context(tmp_path),
        )
        != 0
    )
    assert "--operator needs a destination, not --hold" in capsys.readouterr().err
    after = find(source, mapping["id"])
    assert after is not None and (after.path, after.state) == (original.path, original.state)
    assert not list((source.control / "requests").glob("*.json"))


def test_eject_without_identity_and_hold_write_no_owner_key(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    source, source_name = registered(tmp_path, "owner-key")
    mapping, _, _ = single(source)
    assert (
        command(
            ["job", "eject", "--workspace", source_name, str(mapping["id"]), str(tmp_path / "out"), "--json"],
            context(tmp_path),
        )
        == 0
    )
    destination = Path(json.loads(capsys.readouterr().out)["destination"])
    assert "owner_key" not in json.loads((destination / "bundle.json").read_bytes())

    held, held_name = registered(tmp_path, "hold")
    held_mapping, _, _ = single(held)
    assert (
        command(["job", "eject", "--workspace", held_name, str(held_mapping["id"]), "--hold"], context(tmp_path)) == 0
    )
    capsys.readouterr()
    (bundle,) = (held.control / "transfers" / "outgoing").iterdir()
    assert "owner_key" not in json.loads((bundle / "bundle.json").read_bytes())


def test_adopt_json_reports_already_adopted(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    source, source_name = registered(tmp_path, "a")
    target, target_name = registered(tmp_path, "b")
    mapping, _, _ = single(source)
    assert (
        command(
            ["job", "eject", "--workspace", source_name, str(mapping["id"]), str(tmp_path / "out")], context(tmp_path)
        )
        == 0
    )
    assert "ejected 1 job(s)" in capsys.readouterr().out
    (bundle,) = (tmp_path / "out").iterdir()
    copy = tmp_path / "copy"
    copy.mkdir()
    shutil.copytree(bundle, copy / bundle.name, symlinks=True)
    # A transfer's incoming copy, as a remote `job move` pushes it before adopting.
    incoming = target.control / "transfers" / "incoming" / f"{bundle.name}.x"
    shutil.copytree(bundle, incoming, symlinks=True)
    assert command(["job", "adopt", "--workspace", target_name, str(bundle)], context(tmp_path)) == 0
    capsys.readouterr()
    assert command(["job", "adopt", "--workspace", target_name, str(incoming), "--json"], context(tmp_path)) == 0
    (entry,) = json.loads(capsys.readouterr().out)["bundles"]
    assert entry["bundle"] == str(incoming) and entry["status"] == "already_adopted"
    assert entry["already_adopted"] is True and entry["published"] == []
    assert not incoming.exists()
    # The operator's own copy is refused and left in place.
    assert command(["job", "adopt", "--workspace", target_name, str(copy / bundle.name)], context(tmp_path)) == 1
    assert "already adopted; the bundle was left at" in capsys.readouterr().err
    assert (copy / bundle.name / "bundle.json").is_file()


def test_busy_member_exits_one(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    source, source_name = registered(tmp_path, "a")
    plan = tree(source)
    other = cli_owner(source)
    blocker = claim_root(source, other, plan[3][0]["id"])
    argv = ["job", "eject", "--workspace", source_name, str(plan[0][0]["id"]), str(tmp_path / "out"), "--tree"]
    assert command(argv, context(tmp_path)) == 1
    assert f"{blocker.job_key} blocks the tree" in capsys.readouterr().err
    blocker.give_back()
    other.close()
    assert_in(source, plan)
    assert not (tmp_path / "out").exists()


def test_wait_ejects_a_paused_job_and_pauses_a_running_one(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    source, source_name = registered(tmp_path, "a")
    paused, _, _ = single(source, "paused")
    argv = ["job", "eject", "--workspace", source_name, str(paused["id"]), str(tmp_path / "out"), "--wait"]
    assert command(argv, context(tmp_path)) == 0
    assert find(source, paused["id"]) is None
    # A job an owner holds gets a pause request; without anyone serving it the wait times out.
    running = single(source, "ready")[0]
    holder = cli_owner(source)
    held = claim_root(source, holder, running["id"])
    argv = [
        "job",
        "eject",
        "--workspace",
        source_name,
        str(running["id"]),
        str(tmp_path / "out2"),
        "--wait",
        "--timeout",
        "0.3",
    ]
    assert command(argv, context(tmp_path)) == 1
    assert "timed out" in capsys.readouterr().err
    (request,) = (source.control / "requests").glob(f"{running['id']}.*.json")
    assert json.loads(request.read_bytes())["action"] == "pause"
    held.give_back()
    holder.close()
    # Without --wait a held job is refused at once.
    holder = cli_owner(source)
    held = claim_root(source, holder, running["id"])
    assert command(argv[:-3], context(tmp_path)) == 1
    held.give_back()
    holder.close()


def test_occupied_destination_exits_one(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    source, source_name = registered(tmp_path, "a")
    mapping, state, priority = single(source, "failed")
    ref = find(source, mapping["id"])
    assert ref is not None
    (tmp_path / "out" / ref.job_key / "x").mkdir(parents=True)
    assert (
        command(["job", "eject", "--workspace", source_name, ref.job_id, str(tmp_path / "out")], context(tmp_path)) == 1
    )
    assert "occupied" in capsys.readouterr().err
    assert_in(source, [(mapping, state, priority)])
    assert _kernel.list_owners(source) == []


def test_sealed_workspace_refuses(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    source, source_name = registered(tmp_path, "a")
    mapping, state, priority = single(source)
    seal_workspace(source)
    argv = ["job", "eject", "--workspace", source_name, str(mapping["id"]), str(tmp_path / "out")]
    assert command(argv, context(tmp_path)) != 0
    assert "sealed" in capsys.readouterr().err
    assert command(["job", "adopt", "--workspace", source_name, str(tmp_path / "anything")], context(tmp_path)) != 0
    assert "sealed" in capsys.readouterr().err
    assert_in(source, [(mapping, state, priority)])
    assert not (tmp_path / "out").exists()


@pytest.mark.parametrize("move", [False, True])
def test_adopt_move_removes_a_bundle_copied_from_another_filesystem(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, move: bool
) -> None:
    source, source_name = registered(tmp_path, "a")
    target, target_name = registered(tmp_path, "b")
    mapping, state, priority = single(source)
    argv = ["job", "eject", "--workspace", source_name, str(mapping["id"]), str(tmp_path / "outbox"), "--json"]
    assert command(argv, context(tmp_path)) == 0
    bundle = Path(json.loads(capsys.readouterr().out)["destination"])
    real = _fs.move_once

    def across(src: _fs.Loc, dst: _fs.Loc, **kwargs: Any) -> _fs.Moved:
        if src.path == bundle:
            raise _fs.CrossDevice("simulated")
        return real(src, dst, **kwargs)

    monkeypatch.setattr(_fs, "move_once", across)
    argv = ["job", "adopt", "--workspace", target_name, *(["--move"] if move else []), str(bundle)]
    assert command(argv, context(tmp_path)) == 0
    assert_in(target, [(mapping, state, priority)])
    # A copy leaves its source; --move removes it, as the client fetching its own outbox entry wants.
    assert bundle.exists() is not move
    assert sorted(os.listdir(tmp_path / "outbox")) == ([] if move else [bundle.name])


def _eject(source_name: str, job_id: str, out: Path, capsys: pytest.CaptureFixture[str]) -> Path:
    argv = ["job", "eject", "--workspace", source_name, job_id, str(out), "--json"]
    assert command(argv, context(out.parent)) == 0
    return Path(json.loads(capsys.readouterr().out)["destination"])


def test_adopt_takes_several_bundles_and_a_refusal_does_not_stop_the_rest(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    source, source_name = registered(tmp_path, "a")
    target, target_name = registered(tmp_path, "b")
    jobs = [single(source, "succeeded", 10 + index) for index in range(3)]
    bundles = [_eject(source_name, str(mapping["id"]), tmp_path / "out", capsys) for mapping, _, _ in jobs]
    # The middle one is refused: its job is in the target already, and the bundle is an operator's own.
    shutil.copytree(bundles[1], tmp_path / "keep", symlinks=True)
    assert command(["job", "adopt", "--workspace", target_name, str(tmp_path / "keep")], context(tmp_path)) == 0
    capsys.readouterr()
    argv = ["job", "adopt", "--workspace", target_name, "--json", *map(str, bundles)]
    assert command(argv, context(tmp_path)) == 1
    entries = json.loads(capsys.readouterr().out)["bundles"]
    assert [entry["bundle"] for entry in entries] == list(map(str, bundles))
    assert [entry["status"] for entry in entries] == ["adopted", "refused", "adopted"]
    assert "already adopted" in entries[1]["message"] and len(entries[2]["published"]) == 1
    assert_in(target, jobs)
    assert bundles[1].is_dir() and not bundles[0].exists() and (tmp_path / "out").is_dir()


def test_adopt_discards_a_redelivery_from_a_batch_landing_and_removes_it(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    source, source_name = registered(tmp_path, "a")
    target, target_name = registered(tmp_path, "b")
    mapping, state, priority = single(source)
    bundle = _eject(source_name, str(mapping["id"]), tmp_path / "out", capsys)
    landing = target.control / "transfers" / "incoming" / "batch-token"
    shutil.copytree(bundle, landing / bundle.name, symlinks=True)
    assert command(["job", "adopt", "--workspace", target_name, str(bundle)], context(tmp_path)) == 0
    capsys.readouterr()
    # An emptied parent outside the workspace's transfers/incoming is never removed.
    assert (tmp_path / "out").is_dir() and not any((tmp_path / "out").iterdir())
    # The batch's copy is a duplicate delivery: discarded, and the emptied landing goes with it.
    argv = ["job", "adopt", "--workspace", target_name, "--json", str(landing / bundle.name)]
    assert command(argv, context(tmp_path)) == 0
    assert json.loads(capsys.readouterr().out)["bundles"][0]["status"] == "already_adopted"
    assert not landing.exists() and (target.control / "transfers" / "incoming").is_dir()
    assert_in(target, [(mapping, state, priority)])


def test_adopt_reports_an_error_that_is_no_refusal_as_failed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from httk.workflow import _moving

    source, source_name = registered(tmp_path, "a")
    _, target_name = registered(tmp_path, "b")
    mapping, _, _ = single(source)
    bundle = _eject(source_name, str(mapping["id"]), tmp_path / "out", capsys)

    def broken(*_arguments: object, **_options: object) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(_moving, "adopt", broken)
    assert command(["job", "adopt", "--workspace", target_name, "--json", str(bundle)], context(tmp_path)) == 1
    (entry,) = json.loads(capsys.readouterr().out)["bundles"]
    assert entry["status"] == "failed" and entry["message"] == "disk full"


def test_adopt_settles_once_for_several_bundles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    source, source_name = registered(tmp_path, "a")
    target, target_name = registered(tmp_path, "b")
    target.set_policy({"visibility_deadline_seconds": 0.2})  # one unpolled settle wait
    jobs = [single(source, "succeeded", 10 + index) for index in range(10)]
    bundles = [_eject(source_name, str(mapping["id"]), tmp_path / "out", capsys) for mapping, _, _ in jobs]
    pauses: list[float] = []
    real = _kernel._pause

    def counting(seconds: float) -> None:
        pauses.append(seconds)
        real(seconds)

    monkeypatch.setattr(_kernel, "_pause", counting)
    assert command(["job", "adopt", "--workspace", target_name, *map(str, bundles)], context(tmp_path)) == 0
    assert_in(target, jobs)
    # One settle for the whole batch, not one a bundle (which would be some 20 pauses).
    # Absence is settled unpolled: one pause of the whole deadline, not backing-off 0.1 s steps.
    assert len(pauses) == 1 and pauses[0] > _kernel._SETTLE_STEP

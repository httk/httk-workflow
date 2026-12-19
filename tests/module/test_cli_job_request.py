"""CLI behavior of operator requests (v3 request files), the remote signing protocol, and pause waiting."""

import argparse
import json
import uuid
from pathlib import Path

import pytest
from httk.core.cli import CLIContext
from httk.core.identity import (
    ensure_identity_key,
    identity_config_path,
    identity_key_paths,
    identity_public_key,
    sign_document,
    write_identity_config,
)

import v3_helpers as v3
from httk.workflow import TaskManager, Workspace, _kernel, _store
from httk.workflow._job import JobDefinition
from httk.workflow._state import StateDoc, encode_state, read_state_unowned
from httk.workflow.adapters import REMOTE_JOB_REQUEST_ENVELOPES_COMMAND
from httk.workflow.registry import create_workspace
from httk.workflow.removal import serve_requests
from httk.workflow.workflow_cli import _job as job_cli
from httk.workflow.workflow_cli import command


def _context(root: Path) -> CLIContext:
    return CLIContext("httk", root)


@pytest.fixture(autouse=True)
def _configured_default_identity(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "config"))
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "data"))
    monkeypatch.delenv("HTTK_CONFIG_HOME", raising=False)
    monkeypatch.delenv("HTTK_DATA_HOME", raising=False)
    write_identity_config(
        {
            "identities": {"tester": {"name": "Test User", "email": "tester@example.test"}},
            "default_identity": "tester",
        }
    )
    ensure_identity_key("tester")


def _new_workspace(tmp_path: Path) -> tuple[Workspace, str]:
    root = tmp_path / "workspace"
    name = f"cli-{uuid.uuid4().hex}"
    create_workspace(name, root)
    return Workspace(root), name


def _job(tmp_path: Path, workspace: Workspace, tag: str, placement: str | None = None) -> _kernel.JobRef:
    """Submit one job of the scriptable runner (installed on first use) that simply succeeds."""

    installed = _store.lookup(workspace, "demo") or v3.install(workspace, tmp_path / "package")
    return v3.submit(workspace, installed, {"start": "succeed"}, tag=tag, placement=placement or f"project/{tag}")


def _requests(workspace: Workspace) -> list[dict[str, object]]:
    return [json.loads(path.read_text(encoding="utf-8")) for path in sorted(workspace.control.glob("requests/*.json"))]


def _applied(workspace: Workspace, job_id: str) -> list[dict[str, object]]:
    ref = _kernel.locate(workspace, job_id, placement_hint=None, exhaustive=True)
    assert ref is not None
    doc, _damage = read_state_unowned(ref.path / "state.json")
    assert doc is not None
    return [dict(entry) for entry in doc.history_tail if entry.get("event") in {"request_applied", "request_dropped"}]


def _request_args(workspace_name: str, *job_ids: str, action: str = "pause") -> list[str]:
    """The request verb posting *action* (``continue`` is ``job resume``) for *job_ids*."""

    verb = "resume" if action == "continue" else action
    return ["job", verb, "--workspace", workspace_name, "--reason", "test request", *job_ids]


def _set_args(workspace_name: str, *words: str) -> list[str]:
    return ["job", "set", "--workspace", workspace_name, "--reason", "test request", *words]


def test_repeatable_job_ids_post_one_request_and_path_each(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_ids = [_job(tmp_path, workspace, tag).job_id for tag in ("first", "second")]

    assert command(_request_args(workspace_name, *job_ids), _context(tmp_path)) == 0
    output = capsys.readouterr().out.splitlines()
    assert len(output) == 2 and all("\tapplied\t" in line for line in output)
    assert {line.split("\t", 1)[0] for line in output} == set(job_ids)
    assert not _requests(workspace)


def test_job_request_accepts_tag_prefix_and_directory_selectors(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    tagged = _job(tmp_path, workspace, "tagged", "jobs/first")
    nested = _job(tmp_path, workspace, "nested", "jobs/nested/second")

    assert command(_request_args(workspace_name, "tagged"), _context(tmp_path)) == 0
    assert v3.find(workspace, tagged.job_id).state == "paused"
    assert command(_request_args(workspace_name, str(workspace.jobs), action="cancel"), _context(tmp_path)) == 0
    capsys.readouterr()
    assert v3.find(workspace, tagged.job_id).state == "cancelled"
    assert v3.find(workspace, nested.job_id).state == "cancelled"


def test_job_request_uses_default_workspace_with_one_job_id(tmp_path: Path, capsys) -> None:
    workspace = Workspace.default()
    job_id = _job(tmp_path, workspace, "default-workspace").job_id

    assert command(["job", "pause", "--reason", "default workspace", job_id], _context(tmp_path)) == 0
    capsys.readouterr()
    assert v3.find(workspace, job_id).state == "paused"


def test_job_request_step_narrows_ids_and_state_and_alone_selects_unowned_jobs(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    installed = _store.lookup(workspace, "demo") or v3.install(workspace, tmp_path / "package")
    starts = [_job(tmp_path, workspace, tag, f"start/{tag}") for tag in ("one", "two")]
    late = v3.submit(
        workspace, installed, {"finish": "succeed"}, tag="late", placement="late/one", initial_step="finish"
    )
    context = _context(tmp_path)

    def states() -> list[str]:
        return [v3.find(workspace, ref.job_id).state for ref in (*starts, late)]

    # --step narrows named jobs, and says which it left out.
    argv = [*_request_args(workspace_name, starts[0].job_id, late.job_id), "--step", "finish"]
    assert command(argv, context) == 0
    assert f"{starts[0].job_key} is at step start, not --step finish: left out" in capsys.readouterr().err
    assert states() == ["ready", "ready", "paused"]
    # Alone, --step selects from every unowned state, under --placement when given.
    argv = [*_request_args(workspace_name, action="cancel"), "--step", "start", "--placement", "start/two"]
    assert command(argv, context) == 0
    assert states() == ["ready", "cancelled", "paused"]
    # With --state, it narrows that listing.
    assert command([*_request_args(workspace_name), "--state", "ready", "--step", "finish"], context) == 1
    assert "no jobs selected" in capsys.readouterr().err
    assert command([*_request_args(workspace_name), "--state", "ready", "--step", "start"], context) == 0
    assert states() == ["paused", "cancelled", "paused"]
    # With JOB, --step selects no listing for --placement to narrow.
    argv = [*_request_args(workspace_name, late.job_id), "--step", "finish", "--placement", "late"]
    assert command(argv, context) == 2
    assert "--placement narrows --state, or --step without JOB" in capsys.readouterr().err


def test_request_id_is_rejected_for_local_jobs(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "request-id-local").job_id

    status = command(
        [*_request_args(workspace_name, job_id), "--request-id", "a" * 32],
        _context(tmp_path),
    )

    assert status == 2
    assert "--request-id is supported only for one mount-daemon job request" in capsys.readouterr().err
    assert not _requests(workspace)


@pytest.mark.parametrize(
    ("verb", "words", "message"),
    [
        ("cancel", ["--priority", "3"], "unrecognized arguments: --priority"),
        ("pause", ["--force"], "unrecognized arguments: --force"),
        ("pause", ["--tree"], "unrecognized arguments: --tree"),
        ("restart", ["--tree"], "unrecognized arguments: --tree"),
        ("cancel", ["--wait"], "unrecognized arguments: --wait"),
        ("set", [], "job set needs at least one KEY=VALUE pair: workflow, budget.max_attempts_per_activation"),
        ("set", ["budget.max_activations=0"], "an integer of at least 1 or 'unlimited'"),
        ("set", ["priority=high"], "priority must be an integer, not 'high'"),
        ("set", ["priority=1", "priority=2"], "priority is given twice"),
        ("set", ["priority=3", "--force"], "--force and --keep-budget apply to step="),
        ("set", ["priority=3", "--keep-budget"], "--force and --keep-budget apply to step="),
    ],
)
def test_request_verbs_take_only_their_own_options(
    tmp_path: Path, capsys, verb: str, words: list[str], message: str
) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "options").job_id

    argv = ["job", verb, "--workspace", workspace_name, job_id, *words]
    assert command(argv, _context(tmp_path)) == 2
    assert message in capsys.readouterr().err
    assert not _requests(workspace)
    assert v3.find(workspace, job_id).state == "ready"


def test_job_set_refuses_an_unknown_key_naming_the_valid_ones(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "unknown-key").job_id

    assert command(_set_args(workspace_name, job_id, "colour=red", "priority=3"), _context(tmp_path)) == 2
    err = capsys.readouterr().err
    assert "usage: httk job set" in err
    assert "unknown key 'colour' in 'colour=red' (valid keys: workflow, budget.max_attempts_per_activation, " in err
    assert "budget.max_activations, priority, step)" in err
    assert not _requests(workspace) and v3.find(workspace, job_id).priority != 3


def test_job_set_posts_one_request_per_kind_in_order_and_one_budget_request(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "mixed").job_id

    words = ["priority=700", "budget.max_activations=4", job_id, "budget.max_attempts_per_activation=unlimited"]
    assert command(_set_args(workspace_name, *words), _context(tmp_path)) == 0
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 2 and all("\tapplied\t" in line for line in lines)
    applied = _applied(workspace, job_id)
    assert [entry["action"] for entry in applied] == ["set_budget", "set_priority"]
    assert all(entry["reason"] == "test request" for entry in applied)
    found = v3.find(workspace, job_id)
    assert found.priority == 700
    assert v3.state_of(found).budget_override == {"maximum_attempts_per_activation": None, "maximum_activations": 4}


def test_job_set_records_its_command_as_the_default_reason(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "reason").job_id

    assert command(["job", "set", "-w", workspace_name, "priority=9", job_id], _context(tmp_path)) == 0
    assert command(["job", "pause", "-w", workspace_name, job_id], _context(tmp_path)) == 0
    capsys.readouterr()
    assert [entry["reason"] for entry in _applied(workspace, job_id)] == ["httk job set", "httk job pause"]


def test_set_budget_records_the_given_limits_and_unlimited_as_null(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "budget").job_id
    words = [job_id, "budget.max_attempts_per_activation=unlimited", "budget.max_activations=4"]
    assert command(_set_args(workspace_name, *words), _context(tmp_path)) == 0
    capsys.readouterr()
    doc = v3.state_of(v3.find(workspace, job_id))
    assert doc.budget_override == {"maximum_attempts_per_activation": None, "maximum_activations": 4}
    assert _applied(workspace, job_id)[-1]["action"] == "set_budget"


def test_request_envelopes_carry_the_budget_and_the_far_side_cannot_change_it(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    ref = _job(tmp_path, workspace, "budget-protocol")
    argv = ["job", "request-envelopes", "set_budget", "--workspace", workspace_name, "--max-total-attempts=7"]
    argv += ["--operator=Test User <tester@example.test>", "--reason=protocol", "--json", ref.job_id]
    assert command(argv, _context(tmp_path)) == 0
    document = json.loads(capsys.readouterr().out)
    (envelope,) = document["envelopes"]
    assert envelope["budget"] == {"maximum_total_attempts": 7}
    arguments = argparse.Namespace(
        job_id=[ref.job_id],
        action="set_budget",
        reason="protocol",
        priority=None,
        override_step=None,
        force=False,
        destination=None,
        maximum_total_attempts=7,
    )
    operator = "Test User <tester@example.test>"
    assert job_cli._validate_remote_envelopes(document, arguments, operator) == [envelope]
    changed = {**document, "envelopes": [{**envelope, "budget": {"maximum_total_attempts": None}}]}
    with pytest.raises(ValueError, match="'budget' disagrees"):
        job_cli._validate_remote_envelopes(changed, arguments, operator)


def test_request_envelopes_carry_keep_budget_and_the_far_side_cannot_change_it(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    ref = _job(tmp_path, workspace, "keep-protocol")
    argv = ["job", "request-envelopes", "restart", "--workspace", workspace_name, "--keep-budget"]
    argv += ["--operator=Test User <tester@example.test>", "--reason=protocol", "--json", ref.job_id]
    assert command(argv, _context(tmp_path)) == 0
    document = json.loads(capsys.readouterr().out)
    (envelope,) = document["envelopes"]
    assert envelope["keep_budget"] is True
    fields = {
        "job_id": [ref.job_id],
        "action": "restart",
        "reason": "protocol",
        "priority": None,
        "override_step": None,
    }
    kept = argparse.Namespace(**fields, force=False, destination=None, keep_budget=True)
    operator = "Test User <tester@example.test>"
    assert job_cli._validate_remote_envelopes(document, kept, operator) == [envelope]
    # The far side may neither drop the member asked for nor add one that was not.
    dropped = {**document, "envelopes": [{key: value for key, value in envelope.items() if key != "keep_budget"}]}
    with pytest.raises(ValueError, match="'keep_budget' disagrees"):
        job_cli._validate_remote_envelopes(dropped, kept, operator)
    plain = argparse.Namespace(**fields, force=False, destination=None, keep_budget=False)
    with pytest.raises(ValueError, match="'keep_budget' disagrees"):
        job_cli._validate_remote_envelopes(document, plain, operator)


def test_remote_request_passes_the_budget_options_to_the_far_side(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[list[str]] = []

    def fake_adapter(_bundle: object, _verb: str, payload: dict[str, list[str]], **_options: object) -> dict:
        calls.append(payload["argv"])
        return {"returncode": 3, "stderr": "stop"}

    monkeypatch.setattr(job_cli, "resolve_remote", lambda *_args, **_kwargs: argparse.Namespace(bundle=tmp_path))
    monkeypatch.setattr(job_cli, "run_adapter", fake_adapter)
    namespace = argparse.Namespace(
        action="set_budget",
        reason="r",
        job_id=["abc"],
        priority=None,
        override_step=None,
        destination=None,
        force=False,
        adapter_timeout=None,
        maximum_attempts_per_activation=None,
        maximum_activations=5,
    )
    binding = job_cli.WorkspaceBinding("host:ws", "host", None)
    identity = job_cli._resolve_request_identity(None)
    assert job_cli.request_remote_job_result(binding, _context(tmp_path), namespace, identity) == (3, "", "stop")
    (argv,) = calls
    assert "--max-attempts-per-activation=unlimited" in argv and "--max-activations=5" in argv
    assert not any(part.startswith("--max-total-attempts") for part in argv)
    assert "--keep-budget" not in argv
    calls.clear()
    fields = {name: value for name, value in vars(namespace).items() if not name.startswith("maximum_")}
    namespace = argparse.Namespace(**{**fields, "action": "restart", "keep_budget": True})
    assert job_cli.request_remote_job_result(binding, _context(tmp_path), namespace, identity) == (3, "", "stop")
    (argv,) = calls
    assert argv[argv.index("--keep-budget") + 1 :] == ["abc"]


def test_the_removed_confirm_launches_ended_verb_is_refused(tmp_path: Path, capsys) -> None:
    # Operator attestation of a dead owner replaces it (workspace attest-dead OWNER).
    assert command(["job", "confirm-launches-ended", "x"], _context(tmp_path)) == 2
    assert "invalid choice: 'confirm-launches-ended'" in capsys.readouterr().err


def test_protocol_request_envelopes_and_publish_requests_are_verbatim(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    ref = _job(tmp_path, workspace, "protocol")
    argv = ["job", "request-envelopes", "pause", "--workspace", workspace_name]
    argv += ["--operator=Test User <tester@example.test>", "--reason=protocol", "--json", ref.job_id]
    assert command(argv, _context(tmp_path)) == 0
    document = json.loads(capsys.readouterr().out)
    assert document["format"] == "httk-workflow-request-envelopes" and document["format_version"] == 2
    assert document["job_keys"] == [ref.job_key]
    (envelope,) = document["envelopes"]
    assert envelope["format_version"] == 3 and envelope["placement"] == "project/protocol"
    signed = sign_document(envelope, seed_path=identity_key_paths("tester")[0])
    publish = ["job", "publish-requests", "--workspace", workspace_name, "--document", json.dumps(signed)]
    assert command(publish, _context(tmp_path)) == 0
    capsys.readouterr()
    applied = _applied(workspace, ref.job_id)
    assert len(applied) == 1 and applied[0]["request_id"] == signed["request_id"]
    assert applied[0]["operator_key"] == signed["operator_key"]
    assert not _requests(workspace)


def _document(job_id: str, placement: str = "project/x") -> dict[str, object]:
    return {
        "format": "httk-workflow-request",
        "format_version": 3,
        "request_id": str(uuid.uuid4()),
        "job_id": job_id,
        "placement": placement,
        "action": "pause",
        "operator": "Test User <tester@example.test>",
        "reason": "protocol",
        "created_at": "2026-01-01T00:00:00Z",
    }


def test_publish_requests_locates_all_jobs_before_posting_and_checks_signatures(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    first = _job(tmp_path, workspace, "first-protocol")
    publish = ["job", "publish-requests", "--workspace", workspace_name]
    documents = [_document(first.job_id, "project/first-protocol"), _document(str(uuid.uuid4()))]
    argv = [*publish, *(part for document in documents for part in ("--document", json.dumps(document)))]
    assert command(argv, _context(tmp_path)) == 2
    assert "job does not exist" in capsys.readouterr().err
    assert not _requests(workspace)

    forged = {**sign_document(documents[0], seed_path=identity_key_paths("tester")[0]), "reason": "changed"}
    assert command([*publish, "--document", json.dumps(forged)], _context(tmp_path)) == 2
    assert "signature" in capsys.readouterr().err
    assert not _requests(workspace)


def test_local_batch_validates_every_signature_before_posting(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    refs = [_job(tmp_path, workspace, tag) for tag in ("batch-one", "batch-two")]
    original = job_cli.sign_document
    calls = 0

    def tamper_second(document: dict[str, object], *, seed_path: Path) -> dict[str, object]:
        nonlocal calls
        calls += 1
        signed = original(document, seed_path=seed_path)
        if calls == 2:
            signed["reason"] = "tampered"
        return signed

    monkeypatch.setattr(job_cli, "sign_document", tamper_second)
    assert command(_request_args(workspace_name, *(ref.job_id for ref in refs)), _context(tmp_path)) == 2
    assert not _requests(workspace)


def test_remote_envelope_correspondence_keeps_tag_prefixes_and_rejects_impersonation(tmp_path: Path) -> None:
    job_id = str(uuid.uuid4())
    key = f"correspondence--{job_id}"
    envelope = {**_document(job_id), "reason": "correspondence"}
    arguments = argparse.Namespace(
        job_id=["correspondence"],
        action="pause",
        reason="correspondence",
        priority=None,
        override_step=None,
        force=False,
        destination=None,
    )
    operator = "Test User <tester@example.test>"

    def document(envelope: dict[str, object], key: str) -> dict[str, object]:
        return {
            "format": "httk-workflow-request-envelopes",
            "format_version": 2,
            "envelopes": [envelope],
            "job_keys": [key],
        }

    assert job_cli._validate_remote_envelopes(document(envelope, key), arguments, operator) == [envelope]

    other_id = str(uuid.uuid4())
    arguments.job_id = [job_id]
    with pytest.raises(ValueError, match="UUID selector"):
        job_cli._validate_remote_envelopes(
            document({**envelope, "job_id": other_id}, f"{job_id}--{other_id}"), arguments, operator
        )
    with pytest.raises(ValueError, match="job key disagrees"):
        job_cli._validate_remote_envelopes(document(envelope, f"correspondence--{other_id}"), arguments, operator)
    with pytest.raises(ValueError, match="'action' disagrees"):
        job_cli._validate_remote_envelopes(document({**envelope, "action": "cancel"}, key), arguments, operator)


def test_default_operator_identity_is_recorded_and_signs_request(tmp_path: Path) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "default").job_id

    assert command(_request_args(workspace_name, job_id), _context(tmp_path)) == 0
    (request,) = _applied(workspace, job_id)
    assert request["operator"] == "Test User <tester@example.test>"
    assert request["operator_key"] == identity_public_key(identity_key_paths("tester")[0])


def test_configured_identity_without_key_fails_loudly(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "missing-key").job_id
    key_path = identity_key_paths("tester")[0]
    key_path.unlink()

    assert command(_request_args(workspace_name, job_id), _context(tmp_path)) == 2
    error = capsys.readouterr().err
    assert f"identity 'tester' has no signing key at {key_path}" in error
    assert "httk identity add-key tester FILE" in error and "httk identity use-key tester#sha256:" in error
    assert not _requests(workspace)


def test_named_operator_identity_selects_its_key(tmp_path: Path) -> None:
    write_identity_config(
        {
            "identities": {
                "tester": {"name": "Test User", "email": "tester@example.test"},
                "bot": {"name": "Build Bot", "email": "bot@example.test"},
            },
            "default_identity": "tester",
        }
    )
    ensure_identity_key("bot")
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "named").job_id

    assert command(_request_args(workspace_name, job_id) + ["--operator", "bot"], _context(tmp_path)) == 0
    (request,) = _applied(workspace, job_id)
    assert request["operator"] == "Build Bot <bot@example.test>"
    assert request["operator_key"] == identity_public_key(identity_key_paths("bot")[0])


def test_unknown_operator_identity_publishes_nothing(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "unknown").job_id

    assert command(_request_args(workspace_name, job_id) + ["--operator", "missing"], _context(tmp_path)) == 2
    assert "configured identities: tester" in capsys.readouterr().err
    assert not _requests(workspace)


def test_request_without_any_identity_is_refused(tmp_path: Path, capsys) -> None:
    identity_config_path().unlink()
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "no-identity").job_id

    assert command(_request_args(workspace_name, job_id), _context(tmp_path)) == 2
    error = capsys.readouterr().err
    assert "no operator identity is configured" in error and "run `httk setup`" in error
    assert not _requests(workspace)


def test_literal_operator_label_is_passed_through(tmp_path: Path) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "literal").job_id

    argv = _request_args(workspace_name, job_id) + ["--operator", "Ext Person <ext@x>"]
    assert command(argv, _context(tmp_path)) == 0
    assert _applied(workspace, job_id)[0]["operator"] == "Ext Person <ext@x>"


def test_literal_operator_on_empty_machine_publishes_unsigned_request(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "empty-config"))
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "empty-data"))
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "literal-empty").job_id

    assert command(_request_args(workspace_name, job_id) + ["--operator", "Ext <e@x>"], _context(tmp_path)) == 0
    assert _applied(workspace, job_id)[0]["operator"] == "Ext <e@x>"
    assert "operator_key" not in _applied(workspace, job_id)[0]


def test_wait_returns_zero_when_manager_pauses_jobs(tmp_path: Path, capsys, monkeypatch) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_ids = [_job(tmp_path, workspace, tag).job_id for tag in ("first", "second")]

    with TaskManager(workspace, heartbeat_interval=0.01) as manager:
        monkeypatch.setattr(job_cli.time, "sleep", lambda _: manager.tick())
        assert command(_request_args(workspace_name, *job_ids) + ["--wait"], _context(tmp_path)) == 0

    output = capsys.readouterr().out
    assert output.count("state=paused") == 2


def test_wait_reports_terminal_state_and_exits_one(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "finished").job_id
    with TaskManager(workspace, heartbeat_interval=0.01) as manager:
        manager.run_until_idle(timeout=60)
        assert v3.find(workspace, job_id).state == "succeeded"
        assert command(_request_args(workspace_name, job_id) + ["--wait"], _context(tmp_path)) == 1

    assert "refused\tthe job is already succeeded" in capsys.readouterr().out


def test_wait_does_not_accept_pause_superseded_after_immediate_apply(tmp_path: Path, capsys) -> None:
    workspace, _workspace_name = _new_workspace(tmp_path)
    ref = _job(tmp_path, workspace, "superseded-pause")
    pause = job_cli.publish_job_requests(workspace, [ref], action="pause", reason="pause first")
    assert serve_requests(workspace, pause)[0].status == "applied"

    paused_ref = _kernel.locate(workspace, ref.job_id, placement_hint=None, exhaustive=True)
    assert paused_ref is not None and paused_ref.state == "paused"
    cancel = job_cli.publish_job_requests(workspace, [paused_ref], action="cancel", reason="cancel afterward")
    assert serve_requests(workspace, cancel)[0].status == "applied"

    status = job_cli._complete_job_requests(workspace, pause, wait=True, timeout=0)

    assert status == 1
    assert "pause superseded" in capsys.readouterr().out


def test_wait_without_live_manager_fails_after_publishing(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "unserved").job_id

    assert command(_request_args(workspace_name, job_id) + ["--wait"], _context(tmp_path)) == 0
    captured = capsys.readouterr()
    assert not captured.err
    assert "\tapplied\t" in captured.out and "state=paused" in captured.out
    assert not _requests(workspace)


def test_wait_timeout_names_pending_job_and_keeps_request(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    ref = _job(tmp_path, workspace, "pending")

    with _kernel.register_owner(workspace, kind="manager", label="held", allocation=None, advertised={}) as owner:
        owned = _kernel.claim(workspace, owner, ref)
        assert owned is not None
        argv = _request_args(workspace_name, ref.job_id) + ["--wait", "--timeout", "0.01"]
        assert command(argv, _context(tmp_path)) == 1
        owned.give_back()

    captured = capsys.readouterr()
    assert "timeout" in captured.out and ref.job_id in captured.out
    assert _requests(workspace)


@pytest.mark.parametrize(
    ("verb", "start", "end"),
    [("cancel", "ready", "cancelled"), ("pause", "ready", "paused"), ("resume", "paused", "ready")],
)
def test_each_request_verb_applies_its_action_locally(tmp_path: Path, capsys, verb: str, start: str, end: str) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, verb).job_id
    if start == "paused":
        assert command(_request_args(workspace_name, job_id), _context(tmp_path)) == 0
    assert v3.find(workspace, job_id).state == start

    assert command(["job", verb, "-w", workspace_name, job_id], _context(tmp_path)) == 0
    assert "\tapplied\t" in capsys.readouterr().out
    assert v3.find(workspace, job_id).state == end
    assert _applied(workspace, job_id)[-1]["reason"] == f"httk job {verb}"


@pytest.mark.parametrize(
    ("argv", "action", "options"),
    [
        (["job", "cancel"], "cancel", []),
        (["job", "pause"], "pause", []),
        (["job", "resume", "--keep-budget"], "continue", ["--keep-budget"]),
        (["job", "restart", "--force"], "restart", ["--force"]),
        (["job", "set", "step=relax", "--keep-budget"], "override_step", ["--override-step=relax", "--keep-budget"]),
        (["job", "set", "workflow=demo@v1"], "set_workflow", ["--workflow=demo@v1"]),
    ],
)
def test_request_verbs_forward_their_action_to_a_remote(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, argv: list[str], action: str, options: list[str]
) -> None:
    calls: list[list[str]] = []

    def fake_adapter(_bundle: object, _verb: str, payload: dict[str, list[str]], **_options: object) -> dict:
        calls.append(payload["argv"])
        return {"returncode": 3, "stderr": "stop"}

    binding = job_cli.WorkspaceBinding("host:ws", "host", None)
    monkeypatch.setattr(job_cli, "_resolve_binding", lambda *_args: (binding, None))
    monkeypatch.setattr(job_cli, "resolve_remote", lambda *_args, **_kwargs: argparse.Namespace(bundle=tmp_path))
    monkeypatch.setattr(job_cli, "read_metadata", lambda _bundle: {"kind": "ssh"})
    monkeypatch.setattr(job_cli, "run_adapter", fake_adapter)
    job_id = str(uuid.uuid4())

    assert command([*argv, "--workspace", "host:ws", job_id], _context(tmp_path)) == 2
    (sent,) = calls
    assert sent[:4] == [*REMOTE_JOB_REQUEST_ENVELOPES_COMMAND, action]
    assert "--workspace=ws" in sent and f"--reason=httk job {argv[1]}" in sent and sent[-1] == job_id
    assert all(option in sent for option in options)


def _mapping(tmp_path: Path, workspace: Workspace, tag: str) -> dict[str, object]:
    installed = _store.lookup(workspace, "demo") or v3.install(workspace, tmp_path / "package")
    return v3.job_mapping(installed, {"start": "succeed"}, tag=tag, placement=f"project/{tag}")


def _link(mapping: dict[str, object]) -> tuple[str, str, str]:
    job = JobDefinition.from_mapping(mapping)
    return job.id, job.job_key, str(job.placement)


def _child_of(child: dict[str, object], parent: dict[str, object]) -> None:
    job_id, key, placement = _link(parent)
    child["parent"] = {
        "workspace_id": "2d7f3f6e-6f7a-4a4b-9a43-4c1f0d6c8e03",
        "job_id": job_id,
        "job_key": key,
        "placement": placement,
        "activation_id": str(uuid.uuid4()),
        "spawn_id": str(uuid.uuid4()),
    }


def _failed(
    workspace: Workspace,
    mapping: dict[str, object],
    waits_on: tuple[tuple[str, str, str], ...] = (),
    *,
    state: str = "failed",
    started: bool = False,
    spawned: tuple[tuple[str, dict[str, object]], ...] = (),
) -> _kernel.JobRef:
    """Place a failed job; with *waits_on* (``(job_id, job_key, placement)`` per child) it failed at its wait.

    *started* records a started attempt, so a revival needs a second one (beyond the default budget of one).
    *spawned* records published children (``(label, mapping)`` each), the ones a rerun spawn reuses.
    """

    job = JobDefinition.from_mapping(mapping)
    doc = StateDoc.empty(job.id)
    if started:
        doc = doc.next_activation("start", "initial").next_attempt("launch", unclean=False)
        assert doc.attempt is not None
        doc = doc.with_phase("launching", str(doc.attempt["id"])).with_phase("idle", None)
    doc = doc.with_failure({"code": "dependency_failure", "message": "a child failed"})
    if waits_on:
        children = [
            {"label": None, "job_id": job_id, "job_key": key, "placement_hint": placement}
            for job_id, key, placement in waits_on
        ]
        doc = doc.updated(join={"condition": "all_succeeded", "count": 0, "next_step": "gather", "children": children})
    if spawned:
        records = []
        for label, child in spawned:
            job_id, key, placement = _link(child)
            records.append({"label": label, "job_id": job_id, "job_key": key, "placement": placement})
        doc = doc.with_children(records)
    with v3.cli_owner(workspace) as owner:
        staging = owner.scratch("submit") / "job"
        staging.mkdir()
        (staging / "job.json").write_bytes(job.encode())
        (staging / "state.json").write_bytes(encode_state(doc))
        return _kernel.submit(workspace, owner, staging, state=state)


def test_continue_tree_resumes_failed_descendants_deepest_first(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    tree = [_mapping(tmp_path, workspace, tag) for tag in ("grandchild", "child", "parent")]
    _child_of(tree[0], tree[1])
    _child_of(tree[1], tree[2])
    grandchild = _failed(workspace, tree[0])
    child = _failed(workspace, tree[1], (_link(tree[0]),))
    parent = _failed(workspace, tree[2], (_link(tree[1]),))

    assert (
        command([*_request_args(workspace_name, parent.job_id, action="continue"), "--tree"], _context(tmp_path)) == 0
    )
    lines = capsys.readouterr().out.splitlines()
    assert [line.split("\t", 1)[0] for line in lines] == [grandchild.job_id, child.job_id, parent.job_id]
    assert all("\tapplied\t" in line for line in lines)
    assert [v3.find(workspace, ref.job_id).state for ref in (grandchild, child, parent)] == [
        "ready",
        "waiting",
        "waiting",
    ]
    assert not _requests(workspace)


def test_continue_notes_the_children_that_would_fail_a_reopened_wait(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    child_mapping, parent_mapping = _mapping(tmp_path, workspace, "child"), _mapping(tmp_path, workspace, "parent")
    _child_of(child_mapping, parent_mapping)
    child = _failed(workspace, child_mapping)
    ghost = str(uuid.uuid4())
    parent = _failed(workspace, parent_mapping, (_link(child_mapping), (ghost, f"ghost--{ghost}", "project/x")))

    assert command(_request_args(workspace_name, parent.job_id, action="continue"), _context(tmp_path)) == 0
    err = capsys.readouterr().err
    assert f"note: {child.job_key} is still failed; the reopened wait of {parent.job_key} fails again" in err
    assert "job resume --tree also resumes failed descendants" in err
    assert f"note: ghost--{ghost} was not found at its placement" in err
    assert v3.find(workspace, parent.job_id).state == "waiting"
    assert v3.find(workspace, child.job_id).state == "failed"


def test_restart_is_an_action_and_takes_force(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    child = _mapping(tmp_path, workspace, "child")
    parent = _failed(workspace, _mapping(tmp_path, workspace, "parent"), (_link(child),))

    assert (
        command([*_request_args(workspace_name, parent.job_id, action="restart"), "--force"], _context(tmp_path)) == 0
    )
    assert "\tapplied\t" in capsys.readouterr().out
    restarted = v3.find(workspace, parent.job_id)
    assert restarted.state == "ready" and v3.state_of(restarted).join is None


def test_continue_tree_stops_at_a_descendant_that_does_not_resume(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    tree = [_mapping(tmp_path, workspace, tag) for tag in ("leaf", "child", "parent")]
    _child_of(tree[0], tree[1])
    _child_of(tree[1], tree[2])
    # The leaf's budget allows one attempt, which it used: kept as it is, its revival lands failed again.
    leaf = _failed(workspace, tree[0], started=True)
    child = _failed(workspace, tree[1], (_link(tree[0]),))
    parent = _failed(workspace, tree[2], (_link(tree[1]),))

    argv = [*_request_args(workspace_name, parent.job_id, action="continue"), "--tree", "--keep-budget"]
    assert command(argv, _context(tmp_path)) == 1
    captured = capsys.readouterr()
    (line,) = captured.out.splitlines()
    assert line.startswith(f"{leaf.job_id}\t") and line.endswith("state=failed")
    for ref in (child, parent):
        assert (
            f"not posted: {ref.job_key} (an earlier request in the tree was applied but left the job failed; "
            "resolve it and rerun job resume --tree)"
        ) in captured.err
    assert [v3.find(workspace, ref.job_id).state for ref in (leaf, child, parent)] == ["failed"] * 3
    assert not _requests(workspace)


def test_continue_tree_restores_budgets_and_forwards_keep_budget(
    tmp_path: Path, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    tree = [_mapping(tmp_path, workspace, tag) for tag in ("leaf", "child", "parent")]
    _child_of(tree[0], tree[1])
    _child_of(tree[1], tree[2])
    leaf = _failed(workspace, tree[0], started=True)
    child = _failed(workspace, tree[1], (_link(tree[0]),))
    parent = _failed(workspace, tree[2], (_link(tree[1]),))
    seen: list[object] = []
    # A local tree prepares each job's request just before posting and serving it (_prepare_job_requests).
    original = job_cli._prepare_job_requests

    def spy(*args: object, **kwargs: object) -> object:
        seen.append(kwargs.get("keep_budget"))
        return original(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(job_cli, "_prepare_job_requests", spy)
    # Without --keep-budget the leaf's revival restores its declared attempt, so the whole tree resumes.
    argv = [*_request_args(workspace_name, parent.job_id, action="continue"), "--tree"]
    assert command(argv, _context(tmp_path)) == 0
    capsys.readouterr()
    assert seen == [False, False, False]
    assert v3.state_of(v3.find(workspace, leaf.job_id)).budget_override == {"maximum_attempts_per_activation": 2}
    assert [v3.find(workspace, ref.job_id).state for ref in (leaf, child, parent)] == ["ready", "waiting", "waiting"]

    # --keep-budget is forwarded to every descendant's continue.
    second = tmp_path / "second"
    second.mkdir()
    workspace, workspace_name = _new_workspace(second)
    tree = [_mapping(second, workspace, tag) for tag in ("leaf", "child", "parent")]
    _child_of(tree[0], tree[1])
    _child_of(tree[1], tree[2])
    _failed(workspace, tree[0])
    _failed(workspace, tree[1], (_link(tree[0]),))
    parent = _failed(workspace, tree[2], (_link(tree[1]),))
    seen.clear()
    argv = [*_request_args(workspace_name, parent.job_id, action="continue"), "--tree", "--keep-budget"]
    assert command(argv, _context(tmp_path)) == 0
    assert seen == [True, True, True]


def test_continue_tree_notes_the_children_it_does_not_resume(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    tree = [_mapping(tmp_path, workspace, tag) for tag in ("failed-child", "cancelled-child", "parent")]
    _child_of(tree[0], tree[2])
    _child_of(tree[1], tree[2])
    failed = _failed(workspace, tree[0])
    cancelled = _failed(workspace, tree[1], state="cancelled")
    ghost = str(uuid.uuid4())
    waits_on = (_link(tree[0]), _link(tree[1]), (ghost, f"ghost--{ghost}", "project/x"))
    parent = _failed(workspace, tree[2], waits_on)

    assert (
        command([*_request_args(workspace_name, parent.job_id, action="continue"), "--tree"], _context(tmp_path)) == 0
    )
    err = capsys.readouterr().err
    assert f"note: {cancelled.job_key} is still cancelled; the reopened wait of {parent.job_key} fails again" in err
    assert f"note: ghost--{ghost} was not found at its placement" in err
    assert failed.job_key not in err
    assert v3.find(workspace, failed.job_id).state == "ready"
    assert v3.find(workspace, parent.job_id).state == "waiting"


def test_remote_envelopes_note_a_failed_child_and_suggest_tree(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    child_mapping, parent_mapping = _mapping(tmp_path, workspace, "child"), _mapping(tmp_path, workspace, "parent")
    _child_of(child_mapping, parent_mapping)
    child = _failed(workspace, child_mapping)
    parent = _failed(workspace, parent_mapping, (_link(child_mapping),))
    argv = ["job", "request-envelopes", "continue", "--workspace", workspace_name]
    argv += ["--operator=Test User <tester@example.test>", "--reason=protocol", "--json", parent.job_id]
    assert command(argv, _context(tmp_path)) == 0
    err = capsys.readouterr().err
    assert f"note: {child.job_key} is still failed; the reopened wait of {parent.job_key} fails again" in err
    assert "job resume --tree also resumes failed descendants" in err


def test_continue_notes_a_held_child_and_tree_does_not_expand_it(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    child_mapping, parent_mapping = _mapping(tmp_path, workspace, "child"), _mapping(tmp_path, workspace, "parent")
    _child_of(child_mapping, parent_mapping)
    child = _failed(workspace, child_mapping)
    parent = _failed(workspace, parent_mapping, (_link(child_mapping),))

    with _kernel.register_owner(workspace, kind="manager", label="held", allocation=None, advertised={}) as owner:
        owned = _kernel.claim(workspace, owner, child)
        assert owned is not None
        argv = [*_request_args(workspace_name, parent.job_id, action="continue"), "--tree"]
        assert command(argv, _context(tmp_path)) == 0
        owned.give_back()

    captured = capsys.readouterr()
    assert (
        f"note: {child.job_key} is held by an owner right now; the reopened wait of {parent.job_key} fails again if "
        "it is released still failed or cancelled"
    ) in captured.err
    assert "was not found" not in captured.err
    # Only the parent was posted: the held child is not expanded.
    (line,) = captured.out.splitlines()
    assert line.startswith(f"{parent.job_id}\t")
    assert v3.find(workspace, parent.job_id).state == "waiting"
    assert v3.find(workspace, child.job_id).state == "failed"


def _restart_family(tmp_path: Path, workspace: Workspace, child_state: str) -> tuple[_kernel.JobRef, ...]:
    """A failed parent that spawned child ``x`` (left in *child_state*) and failed at its wait."""

    child_mapping, parent_mapping = _mapping(tmp_path, workspace, "child"), _mapping(tmp_path, workspace, "parent")
    _child_of(child_mapping, parent_mapping)
    child = _failed(workspace, child_mapping, state=child_state)
    parent = _failed(workspace, parent_mapping, (_link(child_mapping),), spawned=(("x", child_mapping),))
    return parent, child


@pytest.mark.parametrize(
    ("child_state", "shown"), [("failed", "failed dependency_failure"), ("cancelled", "cancelled")]
)
def test_restart_refuses_a_job_whose_rerun_spawn_reuses_a_failed_or_cancelled_child(
    tmp_path: Path, capsys, child_state: str, shown: str
) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    parent, child = _restart_family(tmp_path, workspace, child_state)

    assert command(_request_args(workspace_name, parent.job_id, action="restart"), _context(tmp_path)) == 1
    captured = capsys.readouterr()
    assert not captured.out and not _requests(workspace)
    assert (
        f"error: x {child.job_key} is {shown}; a restart reruns the spawning step, which reuses it\n"
        f"resume failed descendants and the parent with "
        f"'httk job resume --tree {parent.job_key}'; delete a child with 'httk job delete' "
        "to have the step create a fresh one; or pass --force to restart anyway\n"
    ) == captured.err
    assert v3.find(workspace, parent.job_id).state == "failed"
    # --state selections are checked too.
    argv = ["job", "restart", "--workspace", workspace_name, "--reason", "r", "--state", "failed"]
    assert command(argv, _context(tmp_path)) == 1
    assert "a restart reruns the spawning step" in capsys.readouterr().err and not _requests(workspace)

    argv = [*_request_args(workspace_name, parent.job_id, action="restart"), "--force"]
    assert command(argv, _context(tmp_path)) == 0
    assert "\tapplied\t" in capsys.readouterr().out
    assert v3.find(workspace, parent.job_id).state == "ready"


def test_restart_of_a_job_whose_children_succeeded_is_not_refused(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    parent, _child = _restart_family(tmp_path, workspace, "succeeded")

    assert command(_request_args(workspace_name, parent.job_id, action="restart"), _context(tmp_path)) == 0
    assert "\tapplied\t" in capsys.readouterr().out
    assert v3.find(workspace, parent.job_id).state == "ready"


def test_request_envelopes_refuse_a_restart_that_reuses_a_failed_child(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    parent, child = _restart_family(tmp_path, workspace, "failed")
    argv = ["job", "request-envelopes", "restart", "--workspace", workspace_name]
    argv += ["--operator=Test User <tester@example.test>", "--reason=protocol", "--json", parent.job_id]

    assert command(argv, _context(tmp_path)) == 2
    captured = capsys.readouterr()
    assert not captured.out
    assert f"error: x {child.job_key} is failed dependency_failure; a restart reruns the spawning step" in captured.err
    assert "or pass --force to restart anyway" in captured.err
    assert command([*argv, "--force"], _context(tmp_path)) == 0
    assert [envelope["job_id"] for envelope in json.loads(capsys.readouterr().out)["envelopes"]] == [parent.job_id]


def _tree(tmp_path: Path, workspace: Workspace) -> tuple[_kernel.JobRef, _kernel.JobRef, _kernel.JobRef]:
    tree = [_mapping(tmp_path, workspace, tag) for tag in ("grandchild", "child", "parent")]
    _child_of(tree[0], tree[1])
    _child_of(tree[1], tree[2])
    grandchild = _failed(workspace, tree[0], started=True)
    child = _failed(workspace, tree[1], (_link(tree[0]),))
    parent = _failed(workspace, tree[2], (_link(tree[1]),))
    return grandchild, child, parent


def test_request_envelopes_tree_expands_deepest_first_and_publish_sequential_serves_in_order(
    tmp_path: Path, capsys
) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    grandchild, child, parent = _tree(tmp_path, workspace)
    argv = ["job", "request-envelopes", "continue", "--workspace", workspace_name, "--tree", "--keep-budget"]
    argv += ["--operator=Test User <tester@example.test>", "--reason=protocol", "--json", parent.job_id]
    assert command(argv, _context(tmp_path)) == 0
    document = json.loads(capsys.readouterr().out)
    assert document["tree"] is True
    assert document["job_keys"] == [grandchild.job_key, child.job_key, parent.job_key]
    pause = ["job", "request-envelopes", "pause", "--workspace", workspace_name, "--tree"]
    pause += ["--operator=x", "--reason=r", "--json", parent.job_id]
    assert command(pause, _context(tmp_path)) == 2
    assert "--tree applies only to the continue action" in capsys.readouterr().err

    # Kept as it is, the grandchild's budget is spent: it lands failed again and the rest are not posted.
    seed = identity_key_paths("tester")[0]
    publish = ["job", "publish-requests", "--workspace", workspace_name, "--sequential"]
    for envelope in document["envelopes"]:
        publish += ["--document", json.dumps(sign_document(envelope, seed_path=seed))]
    assert command(publish, _context(tmp_path)) == 1
    captured = capsys.readouterr()
    (line,) = captured.out.splitlines()
    assert line.startswith(f"{grandchild.job_id}\t") and line.endswith("state=failed")
    for ref in (child, parent):
        assert f"not posted: {ref.job_key} (an earlier request in the tree was applied but left the job failed" in (
            captured.err
        )
    assert [v3.find(workspace, ref.job_id).state for ref in (grandchild, child, parent)] == ["failed"] * 3
    assert not _requests(workspace)


def test_publish_sequential_takes_only_continue_requests(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    ref = _job(tmp_path, workspace, "sequential")
    signed = sign_document(_document(ref.job_id, "project/sequential"), seed_path=identity_key_paths("tester")[0])
    argv = ["job", "publish-requests", "--workspace", workspace_name, "--sequential", "--document", json.dumps(signed)]
    assert command(argv, _context(tmp_path)) == 2
    assert "--sequential is only valid with continue requests" in capsys.readouterr().err
    assert not _requests(workspace)


def _remote_tree_arguments(*job_ids: str) -> argparse.Namespace:
    return argparse.Namespace(
        action="continue",
        reason="tree",
        job_id=list(job_ids),
        priority=None,
        override_step=None,
        destination=None,
        force=False,
        keep_budget=False,
        tree=True,
        wait=False,
        timeout=None,
        adapter_timeout=None,
    )


def _envelopes_document(envelopes: list[dict[str, object]], *, tree: bool = True) -> dict[str, object]:
    document: dict[str, object] = {
        "format": "httk-workflow-request-envelopes",
        "format_version": 2,
        "envelopes": envelopes,
        "job_keys": [f"tag--{envelope['job_id']}" for envelope in envelopes],
    }
    return {**document, "tree": True} if tree else document


def test_remote_tree_envelopes_admit_only_extra_continues_and_need_every_selector(tmp_path: Path, capsys) -> None:
    operator = "Test User <tester@example.test>"
    parent, extra = str(uuid.uuid4()), str(uuid.uuid4())
    continued = [{**_document(job_id), "action": "continue", "reason": "tree"} for job_id in (extra, parent)]
    arguments = _remote_tree_arguments(parent)

    assert job_cli._validate_remote_envelopes(_envelopes_document(continued), arguments, operator) == continued
    assert capsys.readouterr().err == f"note: job resume --tree also resumes tag--{extra}\n"
    # The far side must claim the expansion, and without --tree the count stays strict.
    with pytest.raises(ValueError, match="valid request-envelopes document"):
        job_cli._validate_remote_envelopes(_envelopes_document(continued, tree=False), arguments, operator)
    with pytest.raises(ValueError, match="2 request envelopes for 1 requested jobs"):
        job_cli._validate_remote_envelopes(
            _envelopes_document(continued), argparse.Namespace(**{**vars(arguments), "tree": False}), operator
        )
    with pytest.raises(ValueError, match="'action' disagrees"):
        job_cli._validate_remote_envelopes(
            _envelopes_document([{**continued[0], "action": "cancel"}, continued[1]]), arguments, operator
        )
    with pytest.raises(ValueError, match="no request envelope matches requested selector"):
        job_cli._validate_remote_envelopes(_envelopes_document(continued[:1]), arguments, operator)

    with pytest.raises(ValueError, match="more than one request envelope for a job"):
        job_cli._validate_remote_envelopes(_envelopes_document([continued[1], continued[1]]), arguments, operator)


def test_remote_tree_envelopes_match_an_exact_tag_before_a_prefix(tmp_path: Path, capsys) -> None:
    operator = "Test User <tester@example.test>"
    parent, extra = str(uuid.uuid4()), str(uuid.uuid4())
    continued = [{**_document(job_id), "action": "continue", "reason": "tree"} for job_id in (extra, parent)]
    document = {**_envelopes_document(continued), "job_keys": [f"si-2--{extra}", f"si--{parent}"]}

    assert job_cli._validate_remote_envelopes(document, _remote_tree_arguments("si"), operator) == continued
    # "si" names the job tagged si, so its descendant tagged si-2 is an expansion the operator is told about.
    assert capsys.readouterr().err == f"note: job resume --tree also resumes si-2--{extra}\n"


def test_remote_continue_tree_forwards_tree_and_publishes_sequentially(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    parent = str(uuid.uuid4())
    envelope = {**_document(parent), "action": "continue", "reason": "tree"}
    calls: list[list[str]] = []

    def fake_adapter(_bundle: object, _verb: str, payload: dict[str, list[str]], **_options: object) -> dict:
        calls.append(payload["argv"])
        if len(calls) == 1:
            return {"returncode": 0, "stdout": json.dumps(_envelopes_document([envelope])), "stderr": ""}
        return {"returncode": 0, "stdout": "served\n", "stderr": ""}

    monkeypatch.setattr(job_cli, "resolve_remote", lambda *_args, **_kwargs: argparse.Namespace(bundle=tmp_path))
    monkeypatch.setattr(job_cli, "run_adapter", fake_adapter)
    binding = job_cli.WorkspaceBinding("host:ws", "host", None)
    identity = job_cli._resolve_request_identity(None)
    result = job_cli.request_remote_job_result(binding, _context(tmp_path), _remote_tree_arguments(parent), identity)
    assert result == (0, "served\n", "")
    envelopes, publish = calls
    assert envelopes[envelopes.index("--tree") + 1 :] == [parent]
    assert "--sequential" in publish
    (document,) = [json.loads(part.split("=", 1)[1]) for part in publish if part.startswith("--document=")]
    assert document["job_id"] == parent and "signature" in document


def test_mount_daemon_remotes_refuse_continue_tree(tmp_path: Path, capsys, monkeypatch: pytest.MonkeyPatch) -> None:
    binding = job_cli.WorkspaceBinding("host:ws", "host", None)
    monkeypatch.setattr(job_cli, "_resolve_binding", lambda *_args: (binding, None))
    monkeypatch.setattr(job_cli, "resolve_remote", lambda *_args, **_kwargs: argparse.Namespace(bundle=tmp_path))
    monkeypatch.setattr(job_cli, "read_metadata", lambda _bundle: {"kind": "mount-daemon"})
    argv = ["job", "resume", "--workspace", "host:ws", "--reason", "r", "--tree", str(uuid.uuid4())]
    assert command(argv, _context(tmp_path)) == 2
    assert "--tree is not carried by the workspace daemon protocol; run it on the daemon host" in (
        capsys.readouterr().err
    )


@pytest.mark.parametrize(("child_state", "refused"), [("failed", True), ("ready", False)])
def test_restart_counts_an_owned_child_by_the_state_it_was_claimed_from(
    tmp_path: Path, capsys, child_state: str, refused: bool
) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    parent, child = _restart_family(tmp_path, workspace, child_state)

    with _kernel.register_owner(workspace, kind="manager", label="held", allocation=None, advertised={}) as owner:
        owned = _kernel.claim(workspace, owner, child)
        assert owned is not None
        status = command(_request_args(workspace_name, parent.job_id, action="restart"), _context(tmp_path))
        owned.give_back()
    captured = capsys.readouterr()
    if refused:
        assert status == 1 and not _requests(workspace)
        assert f"error: x {child.job_key} is failed dependency_failure (held by an owner); a restart" in captured.err
    else:
        assert status == 0 and "\tapplied\t" in captured.out


@pytest.mark.parametrize(
    ("action", "options", "extra"),
    [("eject", {"destination": "out"}, {"tree": True}), ("unlock", {}, {"no_copy": True})],
)
def test_remote_envelopes_reject_an_option_member_the_request_did_not_carry(
    action: str, options: dict[str, object], extra: dict[str, object]
) -> None:
    job_id = str(uuid.uuid4())
    envelope = {**_document(job_id), "action": action, **options}
    arguments = argparse.Namespace(
        job_id=[job_id],
        action=action,
        reason="protocol",
        priority=None,
        override_step=None,
        force=False,
        destination=options.get("destination"),
    )
    document = _envelopes_document([envelope], tree=False)
    document["job_keys"] = [f"tag--{job_id}"]
    operator = "Test User <tester@example.test>"
    assert job_cli._validate_remote_envelopes(document, arguments, operator) == [envelope]
    (member,) = extra
    with pytest.raises(ValueError, match=f"'{member}' disagrees"):
        job_cli._validate_remote_envelopes({**document, "envelopes": [{**envelope, **extra}]}, arguments, operator)


def _fake_remote(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str = "ssh") -> list[list[str]]:
    """Bind ``host:ws`` to a remote of *kind* whose adapter records each argv and fails it (exit 3)."""

    calls: list[list[str]] = []

    def fake_adapter(_bundle: object, _verb: str, payload: dict[str, list[str]], **_options: object) -> dict:
        calls.append(payload["argv"])
        return {"returncode": 3, "stderr": "stop"}

    binding = job_cli.WorkspaceBinding("host:ws", "host", None)
    monkeypatch.setattr(job_cli, "_resolve_binding", lambda *_args: (binding, None))
    monkeypatch.setattr(job_cli, "resolve_remote", lambda *_args, **_kwargs: argparse.Namespace(bundle=tmp_path))
    monkeypatch.setattr(job_cli, "read_metadata", lambda _bundle: {"kind": kind})
    monkeypatch.setattr(job_cli, "run_adapter", fake_adapter)
    return calls


def test_ssh_job_eject_forwards_an_eject_request_with_its_destination(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    calls = _fake_remote(tmp_path, monkeypatch)
    job_id = str(uuid.uuid4())

    assert command(["job", "eject", "-w", "host:ws", job_id, "/far/out"], _context(tmp_path)) == 2
    (sent,) = calls
    assert sent[:4] == [*REMOTE_JOB_REQUEST_ENVELOPES_COMMAND, "eject"]
    assert "--destination=/far/out" in sent and "--reason=httk job eject" in sent and sent[-1] == job_id
    calls.clear()
    capsys.readouterr()
    assert command(["job", "eject", "-w", "host:ws", job_id], _context(tmp_path)) == 2
    assert "job eject needs DEST" in capsys.readouterr().err
    for option in (["--tree"], ["--wait"], ["--json"], ["--timeout", "5"]):
        assert command(["job", "eject", "-w", "host:ws", *option, job_id, "/far/out"], _context(tmp_path)) == 2
        assert "apply to a local workspace" in capsys.readouterr().err
    assert calls == []


def test_ssh_job_unlock_forwards_and_refuses_no_copy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    calls = _fake_remote(tmp_path, monkeypatch)
    job_id = str(uuid.uuid4())

    assert command(["job", "unlock", "-w", "host:ws", job_id], _context(tmp_path)) == 2
    (sent,) = calls
    assert sent[:4] == [*REMOTE_JOB_REQUEST_ENVELOPES_COMMAND, "unlock"] and "--reason=httk job unlock" in sent
    calls.clear()
    assert command(["job", "unlock", "-w", "host:ws", "--no-copy", job_id], _context(tmp_path)) == 2
    assert "--no-copy is not carried to a remote workspace" in capsys.readouterr().err
    assert calls == []


def test_remote_job_unseal_needs_yes_without_a_terminal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    calls = _fake_remote(tmp_path, monkeypatch)
    monkeypatch.setattr(job_cli.sys.stdin, "isatty", lambda: False)

    assert command(["job", "unseal", "-w", "host:ws", str(uuid.uuid4())], _context(tmp_path)) == 1
    assert "requires --yes" in capsys.readouterr().err and calls == []
    assert command(["job", "unseal", "-w", "host:ws", "--yes", str(uuid.uuid4())], _context(tmp_path)) == 2
    assert calls[0][:4] == [*REMOTE_JOB_REQUEST_ENVELOPES_COMMAND, "unseal"]


def test_mount_daemon_job_delete_needs_yes_without_a_terminal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    calls = _fake_remote(tmp_path, monkeypatch, kind="mount-daemon")
    monkeypatch.setattr(job_cli.sys.stdin, "isatty", lambda: False)

    assert command(["job", "delete", "-w", "host:ws", str(uuid.uuid4())], _context(tmp_path)) == 1
    assert "requires --yes" in capsys.readouterr().err and calls == []


def test_request_id_is_refused_for_dedicated_verbs_off_a_workspace_daemon(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "request-id").job_id
    for verb in (["seal"], ["detach"], ["delete", "--yes"], ["eject"]):
        argv = ["job", *verb, "-w", workspace_name, "--request-id", "a" * 32, job_id]
        assert command(argv + (["out"] if verb == ["eject"] else []), _context(tmp_path)) == 2
        assert "--request-id is supported only for one mount-daemon job request" in capsys.readouterr().err
    assert v3.find(workspace, job_id).state == "ready"
    calls = _fake_remote(tmp_path, monkeypatch)
    assert (
        command(["job", "seal", "-w", "host:ws", "--request-id", "a" * 32, str(uuid.uuid4())], _context(tmp_path)) == 2
    )
    assert "--request-id is supported only for one mount-daemon job request" in capsys.readouterr().err
    assert calls == []


def test_job_set_refuses_one_request_id_for_two_kinds_of_key(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "two-kinds").job_id

    argv = [*_set_args(workspace_name, job_id, "priority=3", "budget.max_activations=2"), "--request-id", "b" * 32]
    assert command(argv, _context(tmp_path)) == 2
    assert "--request-id names one daemon command: set one kind of key per call" in capsys.readouterr().err
    assert not _requests(workspace) and v3.find(workspace, job_id).priority != 3


def test_job_set_keeps_the_requests_applied_before_the_one_that_failed(tmp_path: Path, capsys) -> None:
    workspace, workspace_name = _new_workspace(tmp_path)
    job_id = _job(tmp_path, workspace, "partial").job_id

    # A ready job takes a priority but no step override: the priority stays, and the command exits 1.
    assert command(_set_args(workspace_name, job_id, "step=start", "priority=700"), _context(tmp_path)) == 1
    out = capsys.readouterr().out.splitlines()
    assert "\tapplied\t" in out[0] and "\trefused\t" in out[1]
    assert v3.find(workspace, job_id).priority == 700
    assert [entry["action"] for entry in _applied(workspace, job_id)] == ["set_priority", "override_step"]


def test_job_set_takes_a_path_selector_holding_an_equals_sign() -> None:
    assert job_cli._set_word("jobs/run=2/silicon") == "jobs/run=2/silicon"
    assert job_cli._set_word("budget.max_activations=3") == ("budget.max_activations", 3)
    for word in ("run=2", "budget.colour=red"):
        with pytest.raises(argparse.ArgumentTypeError, match="unknown key"):
            job_cli._set_word(word)


def test_job_eject_to_an_unknown_remote_names_the_remote(tmp_path: Path, capsys) -> None:
    assert command(["job", "eject", "-w", "nohost:ws", str(uuid.uuid4())], _context(tmp_path)) == 2
    err = capsys.readouterr().err
    assert "unknown remote: nohost" in err and "needs DEST" not in err

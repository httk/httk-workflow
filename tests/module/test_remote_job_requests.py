"""The request verbs (``job pause`` and its siblings) against a workspace on a remote, end to end over the ``local`` adapter.

Ported from the remote-operator-request half of the pre-redesign ``test_fetch.py`` (its offer/fetch/retire half
was the legacy transfer protocol and is gone; ``test_job_transfer.py`` covers moving jobs).
"""

import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from httk.core.cli import CLIContext
from httk.core.crypto import MLDSA87_ED448_SHAKE256, signature_algorithm_available
from httk.core.identity import (
    ensure_identity_key,
    identity_config_path,
    identity_public_key,
    resolve_operator_identity,
    write_identity_config,
)
from test_moving import WORKFLOW, place

from conftest import configure_identity, fake_remote
from httk.workflow import Workspace, _kernel, _requests
from httk.workflow._state import Release, read_state_unowned
from httk.workflow._util import json_bytes
from httk.workflow.adapter_runtime import MAX_REMOTE_COMMAND_BYTES, _remote_command
from httk.workflow.errors import FormatError
from httk.workflow.projects import initialize_project
from httk.workflow.registry import create_workspace
from httk.workflow.workflow_cli import _job as job_cli
from httk.workflow.workflow_cli import command
from v3_helpers import cli_owner, job_mapping


@dataclass(frozen=True)
class Pair:
    """A project reaching the workspace ``cluster:station`` that holds a ready and a succeeded job."""

    remote: Workspace
    context: CLIContext
    pending: str
    succeeded: str


@pytest.fixture
def pair(tmp_path: Path) -> Pair:
    configure_identity()
    project = tmp_path / "project"
    initialize_project(project, name="requests")
    fake_remote(project, template="local")
    create_workspace("station", tmp_path / "station")
    remote = Workspace(tmp_path / "station", durable=False)
    pending = place(remote, job_mapping(WORKFLOW, {"start": "succeed"}, tag="succeeding"), "ready").job_id
    succeeded = place(remote, job_mapping(WORKFLOW, {"start": "succeed"}, tag="done"), "succeeded").job_id
    return Pair(remote, CLIContext("httk", project), pending, succeeded)


def requests(pair: Pair) -> list[dict[str, object]]:
    return [json.loads(path.read_bytes()) for path in sorted((pair.remote.control / "requests").glob("*.json"))]


def applied(pair: Pair, job_id: str) -> list[dict[str, object]]:
    ref = _kernel.locate(pair.remote, job_id, placement_hint=None, exhaustive=True)
    assert ref is not None
    doc, _damage = read_state_unowned(ref.path / "state.json")
    assert doc is not None
    return [dict(entry) for entry in doc.history_tail if entry.get("event") in {"request_applied", "request_dropped"}]


def request(pair: Pair, *arguments: str) -> int:
    return command(["job", "pause", "--workspace", "cluster:station", *arguments], pair.context)


def test_job_request_forwards_to_remote_workspace(pair: Pair, capsys: pytest.CaptureFixture[str]) -> None:
    assert request(pair, pair.pending, "--reason", "r", "--adapter-timeout", "60") == 0
    output = capsys.readouterr().out
    assert "\tapplied\t" in output
    (document,) = applied(pair, pair.pending)
    assert document["action"] == "pause"
    assert document["operator"] == "Local User <local@example.test>" and document["reason"] == "r"
    assert document["operator_key"] == identity_public_key(resolve_operator_identity("local").seed_path)


def test_job_request_remote_uses_selected_identity(pair: Pair, capsys: pytest.CaptureFixture[str]) -> None:
    write_identity_config(
        {
            "identities": {
                "local": {"name": "Local User", "email": "local@example.test"},
                "bot": {"name": "Build Bot", "email": "bot@example.test"},
            },
            "default_identity": "local",
        }
    )
    ensure_identity_key("bot")
    assert request(pair, pair.pending, "--operator", "bot", "--reason", "r") == 0
    capsys.readouterr()
    (document,) = applied(pair, pair.pending)
    assert document["operator"] == "Build Bot <bot@example.test>"
    assert document["operator_key"] == identity_public_key(resolve_operator_identity("bot").seed_path)


def test_job_request_remote_accepts_tag_prefix_selector(pair: Pair, capsys: pytest.CaptureFixture[str]) -> None:
    assert request(pair, f"succeeding--{pair.pending[:8]}", "--reason", "tag selector") == 0
    output = capsys.readouterr().out
    assert f"{pair.pending}\t" in output and "\tapplied\t" in output


def test_job_request_remote_literal_on_unconfigured_machine_is_unsigned(
    pair: Pair, capsys: pytest.CaptureFixture[str]
) -> None:
    identity_config_path().unlink()
    assert request(pair, pair.pending, "--operator", "External <external@example.test>", "--reason", "r") == 0
    capsys.readouterr()
    (document,) = applied(pair, pair.pending)
    assert "operator_key" not in document and "signature" not in document


def test_job_request_remote_tamper_is_rejected_unpublished(
    pair: Pair, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    original = job_cli.sign_document

    def tamper(document: dict[str, object], *, seed_path: Path) -> dict[str, object]:
        signed = original(document, seed_path=seed_path)
        signed["reason"] = "tampered"
        return signed

    monkeypatch.setattr(job_cli, "sign_document", tamper)
    assert request(pair, pair.pending, "--reason", "r") == 2
    assert "the signature does not verify" in capsys.readouterr().err
    assert requests(pair) == []


def test_job_request_forwards_leading_dash_reason(pair: Pair, capsys: pytest.CaptureFixture[str]) -> None:
    assert request(pair, pair.pending, "--operator=local", "--reason=-maintenance") == 0
    capsys.readouterr()
    (document,) = applied(pair, pair.pending)
    assert document["reason"] == "-maintenance"


def test_job_request_forwards_multiple_ids(pair: Pair, capsys: pytest.CaptureFixture[str]) -> None:
    assert request(pair, pair.pending, pair.succeeded, "--reason", "r") == 1
    output = capsys.readouterr().out
    assert f"{pair.pending}\t" in output and "\tapplied\t" in output
    assert f"{pair.succeeded}\t" in output and "\trefused\t" in output
    assert applied(pair, pair.pending)[0]["operator_key"] == identity_public_key(
        resolve_operator_identity("local").seed_path
    )
    assert requests(pair) == []


def test_job_request_remote_wait_relays_far_side_result(pair: Pair, capsys: pytest.CaptureFixture[str]) -> None:
    assert request(pair, pair.pending, "--reason", "r", "--wait", "--timeout", "0") == 0
    captured = capsys.readouterr()
    assert "\tapplied\t" in captured.out and "state=paused" in captured.out
    assert not captured.err


def test_job_request_relays_remote_failure(pair: Pair, capsys: pytest.CaptureFixture[str]) -> None:
    assert request(pair, "does-not-exist", "--reason", "r") == 2
    error = capsys.readouterr().err
    assert "no job in" in error and "does-not-exist" in error
    assert "remote request failed (exit 2); see the relayed remote error above" in error


#: Tests that create or check composite keys: the backend (cryptography>=48 with OpenSSL >= 3.5) is optional.
_COMPOSITE = pytest.mark.skipif(
    not signature_algorithm_available(MLDSA87_ED448_SHAKE256),
    reason="needs the composite signature backend (cryptography>=48 with OpenSSL >= 3.5)",
)


def _publish_commands(
    monkeypatch: pytest.MonkeyPatch, fail: Callable[[list[str], int], dict[str, Any] | None] | None = None
) -> list[list[str]]:
    """Record every remote publish command the request verbs send, running each unless *fail* answers it.

    :param fail: Called with each publish command and its number (from 1); a result it returns replaces the run.
    """

    commands: list[list[str]] = []
    original = job_cli.run_adapter

    def recording(bundle: Path, operation: str, payload: dict[str, Any], **options: Any) -> dict[str, Any]:
        argv = list(payload["argv"])
        if "publish-requests" in argv:
            commands.append(argv)
            answer = None if fail is None else fail(argv, len(commands))
            if answer is not None:
                return answer
        return original(bundle, operation, payload, **options)

    monkeypatch.setattr(job_cli, "run_adapter", recording)
    return commands


def _documents(command: list[str]) -> list[dict[str, Any]]:
    return [json.loads(item.removeprefix("--document=")) for item in command if item.startswith("--document=")]


def _one_per_command(monkeypatch: pytest.MonkeyPatch) -> None:
    """Send every request (and every awaited request) in a command of its own, whatever its signature's size."""

    monkeypatch.setattr(job_cli, "_document_batches", lambda arguments: [[argument] for argument in arguments])


def _kinds(commands: list[list[str]]) -> list[str]:
    return [
        "preflight"
        if "--preflight" in command
        else "await"
        if any(a.startswith("--await=") for a in command)
        else "post"
        for command in commands
    ]


def _ready_jobs(pair: Pair, count: int, prefix: str, state: str = "ready") -> list[str]:
    return [
        place(pair.remote, job_mapping(WORKFLOW, {"start": "succeed"}, tag=f"{prefix}{index}"), state).job_id
        for index in range(count)
    ]


@_COMPOSITE
def test_composite_signed_requests_are_split_across_remote_commands_that_fit_one_argument(
    pair: Pair, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = [pair.pending, *_ready_jobs(pair, 9, "batch")]
    commands = _publish_commands(monkeypatch)
    assert request(pair, *jobs, "--reason", "r", "--wait", "--timeout", "30") == 0
    output = capsys.readouterr().out
    assert output.count("\tapplied\t") == len(jobs) and output.count("; state=paused") == len(jobs)
    assert "pending-requests" not in output
    # Ten composite-signed envelopes (about 11 KB each) exceed one remote command: they travel in order, in batches,
    # each preflighted before any is posted. Every pause was applied as it was posted, so none is awaited.
    assert _kinds(commands) == ["preflight", "preflight", "post", "post"]
    preflights, posts = commands[:2], commands[2:4]
    assert [_documents(command) for command in preflights] == [_documents(command) for command in posts]
    sent = [document for command in posts for document in _documents(command)]
    assert [document["job_id"] for document in sent] == jobs
    assert all(str(document["operator_key"]).startswith("mldsa87-ed448-shake256:") for document in sent)
    for sent_command in commands:
        assert len(_remote_command({}, sent_command).encode("utf-8")) <= MAX_REMOTE_COMMAND_BYTES
    assert not any("--wait" in sent or any(a.startswith("--timeout") for a in sent) for sent in commands)
    assert all("--report-pending" in sent for sent in posts)
    for job_id in jobs:
        (document,) = applied(pair, job_id)
        assert document["action"] == "pause"
    assert requests(pair) == []


@contextmanager
def _held(pair: Pair, *job_ids: str) -> Iterator[None]:
    """Hold *job_ids* as another owner (a running manager would) meanwhile: a pause posted then stays queued for
    the owner's next boundary. They are released unchanged afterwards."""

    with cli_owner(pair.remote) as owner:
        held = []
        for job_id in job_ids:
            ref = _kernel.locate(pair.remote, job_id, placement_hint=None, exhaustive=True)
            assert ref is not None
            owned = _kernel.claim(pair.remote, owner, ref)
            assert owned is not None
            held.append(owned)
        try:
            yield
        finally:
            for owned in held:
                doc = owned.read_state()
                assert doc is not None
                owned.release(doc, Release(owned.from_state, owned.from_priority))


def test_batched_pauses_are_all_posted_before_one_shared_wait_for_those_left_pending(
    pair: Pair, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = [pair.pending, *_ready_jobs(pair, 2, "wait")]
    _one_per_command(monkeypatch)
    commands = _publish_commands(monkeypatch)
    with _held(pair, *jobs[1:]):
        assert request(pair, *jobs, "--reason", "r", "--wait", "--timeout", "2") == 1
    output = capsys.readouterr().out
    assert _kinds(commands) == ["preflight"] * 3 + ["post"] * 3 + ["await"] * 2
    # Every pause is posted before the first wait. The first was applied as it was posted and is not awaited (a
    # resume of its job before the wait would otherwise leave it polling); the held ones are, under one deadline.
    posted = [_documents(command)[0] for command in commands[3:6]]
    awaited = [
        a.removeprefix("--await=").split(":")[:2] for command in commands[6:] for a in command if "--await=" in a
    ]
    assert awaited == [[document["job_id"], document["request_id"]] for document in posted[1:]]
    timeouts = [float(a.removeprefix("--timeout=")) for command in commands[6:] for a in command if "--timeout=" in a]
    assert len(timeouts) == 2 and timeouts == sorted(timeouts, reverse=True) and timeouts[0] <= 2
    assert all("--wait" in command for command in commands[6:])
    assert f"{jobs[0]}\t" in output and output.count("\tapplied\t") == 1 and output.count("\tqueued\t") == 2
    assert output.count("timeout; still pending") == 2 and "pending-requests" not in output
    assert [document["action"] for document in applied(pair, jobs[0])] == ["pause"]


def test_a_refused_preflight_sends_no_request(
    pair: Pair, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = [pair.pending, *_ready_jobs(pair, 2, "preflight")]
    _one_per_command(monkeypatch)

    def gone(argv: list[str], number: int) -> dict[str, Any] | None:
        # The second job is deleted (on the far side) before its batch is preflighted.
        if number == 2:
            return {"returncode": 2, "stdout": "", "stderr": f"httk: job does not exist: {jobs[1]}\n"}
        return None

    commands = _publish_commands(monkeypatch, gone)
    assert request(pair, *jobs, "--reason", "r") == 2
    error = capsys.readouterr().err
    assert "the far side refused the preflight of batch 2 of 3; none of the 3 requests was sent" in error
    assert _kinds(commands) == ["preflight", "preflight"]
    assert requests(pair) == [] and all(applied(pair, job_id) == [] for job_id in jobs)


def test_a_failed_batch_stops_the_rest_and_says_how_many_were_not_sent(
    pair: Pair, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = [pair.pending, *_ready_jobs(pair, 2, "stop")]
    _one_per_command(monkeypatch)

    def failing(argv: list[str], number: int) -> dict[str, Any] | None:
        posts = number - 3  # three preflights come first
        return {"returncode": 2, "stdout": "", "stderr": "far side failed\n"} if posts == 2 else None

    commands = _publish_commands(monkeypatch, failing)
    assert request(pair, *jobs, "--reason", "r") == 2
    captured = capsys.readouterr()
    assert "far side failed" in captured.err and "1 of 3 requests were not sent after that failure" in captured.err
    assert _kinds(commands) == ["preflight"] * 3 + ["post"] * 2 and f"{jobs[0]}\t" in captured.out
    assert len(applied(pair, jobs[0])) == 1 and applied(pair, jobs[1]) == [] == applied(pair, jobs[2])


@pytest.mark.parametrize("failure", [-9, 3, None])
@pytest.mark.parametrize("leg", ["post", "await"])
def test_any_failure_but_exit_1_stops_the_batches_at_once_with_its_own_status(
    pair: Pair, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, failure: int | None, leg: str
) -> None:
    jobs = [pair.pending, *_ready_jobs(pair, 2, "signal")]
    _one_per_command(monkeypatch)

    def failing(argv: list[str], number: int) -> dict[str, Any] | None:
        # A signal's negative status, an unusual one, or none at all: never folded into a success.
        answer: dict[str, Any] = {"stdout": "", "stderr": "far side killed\n"}
        if failure is not None:
            answer["returncode"] = failure
        if leg == "post" and number == 5:  # the second post, after three preflights
            return answer
        if leg == "await" and any(a.startswith("--await=") for a in argv):
            return answer
        return None

    commands = _publish_commands(monkeypatch, failing)
    with _held(pair, *(jobs if leg == "await" else ())):
        status = request(pair, *jobs, "--reason", "r", "--wait", "--timeout", "0")
    captured = capsys.readouterr()
    if failure is None:
        assert status == 2 and "the remote command's result has no exit status" in captured.err
    else:
        assert status == failure and "far side killed" in captured.err
    expected = ["preflight"] * 3 + (["post"] * 2 if leg == "post" else ["post"] * 3 + ["await"])
    assert _kinds(commands) == expected
    if leg == "post":
        # The first batch was posted, and its outcome is reported.
        assert f"{jobs[0]}\t" in captured.out and "1 of 3 requests were not sent after that failure" in captured.err


@pytest.mark.parametrize(
    "stdout", ["", "pending-requests: [\"0d4c3a3e-2a55-4d6e-9d0c-3f0e1a2b3c4d\"]\n", "pending-requests: {\n"]
)
def test_a_posting_command_that_misreports_its_pending_requests_stops_the_batches(
    pair: Pair, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, stdout: str
) -> None:
    jobs = [pair.pending, *_ready_jobs(pair, 1, "report")]
    _one_per_command(monkeypatch)

    def misreporting(argv: list[str], number: int) -> dict[str, Any] | None:
        return {"returncode": 0, "stdout": stdout, "stderr": ""} if number == 3 else None

    commands = _publish_commands(monkeypatch, misreporting)
    assert request(pair, *jobs, "--reason", "r", "--wait", "--timeout", "0") == 2
    error = capsys.readouterr().err
    assert "the far side " in error and "1 of 2 requests were not sent after that failure" in error
    assert _kinds(commands) == ["preflight"] * 2 + ["post"]


def test_a_tree_stops_at_a_batch_that_did_not_resume_its_job(
    pair: Pair, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = _ready_jobs(pair, 3, "tree", state="failed")
    _one_per_command(monkeypatch)

    def not_resumed(argv: list[str], number: int) -> dict[str, Any] | None:
        # The second job's request is applied but leaves it failed: the far side's --sequential leg exits 1.
        if "--preflight" not in argv and _documents(argv)[0]["job_id"] == jobs[1]:
            return {"returncode": 1, "stdout": f"{jobs[1]}\tx\tapplied\tleft failed; state=failed\n", "stderr": ""}
        return None

    commands = _publish_commands(monkeypatch, not_resumed)
    argv = ["job", "resume", "--workspace", "cluster:station", "--reason", "r", "--tree", *jobs]
    assert command(argv, pair.context) == 1
    captured = capsys.readouterr()
    assert "1 of 3 requests were not sent after that failure" in captured.err
    assert _kinds(commands) == ["preflight"] * 3 + ["post"] * 2
    assert all("--sequential" in command for command in commands)
    assert len(applied(pair, jobs[0])) == 1 and applied(pair, jobs[2]) == []


def test_an_envelope_larger_than_a_request_once_signed_sends_nothing(
    pair: Pair, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    original = job_cli.run_adapter
    sent: list[list[str]] = []

    def bounded(bundle: Path, operation: str, payload: dict[str, Any], **options: Any) -> dict[str, Any]:
        argv = list(payload["argv"])
        result = original(bundle, operation, payload, **options)
        if "request-envelopes" in argv:
            # The unsigned envelope just fits the request bound; its signature takes it past.
            (envelope,) = json.loads(result["stdout"])["envelopes"]
            monkeypatch.setattr(_requests, "MAX_REQUEST_BYTES", len(json_bytes(envelope)))
        else:
            sent.append(argv)
        return result

    monkeypatch.setattr(job_cli, "run_adapter", bounded)
    assert request(pair, pair.pending, "--reason", "r") == 2
    error = capsys.readouterr().err
    assert "signed request envelope 0 is invalid: request is larger than" in error and "nothing was sent" in error
    assert sent == [] and requests(pair) == [] and applied(pair, pair.pending) == []


def test_a_signed_request_is_bounded_as_posted() -> None:
    configure_identity()
    seed_path = resolve_operator_identity("local").seed_path

    def compose(signer: Path | None = None) -> dict[str, object]:
        job_id = "6b0a5d28-6c8e-4b1e-9a49-6a3f0f7f2d10"
        return _requests.compose(
            action="pause", job_id=job_id, placement="p", operator="o", reason="r", seed_path=signer
        )

    limit = len(json_bytes(compose())) + 32
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(_requests, "MAX_REQUEST_BYTES", limit)
        assert len(json_bytes(compose())) <= limit
        # A signature adds far more than the margin: the request as signed, as it would be posted, is refused.
        with pytest.raises(FormatError, match=f"request is larger than {limit} bytes"):
            compose(seed_path)


def test_document_batches_keep_order_and_refuse_an_envelope_no_command_can_carry() -> None:
    budget = job_cli._REMOTE_DOCUMENTS_BUDGET
    documents = [f"--document={index}" + "x" * (budget // 3) for index in range(7)]
    batches = job_cli._document_batches(documents)
    assert [document for batch in batches for document in batch] == documents
    assert [len(batch) for batch in batches] == [2, 2, 2, 1]
    assert job_cli._document_batches([]) == []
    with pytest.raises(ValueError, match="signed request envelope 1 is .* bytes, more than .*; nothing was sent"):
        job_cli._document_batches([documents[0], "--document=" + "x" * budget])


def test_an_oversized_envelope_sends_nothing(
    pair: Pair, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    commands = _publish_commands(monkeypatch)
    monkeypatch.setattr(job_cli, "_REMOTE_DOCUMENTS_BUDGET", 256)
    assert request(pair, pair.pending, "--reason", "r") == 2
    assert "nothing was sent" in capsys.readouterr().err
    assert commands == [] and requests(pair) == [] and applied(pair, pair.pending) == []


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        (["--wait"], "publish-requests needs a --document or an --await"),
        (["--await=x:y:z"], "--await takes --wait"),
        (["--await=x:y:z", "--wait", "--preflight"], "--await takes --wait, and no --document, --preflight"),
        (["--await=not-a-job", "--wait"], "invalid --await 'not-a-job'"),
        (["--document={}", "--preflight", "--wait"], "--preflight posts nothing to wait for"),
        (["--document={}", "--report-pending", "--wait"], "--report-pending takes no --wait"),
        (["--await=x:y:z", "--wait", "--report-pending"], "no --document, --preflight, --sequential or --report"),
    ],
)
def test_the_far_side_refuses_malformed_batch_options(
    pair: Pair, capsys: pytest.CaptureFixture[str], arguments: list[str], message: str
) -> None:
    assert command(["job", "publish-requests", "--workspace", "station", *arguments], pair.context) == 2
    assert message in capsys.readouterr().err


def test_the_far_side_awaits_reports_a_gone_job(pair: Pair, capsys: pytest.CaptureFixture[str]) -> None:
    gone = "6b0a5d28-6c8e-4b1e-9a49-6a3f0f7f2d10"
    request_id = "0d4c3a3e-2a55-4d6e-9d0c-3f0e1a2b3c4d"
    argv = ["job", "publish-requests", "--workspace", "station", f"--await={gone}:{request_id}:", "--wait"]
    assert command(argv, pair.context) == 1
    assert f"{gone}: the job is gone" in capsys.readouterr().out


def test_a_remote_command_longer_than_one_argument_is_a_clear_error() -> None:
    assert _remote_command({}, ["httk", "x" * (MAX_REMOTE_COMMAND_BYTES - 16)])
    with pytest.raises(
        ValueError, match=r"more than the 131071 one command argument can hold \(Linux MAX_ARG_STRLEN\)"
    ):
        _remote_command({}, ["httk", "x" * MAX_REMOTE_COMMAND_BYTES])


def test_a_local_request_larger_than_a_request_once_signed_posts_nothing(
    pair: Pair, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    original = job_cli.sign_document

    def bounded(document: dict[str, object], **options: Any) -> dict[str, object]:
        # The unsigned request just fits the bound; its signature takes it past.
        monkeypatch.setattr(_requests, "MAX_REQUEST_BYTES", len(json_bytes(document)))
        return original(document, **options)

    monkeypatch.setattr(job_cli, "sign_document", bounded)
    assert command(["job", "pause", "--workspace", "station", "--reason", "r", pair.pending], pair.context) == 2
    error = capsys.readouterr().err
    assert "the signed request for" in error and "is invalid: request is larger than" in error
    assert "nothing was posted" in error and requests(pair) == [] and applied(pair, pair.pending) == []

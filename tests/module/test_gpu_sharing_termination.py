"""MPS-aware stops of GPU shares, end to end: the manager freezes a share's scope and detaches its MPS clients
(``terminate_client``) before it signals the attempt, on every stop path; non-share attempts never meet the MPS
control program.

No GPU is needed: the MPS control program is the stand-in of ``fake_mps_control``, whose clients register in
their pipe directory, and the UUID resolution is replaced; the keeper (``_mps_helper.py``) is the real one.
Stops are driven by state (an aged start, a due kill time), not by short wall-clock limits.
"""

import json
import logging
import os
import signal
import subprocess
import time
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from test_binding import _Campaign
from test_gpu_sharing_daemons import _alive, _manager, _until, pids  # noqa: F401  (the fixture)
from test_manager_scheduling import _post

import httk.workflow.manager as manager_module
from conftest import time_limit
from fake_mps_control import write_tool
from httk.workflow import TaskManager, _attempt_process, _attempt_scope, _mps, _mps_helper
from httk.workflow._suspension_guard import record_path
from httk.workflow.manager import RunningAttempt

#: Every test runs with the stand-in control program on ``PATH`` and its processes killed at the end.
pytestmark = pytest.mark.usefixtures("pids")

#: A runner that registers as an MPS client of its share (if any), writes ``seen.json``, and waits for ``go``.
#: On ``SIGTERM`` it records in ``sigterm.json`` whether ``terminate_client`` had already detached it; it then
#: exits, unless ``linger`` exists: then it starts a second client process in its scope and runs on (and, with
#: ``session``, a helper in a session of its own with an empty environment, its pid in ``helper``). With
#: ``orphan`` it starts that client, publishes its outcome and exits, leaving the client in its process group.
_BODY = """
import subprocess
work = Path(os.environ["HTTK_WORKFLOW_WORKDIR"])
pipe, log = os.environ.get("CUDA_MPS_PIPE_DIRECTORY"), os.environ.get("CUDA_MPS_LOG_DIRECTORY")
CHILD = (
    "import os, time\\n"
    "with open(os.path.join(os.environ['CUDA_MPS_PIPE_DIRECTORY'], 'clients'), 'a') as stream:\\n"
    "    stream.write(str(os.getpid()) + chr(10))\\n"
    "with open(os.path.join(os.environ['HTTK_WORKFLOW_WORKDIR'], 'child.tmp'), 'w') as stream:\\n"
    "    stream.write(str(os.getpid()))\\n"
    "os.replace(os.path.join(os.environ['HTTK_WORKFLOW_WORKDIR'], 'child.tmp'),\\n"
    "           os.path.join(os.environ['HTTK_WORKFLOW_WORKDIR'], 'child'))\\n"
    "time.sleep(60)\\n"
)


def detached():
    path = Path(log, "terminated") if log else None
    return path is not None and path.exists() and str(os.getpid()) in path.read_text().split()


def on_term(signum, frame):
    (work / "sigterm.tmp").write_text(json.dumps({"pid": os.getpid(), "detached": detached()}))
    os.replace(work / "sigterm.tmp", work / "sigterm.json")
    if not (work / "linger").exists():
        sys.exit(0)
    if pipe:
        subprocess.Popen([sys.executable, "-c", CHILD])
    if (work / "session").exists():
        helper = subprocess.Popen(
            [sys.executable, "-I", "-c", "import time; time.sleep(60)"], start_new_session=True, env={}
        )
        (work / "helper.tmp").write_text(str(helper.pid))
        os.replace(work / "helper.tmp", work / "helper")


signal.signal(signal.SIGTERM, on_term)
if pipe:
    with open(Path(pipe, "clients"), "a") as stream:
        stream.write(f"{os.getpid()}\\n")
(work / "seen.tmp").write_text(json.dumps({"pid": os.getpid(), "pipe": pipe, "log": log}))
os.replace(work / "seen.tmp", work / "seen.json")
while not (work / "go").exists():
    if (work / "orphan").exists():
        subprocess.Popen([sys.executable, "-c", CHILD])
        while not (work / "child").exists():
            time.sleep(0.02)
        break
    time.sleep(0.02)
publish("succeed")
"""


class _Stops(_Campaign):
    body = _BODY


type _Targets = Mapping[str, Sequence[Collection[int]]]


class _Spy:
    """Record each :meth:`MpsDaemons.quiesce` call and delegate to the real one: its targets, whether every live
    process of them was stopped (frozen) when it was called, which running attempts had a guard record then, the
    health it left, when it was called and how long it took."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.calls: list[dict[str, Any]] = []
        real = _mps.MpsDaemons.quiesce

        def quiesce(daemons: _mps.MpsDaemons, targets: _Targets) -> None:
            at = time.monotonic()
            launches = daemons._manager.owner.path / "launches"
            records = {
                local.attempt_id: record_path(launches, local.attempt_id).exists()
                for local in daemons._manager._running.values()
            }
            members = [pid for scopes in targets.values() for scope in scopes for pid in scope]
            frozen = _attempt_scope.stopped(members, time_limit(2.0))
            started = time.monotonic()
            real(daemons, targets)
            self.calls.append(
                {
                    "targets": {gpu: [set(scope) for scope in scopes] for gpu, scopes in targets.items()},
                    "frozen": frozen,
                    "health": dict(daemons._free.gpu_health),
                    "seconds": time.monotonic() - started,
                    "at": at,
                    "records": records,
                }
            )

        monkeypatch.setattr(_mps.MpsDaemons, "quiesce", quiesce)


class _Signals:
    """Record every signal the manager sends to a process group or to scope pids, when, and which clients had been
    terminated by then (in the ``terminated`` files of :attr:`logs`)."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.sent: list[dict[str, Any]] = []
        self.logs: list[str] = []
        group, scope = _attempt_process.terminate_process, manager_module.signal_pids

        def terminate(process_group: int, signal_number: int = signal.SIGTERM) -> None:
            self._note({process_group}, signal_number)
            group(process_group, signal_number)

        def signal_scope(targets: Iterable[int], signal_number: int) -> None:
            targets = list(targets)
            self._note(set(targets), signal_number)
            scope(targets, signal_number)

        monkeypatch.setattr(_attempt_process, "terminate_process", terminate)
        monkeypatch.setattr(manager_module, "signal_pids", signal_scope)

    def _note(self, targets: set[int], signal_number: int) -> None:
        terminated: set[int] = set()
        for log in self.logs:
            path = Path(log, "terminated")
            if path.exists():
                terminated.update(int(word) for word in path.read_text().split())
        self.sent.append({"to": targets, "signal": signal_number, "at": time.monotonic(), "terminated": terminated})

    def first(self, signal_number: int, pid: int) -> dict[str, Any]:
        """The first *signal_number* sent to *pid* (as a group or a scope member)."""

        return next(sent for sent in self.sent if sent["signal"] == signal_number and pid in sent["to"])


@pytest.fixture
def spy(monkeypatch: pytest.MonkeyPatch) -> _Spy:
    return _Spy(monkeypatch)


@pytest.fixture
def signals(monkeypatch: pytest.MonkeyPatch) -> _Signals:
    return _Signals(monkeypatch)


def _read(path: Path) -> Any:
    deadline = time.monotonic() + time_limit(10.0)
    while not path.exists():
        assert time.monotonic() < deadline, f"{path.name} never appeared"
        time.sleep(0.02)
    return json.loads(path.read_text())


def _stopped_state(pid: int) -> bool:
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return False
    return stat[stat.rindex(")") + 2] in "Tt"


@contextmanager
def _run(campaign: _Campaign, **options: Any) -> Iterator[TaskManager]:
    """The test manager; a test that fails does not wait out a long stop grace when it closes."""

    with _manager(campaign, **options) as manager:
        try:
            yield manager
        finally:
            manager.cancel_grace_seconds = min(manager.cancel_grace_seconds, 1.0)


def _cancel(campaign: _Campaign, tag: str) -> None:
    _post(campaign.workspace, campaign.jobs[tag], "cancel")


def _local(manager: TaskManager, campaign: _Campaign, tag: str) -> RunningAttempt | None:
    return next((local for local in manager._running.values() if local.owned.job_id == campaign.jobs[tag]), None)


def _ticks(manager: TaskManager, done: Callable[[], bool], what: str) -> None:
    _until(manager, done, what, time_limit(12.0))


def _ended(manager: TaskManager, campaign: _Campaign, tag: str, state: str) -> None:
    _ticks(manager, lambda: campaign.kind(tag) == state and _local(manager, campaign, tag) is None, f"{tag} {state}")


def _child(campaign: _Campaign, tag: str, name: str = "child") -> int:
    path = campaign.workdir(tag) / name
    deadline = time.monotonic() + time_limit(10.0)
    while not path.exists():
        assert time.monotonic() < deadline, "the second client never started"
        time.sleep(0.02)
    return int(path.read_text())


def test_a_cancelled_share_is_frozen_and_detached_before_its_sigterm_and_its_peer_runs_on(
    tmp_path: Path, spy: _Spy, signals: _Signals
) -> None:
    campaign = _Stops(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    campaign.submit("b", gpu_share=50, procs=1)
    with _run(campaign, cancel_grace_seconds=30.0) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        a, b = campaign.seen(manager, "a"), campaign.seen(manager, "b")
        signals.logs.append(a["log"])
        _cancel(campaign, "a")
        _ended(manager, campaign, "a", "cancelled")
        assert _read(campaign.workdir("a") / "sigterm.json") == {"pid": a["pid"], "detached": True}
        (call,) = spy.calls
        assert call["frozen"] and list(call["targets"]) == ["0"] and a["pid"] in call["targets"]["0"][0]
        assert signals.first(signal.SIGTERM, a["pid"])["terminated"] == {a["pid"]}
        # The GPU stays usable; the peer share was neither detached, signalled nor left stopped.
        assert not free.gpu_health and free.daemons == {"0": "running"}
        assert _alive(b["pid"]) and not _stopped_state(b["pid"]) and campaign.kind("b") == "owned"
        assert not (campaign.workdir("b") / "sigterm.json").exists()
        campaign.finish(manager, "b")


def test_a_share_over_its_maxtime_is_detached_again_before_its_kill(
    tmp_path: Path, spy: _Spy, signals: _Signals, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    campaign = _Stops(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1, maxtime=3600)
    with _run(campaign, cancel_grace_seconds=600.0) as manager:
        seen = campaign.seen(manager, "a")
        signals.logs.append(seen["log"])
        (campaign.workdir("a") / "linger").touch()
        local = _local(manager, campaign, "a")
        assert local is not None
        # Past its maxtime: SIGTERM; the runner then starts a second client during the grace.
        local.started -= 3600
        _ticks(manager, (campaign.workdir("a") / "sigterm.json").exists, "the maxtime stop")
        child = _child(campaign, "a")
        assert _read(campaign.workdir("a") / "sigterm.json") == {"pid": seen["pid"], "detached": True}
        # The grace ends: the kill escalation detaches the new client first.
        local.timeout_kill_at = time.monotonic()
        _ended(manager, campaign, "a", "failed")
    assert [list(call["targets"]) for call in spy.calls] == [["0"], ["0"]]
    assert all(call["frozen"] for call in spy.calls) and child in spy.calls[1]["targets"]["0"][0]
    assert signals.first(signal.SIGKILL, seen["pid"])["terminated"] == {seen["pid"], child}
    assert not _alive(child) and not _alive(seen["pid"])


def test_a_frozen_process_that_left_the_scope_is_continued(
    tmp_path: Path, spy: _Spy, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    campaign = _Stops(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1, maxtime=3600)
    helper = 0
    try:
        with _run(campaign, cancel_grace_seconds=600.0) as manager:
            campaign.seen(manager, "a")
            for flag in ("linger", "session"):
                (campaign.workdir("a") / flag).touch()
            local = _local(manager, campaign, "a")
            assert local is not None
            local.started -= 3600
            _ticks(manager, (campaign.workdir("a") / "sigterm.json").exists, "the maxtime stop")
            helper = _child(campaign, "a", "helper")
            _child(campaign, "a")
            # The kill escalation freezes the helper (a descendant), kills the group and the helper, orphaned and
            # in a session of its own without the marker, is no longer in the scope: it is continued by identity.
            local.timeout_kill_at = time.monotonic()
            _ended(manager, campaign, "a", "failed")
        assert len(spy.calls) == 2 and helper in spy.calls[1]["targets"]["0"][0]
        assert _alive(helper) and not _stopped_state(helper)
    finally:
        if helper:
            os.kill(helper, signal.SIGKILL)


def test_the_guard_records_the_frozen_processes_until_the_signal(tmp_path: Path, spy: _Spy) -> None:
    campaign = _Stops(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    with _run(campaign, cancel_grace_seconds=600.0) as manager:
        campaign.seen(manager, "a")
        (campaign.workdir("a") / "linger").touch()
        local = _local(manager, campaign, "a")
        assert local is not None
        record = record_path(manager.owner.path / "launches", local.attempt_id)
        _cancel(campaign, "a")
        _ticks(manager, (campaign.workdir("a") / "sigterm.json").exists, "the cancel")
        # Recorded while frozen, removed once the signal was sent (the attempt still runs its grace).
        assert spy.calls[0]["records"] == {local.attempt_id: True}
        assert not record.exists() and not local.mps_frozen and _local(manager, campaign, "a") is local
        local.timeout_kill_at = time.monotonic()
        _ended(manager, campaign, "a", "cancelled")


def test_a_guard_that_cannot_start_does_not_abort_the_stop(
    tmp_path: Path, spy: _Spy, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    real = TaskManager._ensure_guard
    failures = [BlockingIOError("no process slot")]

    def ensure_guard(manager: TaskManager) -> None:
        if failures:
            raise failures.pop()
        real(manager)

    monkeypatch.setattr(TaskManager, "_ensure_guard", ensure_guard)
    campaign = _Stops(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    with caplog.at_level(logging.WARNING, logger="httk.workflow.manager"), _run(campaign) as manager:
        seen = campaign.seen(manager, "a")
        _cancel(campaign, "a")
        _ended(manager, campaign, "a", "cancelled")
    assert not failures
    assert _read(campaign.workdir("a") / "sigterm.json") == {"pid": seen["pid"], "detached": True}
    (call,) = spy.calls
    assert call["frozen"]
    assert any("cannot record the stop of attempt" in record.getMessage() for record in caplog.records)


def test_a_slow_detach_does_not_shorten_the_grace(
    tmp_path: Path, spy: _Spy, signals: _Signals, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_MPS_TERMINATE", "slow:1.0")
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    grace = 1.5
    campaign = _Stops(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    with _run(campaign, cancel_grace_seconds=grace) as manager:
        seen = campaign.seen(manager, "a")
        (campaign.workdir("a") / "linger").touch()
        _cancel(campaign, "a")
        _ended(manager, campaign, "a", "cancelled")
    assert _read(campaign.workdir("a") / "sigterm.json")["detached"]
    # The whole grace lies between the SIGTERM (after the detach) and the kill escalation (its detach first).
    term = signals.first(signal.SIGTERM, seen["pid"])
    assert [len(call["targets"]["0"]) for call in spy.calls] == [1, 1]
    assert spy.calls[1]["at"] - term["at"] >= grace


def test_a_close_detaches_every_share_in_one_quiesce_and_leaves_whole_gpus_alone(tmp_path: Path, spy: _Spy) -> None:
    campaign = _Stops(tmp_path)
    campaign.submit("a", gpu_share=40, procs=1)
    campaign.submit("b", gpu_share=40, procs=1)
    campaign.submit("whole", gpus=1, procs=1)
    with _manager(campaign, cancel_grace_seconds=30.0) as manager:
        seen = {tag: campaign.seen(manager, tag) for tag in ("a", "b", "whole")}
        leaders = [local.process.pid for local in manager._running.values()]
    assert seen["whole"]["pipe"] is None
    (call,) = spy.calls
    assert list(call["targets"]) == ["0"] and call["frozen"] and not call["health"]
    scopes = call["targets"]["0"]
    assert len(scopes) == 2 and all(any(seen[tag]["pid"] in scope for scope in scopes) for tag in ("a", "b"))
    for tag in ("a", "b"):
        assert _read(campaign.workdir(tag) / "sigterm.json") == {"pid": seen[tag]["pid"], "detached": True}
    assert _read(campaign.workdir("whole") / "sigterm.json") == {"pid": seen["whole"]["pid"], "detached": False}
    assert not any(_alive(pid) for pid in leaders)


def test_a_drain_detaches_shares_on_two_gpus_together_and_again_before_its_kill(
    tmp_path: Path, spy: _Spy, signals: _Signals
) -> None:
    campaign = _Stops(tmp_path)
    campaign.submit("a", gpu_share=60, procs=1)
    campaign.submit("b", gpu_share=60, procs=1)
    with _run(campaign) as manager:
        seen = {tag: campaign.seen(manager, tag) for tag in ("a", "b")}
        assert seen["a"]["log"] != seen["b"]["log"]
        signals.logs.extend(one["log"] for one in seen.values())
        for tag in ("a", "b"):
            (campaign.workdir(tag) / "linger").touch()
        # The drain's two stages, as run_until_idle's drain and close run them.
        assert manager._signal_running_attempts(signal.SIGTERM) == 2
        children = {tag: _child(campaign, tag) for tag in ("a", "b")}
        manager._signal_running_attempts(signal.SIGKILL)
        _ticks(manager, lambda: not manager._running, "the attempts to end")
    first, second = spy.calls
    assert sorted(first["targets"]) == sorted(second["targets"]) == ["0", "1"]
    assert first["frozen"] and second["frozen"]
    for tag, gpu in (("a", "0"), ("b", "1")):
        assert _read(campaign.workdir(tag) / "sigterm.json")["detached"]
        assert children[tag] in second["targets"][gpu][0]
        assert {seen[tag]["pid"], children[tag]} <= signals.first(signal.SIGKILL, seen[tag]["pid"])["terminated"]
        assert not _alive(children[tag])


def test_a_drain_of_run_until_idle_detaches_a_share(tmp_path: Path, spy: _Spy) -> None:
    campaign = _Stops(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    with _run(campaign) as manager:
        seen = campaign.seen(manager, "a")
        manager.drain_start = time.time()
        manager.run_until_idle(timeout=time_limit(15.0), drain_grace_seconds=time_limit(10.0))
        assert not manager._running
    assert _read(campaign.workdir("a") / "sigterm.json") == {"pid": seen["pid"], "detached": True}
    (call,) = spy.calls
    assert call["frozen"]


def test_a_preempted_share_is_detached_before_its_sigterm(tmp_path: Path, spy: _Spy) -> None:
    campaign = _Stops(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    with _run(campaign, cancel_grace_seconds=30.0) as manager:
        seen = campaign.seen(manager, "a")
        local = _local(manager, campaign, "a")
        assert local is not None
        manager._preempt_attempt(local, "a test preemption")
        assert not local.mps_frozen
        _ended(manager, campaign, "a", "failed")
    assert _read(campaign.workdir("a") / "sigterm.json") == {"pid": seen["pid"], "detached": True}
    (call,) = spy.calls
    assert call["frozen"]


def test_the_group_of_an_exited_runner_is_detached_before_its_kill(
    tmp_path: Path, spy: _Spy, signals: _Signals
) -> None:
    campaign = _Stops(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    with _run(campaign) as manager:
        seen = campaign.seen(manager, "a")
        signals.logs.append(seen["log"])
        local = _local(manager, campaign, "a")
        assert local is not None
        (campaign.workdir("a") / "orphan").touch()
        child = _child(campaign, "a")
        _ended(manager, campaign, "a", "succeeded")
    (call,) = spy.calls
    assert call["frozen"] and child in call["targets"]["0"][0]
    assert child in signals.first(signal.SIGKILL, local.process.pid)["terminated"]
    assert not _alive(child)


def test_a_suspended_share_that_is_cancelled_is_detached_then_continued(
    tmp_path: Path, spy: _Spy, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    campaign = _Stops(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    with _run(campaign, cancel_grace_seconds=30.0) as manager:
        seen = campaign.seen(manager, "a")
        local = _local(manager, campaign, "a")
        assert local is not None
        assert manager._scheduling_interface._suspend(local.attempt_id).status == "done"
        assert local.suspended and _stopped_state(seen["pid"])
        scope = manager._scope(local)
        _cancel(campaign, "a")
        _ended(manager, campaign, "a", "cancelled")
        assert _read(campaign.workdir("a") / "sigterm.json") == {"pid": seen["pid"], "detached": True}
        (call,) = spy.calls
        assert call["frozen"] and not local.mps_frozen
    assert not any(_alive(pid) or _stopped_state(pid) for pid in scope)


def test_a_suspended_share_whose_slots_are_taken_is_detached_before_it_is_killed(
    tmp_path: Path, spy: _Spy, signals: _Signals, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    campaign = _Stops(tmp_path)
    campaign.submit("a", gpu_share=50, procs=4)
    with _run(campaign, cancel_grace_seconds=30.0) as manager:
        seen = campaign.seen(manager, "a")
        signals.logs.append(seen["log"])
        local = _local(manager, campaign, "a")
        assert local is not None
        assert manager._scheduling_interface._suspend(local.attempt_id).status == "done"
        scope = manager._scope(local)
        # Its processors go to another job.
        campaign.submit("cpu", procs=4)
        campaign.seen(manager, "cpu")
        _cancel(campaign, "a")
        _ended(manager, campaign, "a", "cancelled")
        (call,) = spy.calls
        assert call["frozen"] and seen["pid"] in call["targets"]["0"][0]
        assert seen["pid"] in signals.first(signal.SIGKILL, seen["pid"])["terminated"]
        assert not (campaign.workdir("a") / "sigterm.json").exists()
        campaign.finish(manager, "cpu")
    assert not any(_alive(pid) or _stopped_state(pid) for pid in scope)


def test_a_client_gone_although_terminate_client_failed_counts_as_detached(
    tmp_path: Path, spy: _Spy, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_MPS_TERMINATE", "lost")
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    campaign = _Stops(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    with _run(campaign) as manager:
        seen = campaign.seen(manager, "a")
        _cancel(campaign, "a")
        _ended(manager, campaign, "a", "cancelled")
    assert _read(campaign.workdir("a") / "sigterm.json") == {"pid": seen["pid"], "detached": True}
    (call,) = spy.calls
    assert not call["health"]


@pytest.mark.parametrize("how", ["fail", "hang", "get_server_list"])
def test_clients_that_cannot_be_detached_quarantine_their_gpu_once_and_the_stops_proceed(
    tmp_path: Path, spy: _Spy, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, how: str
) -> None:
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    if how == "hang":
        # Room for the listings, also on a loaded host; the hanging terminate_client ends with the deadline.
        monkeypatch.setattr(_mps, "_QUIESCE_SECONDS", 3.0)
    commands: list[str] = []
    real = _mps._run_control

    def run_control(tool: str, environment: Mapping[str, str], command: str, seconds: float) -> Any:
        commands.append(command)
        return real(tool, environment, command, seconds)

    monkeypatch.setattr(_mps, "_run_control", run_control)
    campaign = _Stops(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    campaign.submit("b", gpu_share=50, procs=1)
    with caplog.at_level(logging.WARNING, logger="httk.workflow.manager"), _run(campaign) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        seen = {tag: campaign.seen(manager, tag) for tag in ("a", "b")}
        # After the daemon started, so only the manager's commands misbehave.
        monkeypatch.setenv(*(("FAKE_MPS_FAIL", how) if how == "get_server_list" else ("FAKE_MPS_TERMINATE", how)))
        _cancel(campaign, "a")
        _ended(manager, campaign, "a", "cancelled")
        assert _read(campaign.workdir("a") / "sigterm.json") == {"pid": seen["a"]["pid"], "detached": False}
        (call,) = spy.calls
        assert call["health"] == {"0": "quarantined"}
        # Bounded by the deadline: a hanging command is killed with it.
        assert call["seconds"] < _mps._QUIESCE_SECONDS + time_limit(2.0)
        # The GPU is quarantined: the next stop on it runs no control command.
        issued = len(commands)
        _cancel(campaign, "b")
        _ended(manager, campaign, "b", "cancelled")
        assert len(spy.calls) == 2 and len(commands) == issued
        # Without shares its daemon stops at once and, its server gone, the GPU is usable again.
        _ticks(manager, lambda: not free.gpu_health, "the quarantine to resolve")
    (warning,) = [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING and "were not all detached" in record.getMessage()
    ]
    assert warning.startswith("GPU 0 is quarantined: the MPS clients among stopping processes ")
    assert str(seen["a"]["pid"]) in warning
    if how == "get_server_list":
        assert "(get_server_list failed)" in warning
    elif how == "fail":
        assert f" {seen['a']['pid']} failed)" in warning and "(terminate_client " in warning
    else:
        # Normally the hanging terminate_client; on a loaded host the deadline may end a listing first.
        assert "failed" in warning


@pytest.mark.parametrize("sharing", ["mps", "off"])
def test_stops_of_attempts_without_a_share_run_no_mps_command(tmp_path: Path, spy: _Spy, sharing: str) -> None:
    campaign = _Stops(tmp_path)
    campaign.submit("whole", gpus=1, procs=1)
    campaign.submit("cpu", procs=1, maxtime=3600)
    campaign.submit("left", gpus=1, procs=1)
    with _run(campaign, sharing=sharing, cancel_grace_seconds=600.0) as manager:
        assert (manager._mps is None) == (sharing == "off")
        for tag in ("whole", "cpu", "left"):
            campaign.seen(manager, tag)
        _cancel(campaign, "whole")
        _ended(manager, campaign, "whole", "cancelled")
        # The maxtime stop and its kill escalation.
        (campaign.workdir("cpu") / "linger").touch()
        local = _local(manager, campaign, "cpu")
        assert local is not None
        local.started -= 3600
        _ticks(manager, (campaign.workdir("cpu") / "sigterm.json").exists, "the maxtime stop")
        local.timeout_kill_at = time.monotonic()
        _ended(manager, campaign, "cpu", "failed")
    # The close stopped the last one.
    assert (campaign.workdir("left") / "sigterm.json").exists()
    assert spy.calls == []


def test_the_keeper_names_a_start_server_that_keeps_failing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # In process: the fake daemon runs and its start_server always exits 1; the keeper's clock jumps past the
    # readiness deadline once a start_server failed, so no wall-clock limit is involved.
    tool = write_tool(tmp_path / _mps.MPS_CONTROL)
    gen = tmp_path / "gen"
    (gen / "pipe").mkdir(parents=True)
    (gen / "log").mkdir()
    monkeypatch.setenv("FAKE_MPS_MODE", "start_fails")
    skip = [0.0]
    clock = SimpleNamespace(monotonic=lambda: time.monotonic() + skip[0], sleep=time.sleep)
    monkeypatch.setattr(_mps_helper, "time", clock)
    read, write = os.pipe()
    keeper = _mps_helper._Keeper(read, str(tool), gen, "GPU-00000000-0000-0000-0000-000000000000")
    real = keeper.control

    def control(command: str, timeout: float, *, interruptible: bool = True) -> tuple[int, str] | None:
        result = real(command, timeout, interruptible=interruptible)
        if command.startswith("start_server") and result is not None and result[0] != 0:
            skip[0] += _mps_helper._READY_SECONDS
        return result

    monkeypatch.setattr(keeper, "control", control)
    keeper.daemon = subprocess.Popen(
        [str(tool), "-f"], env=keeper.environment, cwd="/", stdin=subprocess.DEVNULL, start_new_session=True
    )
    try:
        assert keeper._ready() == "deadline no server: start_server keeps exiting 1 after 60 s"
    finally:
        os.killpg(keeper.daemon.pid, signal.SIGKILL)
        keeper.daemon.wait()
        os.close(read)
        os.close(write)

"""The scheduling interface's actions on waiting and running work: stop, set_priority, refresh and blocked_jobs."""

import logging
import signal
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, ClassVar, cast

import pytest
from test_manager_scheduling import _doc, _drive_until, _failure, _job, _post, _state

import v3_helpers as h
from httk.workflow import TaskManager, Workspace, _kernel, _store
from httk.workflow._allocation import Allocation, Node
from httk.workflow._logging import reset_logging
from httk.workflow.manager import RunningAttempt
from httk.workflow.scheduling import (
    BlockedJob,
    LiveAttempt,
    PriorityResult,
    ReadyJob,
    SchedulingAlgorithm,
    SchedulingError,
    SchedulingInterface,
    StartResult,
    StopResult,
)


@pytest.fixture(autouse=True)
def _isolated_logging() -> Iterator[None]:
    """Keep records propagating to the capture handlers pytest installs."""

    reset_logging()
    yield
    reset_logging()


class _Scripted(SchedulingAlgorithm):
    """Run the test's step once, in the next pass, and keep what it returned; otherwise start nothing."""

    name: ClassVar[str] = "scripted"

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self.step: Callable[[SchedulingInterface], object] | None = None
        self.results: list[object] = []

    def schedule(self, interface: SchedulingInterface) -> None:
        step, self.step = self.step, None
        if step is not None:
            self.results.append(step(interface))


def _pass(manager: TaskManager, algorithm: _Scripted, step: Callable[[SchedulingInterface], object]) -> Any:
    """Run *step* in one tick of *manager* and return what it returned."""

    algorithm.step = step
    manager.tick()
    assert algorithm.step is None, "the pass did not run"
    return algorithm.results[-1]


def _start_first(interface: SchedulingInterface) -> StartResult:
    return interface.start(interface.ready_jobs()[0])


def _stop_running(reason: str, *, allow_failure: bool = False) -> Callable[[SchedulingInterface], StopResult]:
    def step(interface: SchedulingInterface) -> StopResult:
        (attempt,) = interface.running()
        return interface.stop(attempt, reason, allow_failure=allow_failure)

    return step


def _started_body(flag: Path, *, ignore_term: bool = False, publish_on_term: bool = False) -> str:
    """A runner body that writes *flag* once its signal handling is set up, then sleeps."""

    setup = (
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        if ignore_term
        else 'signal.signal(signal.SIGTERM, lambda signum, frame: (publish("succeed"), sys.exit(0)))\n'
        if publish_on_term
        else ""
    )
    return f"{setup}Path({str(flag)!r}).write_text('up')\ntime.sleep(30)\n"


def _running_after(manager: TaskManager, algorithm: _Scripted, flag: Path) -> RunningAttempt:
    """Start the one ready job and wait until its runner wrote *flag*."""

    result = _pass(manager, algorithm, _start_first)
    assert result.status == "started"
    deadline = time.monotonic() + 30.0
    while not flag.exists():
        assert time.monotonic() < deadline, "the runner never started"
        time.sleep(0.02)
    return next(iter(manager._running.values()))


@pytest.mark.timing
def test_a_stopped_attempt_is_retried_through_retry_on_and_charged(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    ws = h.workspace(tmp_path / "workspace")
    flag = tmp_path / "up"
    job_id = _job(ws, tmp_path, _started_body(flag), tag="stopped", retry_on=("owner_lost",))
    algorithm = _Scripted({})
    with (
        caplog.at_level(logging.INFO, logger="httk.workflow"),
        TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=5.0, scheduling=algorithm) as manager,
    ):
        _running_after(manager, algorithm, flag)
        (view,) = manager._scheduling_interface.running()
        assert view.requeues_if_stopped and view.stopping is None
        with pytest.raises(SchedulingError):
            manager._scheduling_interface.stop(view, "outside a pass")
        assert _pass(manager, algorithm, _stop_running("make room")).status == "stopping"
        _drive_until(ws, manager, job_id, {"ready"})
        assert _pass(manager, algorithm, lambda interface: interface.stop(view, "late")).status == "ended"
    attempt = _doc(ws, job_id).attempt
    assert attempt is not None
    assert (attempt["ordinal"], attempt["reason"], attempt["unclean"]) == (2, "owner_lost", True)
    assert _doc(ws, job_id).counters["attempts_total"] == 2
    messages = [record.getMessage() for record in caplog.records]
    assert any("scheduling algorithm scripted stops attempt" in text and "make room" in text for text in messages)
    assert any("the scheduling algorithm scripted stopped the attempt: make room" in text for text in messages)


@pytest.mark.timing
def test_a_stop_that_would_fail_the_job_needs_allow_failure(tmp_path: Path) -> None:
    ws = h.workspace(tmp_path / "workspace")
    flag = tmp_path / "up"
    job_id = _job(ws, tmp_path, _started_body(flag), tag="stopped")
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=5.0, scheduling=algorithm) as manager:
        local = _running_after(manager, algorithm, flag)
        refused = _pass(manager, algorithm, _stop_running("make room"))
        assert refused.status == "would_fail" and local.preempted is None and local.timeout_kill_at is None
        assert _pass(manager, algorithm, _stop_running("make room", allow_failure=True)).status == "stopping"
        _drive_until(ws, manager, job_id, {"failed"})
    failure = _failure(ws, job_id)
    assert failure["code"] == "owner_lost"
    assert failure["message"] == "the scheduling algorithm scripted stopped the attempt: make room"
    assert failure["details"]["exit_status"] == -signal.SIGTERM


@pytest.mark.timing
def test_a_stop_cause_is_frozen_against_a_later_maxtime(tmp_path: Path) -> None:
    ws = h.workspace(tmp_path / "workspace")
    flag = tmp_path / "up"
    job_id = _job(ws, tmp_path, _started_body(flag, ignore_term=True), tag="stopped", resources={"maxtime": 2})
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=4.0, scheduling=algorithm) as manager:
        local = _running_after(manager, algorithm, flag)
        assert _pass(manager, algorithm, _stop_running("make room", allow_failure=True)).status == "stopping"
        kill_at = local.timeout_kill_at
        assert kill_at is not None
        again = _pass(manager, algorithm, _stop_running("again", allow_failure=True))
        (stopping,) = manager._scheduling_interface.running()
        assert (again.status, again.detail, stopping.stopping) == ("already_stopping", "scheduling", "scheduling")
        # The maxtime passes during the grace: the attempt stays stopped by the algorithm, on the same deadline.
        while time.monotonic() < local.started + 2.5:
            manager.tick()
            time.sleep(0.02)
        assert not local.timed_out and local.timeout_kill_at == kill_at
        _drive_until(ws, manager, job_id, {"failed"})
    failure = _failure(ws, job_id)
    assert failure["code"] == "owner_lost"
    assert failure["details"]["exit_status"] == -signal.SIGKILL


@pytest.mark.timing
def test_an_operator_cancel_after_a_stop_keeps_the_earlier_kill_deadline(tmp_path: Path) -> None:
    ws = h.workspace(tmp_path / "workspace")
    flag = tmp_path / "up"
    job_id = _job(ws, tmp_path, _started_body(flag, ignore_term=True), tag="stopped")
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=2.0, scheduling=algorithm) as manager:
        local = _running_after(manager, algorithm, flag)
        assert _pass(manager, algorithm, _stop_running("make room", allow_failure=True)).status == "stopping"
        kill_at = local.timeout_kill_at
        time.sleep(0.3)
        _post(ws, job_id, "cancel")
        manager.tick()
        assert local.cancel is not None and local.timeout_kill_at == kill_at
        _drive_until(ws, manager, job_id, {"cancelled", "failed"})
    assert _state(ws, job_id) == "cancelled"


@pytest.mark.timing
def test_an_outcome_published_after_a_stop_wins(tmp_path: Path) -> None:
    ws = h.workspace(tmp_path / "workspace")
    flag = tmp_path / "up"
    job_id = _job(ws, tmp_path, _started_body(flag, publish_on_term=True), tag="stopped")
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=5.0, scheduling=algorithm) as manager:
        _running_after(manager, algorithm, flag)
        assert _pass(manager, algorithm, _stop_running("make room", allow_failure=True)).status == "stopping"
        _drive_until(ws, manager, job_id, {"succeeded", "failed"})
    assert _state(ws, job_id) == "succeeded"


@pytest.mark.timing
def test_stop_of_an_exiting_attempt_reports_it_ended(tmp_path: Path) -> None:
    ws = h.workspace(tmp_path / "workspace")
    flag = tmp_path / "up"
    body = f"import subprocess\nsubprocess.Popen(['sleep', '30'])\nPath({str(flag)!r}).write_text('up')\nsys.exit(1)\n"
    job_id = _job(ws, tmp_path, body, tag="exiting", retry_on=("owner_lost",))
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=5.0, scheduling=algorithm) as manager:
        local = _running_after(manager, algorithm, flag)
        deadline = time.monotonic() + 30.0
        while local.process.poll() is None:
            assert time.monotonic() < deadline
            time.sleep(0.02)

        def stop_exiting(interface: SchedulingInterface) -> object:
            (attempt,) = interface.running()
            return attempt.stopping, interface.stop(attempt, "make room", allow_failure=True)

        stopping, result = _pass(manager, algorithm, stop_exiting)
        assert local.preempted is None
        _drive_until(ws, manager, job_id, {"failed", "ready"})
    assert stopping == "exiting"
    assert result == StopResult("ended", detail="the runner exited; its process group is being reaped")
    assert _failure(ws, job_id)["code"] == "process_failure"


def test_a_stop_is_refused_when_the_activation_budget_is_spent(tmp_path: Path) -> None:
    ws, installed = _queue(tmp_path)
    policy = {"maximum_attempts_per_activation": 1, "retry_on": ["owner_lost"]}
    h.submit(ws, installed, {"start": "sleep"}, retry_policy=policy)
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=1.0, scheduling=algorithm) as manager:
        assert _pass(manager, algorithm, _start_first).status == "started"

        def refused(interface: SchedulingInterface) -> object:
            (attempt,) = interface.running()
            return attempt.requeues_if_stopped, interface.stop(attempt, "make room").status

        assert _pass(manager, algorithm, refused) == (False, "would_fail")
        assert next(iter(manager._running.values())).preempted is None


def _queue(tmp_path: Path) -> tuple[Workspace, _store.Installed]:
    ws = h.workspace(tmp_path / "workspace")
    return ws, h.install(ws, tmp_path / "package")


def test_set_priority_renames_the_job_durably_and_keeps_its_waiting_age(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws, installed = _queue(tmp_path)
    job_id = h.submit(ws, installed, {"start": "sleep"}, priority=500).job_id
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        interface = manager._scheduling_interface
        clock = [1000.0]
        monkeypatch.setattr(interface, "now", lambda: clock[0])
        view = cast(ReadyJob, _pass(manager, algorithm, lambda interface: interface.ready_jobs()[0]))
        assert view.waiting_since == 1000.0
        before = h.find(ws, job_id).path
        same = _pass(manager, algorithm, lambda interface: interface.set_priority(interface.ready_jobs()[0], 500))
        assert same == PriorityResult("unchanged") and h.find(ws, job_id).path == before
        clock[0] = 2000.0

        def reprioritize(interface: SchedulingInterface) -> object:
            result = interface.set_priority(interface.ready_jobs()[0], 42)
            renamed = h.find(ws, job_id)
            # The new view's job starts in the same pass.
            assert result.job is not None
            return result, (renamed.state, renamed.priority), interface.start(result.job).status

        result, renamed, started = _pass(manager, algorithm, reprioritize)
        with pytest.raises(SchedulingError):
            interface.set_priority(view, 7)
    assert result.status == "changed" and started == "started" and renamed == ("ready", 42)
    assert result.job.priority == 42 and result.job.waiting_since == 1000.0
    ref = h.find(ws, job_id)
    history = [entry for entry in h.state_of(ref).history_tail if entry["event"] == "scheduling_priority"]
    assert [(entry["from"], entry["to"], entry["algorithm"]) for entry in history] == [(500, 42, "scripted")]
    assert "scheduling_priority" in h.events(ref)


def test_set_priority_reports_a_job_another_owner_holds_and_refuses_bad_priorities(tmp_path: Path) -> None:
    ws, installed = _queue(tmp_path)
    job_id = h.submit(ws, installed, {"start": "sleep"}, priority=500).job_id
    algorithm = _Scripted({})

    def raced(interface: SchedulingInterface) -> object:
        (view,) = interface.ready_jobs()
        for wrong in (1000, -1, True):
            with pytest.raises(ValueError, match="0 to 999"):
                interface.set_priority(view, wrong)
        with h.cli_owner(ws) as owner:
            owned = _kernel.claim(ws, owner, h.find(ws, job_id))
            assert owned is not None
            try:
                return interface.set_priority(view, 7).status, interface.set_priority(view, 8).status
            finally:
                owned.give_back()

    with TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        assert _pass(manager, algorithm, raced) == ("lost", "lost")
    ref = h.find(ws, job_id)
    assert (ref.state, ref.priority) == ("ready", 500)


def test_refresh_rereads_one_job(tmp_path: Path) -> None:
    ws, installed = _queue(tmp_path)
    job_id = h.submit(ws, installed, {"start": "sleep"}).job_id
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager:

        def refreshes(interface: SchedulingInterface) -> object:
            (view,) = interface.ready_jobs()
            fresh = interface.refresh(view)
            manager.pools = frozenset({"elsewhere"})
            try:
                blocked = interface.refresh(view)
            finally:
                manager.pools = frozenset({"default"})
            with h.cli_owner(ws) as owner:
                owned = _kernel.claim(ws, owner, h.find(ws, job_id))
                assert owned is not None
                try:
                    gone = interface.refresh(view)
                finally:
                    owned.give_back()
            return view, fresh, blocked, gone

        view, fresh, blocked, gone = _pass(manager, algorithm, refreshes)
        with pytest.raises(SchedulingError):
            manager._scheduling_interface.refresh(view)
    assert isinstance(fresh, ReadyJob) and fresh is not view
    assert (fresh.job_id, fresh.priority, fresh.waiting_since) == (view.job_id, view.priority, view.waiting_since)
    assert blocked == ("pool", "default") and gone is None


def test_blocked_jobs_reports_the_window_jobs_this_manager_may_not_run(tmp_path: Path) -> None:
    ws, installed = _queue(tmp_path)
    runnable = h.submit(ws, installed, {"start": "sleep"}, placement="p/a", priority=300).job_id
    gpu = h.submit(ws, installed, {"start": "sleep"}, placement="p/b", priority=100, capabilities=("gpu",)).job_id
    other = h.submit(ws, installed, {"start": "sleep"}, placement="p/c", priority=200, pool="other").job_id
    algorithm = _Scripted({})

    def listing(interface: SchedulingInterface) -> object:
        # Either call lists the window, once per pass.
        blocked = interface.blocked_jobs()
        return blocked, interface.ready_jobs(), interface.blocked_jobs() is blocked

    with TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        blocked, ready, cached = _pass(manager, algorithm, listing)
        with pytest.raises(SchedulingError):
            manager._scheduling_interface.blocked_jobs()
    assert cached and [job.job_id for job in ready] == [runnable]
    assert all(isinstance(job, BlockedJob) for job in blocked)
    assert [(job.job_id, job.priority, job.placement, job.blocker) for job in blocked] == [
        (gpu, 100, "p/b", ("capability", "gpu")),
        (other, 200, "p/c", ("pool", "other")),
    ]


def test_a_failed_launch_log_keeps_the_reservation_with_the_running_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws, installed = _queue(tmp_path)
    h.submit(ws, installed, {"start": "sleep"}, resources={"procs": 3})
    real = _kernel.OwnedJob.append_log

    def append_log(self: _kernel.OwnedJob, event: str, /, **detail: object) -> None:
        if event == "launched":
            raise OSError("disk full")
        real(self, event, **detail)

    monkeypatch.setattr(_kernel.OwnedJob, "append_log", append_log)
    algorithm = _Scripted({})
    allocation = Allocation("host", None, (Node("n1", 4),), {})
    with TaskManager(
        ws, allocation=allocation, heartbeat_interval=0.01, cancel_grace_seconds=1.0, scheduling=algorithm
    ) as manager:
        interface = manager._scheduling_interface
        result = _pass(manager, algorithm, _start_first)
        attempt = cast(LiveAttempt, result.attempt)
        assert result.status == "started" and attempt.phase == "running"
        assert [node.free_procs for node in interface.nodes()] == [1] and len(manager._running) == 1
        manager._signal_running_attempts(signal.SIGKILL)
        deadline = time.monotonic() + 30.0
        while manager._running:
            assert time.monotonic() < deadline
            manager._supervise()
            time.sleep(0.02)
        # Released exactly once, when the attempt was reaped.
        assert [node.free_procs for node in interface.nodes()] == [4]

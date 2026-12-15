"""The scheduling algorithm's attempt hooks: attempt_starting (with its uncharged veto) and attempt_ended."""

import logging
import os
import signal
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, ClassVar, cast

import pytest

import v3_helpers as h
from httk.workflow import TaskManager, Workspace, _kernel, _store
from httk.workflow._allocation import Allocation, Node
from httk.workflow._logging import reset_logging
from httk.workflow._state import StateDoc
from httk.workflow.scheduling import (
    AttemptEnding,
    LaunchVeto,
    LiveAttempt,
    SchedulingError,
    SchedulingInterface,
    StartResult,
)
from httk.workflow.scheduling_algorithms import GreedyScheduling


@pytest.fixture(autouse=True)
def _isolated_logging() -> Iterator[None]:
    """Keep records propagating to the capture handlers pytest installs."""

    reset_logging()
    yield
    reset_logging()


class _Hooked(GreedyScheduling):
    """Greedy, recording every hook call and running the test's hook bodies."""

    name: ClassVar[str] = "hooked"

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self.on_starting: Callable[[SchedulingInterface, LiveAttempt], None] | None = None
        self.on_ended: Callable[[SchedulingInterface, LiveAttempt, AttemptEnding], None] | None = None
        self.starting: list[str] = []
        self.ended: list[tuple[str, AttemptEnding]] = []
        self.starts: list[StartResult] = []
        self.idle = False

    def schedule(self, interface: SchedulingInterface) -> None:
        if not self.idle and interface.workers_free() and interface.has_room():
            self.starts.extend(interface.start(job) for job in interface.ready_jobs() if interface.admissible(job))

    def attempt_starting(self, interface: SchedulingInterface, attempt: LiveAttempt) -> None:
        self.starting.append(attempt.attempt_id)
        if self.on_starting is not None:
            self.on_starting(interface, attempt)

    def attempt_ended(self, interface: SchedulingInterface, attempt: LiveAttempt, ending: AttemptEnding) -> None:
        self.ended.append((attempt.attempt_id, ending))
        if self.on_ended is not None:
            self.on_ended(interface, attempt, ending)


def _queue(tmp_path: Path) -> tuple[Workspace, _store.Installed]:
    ws = h.workspace(tmp_path / "workspace")
    return ws, h.install(ws, tmp_path / "package")


def _tick_until(manager: TaskManager, done: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 30.0
    while not done():
        assert time.monotonic() < deadline, "the condition never held"
        manager.tick()
        time.sleep(0.02)


def test_attempt_starting_runs_before_the_runner_and_may_only_query(tmp_path: Path) -> None:
    ws, installed = _queue(tmp_path)
    job_id = h.submit(ws, installed, {"start": "succeed"}, parameters={"files": {"start": {"marker": "ran"}}}).job_id
    algorithm = _Hooked({})
    seen: dict[str, object] = {}

    def starting(interface: SchedulingInterface, attempt: LiveAttempt) -> None:
        os.kill(attempt.pid, 0)
        seen["marker"] = (h.find(ws, job_id).path / "run" / "marker").exists()
        seen["running"] = [(live.attempt_id, live.phase) for live in interface.running()]
        seen["workers_free"] = interface.workers_free()
        refused = []
        for name, call in {
            "start": lambda: interface.start(cast(Any, None)),
            "stop": lambda: interface.stop(attempt, "no"),
            "set_priority": lambda: interface.set_priority(cast(Any, None), 1),
            "hold": lambda: interface.hold("no"),
        }.items():
            with pytest.raises(SchedulingError, match="attempt hook"):
                call()
            refused.append(name)
        seen["refused"] = refused

    algorithm.on_starting = starting
    with TaskManager(ws, heartbeat_interval=0.01, maximum_workers=2, scheduling=algorithm) as manager:
        manager.run_until_idle(timeout=60.0)
    (attempt_id,) = algorithm.starting
    assert seen == {
        "marker": False,
        "running": [(attempt_id, "starting")],
        "workers_free": 1,
        "refused": ["start", "stop", "set_priority", "hold"],
    }
    assert h.find(ws, job_id).state == "succeeded"
    assert algorithm.ended == [(attempt_id, AttemptEnding(True, 0, "outcome", False))]


def test_a_veto_releases_the_job_uncharged_and_its_next_launch_reuses_the_attempt(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    ws, installed = _queue(tmp_path)
    job_id = h.submit(ws, installed, {"start": "succeed"}).job_id
    algorithm = _Hooked({})

    pids: list[int] = []

    def veto(interface: SchedulingInterface, attempt: LiveAttempt) -> None:
        pids.append(attempt.pid)
        raise LaunchVeto("not on this socket")

    algorithm.on_starting = veto
    with (
        caplog.at_level(logging.INFO, logger="httk.workflow"),
        TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager,
    ):
        assert manager.tick() is True
        assert [result.status for result in algorithm.starts] == ["vetoed"] and not manager._running
        # The launcher was reaped and its launch record removed.
        with pytest.raises(ProcessLookupError):
            os.kill(pids[0], 0)
        assert not manager.owner._launch_path(algorithm.starting[0], "0").exists()
        ref = h.find(ws, job_id)
        doc = h.state_of(ref)
        assert ref.state == "ready" and not (ref.path / "attempts").exists()
        assert doc.attempt is not None and doc.attempt["started_at"] is None and doc.phase["kind"] == "idle"
        vetoed_total = doc.counters["attempts_total"]
        algorithm.on_starting = None
        manager.run_until_idle(timeout=60.0)
    vetoed, launched = algorithm.starting
    assert vetoed == launched
    assert algorithm.ended == [
        (vetoed, AttemptEnding(False, None, None, False)),
        (launched, AttemptEnding(True, 0, "outcome", False)),
    ]
    final = h.state_of(h.find(ws, job_id))
    assert h.find(ws, job_id).state == "succeeded" and final.counters["attempts_total"] == vetoed_total == 1
    assert any("vetoed attempt" in record.getMessage() and record.levelno == logging.INFO for record in caplog.records)
    assert not _kernel.list_owners(ws)


def test_a_hook_calling_start_is_refused_and_vetoes_the_launch(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    ws, installed = _queue(tmp_path)
    h.submit(ws, installed, {"start": "succeed"})
    algorithm = _Hooked({})
    algorithm.on_starting = lambda interface, attempt: cast(None, interface.start(cast(Any, None)))
    with (
        caplog.at_level(logging.ERROR, logger="httk.workflow"),
        TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager,
    ):
        manager.tick()
    assert [result.status for result in algorithm.starts] == ["vetoed"]
    assert h.only(ws, "ready")
    assert any("scheduling algorithm hooked failed" in record.getMessage() for record in caplog.records)


def test_attempt_ended_classifies_each_ending_once(tmp_path: Path) -> None:
    ws, installed = _queue(tmp_path)
    failing = h.submit(ws, installed, {"start": "exit"}, placement="p/exit", priority=100).job_id
    sleeping = h.submit(ws, installed, {"start": "sleep"}, placement="p/sleep", priority=200).job_id
    algorithm = _Hooked({})
    with TaskManager(
        ws, heartbeat_interval=0.01, maximum_workers=2, cancel_grace_seconds=1.0, scheduling=algorithm
    ) as manager:
        _tick_until(manager, lambda: h.find(ws, failing).state == "failed")
        assert len(manager._running) == 1
    by_job = dict(zip((failing, sleeping), algorithm.starting, strict=True))
    assert algorithm.ended == [
        (by_job[failing], AttemptEnding(True, 3, "process_failure", False)),
        # Still running when the manager closed: drained, owner_lost.
        (by_job[sleeping], AttemptEnding(True, -15, "owner_lost", True)),
    ]
    assert h.find(ws, sleeping).state == "failed"


def test_a_wakeup_requested_from_attempt_ended_survives_the_pass(tmp_path: Path) -> None:
    ws, installed = _queue(tmp_path)
    job_id = h.submit(ws, installed, {"start": "succeed"}).job_id
    algorithm = _Hooked({})
    algorithm.on_ended = lambda interface, attempt, ending: interface.request_wakeup(0.3)
    with TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        deadline = time.monotonic() + 30.0
        while not algorithm.ended:
            assert time.monotonic() < deadline
            manager.tick()
            if not algorithm.ended:
                # Consumed by the sleep as the loops do; nothing was requested yet.
                assert manager._next_sleep(5.0) == 5.0
                time.sleep(0.02)
        assert manager._next_sleep(5.0) == 0.3
        assert manager._next_sleep(5.0) == 5.0
    assert h.find(ws, job_id).state == "succeeded"


def test_owner_loss_a_hook_swallowed_still_fail_stops(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ws, installed = _queue(tmp_path)
    h.submit(ws, installed, {"start": "succeed"})
    algorithm = _Hooked({})
    swallowed: list[str] = []

    def lost(*arguments: object) -> dict[str, int]:
        raise _kernel.OwnerLost("test: ownership revoked")

    def ended(interface: SchedulingInterface, attempt: LiveAttempt, ending: AttemptEnding) -> None:
        with monkeypatch.context() as patch:
            patch.setattr(manager, "_available_resources", lost)
            try:
                interface.free()
            except _kernel.OwnerLost as exc:
                swallowed.append(type(exc).__name__)

    algorithm.on_ended = ended
    manager = TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm)
    with pytest.raises(_kernel.OwnerLost):
        _tick_until(manager, lambda: False)
    manager.close()
    assert swallowed == ["OwnerLost"] and manager._lost
    # The hook ran after the commit, which stands; then the manager stopped.
    assert not list(manager.owner.owned()) and h.only(ws, "succeeded")


def test_an_internal_error_a_starting_hook_swallowed_raises_and_the_launch_self_heals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws, installed = _queue(tmp_path)
    job_id = h.submit(ws, installed, {"start": "succeed"}).job_id
    algorithm = _Hooked({})

    def broken(*arguments: object) -> dict[str, int]:
        raise KeyError("manager bug")

    def starting(interface: SchedulingInterface, attempt: LiveAttempt) -> None:
        with monkeypatch.context() as patch:
            patch.setattr(manager, "_available_resources", broken)
            try:
                interface.free()
            except KeyError:
                pass

    algorithm.on_starting = starting
    with TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        with pytest.raises(KeyError, match="manager bug"):
            manager.tick()
        assert not manager._running and h.find(ws, job_id).state == "owned"
        (attempt_id,) = algorithm.starting
        assert algorithm.ended == [(attempt_id, AttemptEnding(False, None, None, False))]
        algorithm.on_starting = None
        manager.run_until_idle(timeout=60.0)
    # Left launching, the attempt was undone by self-healing and launched again under its id, uncharged.
    assert algorithm.starting == [attempt_id, attempt_id]
    final = h.state_of(h.find(ws, job_id))
    assert h.find(ws, job_id).state == "succeeded" and final.counters["attempts_total"] == 1


def test_one_algorithm_instance_serves_one_manager_at_a_time(tmp_path: Path) -> None:
    ws, _installed = _queue(tmp_path)

    class Slotted(GreedyScheduling):
        __slots__ = ()
        name: ClassVar[str] = "slotted"

    algorithm = Slotted({})
    with TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm):
        owners = len(_kernel.list_owners(ws))
        with pytest.raises(ValueError, match="already serves a manager"):
            TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm)
        assert len(_kernel.list_owners(ws)) == owners
    # Once that manager closed, the instance may serve another.
    with TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        assert manager._scheduling is algorithm


def test_an_internal_error_in_attempt_ended_leaves_the_committed_retry_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    ws, installed = _queue(tmp_path)
    policy = {"maximum_attempts_per_activation": 3, "retry_on": ["owner_lost"]}
    job_id = h.submit(ws, installed, {"start": "sleep"}, retry_policy=policy).job_id
    algorithm = _Hooked({})
    swallowed: list[str] = []

    def broken(*arguments: object) -> dict[str, int]:
        raise OSError("manager bug")

    def ended(interface: SchedulingInterface, attempt: LiveAttempt, ending: AttemptEnding) -> None:
        with monkeypatch.context() as patch:
            patch.setattr(manager, "_available_resources", broken)
            try:
                interface.free()
            except OSError as exc:
                swallowed.append(str(exc))

    algorithm.on_ended = ended
    with (
        caplog.at_level(logging.ERROR, logger="httk.workflow"),
        TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=5.0, scheduling=algorithm) as manager,
    ):
        _tick_until(manager, lambda: bool(manager._running))
        algorithm.idle = True
        manager._preempt_attempt(next(iter(manager._running.values())), "make room")
        _tick_until(manager, lambda: h.find(ws, job_id).state == "ready")
        assert manager._scheduling_interface.latched is None
    attempt = h.state_of(h.find(ws, job_id)).attempt
    assert attempt is not None and (attempt["ordinal"], attempt["reason"]) == (2, "owner_lost")
    assert swallowed == ["manager bug"]
    assert [entry[1].classification for entry in algorithm.ended] == ["owner_lost"]
    assert any(
        "the manager failed while scheduling algorithm hooked observed the end" in record.getMessage()
        and getattr(record, "event", None) == "scheduling_failed"
        for record in caplog.records
    )


def test_a_launch_failure_after_the_hook_tells_the_algorithm_its_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws, installed = _queue(tmp_path)
    job_id = h.submit(ws, installed, {"start": "succeed"}).job_id
    algorithm = _Hooked({})
    real = TaskManager._write

    def write(self: TaskManager, owned: _kernel.OwnedJob, doc: StateDoc) -> StateDoc:
        if doc.phase["kind"] == "running":
            raise OSError("disk full")
        return real(self, owned, doc)

    monkeypatch.setattr(TaskManager, "_write", write)
    with TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        manager.tick()
    assert [result.status for result in algorithm.starts] == ["launch_failed"]
    (attempt_id,) = algorithm.starting
    assert algorithm.ended == [(attempt_id, AttemptEnding(False, None, "process_failure", False))]
    assert h.find(ws, job_id).state == "failed"


def test_a_veto_releases_the_placement(tmp_path: Path) -> None:
    ws, installed = _queue(tmp_path)
    h.submit(ws, installed, {"start": "succeed"}, resources={"procs": 3})
    algorithm = _Hooked({})

    def veto(interface: SchedulingInterface, attempt: LiveAttempt) -> None:
        assert [node.free_procs for node in interface.nodes()] == [1]
        raise LaunchVeto("not here")

    algorithm.on_starting = veto
    allocation = Allocation("host", None, (Node("n1", 4),), {})
    with TaskManager(ws, allocation=allocation, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        manager.tick()
        assert [result.status for result in algorithm.starts] == ["vetoed"]
        assert [node.free_procs for node in manager._scheduling_interface.nodes()] == [4]


def test_a_fail_stop_tells_the_algorithm_once(tmp_path: Path) -> None:
    ws, installed = _queue(tmp_path)
    h.submit(ws, installed, {"start": "sleep"})
    algorithm = _Hooked({})
    manager = TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm)
    _tick_until(manager, lambda: bool(manager._running))
    _kernel.attest_dead(ws, manager.manager_id, by="operator", evidence=[], reason="test")
    with pytest.raises(_kernel.OwnerLost):
        manager.tick()
    manager.close()
    (attempt_id,) = algorithm.starting
    assert algorithm.ended == [(attempt_id, AttemptEnding(True, -signal.SIGKILL, None, True))]

"""Suspending and resuming running attempts through the scheduling interface, with real processes (Linux ``/proc``)."""

import dataclasses
import json
import logging
import os
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, ClassVar, cast

import pytest
from test_manager_scheduling import _drive_until, _failure, _install, _post, _state, _submit
from test_scheduling_actions import _pass, _Scripted, _start_first
from test_scheduling_scope import _affinity, _kill_and_reap, _raising, _two_cpus

import v3_helpers as h
from httk.workflow import TaskManager, Workspace, _kernel, _store
from httk.workflow._allocation import Allocation, Node
from httk.workflow.scheduling import LiveAttempt, SchedulingError, SchedulingInterface

pytestmark = [
    pytest.mark.skipif(not sys.platform.startswith("linux"), reason="suspension reads Linux /proc"),
    pytest.mark.timing,
]

#: Starts a new-session program waiting for ``FLAGS/<job id>.go``, writes ``<runner pid> <program pid>`` to
#: ``FLAGS/<job id>``, waits for the same file and succeeds. ``SIGTERM`` writes ``FLAGS/<job id>.term`` and exits.
_SUSPENDABLE = """
import subprocess
job = context["job_id"]
go = FLAGS / (job + ".go")
signal.signal(signal.SIGTERM, lambda signum, frame: ((FLAGS / (job + ".term")).write_text("term"), sys.exit(0)))
waiter = "import os, sys, time\\nwhile not os.path.exists(sys.argv[1]):\\n    time.sleep(0.02)\\n"
child = subprocess.Popen([sys.executable, "-c", waiter, str(go)], start_new_session=True)
(FLAGS / (job + ".tmp")).write_text(f"{os.getpid()} {child.pid}")
os.rename(FLAGS / (job + ".tmp"), FLAGS / job)
while not go.exists():
    time.sleep(0.02)
child.wait()
publish("succeed")
"""


def _body(flags: Path) -> str:
    return f"FLAGS = Path({str(flags)!r})\n{_SUSPENDABLE}"


@pytest.fixture
def strays() -> Iterator[list[int]]:
    """Pids of the runners and their new-session programs; killed at the end, stopped or not."""

    started: list[int] = []
    yield started
    for pid in started:
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass


def _until(condition: Callable[[], bool], what: str, seconds: float = 30.0) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline, what
        time.sleep(0.02)


def _pids(flags: Path, job_id: str, strays: list[int]) -> tuple[int, int]:
    """The runner's and its new-session program's pids, once it started."""

    _until((flags / job_id).exists, "the runner never started its program")
    runner, child = (int(text) for text in (flags / job_id).read_text().split())
    strays.extend((runner, child))
    return runner, child


def _proc_state(pid: int) -> str | None:
    try:
        data = Path(f"/proc/{pid}/stat").read_bytes()
    except OSError:
        return None
    return data[data.rindex(b")") + 2 :].split()[0].decode()


def _stopped(*pids: int) -> bool:
    return all(_proc_state(pid) in ("T", "t") for pid in pids)


def _running(*pids: int) -> bool:
    return all(_proc_state(pid) not in (None, "T", "t", "Z", "X") for pid in pids)


def _record(manager: TaskManager, attempt: LiveAttempt) -> Path:
    return manager.owner.path / "launches" / f"{attempt.attempt_id}.0" / "suspended"


def _suspend_only(interface: SchedulingInterface) -> Any:
    (attempt,) = interface.running()
    return interface.suspend(attempt)


def _on(attempt: LiveAttempt, action: str, **options: Any) -> Callable[[SchedulingInterface], Any]:
    def step(interface: SchedulingInterface) -> Any:
        (view,) = [view for view in interface.running() if view.attempt_id == attempt.attempt_id]
        return getattr(interface, action)(view, **options)

    return step


def _view(manager: TaskManager, attempt: LiveAttempt) -> LiveAttempt:
    (view,) = [view for view in manager._scheduling_interface.running() if view.attempt_id == attempt.attempt_id]
    return view


def _queue(ws: Workspace, root: Path, tags: tuple[str, ...], **options: Any) -> tuple[_store.Installed, list[str]]:
    installed = _install(ws, root / "package", _body(root))
    return installed, [_submit(ws, installed, tag=tag, **options) for tag in tags]


def test_suspend_stops_the_scope_and_frees_the_worker_slot_until_resumed(tmp_path: Path, strays: list[int]) -> None:
    ws = h.workspace(tmp_path / "workspace")
    installed, (first,) = _queue(ws, tmp_path, ("first",))
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=2.0, scheduling=algorithm) as manager:
        interface = manager._scheduling_interface
        attempt = cast(LiveAttempt, _pass(manager, algorithm, _start_first).attempt)
        runner, child = _pids(tmp_path, first, strays)
        assert runner == attempt.pid
        with pytest.raises(SchedulingError):
            interface.suspend(attempt)
        assert _pass(manager, algorithm, _suspend_only).status == "done"
        assert _stopped(runner, child)
        recorded = json.loads(_record(manager, attempt).read_text())
        assert recorded["attempt_id"] == attempt.attempt_id and recorded["job_id"] == first
        assert {runner, child} <= {pid for pid, _ticks in recorded["pids"]}
        view = _view(manager, attempt)
        assert view.suspended and interface.suspended_count() == 1 and interface.workers_free() == 1
        assert manager._guard is not None and manager._guard.poll() is None
        assert _pass(manager, algorithm, _on(attempt, "suspend")).status == "already"

        # The freed worker slot runs another job; the suspended attempt cannot resume while it runs.
        second = _submit(ws, installed, tag="second")
        assert _pass(manager, algorithm, _start_first).status == "started"
        _pids(tmp_path, second, strays)
        result = _pass(manager, algorithm, _on(attempt, "resume"))
        assert (result.status, result.detail) == ("no_room", "no worker slot is free")
        manager.tick()
        assert _stopped(runner, child)
        (tmp_path / f"{second}.go").touch()
        _drive_until(ws, manager, second, {"succeeded"})

        assert _pass(manager, algorithm, _on(attempt, "resume")).status == "done"
        assert _running(runner, child) and not _record(manager, attempt).exists()
        assert not _view(manager, attempt).suspended and interface.workers_free() == 0
        assert _pass(manager, algorithm, _on(attempt, "resume")).status == "already"
        (tmp_path / f"{first}.go").touch()
        _drive_until(ws, manager, first, {"succeeded"})
        assert _pass(manager, algorithm, lambda interface: interface.suspend(attempt)).status == "ended"
        events = [json.loads(line)["event"] for line in (h.find(ws, first).path / "logs" / "runlog.jsonl").open()]
        assert events.count("attempt_suspended") == 1 and events.count("attempt_resumed") == 1
        guard = manager._guard
    assert guard is not None and guard.returncode == 0 and manager._guard is None


def test_processor_slots_are_released_and_retaken_by_identity(tmp_path: Path, strays: list[int]) -> None:
    first, second = _two_cpus()
    ws = h.workspace(tmp_path / "workspace")
    installed, (job_a,) = _queue(ws, tmp_path, ("a",), resources={"procs": 1})
    node = Node(socket.gethostname(), 2, cpu_slots=(str(first), str(second)), local=True)
    algorithm = _Scripted({})
    with TaskManager(
        ws,
        allocation=Allocation("host", None, (node,), {}),
        maximum_workers=2,
        heartbeat_interval=0.01,
        cancel_grace_seconds=1.0,
        scheduling=algorithm,
    ) as manager:
        interface = manager._scheduling_interface
        attempt = cast(LiveAttempt, _pass(manager, algorithm, _start_first).attempt)
        runner, child = _pids(tmp_path, job_a, strays)
        assert attempt.binding is not None and attempt.binding.nodes[0].cpu_slots == (str(first),)
        assert _pass(manager, algorithm, _suspend_only).status == "done"
        assert [view.free_cpu_slots for view in interface.nodes()] == [(str(first), str(second))]
        assert "procs" not in _view(manager, attempt).reservation and interface.free()["procs"] == 2
        # A suspended attempt keeps its slots in its binding; rebind is for running attempts.
        assert _pass(manager, algorithm, _on(attempt, "rebind", cpus=frozenset({second}))).status == "unsupported"

        job_b = _submit(ws, installed, tag="b", resources={"procs": 1})
        other = cast(LiveAttempt, _pass(manager, algorithm, _start_first).attempt)
        _pids(tmp_path, job_b, strays)
        assert other.binding is not None and other.binding.nodes[0].cpu_slots == (str(first),)
        result = _pass(manager, algorithm, _on(attempt, "resume"))
        assert (result.status, result.detail) == ("no_room", f"its processor slots on {node.host} are taken")

        binding = attempt.binding
        both = dataclasses.replace(binding, nodes=(dataclasses.replace(binding.nodes[0], procs=2),))
        error = _pass(manager, algorithm, lambda interface: _raising(lambda: interface.resume(attempt, both)))
        assert isinstance(error, ValueError) and "only in the cpu_slots" in str(error)
        unknown = dataclasses.replace(binding, nodes=(dataclasses.replace(binding.nodes[0], cpu_slots=("99",)),))
        error = _pass(manager, algorithm, lambda interface: _raising(lambda: interface.resume(attempt, unknown)))
        assert isinstance(error, ValueError) and "1 distinct ones of the node's" in str(error)
        assert interface.latched is None and _view(manager, attempt).suspended

        moved = dataclasses.replace(binding, nodes=(dataclasses.replace(binding.nodes[0], cpu_slots=(str(second),)),))
        assert _pass(manager, algorithm, _on(attempt, "resume", binding=moved)).status == "done"
        view = _view(manager, attempt)
        assert view.binding is not None and view.binding.nodes[0].cpu_slots == (str(second),)
        assert [view.free_cpu_slots for view in interface.nodes()] == [()]
        assert _running(runner, child)
        assert _affinity(runner) == _affinity(child) == {frozenset({second})}
        _kill_and_reap(manager)
        assert [view.free_cpu_slots for view in interface.nodes()] == [(str(first), str(second))]


def test_limit_stopping_and_ended(tmp_path: Path, strays: list[int]) -> None:
    ws = h.workspace(tmp_path / "workspace")
    installed, (first,) = _queue(ws, tmp_path, ("first",))
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=1.0, scheduling=algorithm) as manager:
        attempt = cast(LiveAttempt, _pass(manager, algorithm, _start_first).attempt)
        _pids(tmp_path, first, strays)
        assert _pass(manager, algorithm, _suspend_only).status == "done"
        second = _submit(ws, installed, tag="second")
        other = cast(LiveAttempt, _pass(manager, algorithm, _start_first).attempt)
        _pids(tmp_path, second, strays)
        result = _pass(manager, algorithm, _on(other, "suspend"))
        assert (result.status, result.detail) == ("limit", "at most 1 attempts may be suspended")

        def stop_then_suspend(interface: SchedulingInterface) -> Any:
            (view,) = [view for view in interface.running() if view.attempt_id == other.attempt_id]
            assert interface.stop(view, "test", allow_failure=True).status == "stopping"
            return interface.suspend(view)

        result = _pass(manager, algorithm, stop_then_suspend)
        assert (result.status, result.detail) == ("failed", "the attempt is stopping (scheduling)")
        _kill_and_reap(manager)
        assert _pass(manager, algorithm, lambda interface: interface.suspend(attempt)).status == "ended"
        assert _pass(manager, algorithm, lambda interface: interface.resume(attempt)).status == "ended"


def test_an_empty_scope_fails_at_once(tmp_path: Path, strays: list[int], monkeypatch: pytest.MonkeyPatch) -> None:
    ws = h.workspace(tmp_path / "workspace")
    _installed, (first,) = _queue(ws, tmp_path, ("first",))
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=1.0, scheduling=algorithm) as manager:
        attempt = cast(LiveAttempt, _pass(manager, algorithm, _start_first).attempt)
        _pids(tmp_path, first, strays)
        monkeypatch.setattr(manager, "_scope", lambda local: ())
        began = time.monotonic()
        result = _pass(manager, algorithm, _suspend_only)
        assert (result.status, result.detail) == ("failed", "its scope has no live process")
        assert time.monotonic() - began < 0.5
        assert not _record(manager, attempt).exists()
        monkeypatch.undo()
        _kill_and_reap(manager)


def test_suspend_is_unsupported_off_this_host_and_with_a_launch_prefix(tmp_path: Path, strays: list[int]) -> None:
    ws = h.workspace(tmp_path / "workspace")
    installed, (remote,) = _queue(ws, tmp_path, ("remote",), resources={"procs": 1})
    algorithm = _Scripted({})
    allocation = Allocation("host", None, (Node("elsewhere.invalid", 4),), {})
    with TaskManager(
        ws, allocation=allocation, heartbeat_interval=0.01, cancel_grace_seconds=1.0, scheduling=algorithm
    ) as manager:
        assert _pass(manager, algorithm, _start_first).status == "started"
        _pids(tmp_path, remote, strays)
        result = _pass(manager, algorithm, _suspend_only)
        assert (result.status, result.detail) == ("unsupported", "its binding is not solely on this host")
        _kill_and_reap(manager)
    prefixed = _submit(ws, installed, tag="prefixed", resources={"procs": 1})
    algorithm = _Scripted({})
    with TaskManager(
        ws,
        allocation=Allocation("host", None, (Node(socket.gethostname(), 2),), {}),
        setting_overrides={"manager.launch_template": "mpirun -np {procs}"},
        heartbeat_interval=0.01,
        cancel_grace_seconds=1.0,
        scheduling=algorithm,
    ) as manager:
        assert _pass(manager, algorithm, _start_first).attempt.launch is not None
        _pids(tmp_path, prefixed, strays)
        result = _pass(manager, algorithm, _suspend_only)
        assert (result.status, result.detail) == (
            "unsupported",
            "its parallel launches run outside its execution scope",
        )
        _kill_and_reap(manager)


def test_a_cancel_resumes_a_suspended_attempt_whose_processors_are_free(
    tmp_path: Path, strays: list[int], caplog: pytest.LogCaptureFixture
) -> None:
    ws = h.workspace(tmp_path / "workspace")
    _installed, (job_id,) = _queue(ws, tmp_path, ("cancelled",))
    algorithm = _Scripted({})
    with (
        caplog.at_level(logging.INFO, logger="httk.workflow"),
        TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=10.0, scheduling=algorithm) as manager,
    ):
        _pass(manager, algorithm, _start_first)
        _pids(tmp_path, job_id, strays)
        assert _pass(manager, algorithm, _suspend_only).status == "done"
        _post(ws, job_id, "cancel")
        _drive_until(ws, manager, job_id, {"cancelled", "failed"})
    assert _state(ws, job_id) == "cancelled"
    (resumed,) = [record for record in caplog.records if getattr(record, "event", None) == "attempt_resumed"]
    assert getattr(resumed, "detail", None) == "resumed to stop it" and resumed.getMessage().endswith("to stop it")
    # It ran its TERM handler: resumed for the stop, with the normal grace.
    assert (tmp_path / f"{job_id}.term").read_text() == "term"


def test_a_cancel_kills_a_suspended_attempt_whose_processors_are_in_use(tmp_path: Path, strays: list[int]) -> None:
    ws = h.workspace(tmp_path / "workspace")
    installed, (job_id,) = _queue(ws, tmp_path, ("killed",), resources={"procs": 1})
    algorithm = _Scripted({})
    with TaskManager(
        ws,
        resources={"procs": 1},
        maximum_workers=2,
        heartbeat_interval=0.01,
        cancel_grace_seconds=30.0,
        scheduling=algorithm,
    ) as manager:
        _pass(manager, algorithm, _start_first)
        runner, child = _pids(tmp_path, job_id, strays)
        assert _pass(manager, algorithm, _suspend_only).status == "done"
        assert manager._scheduling_interface.free()["procs"] == 1
        other = _submit(ws, installed, tag="other", resources={"procs": 1})
        assert _pass(manager, algorithm, _start_first).status == "started"
        _pids(tmp_path, other, strays)
        _post(ws, job_id, "cancel")
        started = time.monotonic()
        _drive_until(ws, manager, job_id, {"cancelled", "failed"})
        # Killed at once, far within the 30 s grace, without running its TERM handler.
        assert time.monotonic() - started < 20.0
        assert _state(ws, job_id) == "cancelled" and not (tmp_path / f"{job_id}.term").exists()
        assert _proc_state(runner) is None and _proc_state(child) in (None, "Z")
        _kill_and_reap(manager)


def test_maxtime_keeps_counting_while_suspended(tmp_path: Path, strays: list[int]) -> None:
    ws = h.workspace(tmp_path / "workspace")
    _installed, (job_id,) = _queue(ws, tmp_path, ("expired",), resources={"maxtime": 2})
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=5.0, scheduling=algorithm) as manager:
        _pass(manager, algorithm, _start_first)
        _pids(tmp_path, job_id, strays)
        assert _pass(manager, algorithm, _suspend_only).status == "done"
        _drive_until(ws, manager, job_id, {"failed"})
    assert _failure(ws, job_id)["code"] == "timeout"
    assert (tmp_path / f"{job_id}.term").read_text() == "term"


def test_an_external_sigcont_resumes_when_there_is_room_and_is_undone_otherwise(
    tmp_path: Path, strays: list[int], caplog: pytest.LogCaptureFixture
) -> None:
    ws = h.workspace(tmp_path / "workspace")
    installed, (first,) = _queue(ws, tmp_path, ("first",))
    algorithm = _Scripted({})
    with (
        caplog.at_level(logging.INFO, logger="httk.workflow"),
        TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=1.0, scheduling=algorithm) as manager,
    ):
        attempt = cast(LiveAttempt, _pass(manager, algorithm, _start_first).attempt)
        runner, child = _pids(tmp_path, first, strays)
        assert _pass(manager, algorithm, _suspend_only).status == "done"
        os.kill(runner, signal.SIGCONT)
        manager.tick()
        assert not _view(manager, attempt).suspended and not _record(manager, attempt).exists()
        assert _running(runner, child)
        assert [getattr(record, "event", None) for record in caplog.records].count("attempt_resumed_externally") == 1

        assert _pass(manager, algorithm, _on(attempt, "suspend")).status == "done"
        second = _submit(ws, installed, tag="second")
        assert _pass(manager, algorithm, _start_first).status == "started"
        _pids(tmp_path, second, strays)
        os.kill(child, signal.SIGCONT)
        manager.tick()
        assert _view(manager, attempt).suspended and _record(manager, attempt).exists()
        _until(lambda: _stopped(runner, child), "the continued program was not stopped again", 5.0)
        assert "attempt_suspended_again" in [getattr(record, "event", None) for record in caplog.records]
        _kill_and_reap(manager)


def _sleeper(*, environment: dict[str, str] | None = None) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"], start_new_session=True, env=environment
    )


def test_a_reused_recorded_pid_is_dropped_never_signalled(
    tmp_path: Path, strays: list[int], caplog: pytest.LogCaptureFixture
) -> None:
    ws = h.workspace(tmp_path / "workspace")
    _installed, (first,) = _queue(ws, tmp_path, ("first",))
    helper = _sleeper()
    strays.append(helper.pid)
    algorithm = _Scripted({})
    with (
        caplog.at_level(logging.INFO, logger="httk.workflow"),
        TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=1.0, scheduling=algorithm) as manager,
    ):
        attempt = cast(LiveAttempt, _pass(manager, algorithm, _start_first).attempt)
        runner, child = _pids(tmp_path, first, strays)
        assert _pass(manager, algorithm, _suspend_only).status == "done"
        (local,) = manager._running.values()
        # A recorded pid that now names another process: its recorded start ticks do not match.
        local.stopped += ((helper.pid, 1),)
        manager._write_suspension(local, local.stopped)
        manager.tick()
        assert _running(helper.pid) and _view(manager, attempt).suspended and _stopped(runner, child)
        assert helper.pid not in {pid for pid, _ in local.stopped}
        assert helper.pid not in {pid for pid, _ in json.loads(_record(manager, attempt).read_text())["pids"]}
        events = [getattr(record, "event", None) for record in caplog.records]
        assert "attempt_resumed_externally" not in events and "attempt_suspended_again" not in events
        _kill_and_reap(manager)
    assert _running(helper.pid)
    helper.kill()
    helper.wait()


def test_a_new_process_of_a_suspended_attempt_is_found_by_the_periodic_rescan(
    tmp_path: Path, strays: list[int], caplog: pytest.LogCaptureFixture
) -> None:
    ws = h.workspace(tmp_path / "workspace")
    _installed, (first,) = _queue(ws, tmp_path, ("first",))
    algorithm = _Scripted({})
    with (
        caplog.at_level(logging.INFO, logger="httk.workflow"),
        TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=1.0, scheduling=algorithm) as manager,
    ):
        attempt = cast(LiveAttempt, _pass(manager, algorithm, _start_first).attempt)
        _pids(tmp_path, first, strays)
        assert _pass(manager, algorithm, _suspend_only).status == "done"
        (local,) = manager._running.values()
        # Outside the scope as recorded, but carrying the attempt's marker: the rescan counts it.
        late = _sleeper(environment={**os.environ, "HTTK_WORKFLOW_CONTROL_DIR": str(local.control)})
        strays.append(late.pid)
        _until(lambda: _running(late.pid), "the late process never ran")
        manager.tick()
        # Only the recorded processes are checked on an ordinary tick.
        assert _running(late.pid)
        for _ in range(9):
            manager.tick()
        _until(lambda: _stopped(late.pid), "the rescan did not stop the new process", 5.0)
        assert late.pid in {pid for pid, _ in local.stopped} and _view(manager, attempt).suspended
        assert [getattr(record, "event", None) for record in caplog.records].count("attempt_suspended_new_process") == 1
        assert "attempt_resumed_externally" not in [getattr(record, "event", None) for record in caplog.records]
        _kill_and_reap(manager)
    late.kill()
    late.wait()


def test_a_dead_guard_is_replaced(tmp_path: Path, strays: list[int], caplog: pytest.LogCaptureFixture) -> None:
    ws = h.workspace(tmp_path / "workspace")
    _installed, (first,) = _queue(ws, tmp_path, ("first",))
    algorithm = _Scripted({})
    with (
        caplog.at_level(logging.INFO, logger="httk.workflow"),
        TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=1.0, scheduling=algorithm) as manager,
    ):
        attempt = cast(LiveAttempt, _pass(manager, algorithm, _start_first).attempt)
        runner, child = _pids(tmp_path, first, strays)
        assert _pass(manager, algorithm, _suspend_only).status == "done"
        guards = []
        for respawn in ("tick", "suspend"):
            guard = manager._guard
            assert guard is not None and guard.poll() is None
            guards.append(guard.pid)
            os.kill(guard.pid, signal.SIGKILL)
            guard.wait()
            if respawn == "tick":
                manager.tick()
            else:
                assert _pass(manager, algorithm, _on(attempt, "resume")).status == "done"
                assert _pass(manager, algorithm, _on(attempt, "suspend")).status == "done"
        guard = manager._guard
        assert guard is not None and guard.poll() is None and guard.pid not in guards
        events = [getattr(record, "event", None) for record in caplog.records]
        assert events.count("suspension_guard_respawned") == 2
        # The replacement acts as the first would on the manager's death: its pipe closes, it continues the scope.
        os.close(manager._guard_fd)
        manager._guard_fd = -1
        _until(lambda: _running(runner, child), "the replaced guard did not continue the processes", 10.0)
        assert guard.wait(timeout=10) == 0
        _kill_and_reap(manager)


class _Failing(_Scripted):
    """Raise in every pass while ``failing`` is set."""

    name: ClassVar[str] = "failing"
    failing = False

    def schedule(self, interface: SchedulingInterface) -> None:
        if self.failing:
            raise RuntimeError("the algorithm is broken")
        super().schedule(interface)


def test_three_failed_passes_release_the_suspensions(
    tmp_path: Path, strays: list[int], caplog: pytest.LogCaptureFixture
) -> None:
    ws = h.workspace(tmp_path / "workspace")
    _installed, (first,) = _queue(ws, tmp_path, ("first",))
    algorithm = _Failing({})
    with (
        caplog.at_level(logging.INFO, logger="httk.workflow"),
        TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=1.0, scheduling=algorithm) as manager,
    ):
        attempt = cast(LiveAttempt, _pass(manager, algorithm, _start_first).attempt)
        runner, child = _pids(tmp_path, first, strays)
        assert _pass(manager, algorithm, _suspend_only).status == "done"
        algorithm.failing = True
        manager.tick()
        manager.tick()
        assert _view(manager, attempt).suspended and _stopped(runner, child)
        manager.tick()
        assert manager._scheduling_interface.failures == 3
        assert not _view(manager, attempt).suspended and _running(runner, child)
        released = [getattr(record, "event", None) for record in caplog.records].count("suspension_released")
        assert released == 1
        algorithm.failing = False
        (tmp_path / f"{first}.go").touch()
        _drive_until(ws, manager, first, {"succeeded"})


def test_close_continues_or_stops_every_suspended_attempt(tmp_path: Path, strays: list[int]) -> None:
    ws = h.workspace(tmp_path / "workspace")
    _installed, (job_id,) = _queue(ws, tmp_path, ("closed",))
    algorithm = _Scripted({})
    manager = TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=5.0, scheduling=algorithm)
    _pass(manager, algorithm, _start_first)
    runner, child = _pids(tmp_path, job_id, strays)
    assert _pass(manager, algorithm, _suspend_only).status == "done"
    guard = manager._guard
    assert guard is not None
    launches = manager.owner.path / "launches"
    manager.close()
    assert guard.returncode == 0 and manager._guard is None
    assert (tmp_path / f"{job_id}.term").read_text() == "term"
    # The runner ended on its TERM handler; its new-session program runs on (as after any attempt), not stopped.
    assert _proc_state(runner) is None and _running(child)
    assert not list(launches.glob("*/suspended"))


#: A manager process whose algorithm starts the one ready job and suspends it once its runner wrote its pids.
_SUSPENDING_MANAGER = """
import sys, time
from pathlib import Path
from httk.workflow import TaskManager, Workspace
from httk.workflow.scheduling import SchedulingAlgorithm

root, flag, mark = sys.argv[1:4]


class Suspending(SchedulingAlgorithm):
    name = "suspending"
    started = done = False

    def schedule(self, interface):
        if not self.started:
            jobs = interface.ready_jobs()
            self.started = bool(jobs) and interface.start(jobs[0]).status == "started"
        elif not self.done and Path(flag).exists():
            (attempt,) = interface.running()
            self.done = interface.suspend(attempt).status == "done"
            if self.done:
                Path(mark).write_text(str(attempt.pid))


manager = TaskManager(Workspace(root, durable=False), heartbeat_interval=0.05, scheduling=Suspending({}))
while True:
    manager.tick()
    time.sleep(0.05)
"""


def _guards(owner_dir: Path) -> list[int]:
    """The pids of the suspension guards watching *owner_dir*."""

    found: list[int] = []
    for entry in Path("/proc").iterdir():
        try:
            words = (entry / "cmdline").read_bytes().split(b"\0")
        except OSError:
            continue
        if b"httk.workflow._suspension_guard" in words and str(owner_dir / "launches").encode() in words:
            found.append(int(entry.name))
    return found


def test_the_guard_continues_a_dead_managers_suspended_attempt_and_the_job_is_recovered(
    tmp_path: Path, strays: list[int]
) -> None:
    ws = h.workspace(tmp_path / "workspace")
    _installed, (job_id,) = _queue(ws, tmp_path, ("orphaned",))
    mark = tmp_path / "suspended"
    process = subprocess.Popen(
        [sys.executable, "-c", _SUSPENDING_MANAGER, str(ws.root), str(tmp_path / job_id), str(mark)]
    )
    try:
        runner, child = _pids(tmp_path, job_id, strays)
        _until(mark.exists, "the manager never suspended its attempt")
        assert int(mark.read_text()) == runner and _stopped(runner, child)
        (dead,) = [item.owner_id for item in _kernel.list_owners(ws) if item.record is not None]
        owner_dir = ws.control / "owners" / dead
        assert len(_guards(owner_dir)) == 1
    finally:
        process.send_signal(signal.SIGKILL)
        process.wait(timeout=30)
    _until(lambda: _running(runner, child), "the guard did not continue the stopped processes", 10.0)
    _until(lambda: not _guards(owner_dir), "the guard did not exit", 10.0)
    (tmp_path / f"{job_id}.go").touch()
    with TaskManager(ws, heartbeat_interval=0.01) as fresh:
        _until(
            lambda: fresh.tick() is not None and _state(ws, job_id) == "succeeded",
            "the job of the dead manager was not recovered",
        )
    assert not (owner_dir / "launches").exists() or not list((owner_dir / "launches").iterdir())


#: Runs ProcessSupervisor on a program that writes its pid and then a line every 0.2 s (20 lines) to the followed
#: file, with a 2 s inactivity timeout, and prints the run's termination.
_SUPERVISED = r"""
import sys
from pathlib import Path
from httk.workflow.supervision import FollowSource, ProcessSupervisor

followed = Path(sys.argv[1])
program = '''
import os, sys, time
with open(sys.argv[1], "a") as stream:
    stream.write(f"{os.getpid()}\\n"); stream.flush()
    for _ in range(20):
        time.sleep(0.2); stream.write("tick\\n"); stream.flush()
'''
source = FollowSource(followed, inactivity_timeout=2.0)
report = ProcessSupervisor(follow=(source,)).run([sys.executable, "-c", program, str(followed)])
print(report.termination, flush=True)
"""


def test_the_python_supervisor_does_not_count_stopped_time_as_inactivity(tmp_path: Path) -> None:
    followed = tmp_path / "followed"
    process = subprocess.Popen([sys.executable, "-c", _SUPERVISED, str(followed)], stdout=subprocess.PIPE, text=True)
    try:
        _until(lambda: followed.exists() and followed.read_text().count("\n") >= 2, "the program never wrote")
        program = int(followed.read_text().split()[0])
        # Both stopped for longer than the inactivity timeout, as a suspension stops a whole scope: the program
        # first, so the supervisor has read everything when it stops, and continued last, so the supervisor's
        # first round after its stop finds no new data.
        os.kill(program, signal.SIGSTOP)
        time.sleep(0.5)
        process.send_signal(signal.SIGSTOP)
        time.sleep(2.5)
        process.send_signal(signal.SIGCONT)
        time.sleep(0.5)
        os.kill(program, signal.SIGCONT)
        output, _ = process.communicate(timeout=30)
    finally:
        process.kill()
        process.wait()
    assert output.strip() == "exit"

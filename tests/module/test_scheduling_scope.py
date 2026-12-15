"""The execution scope of an attempt: ``pids`` and ``rebind`` through the scheduling interface (Linux ``/proc``)."""

import os
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import cast

import pytest
from test_manager_scheduling import _install, _job, _submit
from test_scheduling_actions import _pass, _Scripted, _start_first

import v3_helpers as h
from httk.workflow import TaskManager, _attempt_scope
from httk.workflow._allocation import Allocation, Node
from httk.workflow._scheduling_interface import permitted_cpus
from httk.workflow.scheduling import LiveAttempt, RebindResult, SchedulingError, SchedulingInterface

pytestmark = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="execution scopes read Linux /proc")

#: Starts a second thread, a new-session grandchild and a reparented new-session orphan (only the environment marker ties it to the
#: attempt), writes ``<grandchild> <orphan>`` to ``FLAGS/<job id>`` and sleeps.
_SCOPED = """
import subprocess
import threading
threading.Thread(target=time.sleep, args=(60,), daemon=True).start()
sleeper = [sys.executable, "-c", "import time; time.sleep(60)"]
child = subprocess.Popen(sleeper, start_new_session=True)
spawn = (
    "import subprocess, sys; print(subprocess.Popen(%r, start_new_session=True, "
    "stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).pid)"
)
orphan = subprocess.run([sys.executable, "-c", spawn % (sleeper,)], capture_output=True, text=True).stdout.strip()
flag = Path(FLAGS) / context["job_id"]
Path(str(flag) + ".tmp").write_text(f"{child.pid} {orphan}")
os.rename(str(flag) + ".tmp", flag)
time.sleep(60)
"""


def _scoped_body(flags: Path) -> str:
    return f"FLAGS = {str(flags)!r}\n{_SCOPED}"


@pytest.fixture
def strays() -> Iterator[list[int]]:
    """Pids of the runners' new-session programs, which outlive their attempts; killed at the end."""

    started: list[int] = []
    yield started
    for pid in started:
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass


def _wait_pids(flag: Path, strays: list[int]) -> tuple[int, int]:
    deadline = time.monotonic() + 30.0
    while not flag.exists():
        assert time.monotonic() < deadline, "the runner never started its programs"
        time.sleep(0.02)
    child, orphan = (int(text) for text in flag.read_text().split())
    strays.extend((child, orphan))
    return child, orphan


def _affinity(pid: int) -> set[frozenset[int]]:
    return {frozenset(os.sched_getaffinity(tid)) for tid in _attempt_scope.threads(pid)}


def _two_cpus() -> tuple[int, int]:
    cpus = sorted(permitted_cpus())
    if len(cpus) < 2:
        pytest.skip("needs at least two permitted CPUs")
    return cpus[0], cpus[1]


def _raising(call: Callable[[], object]) -> object:
    # A plugin's ValueError would be reported and swallowed by the pass: hand it to the test instead.
    try:
        return call()
    except ValueError as exc:
        return exc


def _kill_and_reap(manager: TaskManager) -> None:
    manager._signal_running_attempts(signal.SIGKILL)
    deadline = time.monotonic() + 30.0
    while manager._running:
        assert time.monotonic() < deadline
        manager._supervise()
        time.sleep(0.02)


def test_the_scope_covers_new_session_programs_and_reparented_ones(tmp_path: Path, strays: list[int]) -> None:
    ws = h.workspace(tmp_path / "workspace")
    job_id = _job(ws, tmp_path, _scoped_body(tmp_path), tag="scope")
    outside = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"], start_new_session=True)
    strays.append(outside.pid)
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=1.0, scheduling=algorithm) as manager:
        attempt = cast(LiveAttempt, _pass(manager, algorithm, _start_first).attempt)
        child, orphan = _wait_pids(tmp_path / job_id, strays)
        scope = _pass(manager, algorithm, lambda interface: interface.pids(interface.running()[0]))
        assert {attempt.pid, child, orphan} <= set(scope)
        assert outside.pid not in scope and os.getpid() not in scope
        with pytest.raises(SchedulingError):
            manager._scheduling_interface.pids(attempt)
        _kill_and_reap(manager)
        assert _pass(manager, algorithm, lambda interface: interface.pids(attempt)) == ()
    outside.kill()
    outside.wait()


def test_rebind_moves_every_thread_of_the_scope(tmp_path: Path, strays: list[int]) -> None:
    first, _second = _two_cpus()
    ws = h.workspace(tmp_path / "workspace")
    job_id = _job(ws, tmp_path, _scoped_body(tmp_path), tag="rebind")
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=1.0, scheduling=algorithm) as manager:
        attempt = cast(LiveAttempt, _pass(manager, algorithm, _start_first).attempt)
        child, orphan = _wait_pids(tmp_path / job_id, strays)
        result = _pass(manager, algorithm, lambda interface: interface.rebind(attempt, frozenset({first})))
        assert isinstance(result, RebindResult)
        assert (result.status, result.failed, result.complete) == ("applied", (), True) and result.applied >= 3
        assert len(_attempt_scope.threads(attempt.pid)) == 2
        for pid in (attempt.pid, child, orphan):
            assert _affinity(pid) == {frozenset({first})}
        error = _pass(manager, algorithm, lambda interface: _raising(lambda: interface.rebind(attempt, frozenset())))
        assert isinstance(error, ValueError) and "cpus must be" in str(error)
        _kill_and_reap(manager)
        assert _pass(manager, algorithm, lambda interface: interface.rebind(attempt, frozenset({first}))).status == (
            "ended"
        )


def test_rebind_swaps_cpu_slots_in_the_inventory(tmp_path: Path, strays: list[int]) -> None:
    first, second = _two_cpus()
    ws = h.workspace(tmp_path / "workspace")
    installed = _install(ws, tmp_path / "package", _scoped_body(tmp_path))
    jobs = [_submit(ws, installed, tag=tag, resources={"procs": 1}) for tag in ("slots", "other")]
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
        assert attempt.binding is not None and attempt.binding.nodes[0].cpu_slots == (str(first),)
        _wait_pids(tmp_path / attempt.job_id, strays)
        both = frozenset({first, second})
        error = _pass(manager, algorithm, lambda interface: _raising(lambda: interface.rebind(attempt, both)))
        assert isinstance(error, ValueError) and "a union of 1 whole CPU slots" in str(error)
        # Two usable slots for a one-slot share: refused, and the inventory is unchanged.
        assert [view.free_cpu_slots for view in interface.nodes()] == [(str(second),)]
        (unmoved,) = interface.running()
        assert unmoved.binding is not None and unmoved.binding.nodes[0].cpu_slots == (str(first),)
        result = _pass(manager, algorithm, lambda interface: interface.rebind(attempt, frozenset({second})))
        assert result.status == "applied" and _affinity(attempt.pid) == {frozenset({second})}
        assert [view.free_cpu_slots for view in interface.nodes()] == [(str(first),)]
        (moved,) = interface.running()
        assert moved.binding is not None and moved.binding.nodes[0].cpu_slots == (str(second),)

        def start_other(interface: SchedulingInterface) -> object:
            (job,) = interface.ready_jobs()
            binding = interface.default_binding(job)
            assert binding is not None and binding.nodes[0].cpu_slots == (str(first),)
            return interface.start(job)

        assert _pass(manager, algorithm, start_other).status == "started"
        (other,) = set(jobs) - {attempt.job_id}
        _wait_pids(tmp_path / other, strays)
        error = _pass(
            manager, algorithm, lambda interface: _raising(lambda: interface.rebind(attempt, frozenset({first})))
        )
        assert isinstance(error, ValueError) and "whole CPU slots" in str(error)
        assert interface.latched is None
        _kill_and_reap(manager)
        assert [view.free_cpu_slots for view in interface.nodes()] == [(str(first), str(second))]


def test_rebind_is_unsupported_off_this_host_and_while_starting(tmp_path: Path) -> None:
    ws = h.workspace(tmp_path / "workspace")
    _job(ws, tmp_path, "time.sleep(60)\n", tag="remote")
    cpu = min(permitted_cpus())
    seen: list[RebindResult] = []
    helper: list[BaseException] = []

    class _Starting(_Scripted):
        def attempt_starting(self, interface: SchedulingInterface, attempt: LiveAttempt) -> None:
            seen.append(interface.rebind(attempt, frozenset({cpu})))

            def other_thread() -> None:
                try:
                    interface.pids(attempt)
                except BaseException as exc:
                    helper.append(exc)

            thread = threading.Thread(target=other_thread)
            thread.start()
            thread.join()

    algorithm = _Starting({})
    allocation = Allocation("host", None, (Node("elsewhere.invalid", 4),), {})
    with TaskManager(
        ws, allocation=allocation, heartbeat_interval=0.01, cancel_grace_seconds=1.0, scheduling=algorithm
    ) as manager:
        attempt = cast(LiveAttempt, _pass(manager, algorithm, _start_first).attempt)
        assert [result.status for result in seen] == ["unsupported"]
        # Only the manager thread running the hook may use the interface there.
        assert [type(exc) for exc in helper] == [SchedulingError]
        result = _pass(manager, algorithm, lambda interface: interface.rebind(attempt, frozenset({cpu})))
        assert (result.status, result.detail) == ("unsupported", "its binding is not solely on this host")
        _kill_and_reap(manager)

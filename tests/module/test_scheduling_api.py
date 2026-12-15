"""The manager's scheduling-algorithm API: the interface, the pass driver and greedy's behaviour preservation."""

import logging
import math
import signal
import time
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any, ClassVar, cast

import pytest

import httk.workflow.manager as manager_module
import v3_helpers as h
from httk.workflow import TaskManager, Workspace, _kernel, _manager_scheduling, _requests, _store
from httk.workflow._allocation import Allocation, Node
from httk.workflow._job import JobDefinition
from httk.workflow._logging import reset_logging
from httk.workflow._manager_scheduling import ReadyMemo
from httk.workflow.errors import RunnerResolutionError
from httk.workflow.scheduling import (
    NodeBinding,
    ReadyJob,
    ResourceBinding,
    SchedulingAlgorithm,
    SchedulingError,
    SchedulingInterface,
)
from httk.workflow.scheduling_algorithms import GreedyScheduling


@pytest.fixture(autouse=True)
def _isolated_logging() -> Iterator[None]:
    """Keep records propagating to the capture handlers pytest installs."""

    reset_logging()
    yield
    reset_logging()


class _Recorder(SchedulingAlgorithm):
    """Start nothing, withhold everything, and record every window it saw."""

    name: ClassVar[str] = "recorder"

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self.windows: list[tuple[ReadyJob, ...]] = []

    def schedule(self, interface: SchedulingInterface) -> None:
        self.windows.append(interface.ready_jobs())
        interface.hold("recording")


class _Reverse(SchedulingAlgorithm):
    """Start the fitting jobs in reverse priority order."""

    name: ClassVar[str] = "reverse"

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self.started: list[str] = []

    def schedule(self, interface: SchedulingInterface) -> None:
        for job in reversed(interface.ready_jobs()):
            if interface.admissible(job):
                result = interface.start(job)
                if result.attempt is not None:
                    self.started.append(result.attempt.job_id)


class _Scripted(SchedulingAlgorithm):
    """Run the test's step (if any) in each pass and keep what it returned."""

    name: ClassVar[str] = "scripted"

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self.step: Callable[[SchedulingInterface], object] | None = None
        self.results: list[object] = []
        self.detached = 0

    def schedule(self, interface: SchedulingInterface) -> None:
        if self.step is not None:
            self.results.append(self.step(interface))

    def detach(self, interface: SchedulingInterface) -> None:
        self.detached += 1


def _workspace(tmp_path: Path) -> tuple[Workspace, _store.Installed]:
    ws = h.workspace(tmp_path / "workspace")
    return ws, h.install(ws, tmp_path / "package")


def test_an_algorithm_choosing_its_own_order_is_honoured(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    first = h.submit(ws, installed, {"start": "succeed"}, placement="p/first", priority=100).job_id
    last = h.submit(ws, installed, {"start": "succeed"}, placement="p/last", priority=900).job_id
    algorithm = _Reverse({})
    with TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        manager.run_until_idle(timeout=60.0)
    assert algorithm.started == [last, first]
    assert {h.find(ws, job).state for job in (first, last)} == {"succeeded"}


def test_actions_are_legal_only_inside_schedule_and_later_ones_are_not_implemented(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    h.submit(ws, installed, {"start": "succeed"})
    raised: list[str] = []

    def probe(interface: SchedulingInterface) -> ReadyJob:
        (job,) = interface.ready_jobs()
        anything = cast(Any, None)
        calls = {
            "stop": lambda: interface.stop(anything, "test"),
            "set_priority": lambda: interface.set_priority(job, 1),
            "refresh": lambda: interface.refresh(job),
            "blocked_jobs": interface.blocked_jobs,
            "suspend": lambda: interface.suspend(anything),
            "resume": lambda: interface.resume(anything),
            "rebind": lambda: interface.rebind(anything, frozenset({0})),
            "pids": lambda: interface.pids(anything),
            "start_binding": lambda: interface.start(job, binding=ResourceBinding((), None)),
        }
        for name, call in calls.items():
            with pytest.raises(NotImplementedError, match="later version"):
                call()
            raised.append(name)
        interface.hold("probing")
        return job

    algorithm = _Scripted({})
    algorithm.step = probe
    with TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        interface = manager._scheduling_interface
        # Listing is a pass operation: outside a pass it would move the manager's cursor.
        with pytest.raises(SchedulingError):
            interface.ready_jobs()
        assert manager.tick() is False
        job = cast(ReadyJob, algorithm.results[0])
        with pytest.raises(SchedulingError):
            interface.start(job)
        with pytest.raises(SchedulingError):
            interface.hold("outside")
        # Queries work outside a pass, without caching anything.
        assert interface.fits(job) and interface.has_room() and interface.workers_free() == 1
        assert not interface._fit_memo
    assert len(raised) == 9
    assert h.only(ws, "ready").job_id == job.job_id


def test_an_algorithm_error_is_reported_once_and_keeps_the_change_flag(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    ws, installed = _workspace(tmp_path)
    for index in range(3):
        h.submit(ws, installed, {"start": "sleep"}, placement=f"p/{index}")

    class StartOneThenFail(SchedulingAlgorithm):
        name: ClassVar[str] = "faulty"

        def schedule(self, interface: SchedulingInterface) -> None:
            jobs = interface.ready_jobs()
            if jobs:
                interface.start(jobs[0])
            raise RuntimeError("plugin bug")

    with (
        caplog.at_level(logging.ERROR, logger="httk.workflow"),
        TaskManager(
            ws, heartbeat_interval=0.01, maximum_workers=3, cancel_grace_seconds=1.0, scheduling=StartOneThenFail({})
        ) as manager,
    ):
        assert manager.tick() is True
        assert manager.tick() is True
        assert len(manager._running) == 2
        census = manager._work_census()
        assert census.scheduling_failing == 2
        assert "the scheduling algorithm failed in the last 2 pass(es)" in census.summary_line()
        assert "the scheduling algorithm is failing (2 consecutive passes)" in census.timeout_message(60)
    reports = [record for record in caplog.records if "scheduling algorithm faulty failed" in record.getMessage()]
    assert len(reports) == 1 and "plugin bug" in reports[0].getMessage()


def test_owner_loss_caught_by_the_algorithm_still_fail_stops_the_manager(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws, installed = _workspace(tmp_path)
    for index in range(2):
        h.submit(ws, installed, {"start": "succeed"}, placement=f"p/{index}")
    seen: list[str] = []

    class Swallowing(SchedulingAlgorithm):
        name: ClassVar[str] = "swallowing"

        def schedule(self, interface: SchedulingInterface) -> None:
            for job in interface.ready_jobs():
                try:
                    interface.start(job)
                except _kernel.OwnerLost as exc:
                    seen.append(type(exc).__name__)

    manager = TaskManager(ws, heartbeat_interval=0.01, maximum_workers=2, scheduling=Swallowing({}))
    real = TaskManager._launch

    def declared_dead_first(self: TaskManager, *arguments: Any) -> Any:
        # A false death verdict between the claim and the launch: an operator's attestation, then a recoverer.
        _kernel.attest_dead(ws, self.manager_id, by="operator", evidence=[], reason="mistaken attestation")
        with h.cli_owner(ws) as recoverer:
            _kernel.recover(ws, recoverer, self.manager_id)
        return real(self, *arguments)

    monkeypatch.setattr(TaskManager, "_launch", declared_dead_first)
    with pytest.raises(_kernel.OwnerLost):
        manager.tick()
    manager.close()
    # Both starts raised (the second from the latch, claiming nothing), and the manager stopped although the
    # algorithm caught them; the recovered job and the untouched one are ready.
    assert seen == ["OwnerDeclaredDead", "OwnerDeclaredDead"] and manager._lost
    assert len(list(_kernel.list_jobs(ws, "ready"))) == 2


def test_a_wakeup_request_shortens_only_the_next_sleep(tmp_path: Path) -> None:
    ws, _installed = _workspace(tmp_path)
    requests: list[float] = []

    class Wakeful(SchedulingAlgorithm):
        name: ClassVar[str] = "wakeful"

        def schedule(self, interface: SchedulingInterface) -> None:
            for seconds in requests:
                interface.request_wakeup(seconds)

    with TaskManager(ws, heartbeat_interval=0.01, scheduling=Wakeful({})) as manager:
        requests[:] = [3.0, 0.5]
        manager.tick()
        assert manager._next_sleep(5.0) == 0.5
        assert manager._next_sleep(5.0) == 5.0
        requests[:] = [0.001]
        manager.tick()
        assert manager._next_sleep(5.0) == 0.1
        requests[:] = [2.0]
        manager.tick()
        # A request never extends the poll interval.
        assert manager._next_sleep(0.02) == 0.02
        with pytest.raises(ValueError, match="finite"):
            manager._scheduling_interface.request_wakeup(math.nan)


def test_a_hold_makes_an_idle_manager_report_the_withheld_jobs(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    h.submit(ws, installed, {"start": "succeed"})
    with TaskManager(ws, heartbeat_interval=0.01, scheduling=_Recorder({})) as manager:
        census = manager.run_until_idle(timeout=10.0)
    assert census.ready_blocked == {"scheduling": {"recording": 1}}
    assert not census.actionable and census.ready_claimable == 0
    assert "held by the scheduling algorithm (recording): 1" in census.summary_line()
    assert h.only(ws, "ready")


def test_waiting_since_survives_a_foreign_claim_and_restarts_after_an_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws, installed = _workspace(tmp_path)
    job_id = h.submit(
        ws, installed, {"start": "retry_once"}, retry_policy={"maximum_attempts_per_activation": 3}
    ).job_id
    watcher = _Recorder({})
    with (
        TaskManager(ws, heartbeat_interval=0.01, scheduling=watcher) as observer,
        TaskManager(ws, heartbeat_interval=0.01, scheduling=_Recorder({})) as other,
    ):
        clock = [1000.0]
        monkeypatch.setattr(observer._scheduling_interface, "now", lambda: clock[0])

        def since() -> float:
            observer.tick()
            (job,) = watcher.windows[-1]
            assert job.job_id == job_id
            return job.waiting_since

        # Bounded by now at the first sight (the directory is newer than this clock).
        assert since() == 1000.0
        before = h.find(ws, job_id).path
        assert other._claim_and_return(h.find(ws, job_id))
        assert h.find(ws, job_id).path != before
        clock[0] = 2000.0
        assert since() == 1000.0
        # One attempt (it asks for a retry) runs on the other manager: a new waiting episode.
        assert other._claim_and_launch(h.find(ws, job_id))
        deadline = time.monotonic() + 30.0
        while h.find(ws, job_id).state != "ready":
            assert time.monotonic() < deadline
            other.tick()
            time.sleep(0.02)
        assert h.state_of(h.find(ws, job_id)).counters["attempts_total"] != 0
        clock[0] = 3000.0
        assert since() == 3000.0


@pytest.mark.parametrize("inventory", [False, True])
def test_what_if_fits_answer_as_if_running_attempts_had_ended(tmp_path: Path, inventory: bool) -> None:
    ws, installed = _workspace(tmp_path)
    running = h.submit(ws, installed, {"start": "sleep"}, placement="p/running", priority=100, resources={"procs": 3})
    waiting = h.submit(ws, installed, {"start": "sleep"}, placement="p/waiting", priority=200, resources={"procs": 3})
    expected = ResourceBinding((NodeBinding("n1", 3, None, 0, None, None, False),), None)

    def start_first(interface: SchedulingInterface) -> object:
        (job,) = [job for job in interface.ready_jobs() if job.job_id == running.job_id]
        return interface.start(job).status

    def what_if(interface: SchedulingInterface) -> object:
        (live,) = interface.running()
        (view,) = interface.ready_jobs()
        answers = {
            "live": (live.job_id, dict(live.reservation), live.binding),
            "view": (view.job_id, dict(view.requirement)),
            "fits": interface.fits(view),
            "fits_released": interface.fits(view, released=(live,)),
            "binding": interface.default_binding(view),
            "binding_released": interface.default_binding(view, released=(live,)),
            "free_procs": [node.free_procs for node in interface.nodes()],
        }
        # The what-if worked on copies.
        answers["after"] = (interface.free()["procs"], interface.fits(view), interface.admissible(view))
        return answers

    allocation = Allocation("host", None, (Node("n1", 4),), {}) if inventory else None
    resources = None if inventory else {"procs": 4}
    algorithm = _Scripted({})
    with TaskManager(
        ws,
        resources=resources,
        allocation=allocation,
        maximum_workers=2,
        heartbeat_interval=0.01,
        cancel_grace_seconds=1.0,
        scheduling=algorithm,
    ) as manager:
        algorithm.step = start_first
        manager.tick()
        algorithm.step = what_if
        manager.tick()
    assert algorithm.results[0] == "started"
    answers = cast(dict[str, object], algorithm.results[1])
    assert answers["live"] == (running.job_id, {"procs": 3}, expected if inventory else None)
    assert answers["view"] == (waiting.job_id, {"procs": 3})
    assert answers["fits"] is False and answers["fits_released"] is True
    assert answers["binding"] is None
    assert answers["binding_released"] == (expected if inventory else None)
    assert answers["free_procs"] == ([1] if inventory else [])
    assert answers["after"] == (1, False, False)


def test_an_internal_error_inside_a_query_raises_from_the_tick(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ws, installed = _workspace(tmp_path)
    h.submit(ws, installed, {"start": "succeed"})

    def broken(*arguments: object) -> bool:
        raise RuntimeError("manager bug")

    monkeypatch.setattr(_manager_scheduling, "fits_now", broken)
    with TaskManager(ws, heartbeat_interval=0.01) as manager:
        with pytest.raises(RuntimeError, match="manager bug"):
            manager.tick()
        assert manager._scheduling_interface.failures == 0


def test_an_internal_error_the_algorithm_swallows_still_raises_from_the_tick(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws, installed = _workspace(tmp_path)
    for index in range(2):
        h.submit(ws, installed, {"start": "succeed"}, placement=f"p/{index}")
    swallowed: list[str] = []

    def everything(interface: SchedulingInterface) -> None:
        for job in interface.ready_jobs():
            try:
                interface.start(job)
            except Exception as exc:
                swallowed.append(type(exc).__name__)

    def broken(self: TaskManager, owned: object) -> object:
        raise KeyError("manager bug")

    monkeypatch.setattr(TaskManager, "_reconcile_guarded", broken)
    algorithm = _Scripted({})
    algorithm.step = everything
    with TaskManager(ws, heartbeat_interval=0.01, maximum_workers=2, scheduling=algorithm) as manager:
        with pytest.raises(KeyError, match="manager bug"):
            manager.tick()
        monkeypatch.undo()
    # The first error is latched: the second start raised it again without claiming.
    assert swallowed == ["KeyError", "KeyError"]


def test_start_reports_why_a_job_did_not_start(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ws, installed = _workspace(tmp_path)
    jobs = {
        tag: h.submit(ws, installed, {"start": "sleep"}, tag=tag, placement=f"p/{tag}", resources={"procs": 3}).job_id
        for tag in ("a", "b", "c")
    }
    algorithm = _Scripted({})

    def start_all(interface: SchedulingInterface) -> list[object]:
        views = interface.ready_jobs()
        results = [interface.start(job) for job in views]
        # The same view again: its job is no longer where it was.
        results.append(interface.start(views[0]))
        return [(result.status, result.attempt is not None and result.attempt.phase) for result in results]

    def start_one(interface: SchedulingInterface) -> object:
        (job, *_rest) = interface.ready_jobs()
        return interface.start(job).status

    def start_held(interface: SchedulingInterface) -> object:
        # Confinement blocked: no room, and a start is held without a claim.
        (job, *_rest) = interface.ready_jobs()
        return interface.has_room(), interface.start(job).status

    def start_drained(interface: SchedulingInterface) -> object:
        (job, *_rest) = interface.ready_jobs()
        manager._draining = True
        try:
            result = interface.start(job)
            return interface.has_room(), result.status, result.detail
        finally:
            manager._draining = False

    def start_elsewhere(interface: SchedulingInterface) -> object:
        # A blocker appears after the window was read: this manager no longer takes the job's pool.
        (job, *_rest) = interface.ready_jobs()
        manager.pools = frozenset({"elsewhere"})
        try:
            return interface.start(job).status
        finally:
            manager.pools = frozenset({"default"})

    with TaskManager(
        ws,
        resources={"procs": 4},
        maximum_workers=3,
        heartbeat_interval=0.01,
        cancel_grace_seconds=1.0,
        scheduling=algorithm,
    ) as manager:
        algorithm.step = start_all
        assert manager.tick() is True
        manager._signal_running_attempts(signal.SIGKILL)
        while manager._running:
            manager._supervise()
        manager.resources = {"procs": 8}
        monkeypatch.setattr(manager, "_confinement_blocked", lambda: "test")
        algorithm.step = start_held
        manager.tick()
        monkeypatch.undo()
        for step in (start_drained, start_elsewhere):
            algorithm.step = step
            manager.tick()
        # A request applied at the claim (the requests pass does not run first here).
        (first, *_rest) = _kernel.list_jobs(ws, "ready")
        _requests.post(
            ws,
            action="set_priority",
            job_id=first.job_id,
            placement=str(first.placement),
            operator="t",
            priority=7,
            reason="t",
        )
        algorithm.step = start_one
        _manager_scheduling.claim_pass(manager)
        monkeypatch.setattr(manager_module, "attempt_budget_failure", lambda job, doc: "test budget")
        manager.tick()
        monkeypatch.undo()

        def unresolvable(self: TaskManager, installed: object) -> object:
            raise RunnerResolutionError("runner_unavailable", "test runner gone")

        monkeypatch.setattr(TaskManager, "_runner_command", unresolvable)
        manager.tick()
        monkeypatch.undo()
    assert algorithm.results == [
        [("started", "running"), ("no_room", False), ("no_room", False), ("lost", False)],
        (False, "held"),
        (False, "no_room", "draining"),
        "ineligible",
        "consumed",
        "budget_exhausted",
        "launch_failed",
    ]
    assert {h.find(ws, job_id).state for job_id in jobs.values()} >= {"failed"}


def test_a_view_from_an_earlier_pass_starts_after_a_foreign_rename(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    job_id = h.submit(ws, installed, {"start": "sleep"}).job_id
    algorithm = _Scripted({})
    with (
        TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=1.0, scheduling=algorithm) as manager,
        TaskManager(ws, heartbeat_interval=0.01, scheduling=_Recorder({})) as other,
    ):
        algorithm.step = lambda interface: interface.ready_jobs()[0]
        manager.tick()
        kept = cast(ReadyJob, algorithm.results[0])
        before = h.find(ws, job_id).path
        assert other._claim_and_return(h.find(ws, job_id))
        assert h.find(ws, job_id).path != before
        algorithm.step = lambda interface: interface.start(kept).status
        assert manager.tick() is True
        assert algorithm.results[1] == "started" and h.find(ws, job_id).state == "owned"


def test_detach_runs_on_close_but_not_after_a_fail_stop(tmp_path: Path) -> None:
    ws, _installed = _workspace(tmp_path)
    closing = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, scheduling=closing):
        pass
    assert closing.detached == 1
    stopped = _Scripted({})
    manager = TaskManager(ws, heartbeat_interval=0.01, scheduling=stopped)
    _kernel.attest_dead(ws, manager.manager_id, by="operator", evidence=[], reason="test")
    with pytest.raises(_kernel.OwnerLost):
        manager.tick()
    manager.close()
    assert stopped.detached == 0


def test_the_waiting_table_forgets_a_job_unseen_for_two_rotations(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    job_id = h.submit(ws, installed, {"start": "sleep"}).job_id
    with (
        TaskManager(ws, heartbeat_interval=0.01, scheduling=_Recorder({})) as manager,
        TaskManager(ws, heartbeat_interval=0.01, cancel_grace_seconds=1.0, scheduling=_Recorder({})) as other,
    ):
        manager.tick()
        assert job_id in manager._scheduling_interface._waiting
        # The job leaves ready: another manager runs it.
        assert other._claim_and_launch(h.find(ws, job_id)) and other._running
        manager.tick()
        # Not seen in one full rotation: kept.
        assert job_id in manager._scheduling_interface._waiting
        manager.tick()
        # Not seen in two: forgotten.
        assert job_id not in manager._scheduling_interface._waiting


def test_an_attach_error_refuses_the_manager_and_leaves_no_owner(tmp_path: Path) -> None:
    ws, _installed = _workspace(tmp_path)
    detached: list[bool] = []

    class Refusing(SchedulingAlgorithm):
        name: ClassVar[str] = "refusing"

        def attach(self, interface: SchedulingInterface) -> None:
            raise RuntimeError("no hardware map")

        def schedule(self, interface: SchedulingInterface) -> None:
            raise AssertionError("never scheduled")

        def detach(self, interface: SchedulingInterface) -> None:
            detached.append(True)

    with pytest.raises(RuntimeError, match="no hardware map"):
        TaskManager(ws, heartbeat_interval=0.01, scheduling=Refusing({}))
    assert not _kernel.list_owners(ws) and not detached
    with pytest.raises(ValueError, match="unknown scheduling algorithm 'fancy'"):
        TaskManager(ws, heartbeat_interval=0.01, scheduling="fancy")
    assert not _kernel.list_owners(ws)
    with TaskManager(ws, heartbeat_interval=0.01, scheduling="greedy") as manager:
        assert isinstance(manager._scheduling, GreedyScheduling)
        assert manager._scheduling_interface.manager.scheduling == "greedy"


def _legacy_claim_pass(manager: TaskManager) -> bool:
    """The claim pass as it was before scheduling algorithms, for the differential test."""

    if manager._draining or not _manager_scheduling.has_room(manager):
        return False
    refs = list(
        _kernel.list_jobs(
            manager.workspace,
            "ready",
            prefixes=manager.placement_prefixes,
            limit=manager.discovery_budget,
            start=manager._cursor,
        )
    )
    manager._cursor = refs[-1].cursor if len(refs) == manager.discovery_budget else None
    memo: ReadyMemo = {}
    candidates: list[_kernel.JobRef] = []
    for ref in refs:
        loaded, _ctime = _manager_scheduling.read_ready_memoized(manager, ref, memo)
        if loaded is None:
            continue
        requirement, blocker = _manager_scheduling.assess(manager, *loaded)
        if blocker is None and requirement is not None and _manager_scheduling.fits_now(manager, requirement):
            candidates.append(ref)
    manager._ready_memo = memo
    changed = False
    for ref in sorted(candidates, key=lambda item: (item.priority, item.cursor)):
        if not _manager_scheduling.has_room(manager):
            break
        changed |= manager._claim_and_launch(ref)
    return changed


def _queue(root: Path, sizes: Mapping[str, int], request: bool) -> tuple[Workspace, dict[str, str]]:
    """Submit one job per tag (placement ``p/<tag>``, rising priority numbers) and maybe a request for ``d``."""

    ws, installed = _workspace(root)
    ids = {
        tag: h.submit(
            ws,
            installed,
            {"start": "sleep"},
            tag=tag,
            placement=f"p/{tag}",
            priority=100 * (index + 1),
            resources={"procs": procs},
        ).job_id
        for index, (tag, procs) in enumerate(sizes.items())
    }
    if request:
        _requests.post(
            ws, action="set_priority", job_id=ids["d"], placement="p/d", operator="t", priority=50, reason="t"
        )
    return ws, ids


def _passes(
    ws: Workspace,
    ids: Mapping[str, str],
    monkeypatch: pytest.MonkeyPatch,
    *,
    procs: int,
    workers: int,
    budget: int,
    passes: int,
    legacy: bool,
) -> dict[str, object]:
    """Run claim passes (no other tick work) and return what each pass and every job show."""

    reads: list[Path] = []
    real_from_path = JobDefinition.from_path

    def from_path(path: Path) -> JobDefinition:
        reads.append(path)
        return real_from_path(path)

    seen: dict[str, object] = {}
    with monkeypatch.context() as patch:
        patch.setattr(JobDefinition, "from_path", from_path)
        with TaskManager(
            ws,
            resources={"procs": procs},
            maximum_workers=workers,
            discovery_budget=budget,
            heartbeat_interval=0.01,
            cancel_grace_seconds=1.0,
        ) as manager:
            rounds: list[object] = []
            for _ in range(passes):
                reads.clear()
                changed = _legacy_claim_pass(manager) if legacy else _manager_scheduling.claim_pass(manager)
                cursor = manager._cursor
                rounds.append(
                    (
                        changed,
                        None if cursor is None else cursor.rsplit("/", 1)[0],
                        sorted(local.job.tag or "" for local in manager._running.values()),
                        len(manager._ready_memo),
                        sorted(path.parent.name.split("--")[0] for path in reads),
                    )
                )
            seen["passes"] = rounds
            for tag, job_id in ids.items():
                ref = h.find(ws, job_id)
                seen[tag] = (ref.state, ref.priority, h.events(ref) if (ref.path / "logs").exists() else [])
    return seen


@pytest.mark.parametrize(
    ("sizes", "procs", "workers", "with_request", "budget", "passes"),
    [
        ({"a": 3, "b": 3, "c": 1}, 4, 3, False, 4096, 1),
        ({"a": 3, "b": 3, "c": 1, "d": 1}, 5, 4, True, 4096, 1),
        # Windows of two over seven jobs (b never fits here): the cursor rotates and wraps; the memo keeps each
        # window only.
        ({"a": 3, "b": 9, **dict.fromkeys("cdefg", 2)}, 4, 7, False, 2, 6),
        # One window over the whole queue, repeated: the memo spares the unchanged jobs' reads.
        ({"a": 3, "b": 9, **dict.fromkeys("cdefg", 2)}, 4, 7, False, 4096, 3),
    ],
)
def test_greedy_claims_exactly_like_the_claim_pass_it_replaced(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    sizes: dict[str, int],
    procs: int,
    workers: int,
    with_request: bool,
    budget: int,
    passes: int,
) -> None:
    queues = {name: _queue(tmp_path / name, sizes, with_request) for name in ("legacy", "greedy")}
    # Old enough for the memo: files changed within the racy window are never reused.
    monkeypatch.setattr(_manager_scheduling, "_RACY_NS", 0)
    seen = {
        name: _passes(
            ws,
            ids,
            monkeypatch,
            procs=procs,
            workers=workers,
            budget=budget,
            passes=passes,
            legacy=name == "legacy",
        )
        for name, (ws, ids) in queues.items()
    }
    assert seen["greedy"] == seen["legacy"]
    legacy = seen["legacy"]
    if sizes["b"] == 3:
        # The second job no longer fits once the first started: it was claimed, reconciled and released.
        assert legacy["b"] == ("ready", 200, ["claimed", "released"])
    if with_request:
        # Its pending request applied when claimed: released at the requested priority, never launched.
        assert cast(tuple[object, ...], legacy["d"])[:2] == ("ready", 50)
    rounds = cast(list[tuple[Any, ...]], legacy["passes"])
    if budget == 2:
        assert [cursor for _, cursor, _, _, _ in rounds] == ["p/b", "p/d", "p/f", None, "p/c", "p/e"]
    if budget == 4096 and passes == 3:
        # Only the jobs the first pass claimed and released (renamed) are read again, once.
        assert [reads for *_, reads in rounds][1:] == [list("cdefg"), []]

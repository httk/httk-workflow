"""The built-in ``aging`` scheduling algorithm: options, aged order, protection against starvation."""

import logging
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

import v3_helpers as h
from httk.workflow import TaskManager, Workspace, _kernel, _requests, _store
from httk.workflow._logging import reset_logging
from httk.workflow._scheduling_config import resolve_scheduling
from httk.workflow.scheduling import SchedulingAlgorithm
from httk.workflow.scheduling_algorithms import AgingScheduling, GreedyScheduling

#: A runner that sleeps ``parameters.seconds`` and succeeds.
_RUNNER = """#!/usr/bin/env python3
import json, os, pathlib, time

context = json.loads(os.environ["HTTK_WORKFLOW_CONTEXT"])
control = pathlib.Path(os.environ["HTTK_WORKFLOW_CONTROL_DIR"])
job = json.loads((pathlib.Path(os.environ["HTTK_WORKFLOW_JOB_DIR"]) / "job.json").read_text())
time.sleep(job["parameters"]["seconds"])
outcome = {key: context[key] for key in ("job_id", "activation_id", "attempt_id")}
outcome.update(format="httk-workflow-outcome", format_version=2, action="succeed")
draft = control / "outcome.tmp.x"
draft.mkdir()
(draft / "outcome.json").write_text(json.dumps(outcome))
draft.rename(control / "outcome.ready")
"""
_SCRIPT = {"start": "run"}
_NOT_PROTECTING = "aging: not protecting job"
_UNBOUNDED = "aging: not protecting overdue jobs while a running attempt has no deadline"


@pytest.fixture(autouse=True)
def _isolated_logging() -> Iterator[None]:
    """Keep records propagating to the capture handlers pytest installs."""

    reset_logging()
    yield
    reset_logging()


def _workspace(tmp_path: Path) -> tuple[Workspace, _store.Installed]:
    ws = h.workspace(tmp_path / "workspace")
    return ws, h.install(ws, tmp_path / "package", executables={"run": _RUNNER})


def _submit(
    ws: Workspace, installed: _store.Installed, placement: str, seconds: float, priority: int, **resources: int
) -> _kernel.JobRef:
    return h.submit(
        ws,
        installed,
        _SCRIPT,
        placement=placement,
        priority=priority,
        parameters={"seconds": seconds},
        resources=resources,
    )


def _running_jobs(manager: TaskManager) -> set[str]:
    return {attempt.job_id for attempt in manager._scheduling_interface.running()}


def _protected(algorithm: AgingScheduling) -> str | None:
    return None if algorithm._protected is None else algorithm._protected.job_id


def test_options_are_slurm_durations_with_defaults() -> None:
    default = AgingScheduling({})
    assert (default.interval, default.reserve_after) == (600, 3600)
    assert AgingScheduling({"interval": "5"}).interval == 300
    assert AgingScheduling({"interval": "0:30", "reserve_after": "0"}).reserve_after == 0
    assert AgingScheduling({"interval": "0:30"}).interval == 30
    for options, message in (
        ({"interval": "0"}, "must be positive"),
        ({"interval": "0:00"}, "must be positive"),
        ({"interval": "ten"}, "not a Slurm duration"),
        ({"reserve_after": "-1"}, "not a Slurm duration"),
        ({"depth": "2"}, "unknown aging options: depth"),
    ):
        with pytest.raises(ValueError, match=message):
            AgingScheduling(options)


def test_aging_resolves_by_name_with_its_options() -> None:
    settings = {"manager.scheduling": "aging", "manager.scheduling.aging.interval": 5}
    name, options, algorithm = resolve_scheduling(None, settings)
    assert name == "aging" and dict(options) == {"interval": "5"}
    assert isinstance(algorithm, AgingScheduling) and algorithm.interval == 300
    with pytest.raises(ValueError, match="'aging' declares no option 'depth'"):
        resolve_scheduling("aging", {"manager.scheduling.aging.depth": "2"})
    with pytest.raises(ValueError, match="cannot construct scheduling algorithm 'aging'.*must be positive"):
        resolve_scheduling("aging", {"manager.scheduling.aging.interval": 0})
    # Each manager gets its own instance: the remembered protection is per manager.
    assert resolve_scheduling("aging", {})[2] is not algorithm


@pytest.mark.parametrize(
    ("older_priority", "older_first"),
    [(501, True), (502, True), (503, False)],
    ids=["overtakes", "tie-by-waiting-since", "not-yet"],
)
def test_an_older_job_overtakes_after_enough_intervals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, older_priority: int, older_first: bool
) -> None:
    ws, installed = _workspace(tmp_path)
    busy = _submit(ws, installed, "p/busy", 0.5, 0).job_id
    older = _submit(ws, installed, "p/older", 0.0, older_priority).job_id
    # Before every job's ctime, so first observations take the fake clock (a fresh job has waited nothing).
    clock = [time.time() - 86400.0]
    with TaskManager(ws, heartbeat_interval=0.01, scheduling=AgingScheduling({})) as manager:
        interface = manager._scheduling_interface
        monkeypatch.setattr(interface, "now", lambda: clock[0])
        manager.tick()
        assert _running_jobs(manager) == {busy}
        newer = _submit(ws, installed, "p/newer", 0.0, 500).job_id
        # Two full intervals and 100 s: the older job is two steps ahead, the next step is 500 s away.
        clock[0] += 1300.0
        interface.wakeup = None
        deadline = time.monotonic() + 20.0
        while not _running_jobs(manager) & {older, newer}:
            assert time.monotonic() < deadline
            manager.tick()
            time.sleep(0.02)
        assert _running_jobs(manager) == ({older} if older_first else {newer})
        assert interface.wakeup == pytest.approx(500.0)
        assert interface.failures == 0


def _stream(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    algorithm: SchedulingAlgorithm,
    *,
    passes: int,
    maxtime: bool,
    durations: tuple[float, ...],
) -> tuple[_kernel.JobRef, list[tuple[str | None, list[str]]]]:
    """Feed four procs a stream of better-priority 1-proc jobs around one 4-proc job.

    Before every pass, small jobs (cycling through *durations*) are submitted until four are ready; the fake
    clock advances 30 s per pass. Returns the large job and, per pass, ``(protected job id when the pass began,
    the jobs it started)``; it stops after the pass that started the large job.
    """

    ws, installed = _workspace(tmp_path)
    small = {"procs": 1, **({"maxtime": 60} if maxtime else {})}
    large = _submit(ws, installed, "large/0", 0.2, 500, procs=4, maxtime=60)
    clock = [time.time() - 86400.0]
    trace: list[tuple[str | None, list[str]]] = []
    seen: set[str] = set()
    submitted = 0
    with TaskManager(
        ws,
        heartbeat_interval=0.01,
        maximum_workers=4,
        resources={"procs": 4},
        cancel_grace_seconds=1.0,
        scheduling=algorithm,
    ) as manager:
        interface = manager._scheduling_interface
        monkeypatch.setattr(interface, "now", lambda: clock[0])
        for _ in range(passes):
            waiting = sum(1 for ref in _kernel.list_jobs(ws, "ready") if ref.job_id != large.job_id)
            for _ in range(4 - waiting):
                _submit(ws, installed, f"small/{submitted}", durations[submitted % len(durations)], 100, **small)
                submitted += 1
            before = _protected(algorithm) if isinstance(algorithm, AgingScheduling) else None
            manager.tick()
            started = [attempt for attempt in interface.running() if attempt.attempt_id not in seen]
            seen.update(attempt.attempt_id for attempt in started)
            trace.append((before, [attempt.job_id for attempt in started]))
            if large.job_id in trace[-1][1]:
                break
            clock[0] += 30.0
            time.sleep(0.05)
        assert interface.failures == 0
    return large, trace


#: Small jobs ending at different times, and ending together (the large job then fits in one pass).
_STAGGERED, _TOGETHER = (0.2, 0.3, 0.4, 0.5), (0.3,)


@pytest.mark.parametrize("durations", [_STAGGERED, _TOGETHER], ids=["staggered", "together"])
def test_greedy_starves_a_large_job_behind_a_stream_of_small_ones(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, durations: tuple[float, ...]
) -> None:
    large, trace = _stream(tmp_path, monkeypatch, GreedyScheduling({}), passes=40, maxtime=True, durations=durations)
    started = [job for _, jobs in trace for job in jobs]
    assert large.job_id not in started
    # Several generations of small jobs ran meanwhile.
    assert len(started) >= 12


@pytest.mark.parametrize("durations", [_STAGGERED, _TOGETHER], ids=["staggered", "together"])
def test_aging_serves_the_overdue_large_job_before_the_small_ones(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, durations: tuple[float, ...]
) -> None:
    algorithm = AgingScheduling({"reserve_after": "1"})
    with caplog.at_level(logging.INFO, logger="httk.workflow"):
        large, trace = _stream(tmp_path, monkeypatch, algorithm, passes=200, maxtime=True, durations=durations)
    # The pass that started it started nothing else, and while it was protected nothing else started.
    assert trace[-1][1] == [large.job_id]
    if durations is _STAGGERED:
        # Room returns piecemeal: the large job waits protected (ending together, it may fit and start at once).
        assert any(protected == large.job_id for protected, _ in trace)
    assert all(set(jobs) <= {large.job_id} for protected, jobs in trace if protected is not None)
    assert {protected for protected, _ in trace} <= {None, large.job_id}
    assert _protected(algorithm) is None
    assert _NOT_PROTECTING not in caplog.text


def test_without_deadlines_nothing_is_protected_and_that_is_logged_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    algorithm = AgingScheduling({"reserve_after": "1"})
    with caplog.at_level(logging.INFO, logger="httk.workflow"):
        large, trace = _stream(tmp_path, monkeypatch, algorithm, passes=30, maxtime=False, durations=_STAGGERED)
    started = [job for _, jobs in trace for job in jobs]
    assert large.job_id not in started and len(started) >= 8
    assert all(protected is None for protected, _ in trace)
    # One manager-wide line while the condition lasts, none per job.
    unbounded = [record for record in caplog.records if record.getMessage().startswith(_UNBOUNDED)]
    assert len(unbounded) == 1
    assert unbounded[0].levelno == logging.INFO and unbounded[0].name == "httk.workflow.scheduling.aging"
    assert _NOT_PROTECTING not in caplog.text


def test_overdue_jobs_are_served_first_come_first_served(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ws, installed = _workspace(tmp_path)
    busy = _submit(ws, installed, "p/busy", 0.5, 0, procs=1, maxtime=60).job_id
    older = _submit(ws, installed, "p/older", 0.5, 600, procs=2, maxtime=60).job_id
    clock = [time.time() - 86400.0]
    algorithm = AgingScheduling({"reserve_after": "1"})
    with TaskManager(
        ws, heartbeat_interval=0.01, maximum_workers=2, resources={"procs": 2}, scheduling=algorithm
    ) as manager:
        monkeypatch.setattr(manager._scheduling_interface, "now", lambda: clock[0])
        manager.tick()
        assert _running_jobs(manager) == {busy}
        # Seen 30 s later, with a much better priority; neither fits while the busy job runs.
        newer = _submit(ws, installed, "p/newer", 0.0, 100, procs=2, maxtime=60).job_id
        clock[0] += 30.0
        manager.tick()
        assert _protected(algorithm) is None
        # Both overdue now: the one waiting longest is protected, though the other ranks better.
        clock[0] += 70.0
        manager.tick()
        assert _protected(algorithm) == older and _running_jobs(manager) == {busy}
        deadline = time.monotonic() + 20.0
        while busy in _running_jobs(manager) or not _running_jobs(manager):
            assert time.monotonic() < deadline
            manager.tick()
            time.sleep(0.02)
        assert _running_jobs(manager) == {older} and _protected(algorithm) is None
        assert h.find(ws, newer).state == "ready"
        assert manager._scheduling_interface.failures == 0


def _protecting_manager(
    tmp_path: Path, *, mintime: int, drain_in: float
) -> tuple[Workspace, _store.Installed, TaskManager, AgingScheduling, str, str]:
    """A manager about to run one long 1-proc job (maxtime 600 s) and to wait with a 4-proc job of *mintime*."""

    ws, installed = _workspace(tmp_path)
    running = _submit(ws, installed, "p/running", 30.0, 100, procs=1, maxtime=600).job_id
    large = _submit(ws, installed, "p/large", 0.0, 500, procs=4, mintime=mintime, maxtime=600).job_id
    algorithm = AgingScheduling({"reserve_after": "0"})
    manager = TaskManager(
        ws,
        heartbeat_interval=0.01,
        maximum_workers=4,
        resources={"procs": 4},
        cancel_grace_seconds=1.0,
        end_time=time.time() + drain_in + 120.0,
        scheduling=algorithm,
    )
    return ws, installed, manager, algorithm, running, large


def _settle(manager: TaskManager, algorithm: AgingScheduling, running: str) -> None:
    # First pass: everything fits, so nothing is protected and the better-priority job starts; then the large
    # job no longer fits.
    manager.tick()
    assert _running_jobs(manager) == {running} and _protected(algorithm) is None
    manager.tick()


@pytest.mark.parametrize("how", ["cancelled", "ineligible"])
def test_protection_ends_when_the_job_leaves_or_becomes_ineligible(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, how: str
) -> None:
    ws, installed, manager, algorithm, running, large = _protecting_manager(tmp_path, mintime=300, drain_in=1000.0)
    with caplog.at_level(logging.INFO, logger="httk.workflow"), manager:
        _settle(manager, algorithm, running)
        # The running job ends by +600 s and the large one's mintime still fits before the drain point at +1000 s.
        assert _protected(algorithm) == large
        other = _submit(ws, installed, "p/other", 30.0, 100, procs=1, maxtime=600).job_id
        manager.tick()
        assert other not in _running_jobs(manager) and _protected(algorithm) == large
        if how == "cancelled":
            _requests.post(ws, action="cancel", job_id=large, placement="p/large", operator="t", reason="t")
        else:
            manager.drain_start = time.time() + 100.0
        manager.tick()
        assert _protected(algorithm) is None
        assert other in _running_jobs(manager)
        assert (h.find(ws, large).state == "ready") is (how == "ineligible")
        assert manager._scheduling_interface.failures == 0
    # Dropped, not skipped; the overdue other job fits, so it is served first without any condition.
    assert _NOT_PROTECTING not in caplog.text


def test_no_protection_when_the_mintime_cannot_end_before_the_drain_point(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    # The running job may hold its proc until +600 s; 500 s more would pass the drain point at +1000 s.
    ws, installed, manager, algorithm, running, large = _protecting_manager(tmp_path, mintime=500, drain_in=1000.0)
    with caplog.at_level(logging.INFO, logger="httk.workflow"), manager:
        _settle(manager, algorithm, running)
        assert _protected(algorithm) is None
        other = _submit(ws, installed, "p/other", 30.0, 100, procs=1, maxtime=600).job_id
        manager.tick()
        assert other in _running_jobs(manager) and _protected(algorithm) is None
        assert h.find(ws, large).state == "ready"
    skipped = [record for record in caplog.records if record.getMessage().startswith(_NOT_PROTECTING)]
    assert len(skipped) == 1

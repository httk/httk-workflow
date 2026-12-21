"""A job with ``reselect_resources`` false: its activation's first running attempt pins the resource choice."""

import json
import os
import sys
import time
from pathlib import Path
from types import MappingProxyType
from typing import Any, ClassVar

import pytest
from test_binding import HOST
from test_gpu_sharing_manager import kill_fakes, warm
from test_scheduling_actions import _pass, _Scripted, _start_first

import v3_helpers as h
from fake_mps_control import write_tool
from httk.workflow import TaskManager, Workspace, _kernel, _manager_scheduling, _mps, _store
from httk.workflow import manager as manager_module
from httk.workflow._allocation import Allocation, Node
from httk.workflow.removal import request_now
from httk.workflow.scheduling import BlockedJob, LiveAttempt, ReadyJob, ResourceChoice, SchedulingInterface, StartResult
from httk.workflow.scheduling_algorithms import GreedyScheduling

#: Records each attempt's choice in ``attempts.jsonl``, then does ``parameters.actions[<n>]`` for the job's n-th
#: attempt (else ``parameters.actions["*"]``): ``succeed``, ``fail``, ``retry`` or ``pause``.
RUNNER = """#!/usr/bin/env python3
import json, os, pathlib
context = json.loads(os.environ["HTTK_WORKFLOW_CONTEXT"])
job = json.loads((pathlib.Path(os.environ["HTTK_WORKFLOW_JOB_DIR"]) / "job.json").read_text())
log = pathlib.Path(os.environ["HTTK_WORKFLOW_JOB_DIR"]) / "attempts.jsonl"
number = len(log.read_text().splitlines()) + 1 if log.exists() else 1
record = {"alternative": context["resource_alternative"], "resources": context["resources"]}
with open(log, "a") as stream:
    stream.write(json.dumps(record) + "\\n")
actions = job["parameters"]["actions"]
action = actions.get(str(number), actions["*"])
control = pathlib.Path(os.environ["HTTK_WORKFLOW_CONTROL_DIR"])
outcome = {key: context[key] for key in ("job_id", "activation_id", "attempt_id")}
outcome.update(format="httk-workflow-outcome", format_version=2, action=action)
if action == "fail":
    outcome["failure"] = {"code": "converge", "message": "did not converge"}
elif action == "retry":
    outcome["retry"] = {"reason": "try_again"}
elif action == "pause":
    outcome["pause"] = {"reason": "inspection"}
draft = control / "outcome.tmp.x"
draft.mkdir()
(draft / "outcome.json").write_text(json.dumps(outcome))
draft.rename(control / "outcome.ready")
"""

#: No GPU here, so the processor range: its largest free value and the fair share of mem.
GPU_OR_RANGE: list[dict[str, object]] = [{"gpus": 1}, {"procs": [[1, 4]]}]


def _workspace(tmp_path: Path) -> tuple[Workspace, _store.Installed]:
    ws = h.workspace(tmp_path / "workspace")
    return ws, h.install(ws, tmp_path / "package", executables={"run": RUNNER})


def _submit(
    ws: Workspace,
    installed: _store.Installed,
    actions: dict[str, str],
    resources: object = GPU_OR_RANGE,
    *,
    attempts: int = 3,
) -> _kernel.JobRef:
    mapping = h.job_mapping(
        installed, {}, parameters={"actions": actions}, retry_policy={"maximum_attempts_per_activation": attempts}
    )
    return h.submit_mapping(ws, {**mapping, "resources": resources, "reselect_resources": False})


def _attempts(ws: Workspace, job_id: str) -> list[dict[str, Any]]:
    path = h.find(ws, job_id).path / "attempts.jsonl"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def _pin(ws: Workspace, job_id: str) -> object:
    activation = h.state_of(h.find(ws, job_id)).activation
    return None if activation is None else activation.get("resource_choice")


def _manager(ws: Workspace, procs: int, mem: int, workers: int = 2, **options: Any) -> TaskManager:
    return TaskManager(
        ws, heartbeat_interval=0.01, resources={"procs": procs, "mem": mem}, maximum_workers=workers, **options
    )


def _settle(manager: TaskManager, ws: Workspace, job_id: str, states: set[str]) -> None:
    # Until the job ran at least one more attempt and rests in one of *states*.
    before = _attempts_total(ws, job_id)
    deadline = time.monotonic() + 30.0
    while manager._running or h.find(ws, job_id).state not in states or _attempts_total(ws, job_id) == before:
        assert time.monotonic() < deadline, h.find(ws, job_id).state
        manager.tick()
        time.sleep(0.02)


def _attempts_total(ws: Workspace, job_id: str) -> int:
    # The attempts that ran: the lines the runner recorded.
    path = h.find(ws, job_id).path / "attempts.jsonl"
    return len(path.read_text(encoding="utf-8").splitlines()) if path.exists() else 0


class _Once(GreedyScheduling):
    """Greedy until its first start, then idle: a retry waits in ``ready`` for another manager."""

    name: ClassVar[str] = "once"

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self.starts = 0

    def schedule(self, interface: SchedulingInterface) -> None:
        if self.starts == 0:
            super().schedule(interface)

    def attempt_starting(self, interface: SchedulingInterface, attempt: LiveAttempt) -> None:
        self.starts += 1


def test_the_pin_is_written_with_running_and_a_retry_elsewhere_keeps_it(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    job_id = _submit(ws, installed, {"1": "retry", "*": "succeed"}).job_id
    seen: list[object] = []

    class Watching(_Once):
        def attempt_starting(self, interface: SchedulingInterface, attempt: LiveAttempt) -> None:
            super().attempt_starting(interface, attempt)
            # The attempt is launching: nothing is pinned yet.
            seen.append((_pin(ws, attempt.job_id), attempt.pinned, attempt.choice.alternative))

    with _manager(ws, 6, 8, scheduling=Watching({})) as first:
        _settle(first, ws, job_id, {"ready"})
    pinned = {"alternative": 1, "requirement": {"procs": 4, "mem": 4}}
    assert seen == [(None, True, 1)] and _pin(ws, job_id) == pinned

    # Too small for the pinned requirement: the job waits, as pinned, though its range would fit.
    algorithm = _Scripted({})
    with _manager(ws, 2, 8, workers=1, scheduling=algorithm) as small:
        (view,) = _pass(small, algorithm, lambda interface: interface.blocked_jobs())
        assert isinstance(view, BlockedJob) and view.blocker == ("resources", "pinned")
        (alternative,) = view.alternatives
        assert (alternative.index, dict(alternative.minimum)) == (1, {"procs": 4, "mem": 4})
        assert _manager_scheduling.work_census(small).ready_blocked == {"resources": {"pinned": 1}}

    # A manager with a GPU and more of everything still runs the pinned choice, unchanged.
    with TaskManager(
        ws,
        heartbeat_interval=0.01,
        resources={"procs": 8, "mem": 32, "gpus": 1},
        maximum_workers=1,
        scheduling=algorithm,
    ) as large:

        def start(interface: SchedulingInterface) -> object:
            (job,) = interface.ready_jobs()
            return job, interface.start(job)

        view, result = _pass(large, algorithm, start)
        assert view.pin == ResourceChoice(1, MappingProxyType({"procs": 4, "mem": 4})) and result.status == "started"
        assert [alternative.index for alternative in view.alternatives] == [1]
        _settle(large, ws, job_id, {"succeeded"})
    assert [(item["alternative"], item["resources"]) for item in _attempts(ws, job_id)] == [
        (1, {"procs": 4, "mem": 4}),
        (1, {"procs": 4, "mem": 4}),
    ]
    assert _pin(ws, job_id) == pinned


def test_a_job_that_reselects_keeps_no_pin(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    mapping = h.job_mapping(installed, {}, parameters={"actions": {"*": "succeed"}})
    job_id = h.submit_mapping(ws, {**mapping, "resources": GPU_OR_RANGE}).job_id
    with _manager(ws, 6, 8) as manager:
        _settle(manager, ws, job_id, {"succeeded"})
    assert _pin(ws, job_id) is None and _attempts(ws, job_id)[0]["resources"] == {"procs": 4, "mem": 4}


class _Veto(GreedyScheduling):
    name: ClassVar[str] = "veto"

    def attempt_starting(self, interface: SchedulingInterface, attempt: LiveAttempt) -> None:
        raise RuntimeError("not now")


def test_no_pin_after_a_veto_a_launch_failure_or_a_crash_in_launching(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws, installed = _workspace(tmp_path)
    vetoed = _submit(ws, installed, {"*": "succeed"}).job_id
    with _manager(ws, 6, 8, scheduling=_Veto({})) as manager:
        manager.tick()
    assert h.find(ws, vetoed).state == "ready" and _pin(ws, vetoed) is None

    with monkeypatch.context() as patch:

        def broken(*arguments: object, **keywords: object) -> object:
            raise OSError("no launcher")

        patch.setattr(manager_module, "start_gated", broken)
        with _manager(ws, 6, 8) as manager:
            manager.tick()
    ref = h.find(ws, vetoed)
    assert h.state_of(ref).counters["attempts_total"] == 1 and _pin(ws, vetoed) is None
    if ref.state == "failed":
        with h.cli_owner(ws) as owner:
            assert request_now(ws, owner, ref, "restart", "again") is None

    class Crash(BaseException):
        pass

    real = TaskManager._write

    def crashing(self: TaskManager, owned: Any, doc: Any) -> Any:
        if doc.phase["kind"] == "running":
            raise Crash()
        return real(self, owned, doc)

    with monkeypatch.context() as patch:
        patch.setattr(TaskManager, "_write", crashing)
        manager = _manager(ws, 6, 8)
        try:
            with pytest.raises(Crash):
                manager.tick()
            assert h.state_of(h.find(ws, vetoed)).phase["kind"] == "launching" and _pin(ws, vetoed) is None
        finally:
            manager.close()


@pytest.mark.parametrize("action", ["restart", "continue"])
def test_restart_and_continue_keep_the_pin_override_step_clears_it(tmp_path: Path, action: str) -> None:
    ws, installed = _workspace(tmp_path)
    job_id = _submit(ws, installed, {"1": "fail", "2": "pause", "*": "succeed"}, attempts=1).job_id
    with _manager(ws, 6, 8) as manager:
        _settle(manager, ws, job_id, {"failed"})
    pinned = {"alternative": 1, "requirement": {"procs": 4, "mem": 4}}
    assert _pin(ws, job_id) == pinned
    with h.cli_owner(ws) as owner:
        assert request_now(ws, owner, h.find(ws, job_id), action, "fixed") is None
    assert h.find(ws, job_id).state == "ready" and _pin(ws, job_id) == pinned
    # Another manager: the pinned choice, not this one's fresh mem of 16.
    with _manager(ws, 8, 16, workers=1) as manager:
        _settle(manager, ws, job_id, {"paused"})
    with h.cli_owner(ws) as owner:
        assert request_now(ws, owner, h.find(ws, job_id), "override_step", "redo", extra={"step": "start"}) is None
    assert _pin(ws, job_id) is None
    with _manager(ws, 3, 16, workers=1) as manager:
        _settle(manager, ws, job_id, {"succeeded"})
    assert [(item["alternative"], item["resources"]) for item in _attempts(ws, job_id)] == [
        (1, {"procs": 4, "mem": 4}),
        (1, {"procs": 4, "mem": 4}),
        (1, {"procs": 3, "mem": 16}),
    ]
    assert _pin(ws, job_id) == {"alternative": 1, "requirement": {"procs": 3, "mem": 16}}


def test_an_explicit_choice_for_an_alternative_blocked_since_the_view_is_ineligible(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    job_id = _submit(ws, installed, {"*": "succeed"}, [{"procs": 1, "mintime": 3600}, {"procs": 2}]).job_id
    algorithm = _Scripted({})
    with _manager(ws, 4, 8, scheduling=algorithm) as manager:

        def start(interface: SchedulingInterface) -> object:
            (job,) = interface.ready_jobs()
            assert all(alternative.blocker is None for alternative in job.alternatives)
            # The manager learns its allocation ends in a minute: the long alternative is blocked now.
            manager.drain_start = time.time() + 60
            return job, interface.start(job, choice=interface.choose(job, alternative=0))

        view, result = _pass(manager, algorithm, start)
        assert isinstance(view, ReadyJob) and result == StartResult("ineligible")
        assert h.find(ws, job_id).state == "ready" and not manager._running


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="the MPS stand-in is Linux-only")
def test_no_pin_while_held_for_an_mps_daemon(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    directory = tmp_path / "bin"
    directory.mkdir()
    write_tool(directory / _mps.MPS_CONTROL)
    pids = tmp_path / "fake-mps-pids"
    monkeypatch.setenv("PATH", f"{directory}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("FAKE_MPS_PIDS", str(pids))
    monkeypatch.setattr(_mps, "_resolve_gpu_uuids", lambda ids: {gpu: (f"GPU-{gpu}", -1) for gpu in ids})
    try:
        ws, installed = _workspace(tmp_path)
        job_id = _submit(ws, installed, {"*": "succeed"}, {"gpu_share": 25, "procs": 1}).job_id
        ws.set_setting("manager.gpu_sharing", "mps")
        node = Node(HOST, 4, None, 2, gpu_ids=("0", "1"), gpu_variable="CUDA_VISIBLE_DEVICES", local=True)
        allocation = Allocation("host", None, (node,), {})
        algorithm = _Scripted({})
        with TaskManager(
            ws,
            resources=allocation.capacity(),
            allocation=allocation,
            maximum_workers=4,
            heartbeat_interval=0.01,
            scheduling=algorithm,
        ) as manager:
            assert _pass(manager, algorithm, _start_first) == StartResult("held", detail="starting MPS for GPU 0")
            assert h.find(ws, job_id).state == "ready" and _pin(ws, job_id) is None
            warm(manager)
            assert _pass(manager, algorithm, _start_first).status == "started"
            assert _pin(ws, job_id) == {"alternative": 0, "requirement": {"gpu_share": 25, "procs": 1}}
            _settle(manager, ws, job_id, {"succeeded"})
    finally:
        kill_fakes(pids)


class _Starts(GreedyScheduling):
    """Greedy, recording each start: the job's tag, alternative and requirement."""

    name: ClassVar[str] = "starts"

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self.started: list[tuple[str | None, int, dict[str, int]]] = []

    def attempt_starting(self, interface: SchedulingInterface, attempt: LiveAttempt) -> None:
        self.started.append((attempt.definition.tag, attempt.choice.alternative, dict(attempt.choice.requirement)))


def test_a_restart_after_a_failed_join_keeps_the_pinned_requirement(tmp_path: Path) -> None:
    ws = h.workspace(tmp_path / "workspace")
    installed = h.install(ws, tmp_path / "package")
    spawn = {"children": [{"label": "kid", "script": {"start": "fail"}}]}
    mapping = h.job_mapping(
        installed, {"start": "spawn", "gather": "succeed"}, tag="parent", parameters={"spawn": spawn}
    )
    parent = h.submit_mapping(ws, {**mapping, "resources": GPU_OR_RANGE, "reselect_resources": False}).job_id
    with _manager(ws, 6, 8) as manager:
        manager.run_until_idle(timeout=60.0)
    assert h.find(ws, parent).state == "failed"
    pinned = {"alternative": 1, "requirement": {"procs": 4, "mem": 4}}
    assert _pin(ws, parent) == pinned
    with h.cli_owner(ws) as owner:
        assert request_now(ws, owner, h.find(ws, parent), "restart", "children fixed") is None
    algorithm = _Starts({})
    with _manager(ws, 8, 16, workers=1, scheduling=algorithm) as manager:
        manager.run_until_idle(timeout=60.0)
    # The spawning activation's step runs again with its pinned choice, not this manager's fresh mem of 16.
    assert [start for start in algorithm.started if start[0] == "parent"] == [("parent", 1, {"procs": 4, "mem": 4})]
    assert _pin(ws, parent) == pinned

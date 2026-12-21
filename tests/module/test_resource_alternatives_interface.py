"""Resource alternatives through the scheduling interface: views, the built-in choice, explicit choices and bindings."""

import dataclasses
import json
import re
from pathlib import Path
from types import MappingProxyType
from typing import Any, cast

import pytest
from test_scheduling_actions import _pass, _Scripted

import v3_helpers as h
from httk.workflow import TaskManager, Workspace, _store
from httk.workflow._allocation import Allocation, Node
from httk.workflow._state import StateDoc
from httk.workflow.scheduling import LiveAttempt, ReadyJob, ResourceChoice, SchedulingInterface, StartResult

CPU_OR_GPU: list[dict[str, object]] = [{"gpus": 1, "procs": 2}, {"procs": [[2, 8]]}]


def _workspace(tmp_path: Path) -> tuple[Workspace, _store.Installed]:
    ws = h.workspace(tmp_path / "workspace")
    return ws, h.install(ws, tmp_path / "package")


def _submit(ws: Workspace, installed: _store.Installed, resources: object, *, tag: str = "demo") -> str:
    mapping = h.job_mapping(installed, {"start": "sleep"}, tag=tag, placement=f"p/{tag}")
    return h.submit_mapping(ws, {**mapping, "resources": resources}).job_id


def _choice(alternative: int, **requirement: int) -> ResourceChoice:
    return ResourceChoice(alternative, MappingProxyType(requirement))


def _raising(call: Any) -> object:
    try:
        return call()
    except ValueError as exc:
        return exc


def test_the_view_lists_alternatives_with_their_blockers_and_the_built_in_choice(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    _submit(ws, installed, CPU_OR_GPU)
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, resources={"procs": 6}, scheduling=algorithm) as manager:

        def look(interface: SchedulingInterface) -> object:
            (job,) = interface.ready_jobs()
            return job, interface.choose(job), interface.fits(job), interface.admissible(job)

        job, chosen, fits, admissible = cast(
            tuple[ReadyJob, ResourceChoice, bool, bool], _pass(manager, algorithm, look)
        )
        gpu, cpu = job.alternatives
        assert (gpu.index, gpu.blocker) == (0, ("resources", "gpus")) and dict(gpu.minimum) == {"gpus": 1, "procs": 2}
        assert (cpu.index, cpu.blocker, dict(cpu.allowed), dict(cpu.minimum)) == (
            1,
            None,
            {"procs": ((2, 8),)},
            {"procs": 2},
        )
        assert job.pin is None and chosen == _choice(1, procs=6) and fits and admissible


def test_an_explicit_choice_and_its_default_binding_start_together(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    _submit(ws, installed, CPU_OR_GPU)
    allocation = Allocation("host", None, (Node("host", 6, local=True),), {})
    algorithm = _Scripted({})
    with TaskManager(ws, allocation=allocation, heartbeat_interval=0.01, scheduling=algorithm) as manager:

        def start(interface: SchedulingInterface) -> object:
            (job,) = interface.ready_jobs()
            # A job with a range needs a choice to name its binding by.
            refused = _raising(lambda: interface.default_binding(job))
            choice = _choice(1, procs=4)
            binding = interface.default_binding(job, choice)
            assert binding is not None and sum(share.procs for share in binding.nodes) == 4
            return refused, choice, binding, interface.start(job, choice=choice, binding=binding)

        refused, choice, binding, result = cast(
            tuple[Any, ResourceChoice, Any, StartResult], _pass(manager, algorithm, start)
        )
        assert isinstance(refused, ValueError)
        assert result.status == "started"
        attempt = cast(LiveAttempt, result.attempt)
        assert attempt.choice == choice and attempt.binding == binding and not attempt.pinned
        (local,) = manager._running.values()
        assert (local.alternative, dict(local.resources)) == (1, {"procs": 4})


@pytest.mark.parametrize(
    ("choice", "match"),
    [
        ("procs=4", "must be a ResourceChoice"),
        (_choice(0, gpus=1, procs=2), "unblocked alternative"),
        (_choice(2, procs=2), "unblocked alternative"),
        (ResourceChoice(cast(int, True), MappingProxyType({"procs": 2})), "unblocked alternative"),
        (_choice(1, procs=2, mem=1), r"must give exactly \['procs'\]"),
        (_choice(1, procs=9), "a value it does not allow"),
        (_choice(1, procs=1), "a value it does not allow"),
    ],
)
def test_a_choice_that_is_not_one_for_the_job_is_refused_before_the_claim(
    tmp_path: Path, choice: object, match: str
) -> None:
    ws, installed = _workspace(tmp_path)
    job_id = _submit(ws, installed, CPU_OR_GPU)
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, resources={"procs": 6}, scheduling=algorithm) as manager:

        def start(interface: SchedulingInterface) -> object:
            (job,) = interface.ready_jobs()
            given = cast(ResourceChoice, choice)
            return [
                _raising(lambda: interface.fits(job, given)),
                _raising(lambda: interface.admissible(job, given)),
                _raising(lambda: interface.start(job, choice=given)),
            ]

        errors = cast(list[object], _pass(manager, algorithm, start))
        assert len(errors) == 3
        for error in errors:
            assert isinstance(error, ValueError) and re.search(match, str(error)), error
    assert h.find(ws, job_id).state == "ready"


def test_an_explicit_choice_that_does_not_fit_is_no_room_and_a_changed_view_is_stale(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    job_id = _submit(ws, installed, CPU_OR_GPU)
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, resources={"procs": 6}, scheduling=algorithm) as manager:

        def too_big(interface: SchedulingInterface) -> object:
            (job,) = interface.ready_jobs()
            choice = _choice(1, procs=8)
            return interface.fits(job, choice), interface.start(job, choice=choice)

        fits, result = cast(tuple[bool, StartResult], _pass(manager, algorithm, too_big))
        assert not fits and result.status == "no_room"

        def changed(interface: SchedulingInterface) -> object:
            (job,) = interface.ready_jobs()
            # The view another (older) assessment would have shown: a different domain for the same alternative.
            narrower = dataclasses.replace(job.alternatives[1], allowed=MappingProxyType({"procs": ((2, 6),)}))
            view = dataclasses.replace(job, alternatives=(job.alternatives[0], narrower))
            return interface.start(view, choice=_choice(1, procs=3))

        assert cast(StartResult, _pass(manager, algorithm, changed)).status == "stale"
        assert h.find(ws, job_id).state == "ready" and not manager._running

        def declared(interface: SchedulingInterface) -> object:
            (job,) = interface.ready_jobs()
            # Between the view and the start, the job's stored resources change (as an outcome declares them).
            ref = h.find(ws, job_id)
            state = {**StateDoc.empty(job_id).as_mapping(), "resources": [{"gpus": 1}, {"procs": [[2, 6]]}]}
            (ref.path / "state.json").write_text(json.dumps(state), encoding="utf-8")
            return interface.start(job, choice=_choice(1, procs=3))

        assert cast(StartResult, _pass(manager, algorithm, declared)).status == "stale"
        assert h.find(ws, job_id).state == "ready" and not manager._running


def test_a_start_in_the_pass_changes_what_the_next_choice_sees(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    first, second = (_submit(ws, installed, {"procs": [[2, 8]]}, tag=tag) for tag in ("first", "second"))
    algorithm = _Scripted({})
    with TaskManager(
        ws, heartbeat_interval=0.01, resources={"procs": 10}, maximum_workers=2, scheduling=algorithm
    ) as manager:

        def step(interface: SchedulingInterface) -> object:
            jobs = {job.job_id: job for job in interface.ready_jobs()}
            # Equal alternatives share the pass's memo: both would take 8 now.
            before = [interface.choose(jobs[job_id]) for job_id in (first, second)]
            result = interface.start(jobs[first], choice=before[0])
            return before, result, interface.choose(jobs[second]), interface.fits(jobs[second], _choice(0, procs=3))

        before, result, after, fits = _pass(manager, algorithm, step)
        assert before == [_choice(0, procs=8), _choice(0, procs=8)] and result.status == "started"
        assert after == _choice(0, procs=2) and not fits


def test_a_default_binding_without_a_choice_starts_the_alternative_it_was_planned_for(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    holder = _submit(ws, installed, {"procs": 1, "licenses": 1}, tag="holder")
    job_id = _submit(ws, installed, [{"procs": 2, "licenses": 1}, {"procs": 2}], tag="job")
    allocation = Allocation("host", None, (Node("host", 6, local=True),), {"licenses": 1})
    algorithm = _Scripted({})
    with TaskManager(
        ws, allocation=allocation, maximum_workers=2, heartbeat_interval=0.01, scheduling=algorithm
    ) as manager:

        def start(interface: SchedulingInterface) -> object:
            jobs = {job.job_id: job for job in interface.ready_jobs()}
            held = interface.start(jobs[holder])
            # The license is taken: the first alternative's minimum no longer fits, the second's does.
            binding = interface.default_binding(jobs[job_id])
            assert binding is not None
            return held, interface.start(jobs[job_id], binding=binding)

        held, result = cast(tuple[StartResult, StartResult], _pass(manager, algorithm, start))
        assert held.status == "started" and result.status == "started"
        attempt = cast(LiveAttempt, result.attempt)
        assert attempt.choice == _choice(1, procs=2)

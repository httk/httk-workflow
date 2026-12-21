"""Steering a start: explicit resource bindings and launch options (environment, cpus, wrapper, launch arguments)."""

import dataclasses
import json
import os
import shutil
import socket
import time
from collections.abc import Callable
from pathlib import Path
from types import MappingProxyType
from typing import Any, cast

import pytest
from test_manager_launches import _Bench
from test_manager_scheduling import _install, _submit
from test_scheduling_actions import _pass, _Scripted

import v3_helpers as h
from fake_bwrap import require_namespaces
from httk.workflow import TaskManager, Workspace
from httk.workflow._allocation import Allocation, Node
from httk.workflow._manager_binding import NodeShare, Placement, render_launch
from httk.workflow._manager_launches import client_prefix
from httk.workflow._scheduling_interface import (
    ManagerSchedulingInterface,
    confined_environment_problem,
    permitted_cpus,
)
from httk.workflow.scheduling import (
    LaunchOptions,
    LiveAttempt,
    NodeBinding,
    ReadyJob,
    ResourceBinding,
    SchedulingInterface,
    StartResult,
)
from v3_helpers import find

#: Records the runner's environment, CPU affinity, pid and working directory in ``RECORDS/<job id>.json``, then succeeds.
_RECORDING = """
record = {
    "environ": dict(os.environ), "affinity": sorted(os.sched_getaffinity(0)), "pid": os.getpid(), "cwd": os.getcwd()
}
Path(RECORDS, context["job_id"] + ".json").write_text(json.dumps(record))
publish("succeed")
"""


def _recording(records: Path) -> str:
    return f"RECORDS = {str(records)!r}\n{_RECORDING}"


def _record(records: Path, job_id: str) -> dict[str, Any]:
    return cast(dict[str, Any], json.loads((records / f"{job_id}.json").read_text(encoding="utf-8")))


def _raising(call: Callable[[], object]) -> object:
    # A plugin's ValueError would be reported and swallowed by the pass: hand it to the test instead.
    try:
        return call()
    except ValueError as exc:
        return exc


def _start_with(**arguments: Any) -> Callable[[SchedulingInterface], object]:
    def step(interface: SchedulingInterface) -> object:
        return _raising(lambda: interface.start(interface.ready_jobs()[0], **arguments))

    return step


def _until_idle(manager: TaskManager) -> None:
    deadline = time.monotonic() + 30.0
    while manager._running:
        assert time.monotonic() < deadline, "the attempts never ended"
        manager.tick()
        time.sleep(0.02)


def _two_cpus() -> tuple[int, int]:
    cpus = sorted(permitted_cpus())
    if len(cpus) < 2:
        pytest.skip("needs at least two permitted CPUs")
    return cpus[0], cpus[1]


def _queue(tmp_path: Path, *resources: dict[str, int]) -> tuple[Workspace, Path, list[str]]:
    ws = h.workspace(tmp_path / "workspace")
    records = tmp_path / "records"
    records.mkdir()
    installed = _install(ws, tmp_path / "package", _recording(records))
    jobs = [_submit(ws, installed, tag=f"j{index}", resources=item) for index, item in enumerate(resources)]
    return ws, records, jobs


# -- explicit bindings ---------------------------------------------------------------------------------------------


def test_a_default_binding_is_accepted_unchanged(tmp_path: Path) -> None:
    ws, _records, _jobs = _queue(tmp_path, {"nodes": 1}, {"procs": 1, "gpus": 1})
    gpu_node = Node("big", 4, gpus=2, gpu_ids=("0", "1"), gpu_variable="CUDA_VISIBLE_DEVICES")
    allocation = Allocation("host", None, (gpu_node, Node("small", 2)), {})
    algorithm = _Scripted({})
    with TaskManager(
        ws, allocation=allocation, maximum_workers=2, heartbeat_interval=0.01, scheduling=algorithm
    ) as manager:
        results = _pass(manager, algorithm, _start_all)
        assert [result.status for _, result in results] == ["started", "started"]
        assert all(cast(LiveAttempt, result.attempt).binding == binding for binding, result in results)
        shares = sorted((share.host, share.whole, share.gpu_ids) for binding, _ in results for share in binding.nodes)
        assert shares == [("big", False, ("0",)), ("small", True, None)]
        assert {binding.gpu_variable for binding, _ in results} == {None, "CUDA_VISIBLE_DEVICES"}
        _until_idle(manager)
        assert [view.free_procs for view in manager._scheduling_interface.nodes()] == [4, 2]


def _start_all(interface: SchedulingInterface) -> list[tuple[ResourceBinding, StartResult]]:
    # Start every ready job with the binding the built-in placement gives it.
    results = []
    for job in interface.ready_jobs():
        binding = interface.default_binding(job)
        assert binding is not None
        results.append((binding, interface.start(job, binding=binding)))
    return results


def test_memory_placing_and_spilling_default_bindings_are_accepted_unchanged(tmp_path: Path) -> None:
    ws, _records, _jobs = _queue(tmp_path, {"procs": 6, "mem": 1200}, {"procs": 1, "mem": 100})
    allocation = Allocation("host", None, (Node("m1", 4, mem=1000), Node("m2", 4, mem=1000)), {})
    algorithm = _Scripted({})
    with TaskManager(
        ws, allocation=allocation, maximum_workers=2, heartbeat_interval=0.01, scheduling=algorithm
    ) as manager:
        results = _pass(manager, algorithm, _start_all)
        assert [result.status for _, result in results] == ["started", "started"]
        assert all(cast(LiveAttempt, result.attempt).binding == binding for binding, result in results)
        spill = next(binding for binding, _ in results if len(binding.nodes) == 2)
        assert sum(share.procs for share in spill.nodes) == 6 and sum(share.mem or 0 for share in spill.nodes) == 1200
        interface = manager._scheduling_interface
        assert sum(view.free_procs for view in interface.nodes()) == 1
        assert sum(view.free_mem or 0 for view in interface.nodes()) == 700
        _until_idle(manager)
        assert [(view.free_procs, view.free_mem) for view in interface.nodes()] == [(4, 1000), (4, 1000)]


def test_an_explicit_binding_reserves_the_cpu_slots_it_names(tmp_path: Path) -> None:
    first, second = _two_cpus()
    ws, records, (job_id, later) = _queue(tmp_path, {"procs": 1}, {"procs": 1})
    host = socket.gethostname()
    node = Node(host, 2, cpu_slots=(str(first), str(second)), local=True)
    binding = ResourceBinding((NodeBinding(host, 1, None, 0, None, (str(second),), False),), None)
    algorithm = _Scripted({})

    def start_named(interface: SchedulingInterface) -> object:
        (job,) = [job for job in interface.ready_jobs() if job.job_id == job_id]
        return interface.start(job, binding=binding)

    def planned(interface: SchedulingInterface) -> ResourceBinding | None:
        (job,) = interface.ready_jobs()
        return interface.default_binding(job)

    with TaskManager(
        ws, allocation=Allocation("host", None, (node,), {}), heartbeat_interval=0.01, scheduling=algorithm
    ) as manager:
        interface = manager._scheduling_interface
        assert _pass(manager, algorithm, start_named).status == "started"
        assert [view.free_cpu_slots for view in interface.nodes()] == [(str(first),)]
        _until_idle(manager)
        assert [view.free_cpu_slots for view in interface.nodes()] == [(str(first), str(second))]
        expected = ResourceBinding((NodeBinding(host, 1, None, 0, None, (str(first),), False),), None)
        assert _pass(manager, algorithm, planned) == expected
    # Explicit slots pin the runner even without manager.bind_cpus.
    assert _record(records, job_id)["affinity"] == [second]
    assert find(ws, later).state == "ready"


def _share(host: str, procs: int, gpus: int = 0, gpu_ids: tuple[str, ...] | None = None) -> NodeBinding:
    return NodeBinding(host, procs, None, gpus, gpu_ids, None, False)


@pytest.mark.parametrize(
    ("shares", "message"),
    [
        ((_share("nowhere", 2),), "unknown host"),
        ((_share("n2", 1), _share("n2", 1)), "more than once"),
        ((_share("n1", 2),), "gpu_ids are given exactly when the node knows them"),
        ((_share("n1", 2, 1, ("0", "1")),), "must be 1 distinct ones"),
        ((_share("n2", 3),), "the shares total procs=3"),
        ((NodeBinding("n2", 4, None, 0, None, None, True),), "nodes=0"),
        ((), "at least one node share"),
    ],
)
def test_an_impossible_binding_raises_before_the_claim(
    tmp_path: Path, shares: tuple[NodeBinding, ...], message: str
) -> None:
    ws, _records, (job_id,) = _queue(tmp_path, {"procs": 2})
    allocation = Allocation("host", None, (Node("n1", 4, gpus=2, gpu_ids=("0", "1")), Node("n2", 4)), {})
    algorithm = _Scripted({})
    with TaskManager(ws, allocation=allocation, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        error = _pass(manager, algorithm, _start_with(binding=ResourceBinding(shares, None)))
        assert isinstance(error, ValueError) and message in str(error), error
        assert manager._scheduling_interface.latched is None and find(ws, job_id).state == "ready"


def test_a_binding_needs_an_inventory_and_taken_identities_give_no_room(tmp_path: Path) -> None:
    ws, _records, (first, second) = _queue(tmp_path, {"procs": 1, "gpus": 1}, {"procs": 1, "gpus": 1})
    binding = ResourceBinding((_share("n1", 1, 1, ("1",)),), None)
    algorithm = _Scripted({})
    with TaskManager(ws, resources={"procs": 4, "gpus": 2}, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        error = _pass(manager, algorithm, _start_with(binding=binding))
        assert isinstance(error, ValueError) and "need a node inventory" in str(error)
    allocation = Allocation("host", None, (Node("n1", 4, gpus=2, gpu_ids=("0", "1")),), {})
    with TaskManager(
        ws, allocation=allocation, maximum_workers=2, heartbeat_interval=0.01, scheduling=algorithm
    ) as manager:
        started = _pass(manager, algorithm, _start_with(binding=binding))
        assert started.status == "started" and started.attempt.binding.nodes[0].gpu_ids == ("1",)
        refused = _pass(manager, algorithm, _start_with(binding=binding))
        assert (refused.status, refused.detail) == ("no_room", "n1: gpu_ids 1 are taken")
        waiting = {first, second} - {started.attempt.job_id}
        assert [find(ws, job_id).state for job_id in waiting] == ["ready"]
        _until_idle(manager)


# -- launch options ------------------------------------------------------------------------------------------------


def test_the_environment_reaches_the_runner_and_reserved_names_are_refused(tmp_path: Path) -> None:
    ws, records, (job_id,) = _queue(tmp_path, {})
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        for environment, message in (
            ({"HTTK_X": "1"}, "not starting with HTTK_"),
            ({"1BAD": "1"}, "not starting with HTTK_"),
            ({"GOOD": "a\0b"}, "without NUL"),
        ):
            error = _pass(manager, algorithm, _start_with(options=LaunchOptions(environment=environment)))
            assert isinstance(error, ValueError) and message in str(error)
        options = LaunchOptions(environment={"STEER_TEST": "yes", "OMP_NUM_THREADS": "3"})
        assert _pass(manager, algorithm, _start_with(options=options)).status == "started"
        _until_idle(manager)
    environ = _record(records, job_id)["environ"]
    assert (environ["STEER_TEST"], environ["OMP_NUM_THREADS"]) == ("yes", "3")


def test_an_environment_confinement_would_change_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert confined_environment_problem({"OMP_NUM_THREADS": "4"}) is None
    problem = confined_environment_problem({"HOME": "/elsewhere", "SLURM_JOB_ID": "7", "OMP_NUM_THREADS": "4"})
    assert problem == "confinement drops or replaces HOME, SLURM_JOB_ID"
    # The ranks of confined launches get GPU visibility from their launcher, so steering it is refused too.
    problem = confined_environment_problem({"CUDA_VISIBLE_DEVICES": "1", "HIP_VISIBLE_DEVICES": "1", "CUDA_MPS_X": "1"})
    assert problem == "confinement drops or replaces CUDA_VISIBLE_DEVICES, HIP_VISIBLE_DEVICES"
    ws, _records, (job_id,) = _queue(tmp_path, {})
    monkeypatch.setattr(ManagerSchedulingInterface, "_confined", lambda self, settings=None: True)
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        error = _pass(manager, algorithm, _start_with(options=LaunchOptions(environment={"PMI_RANK": "0"})))
        assert isinstance(error, ValueError) and "PMI_RANK" in str(error)
        gpus = LaunchOptions(environment={"CUDA_VISIBLE_DEVICES": "1"})
        error = _pass(manager, algorithm, _start_with(options=gpus))
        assert isinstance(error, ValueError) and "drops or replaces CUDA_VISIBLE_DEVICES" in str(error)
        assert manager._scheduling_interface.latched is None and find(ws, job_id).state == "ready"


def test_cpus_set_the_runner_affinity_unless_the_binding_has_cpu_slots(tmp_path: Path) -> None:
    first, _second = _two_cpus()
    ws, records, (job_id, slotted) = _queue(tmp_path, {}, {"procs": 1})
    algorithm = _Scripted({})
    with TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        for cpus in (frozenset({-1}), frozenset[int](), {first, "x"}):
            error = _pass(manager, algorithm, _start_with(options=LaunchOptions(cpus=cast(Any, cpus))))
            assert isinstance(error, ValueError) and "cpus must be" in str(error)

        def start_unslotted(interface: SchedulingInterface) -> object:
            (job,) = [job for job in interface.ready_jobs() if job.job_id == job_id]
            return interface.start(job, options=LaunchOptions(cpus=frozenset({first})))

        assert _pass(manager, algorithm, start_unslotted).status == "started"
        _until_idle(manager)
    assert _record(records, job_id)["affinity"] == [first]
    node = Node(socket.gethostname(), 1, cpu_slots=(str(first),), local=True)
    with TaskManager(
        ws, allocation=Allocation("host", None, (node,), {}), heartbeat_interval=0.01, scheduling=algorithm
    ) as manager:
        error = _pass(manager, algorithm, _start_with(options=LaunchOptions(cpus=frozenset({first}))))
        assert isinstance(error, ValueError) and "cpu_slots" in str(error)
        assert find(ws, slotted).state == "ready"


#: Records its working directory, then execs its arguments.
_WRAPPER = '#!/bin/sh\necho "wrapped $(pwd -P)" >> "$MARK"\nexec "$@"\n'


def test_a_wrapper_runs_in_root_before_the_runner_in_the_same_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    ws, records, jobs = _queue(tmp_path, {}, {}, {})
    bin_directory = tmp_path / "bin"
    bin_directory.mkdir()
    wrapper = bin_directory / "steer-wrapper"
    wrapper.write_text(_WRAPPER, encoding="utf-8")
    wrapper.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_directory}{os.pathsep}{os.environ.get('PATH', '')}")
    mark = tmp_path / "mark"
    algorithm = _Scripted({})
    with (
        caplog.at_level("INFO", logger="httk.workflow"),
        TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager,
    ):
        missing = LaunchOptions(wrapper=("no-such-steer-wrapper",))
        error = _pass(manager, algorithm, _start_with(options=missing))
        assert isinstance(error, ValueError) and "executable program" in str(error)
        attempts = []
        for wrapping in ((str(wrapper),), ("steer-wrapper",), ()):
            options = LaunchOptions(environment={"MARK": str(mark)}, wrapper=wrapping)
            attempts.append(cast(LiveAttempt, _pass(manager, algorithm, _start_with(options=options)).attempt))
            _until_idle(manager)
    # The wrapper runs in /, outside the job's directory; the runner still starts in its run/ directory.
    assert mark.read_text(encoding="utf-8") == "wrapped /\nwrapped /\n"
    assert sorted(jobs) == sorted(attempt.job_id for attempt in attempts)
    for attempt, wrapped in zip(attempts, (True, True, False), strict=True):
        record = _record(records, attempt.job_id)
        assert record["pid"] == attempt.pid
        assert os.path.realpath(record["cwd"]) == os.path.realpath(record["environ"]["HTTK_WORKFLOW_WORKDIR"])
        (started,) = [
            json.loads(line)
            for line in (find(ws, attempt.job_id).path / "logs" / "runlog.jsonl").read_text().splitlines()
            if json.loads(line).get("event") == "attempt_started"
        ]
        assert started["detail"].get("wrapper") == ([str(wrapper)] if wrapped else None)


def test_a_confined_attempt_enters_its_working_directory_after_the_wrapper(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bench = _Bench(tmp_path.resolve(), monkeypatch)
    try:
        job_id = bench.submit("wrapped", 'result["cwd"] = os.getcwd()\n')
        wrapper = bench.root / "bin" / "steer-wrapper"
        wrapper.write_text(_WRAPPER, encoding="utf-8")
        wrapper.chmod(0o755)
        mark = bench.root / "mark"
        algorithm = _Scripted({})
        options = LaunchOptions(environment={"MARK": str(mark)}, wrapper=(str(wrapper),))
        with bench.manager(scheduling=algorithm) as manager:
            assert _pass(manager, algorithm, _start_with(options=options)).status == "started"
            manager.run_until_idle(timeout=60.0)
        assert mark.read_text(encoding="utf-8") == "wrapped /\n"
        assert bench.result(job_id)["cwd"].endswith("/run")
    finally:
        bench.kill_recorded()
        shutil.rmtree(bench.shm, ignore_errors=True)


def test_a_stale_or_fabricated_view_is_not_started(tmp_path: Path) -> None:
    ws, _records, (job_id,) = _queue(tmp_path, {})
    algorithm = _Scripted({})
    options = LaunchOptions(environment={"OMP_NUM_THREADS": "1"})

    def start_changed(allowed: Any) -> Callable[[SchedulingInterface], object]:
        def step(interface: SchedulingInterface) -> object:
            (job,) = interface.ready_jobs()
            alternative = dataclasses.replace(job.alternatives[0], allowed=allowed)
            view: ReadyJob = dataclasses.replace(job, alternatives=(alternative,))
            return _raising(lambda: interface.start(view, options=options))

        return step

    with TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm) as manager:
        stale = _pass(manager, algorithm, start_changed(MappingProxyType({"procs": ((2, 2),)})))
        assert stale.status == "stale" and find(ws, job_id).state == "ready"
        error = _pass(manager, algorithm, start_changed({"procs": "2"}))
        assert isinstance(error, ValueError) and manager._scheduling_interface.latched is None
        assert not manager._running and find(ws, job_id).state == "ready"
        assert _pass(manager, algorithm, _start_with(options=options)).status == "started"
        _until_idle(manager)


# -- launch arguments ----------------------------------------------------------------------------------------------


def test_render_launch_places_the_launch_arguments() -> None:
    placement = Placement((NodeShare("n1", 2, None, 0, None, None, False),), None)
    arguments = ("--bind-to", "core")

    def rendered(template: str | None, kind: str = "host") -> list[str] | None:
        return render_launch(placement, kind=kind, template=template, nodefile="nf", launch_arguments=arguments)

    assert rendered("mpirun -np {procs} {launch_arguments} --") == ["mpirun", "-np", "2", "--bind-to", "core", "--"]
    assert rendered("mpirun -np {procs}") == ["mpirun", "-np", "2", "--bind-to", "core"]
    assert rendered(None) is None
    slurm = rendered(None, "slurm")
    assert slurm is not None and "srun" in slurm and slurm[-2:] == list(arguments)
    with pytest.raises(ValueError, match="a word of its own"):
        rendered("mpirun --x={launch_arguments}")


def test_launch_arguments_reach_an_unconfined_prefix(tmp_path: Path) -> None:
    ws, records, (job_id,) = _queue(tmp_path, {"procs": 1})
    algorithm = _Scripted({})
    allocation = Allocation("host", None, (Node(socket.gethostname(), 2),), {})
    with TaskManager(
        ws,
        allocation=allocation,
        setting_overrides={"manager.launch_template": "mpirun -np {procs}"},
        heartbeat_interval=0.01,
        scheduling=algorithm,
    ) as manager:
        options = LaunchOptions(launch_arguments=("--bind-to", "core"))
        attempt = cast(LiveAttempt, _pass(manager, algorithm, _start_with(options=options)).attempt)
        assert attempt.launch == ("mpirun", "-np", "1", "--bind-to", "core")
        _until_idle(manager)
    assert _record(records, job_id)["environ"]["HTTK_WORKFLOW_LAUNCH"] == "mpirun -np 1 --bind-to core"


# Without the template word the algorithm's arguments are appended; with it, manager.launch_arguments lead them.
@pytest.mark.parametrize(("word", "static"), [("", ()), (" {launch_arguments}", ("env", "HTTK_TEST_STATIC=1"))])
def test_launch_arguments_reach_every_confined_launch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, word: str, static: tuple[str, ...]
) -> None:
    require_namespaces()
    bench = _Bench(tmp_path.resolve(), monkeypatch)
    try:
        job_id = bench.submit("arguments", 'result["first"] = run([*launch, "true"])\n')
        bench.settings["manager.launch_template"] += word
        bench.settings["manager.launch_arguments"] = " ".join(static)
        algorithm = _Scripted({})
        options = LaunchOptions(launch_arguments=("env", "HTTK_TEST_ARGUMENT=1"))
        with bench.manager(scheduling=algorithm) as manager:
            assert _pass(manager, algorithm, _start_with(options=options)).status == "started"
            (local,) = manager._running.values()
            assert local.launches is not None and local.launches.context is not None
            assert local.launches.context.launch_arguments == (*static, "env", "HTTK_TEST_ARGUMENT=1")
            manager.run_until_idle(timeout=60.0)
        result = bench.result(job_id)
        assert result["launch"] == client_prefix() and result["first"]["code"] == 0, result
        (line,) = bench.record.read_text(encoding="utf-8").splitlines()
        assert f" args={' '.join((*static, 'env', 'HTTK_TEST_ARGUMENT=1'))} " in line
    finally:
        bench.kill_recorded()
        shutil.rmtree(bench.shm, ignore_errors=True)

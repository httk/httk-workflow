"""Resource alternatives and value domains in the manager: readers, assessment, the built-in choice and what the
runner sees."""

import json
import time
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any, ClassVar, cast

import pytest
from test_sdk import _attempt as _sdk_attempt

import v3_helpers as h
from httk.workflow import ChildSpec, TaskManager, Workspace, _kernel, _manager_scheduling, _store
from httk.workflow._attempt_env import resources_text, runner_environment
from httk.workflow._job import JobDefinition
from httk.workflow._logging import reset_logging
from httk.workflow._resource_model import RequirementError, validate_requirement, validate_stored_requirement
from httk.workflow._state import StateDoc, encode_state
from httk.workflow.errors import FormatError
from httk.workflow.introspection import DEBUG_EXIT_SUCCEEDED, debug_job
from httk.workflow.runtime import AttemptContext
from httk.workflow.scheduling import LiveAttempt, SchedulingInterface
from httk.workflow.scheduling_algorithms import GreedyScheduling

#: A runner that records what it was given and succeeds.
RECORDER = """#!/usr/bin/env python3
import json, os, pathlib
context = json.loads(os.environ["HTTK_WORKFLOW_CONTEXT"])
record = {
    "resources": context["resources"],
    "resource_alternative": context["resource_alternative"],
    "environment": [os.environ["HTTK_WORKFLOW_RESOURCES"], os.environ["HTTK_WORKFLOW_RESOURCE_ALTERNATIVE"]],
}
pathlib.Path("record.json").write_text(json.dumps(record))
control = pathlib.Path(os.environ["HTTK_WORKFLOW_CONTROL_DIR"])
outcome = {key: context[key] for key in ("job_id", "activation_id", "attempt_id")}
outcome.update(format="httk-workflow-outcome", format_version=2, action="succeed")
draft = control / "outcome.tmp.x"
draft.mkdir()
(draft / "outcome.json").write_text(json.dumps(outcome))
draft.rename(control / "outcome.ready")
"""

#: The job of plan §6: a GPU alternative, else processors scaled within a range.
CPU_OR_GPU: list[dict[str, object]] = [{"gpus": 1, "procs": 2}, {"procs": [[2, 8]]}]

_JOB_ID = "0b6f3f6e-6f7a-4a4b-9a43-4c1f0d6c8e01"


def _workspace(tmp_path: Path, runner: str = RECORDER) -> tuple[Workspace, _store.Installed]:
    ws = h.workspace(tmp_path / "workspace")
    return ws, h.install(ws, tmp_path / "package", executables={"run": runner})


def _submit(ws: Workspace, installed: _store.Installed, resources: object, **options: Any) -> _kernel.JobRef:
    mapping = h.job_mapping(installed, {"start": "succeed"}, **options)
    mapping["resources"] = resources
    return h.submit_mapping(ws, mapping)


def _record(ws: Workspace, job_id: str) -> dict[str, object]:
    ref = h.find(ws, job_id)
    assert ref.state == "succeeded", ref.state
    return json.loads((ref.path / "run" / "record.json").read_text(encoding="utf-8"))


class _Recording(GreedyScheduling):
    """Greedy, recording each attempt it saw start: its job tag, alternative and requirement."""

    name: ClassVar[str] = "recording"

    def __init__(self, options: Mapping[str, str]) -> None:
        super().__init__(options)
        self.started: list[tuple[str | None, int, dict[str, int]]] = []

    def attempt_starting(self, interface: SchedulingInterface, attempt: LiveAttempt) -> None:
        self.started.append((attempt.definition.tag, attempt.choice.alternative, dict(attempt.choice.requirement)))


def _until_idle(*managers: TaskManager) -> None:
    deadline = time.monotonic() + 30.0
    while any(manager._running for manager in managers):
        assert time.monotonic() < deadline, "the attempts never ended"
        for manager in managers:
            manager.tick()
        time.sleep(0.02)


# -- the readers ------------------------------------------------------------------------------------------------------


def _document(**members: object) -> dict[str, object]:
    return {
        "format": "httk-workflow-job",
        "format_version": 3,
        "id": _JOB_ID,
        "tag": None,
        "name": "demo",
        "placement": "p",
        "workflow": {"id": "local:tests", "name": "tests"},
        "initial_step": "start",
        "priority": 500,
        "claim": {"pool": "default", "required_capabilities": []},
        "retry_policy": {"maximum_attempts_per_activation": 2, "retry_on": []},
        "resources": {"procs": 2, "maxtime": 60},
        "step_resources": {"run": {"mem": 100}},
        "parameters": {},
        "declarations": {},
        "declared": {},
        "environment": {},
        "parent": None,
        "seal_succeeded": None,
        **members,
    }


def test_a_default_job_keeps_its_v2_1_6_bytes() -> None:
    # The bytes v2.1.6 and the commit before alternatives wrote for this document.
    expected = (
        b'{"claim":{"pool":"default","required_capabilities":[]},"declarations":{},"declared":{},'
        b'"environment":{"declared":{},"overrides":{}},"format":"httk-workflow-job","format_version":3,'
        b'"id":"0b6f3f6e-6f7a-4a4b-9a43-4c1f0d6c8e01","initial_step":"start","name":"demo","parameters":{},'
        b'"parent":null,"placement":"p","priority":500,"resources":{"maxtime":60,"procs":2},'
        b'"retry_policy":{"maximum_attempts_per_activation":2,"retry_on":[]},"seal_succeeded":null,'
        b'"step_resources":{"run":{"mem":100}},"tag":null,"workflow":{"id":"local:tests","name":"tests"}}\n'
    )
    job = JobDefinition.from_mapping(_document())
    assert job.encode() == expected and job.reselect_resources
    assert JobDefinition.from_bytes(expected).encode() == expected


def test_job_json_takes_alternatives_domains_and_reselect_resources_false() -> None:
    document = _document(
        resources=CPU_OR_GPU, step_resources={"run": [{"procs": 1}, {"gpus": [[1, 2]]}]}, reselect_resources=False
    )
    job = JobDefinition.from_mapping(document)
    assert not job.reselect_resources
    assert len(job._declared_resources) == 2 and job._declared_resources[1]["procs"] == ((2, 8),)
    assert job._declared_step_resources["run"][1]["gpus"] == ((1, 2),)
    again = JobDefinition.from_bytes(job.encode())
    assert again.as_mapping() == job.as_mapping() and json.loads(job.encode())["reselect_resources"] is False
    with pytest.raises(FormatError, match="reselect_resources must be false"):
        JobDefinition.from_mapping(_document(reselect_resources=True))
    for bad in ([{"procs": 1}], {"procs": [[2, 1]]}, [{"procs": 1}, {"procs": 1}], {"nodes": [[1, 2]]}):
        with pytest.raises(FormatError, match=r"^resources"):
            JobDefinition.from_mapping(_document(resources=bad))
    with pytest.raises(FormatError, match=r"^step_resources\.run"):
        JobDefinition.from_mapping(_document(step_resources={"run": [{"procs": 1}]}))


def test_the_state_member_set_is_v2_1_6s_and_resources_stay_opaque() -> None:
    v2_1_6 = [
        "activation", "applied_requests", "attempt", "away", "budget_override", "children", "commit", "counters",
        "detached", "exchange_name", "failure", "failure_history", "format", "format_version", "history_tail",
        "job_digest", "job_id", "join", "observations", "origin", "owner_id", "phase", "recovered", "release_to",
        "resources", "runner_steps", "seal", "unlocked", "updated_at", "workflow_override", "workflow_pin",
    ]  # fmt: skip
    empty = StateDoc.empty(_JOB_ID)
    assert sorted(empty.as_mapping()) == v2_1_6
    # Any object or array is kept as is, even an invalid one: the manager blocks on it when it assesses the job.
    for stored in ([{"procs": [[2, 1]]}, {"procs": 1}], {"gpu_share": "x"}):
        doc = StateDoc.from_mapping({**empty.as_mapping(), "resources": stored})
        assert doc.as_mapping()["resources"] == stored
    with pytest.raises(FormatError, match="resources must be an object, an array or null"):
        StateDoc.from_mapping({**empty.as_mapping(), "resources": 3})
    with pytest.raises(ValueError, match="no activation"):
        empty.with_resource_choice(0, {"procs": 2})
    pinned = empty.next_activation("start", "initial").with_resource_choice(1, {"procs": 6, "maxtime": 60})
    assert pinned.activation is not None
    assert json.loads(encode_state(pinned))["activation"]["resource_choice"] == {
        "alternative": 1,
        "requirement": {"procs": 6, "maxtime": 60},
    }
    assert sorted(pinned.as_mapping()) == v2_1_6


@pytest.mark.parametrize(
    "value",
    [
        {"procs": "x", "gpu_share": 150},
        {"gpu_share": 150, "procs": "x"},
        {"procs": -1, "gpu_share": 50, "gpus": 1},
        {"gpus": 1, "gpu_share": 50, "procs": -1},
        [{"procs": [[2, 1]]}, {"gpu_share": "25"}],
        [{"gpu_share": "25"}, {"procs": [[2, 1]]}],
    ],
)
def test_any_gpu_share_problem_blocks_on_gpu_sharing_in_any_key_order(value: object) -> None:
    for validate in (validate_requirement, validate_stored_requirement):
        with pytest.raises(RequirementError) as caught:
            validate(value, "resources")
        assert caught.value.kind == "gpu_sharing"


def test_a_child_inherits_alternatives_without_mintime_and_never_twice() -> None:
    declared = [
        {"procs": 2, "mintime": 10, "maxtime": 100},
        {"procs": 2},
        {"procs": [[1, 4]], "mintime": 5, "maxtime": 100},
    ]
    parent = JobDefinition.from_mapping(
        _document(resources=declared, step_resources={"run": [{"gpus": 1, "mintime": 3}, {"gpus": 1}]})
    )
    # Without mintime the first two differ only by maxtime; capped at 50 they become equal: kept once, the first.
    spec = ChildSpec(step="start")._job_spec(parent, ("local:tests", "tests"), "child", 50)
    # The job.json the spec writes keeps the alternatives.
    written = spec.as_mapping()
    assert written["resources"] == [{"procs": 2, "maxtime": 50}, {"procs": [[1, 4]], "maxtime": 50}]
    assert written["step_resources"] == {"run": {"gpus": 1}}
    uncapped = ChildSpec(step="start")._job_spec(parent, ("local:tests", "tests"), "child")
    assert uncapped.as_mapping()["resources"] == [
        {"procs": 2, "maxtime": 100},
        {"procs": 2},
        {"procs": [[1, 4]], "maxtime": 100},
    ]
    for value in (spec.resources, uncapped.resources, *spec.step_resources.values()):
        validate_requirement(value, "resources")


@pytest.mark.parametrize(
    ("resources", "step_resources", "expected"),
    [
        (CPU_OR_GPU, {}, (CPU_OR_GPU, {})),
        (
            {"procs": 1},
            {"start": [{"gpus": 1, "mintime": 5}, {"procs": [[1, 2]]}]},
            ({"procs": 1}, {"start": [{"gpus": 1}, {"procs": [[1, 2]]}]}),
        ),
    ],
)
def test_a_spawned_child_of_a_list_form_parent_inherits_its_alternatives(
    tmp_path: Path, resources: object, step_resources: object, expected: tuple[object, object]
) -> None:
    attempt = _sdk_attempt(
        tmp_path, step="start", resources=cast(Any, resources), step_resources=cast(Any, step_resources)
    )
    attempt.spawn(ChildSpec(step="start"), label="child")
    (draft,) = attempt.control.glob("outcome.tmp.*")
    (path,) = draft.glob("children/jobs/*/job.json")
    child = json.loads(path.read_text(encoding="utf-8"))
    assert (child["resources"], child["step_resources"]) == expected


# -- choice and runner visibility -------------------------------------------------------------------------------------


def test_a_cpu_and_a_gpu_manager_each_run_the_job_they_can(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    first = _submit(ws, installed, CPU_OR_GPU, placement="p/first", priority=100).job_id
    second = _submit(ws, installed, CPU_OR_GPU, placement="p/second", priority=200).job_id
    with (
        TaskManager(ws, heartbeat_interval=0.01, resources={"procs": 4, "gpus": 1}, maximum_workers=1) as gpu,
        TaskManager(ws, heartbeat_interval=0.01, resources={"procs": 6}, maximum_workers=1) as cpu,
    ):
        gpu.tick()
        (started,) = gpu._running.values()
        assert started.job.id == first and (started.alternative, dict(started.resources)) == (
            0,
            {"gpus": 1, "procs": 2},
        )
        cpu.tick()
        (started,) = cpu._running.values()
        # The GPU alternative never fits the CPU manager; the range takes every free processor.
        assert started.job.id == second and (started.alternative, dict(started.resources)) == (1, {"procs": 6})
        _until_idle(gpu, cpu)
    assert _record(ws, first) == {
        "resources": {"gpus": 1, "procs": 2},
        "resource_alternative": 0,
        "environment": ["gpus=1,procs=2", "0"],
    }
    assert _record(ws, second) == {
        "resources": {"procs": 6},
        "resource_alternative": 1,
        "environment": ["procs=6", "1"],
    }


def test_a_claim_from_a_stale_ready_listing_is_lost_and_the_job_runs_once(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    job_id = _submit(ws, installed, CPU_OR_GPU).job_id
    with (
        TaskManager(ws, heartbeat_interval=0.01, resources={"procs": 4, "gpus": 1}) as gpu,
        TaskManager(ws, heartbeat_interval=0.01, resources={"procs": 6}) as cpu,
    ):
        # The CPU manager's listing still shows the job ready after the GPU manager claimed it: its claim is lost.
        cpu_ref = next(iter(_kernel.list_jobs(ws, "ready")))
        gpu.tick()
        assert cpu._claim_and_start(cpu_ref) == ("lost", None)
        cpu.tick()
        assert not cpu._running
        _until_idle(gpu, cpu)
    ref = h.find(ws, job_id)
    assert ref.state == "succeeded" and h.state_of(ref).counters["attempts_total"] == 1
    assert h.events(ref).count("attempt_started") == 1
    assert _record(ws, job_id)["resource_alternative"] == 0


def test_domains_take_the_largest_free_value_in_priority_order(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path, h.RUNNER)
    for tag, priority, resources in (
        ("ranged", 100, {"procs": [[2, 8]]}),
        ("open", 200, {"procs": [[1, None]]}),
        ("late", 300, {"procs": [[3, 4]]}),
    ):
        mapping = h.job_mapping(installed, {"start": "sleep"}, tag=tag, placement=f"p/{tag}", priority=priority)
        h.submit_mapping(ws, {**mapping, "resources": resources})
    algorithm = _Recording({})
    with TaskManager(
        ws, heartbeat_interval=0.01, resources={"procs": 10}, maximum_workers=3, scheduling=algorithm
    ) as manager:
        manager.tick()
        # One pass: the range takes its maximum, the open domain what is left, and the third no longer fits.
        assert algorithm.started == [("ranged", 0, {"procs": 8}), ("open", 0, {"procs": 2})]
        assert h.only(ws, "ready").job_key.startswith("late--")


def test_greedy_starts_a_mapping_form_queue_as_before(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path, h.RUNNER)
    for tag, priority, procs in (("a", 100, 3), ("b", 200, 3), ("c", 300, 1), ("d", 400, 2)):
        h.submit(
            ws,
            installed,
            {"start": "sleep"},
            tag=tag,
            placement=f"p/{tag}",
            priority=priority,
            resources={"procs": procs},
        )
    algorithm = _Recording({})
    with TaskManager(
        ws, heartbeat_interval=0.01, resources={"procs": 5, "mem": 8}, maximum_workers=3, scheduling=algorithm
    ) as manager:
        manager.tick()
        # Each gets the fair share of mem (8 // 3); after a, b's three processors no longer fit, c's one does, and
        # d's two do not.
        assert algorithm.started == [("a", 0, {"procs": 3, "mem": 2}), ("c", 0, {"procs": 1, "mem": 2})]
        assert sorted(dict(local.resources)["procs"] for local in manager._running.values()) == [1, 3]


# -- assessment -------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("order", ["static_first", "time_first"])
def test_the_census_counts_the_blocker_that_got_furthest(tmp_path: Path, order: str) -> None:
    ws, installed = _workspace(tmp_path)
    static: dict[str, object] = {"gpus": 1, "procs": 1}
    timed: dict[str, object] = {"procs": 1, "mintime": 10_000, "maxtime": 20_000}
    alternatives = [static, timed] if order == "static_first" else [timed, static]
    _submit(ws, installed, alternatives, placement="p/both")
    _submit(ws, installed, [{"gpus": 1}, {"licenses": 1}], placement="p/static")
    with TaskManager(ws, heartbeat_interval=0.01, resources={"procs": 2}) as manager:
        manager.drain_start = time.time() + 600
        census = _manager_scheduling.work_census(manager)
        # The time blocker clears with a fresh allocation; the static one never: the census advises on time. Two
        # static blockers: the earlier alternative's.
        assert census.ready_blocked == {"time": {"mintime": 1}, "resources": {"gpus": 1}}
        assert "need more time than this manager has left" in str(census.mismatch_advice())
        manager.tick()
        assert not manager._running


def test_an_invalid_stored_list_blocks_the_job_and_the_manager_keeps_running(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    ref = _submit(ws, installed, {"procs": 1})
    state = {**StateDoc.empty(ref.job_id).as_mapping(), "resources": [{"procs": [[2, 1]]}, {"procs": 1}]}
    (ref.path / "state.json").write_text(json.dumps(state), encoding="utf-8")
    fine = _submit(ws, installed, CPU_OR_GPU, placement="p/fine").job_id
    with TaskManager(ws, heartbeat_interval=0.01, resources={"procs": 2}) as manager:
        for _ in range(3):
            manager.tick()
        _until_idle(manager)
        census = _manager_scheduling.work_census(manager)
    assert census.ready_blocked == {"resources": {"invalid": 1}}
    assert "fix the jobs whose stored resources or resource pin are invalid" in str(census.mismatch_advice())
    assert h.find(ws, ref.job_id).state == "ready" and _record(ws, fine)["resources"] == {"procs": 2}


def test_an_outcome_declares_alternatives_for_the_next_step(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path, h.RUNNER)
    declared = [{"gpus": 1}, {"procs": [[1, 3]], "maxtime": 50}]
    ref = h.submit(
        ws,
        installed,
        {"start": "advance:finish", "finish": "succeed"},
        parameters={"resources": {"start": declared}},
        resources={"procs": 1},
    )
    algorithm = _Recording({})
    with TaskManager(ws, heartbeat_interval=0.01, resources={"procs": 2}, scheduling=algorithm) as manager:
        manager.run_until_idle(timeout=60.0)
    assert h.find(ws, ref.job_id).state == "succeeded"
    # Stored as declared (never derived values), then chosen from: the second alternative at its largest value.
    assert h.state_of(h.find(ws, ref.job_id)).as_mapping()["resources"] == declared
    assert [(alternative, requirement) for _, alternative, requirement in algorithm.started] == [
        (0, {"procs": 1}),
        (1, {"procs": 2}),
    ]


# -- what the runner reads --------------------------------------------------------------------------------------------


def test_the_environment_carries_the_choice_and_nothing_overrides_it(tmp_path: Path) -> None:
    assert resources_text({"procs": 4, "maxtime": 3600, "gpus": 1}) == "gpus=1,maxtime=3600,procs=4"
    assert resources_text({}) == ""
    context = {"resources": {"procs": 4, "maxtime": 3600}, "resource_alternative": 2, "is_restart": False}
    context |= {"is_unclean_restart": False, "attempt_reason": "claim", "step": "start"}
    environment = runner_environment(
        base={"HTTK_WORKFLOW_RESOURCES": "procs=999", "HTTK_WORKFLOW_RESOURCE_ALTERNATIVE": "9", "PATH": "/bin"},
        context=context,
        control=tmp_path,
        workspace_root=tmp_path,
        payload=tmp_path,
        workdir=tmp_path,
        durable=False,
        deadline=None,
        stop_warning=None,
        binding_environment={},
        code_variables={},
        data_dir=None,
        declared_environment={},
        settings={"workflow.resources": "procs=1", "workflow.resource_alternative": "7"},
    )
    assert environment["HTTK_WORKFLOW_RESOURCES"] == "maxtime=3600,procs=4"
    assert environment["HTTK_WORKFLOW_RESOURCE_ALTERNATIVE"] == "2"


def test_the_python_context_reads_the_alternative_and_defaults_it_to_0(tmp_path: Path) -> None:
    context: dict[str, object] = {
        "format": "httk-workflow-attempt-context",
        "format_version": 3,
        "workspace_id": "w",
        "job_id": "j",
        "job_key": "k",
        "placement": "",
        "payload": str(tmp_path),
        "step": "start",
        "activation_id": "a",
        "attempt_id": "t",
        "durable": False,
        "deadline": None,
        "settings": {},
        "resources": {"procs": 2},
        "workflow": {"id": "local:tests", "name": "tests"},
    }
    assert AttemptContext.from_mapping(context).resource_alternative == 0
    assert AttemptContext.from_mapping({**context, "resource_alternative": 3}).resource_alternative == 3
    with pytest.raises(ValueError, match="resource_alternative"):
        AttemptContext.from_mapping({**context, "resource_alternative": -1})


@pytest.fixture
def _isolated_logging() -> Iterator[None]:
    """Keep the console handler ``job debug`` installs out of other tests."""

    reset_logging()
    yield
    reset_logging()


@pytest.mark.usefixtures("_isolated_logging")
def test_job_debug_runs_a_pinned_activation_with_exactly_its_pin(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    mapping = h.job_mapping(installed, {"start": "succeed"})
    ref = h.submit_mapping(
        ws, {**mapping, "resources": [{"gpus": 1}, {"procs": [[1, 4]]}], "reselect_resources": False}
    )
    # The activation a manager with procs=6, mem=8 and two workers pinned.
    pinned = (
        StateDoc.empty(ref.job_id).next_activation("start", "initial").with_resource_choice(1, {"procs": 4, "mem": 4})
    )
    (ref.path / "state.json").write_bytes(encode_state(pinned))
    outcome = debug_job(ws, ref.job_id, emit=lambda line: None, timeout=60.0)
    assert outcome.exit_code == DEBUG_EXIT_SUCCEEDED and outcome.state == "succeeded"
    assert _record(ws, ref.job_id) == {
        "resources": {"procs": 4, "mem": 4},
        "resource_alternative": 1,
        "environment": ["mem=4,procs=4", "1"],
    }


@pytest.mark.usefixtures("_isolated_logging")
@pytest.mark.parametrize(("alternative", "expected"), [(None, (0, 1)), (1, (1, 1)), (2, (2, 2))])
def test_job_debug_keeps_the_positions_of_stored_alternatives_that_only_differ_by_gpu_share(
    tmp_path: Path, alternative: int | None, expected: tuple[int, int]
) -> None:
    ws, installed = _workspace(tmp_path)
    ref = _submit(ws, installed, {"procs": 2})
    # Without gpu_share the first two stored alternatives are equal: neither refused nor merged, each keeps its index.
    frame = [{"procs": 1, "gpu_share": 25}, {"procs": 1}, {"procs": 2}]
    state = {**StateDoc.empty(ref.job_id).as_mapping(), "resources": frame}
    (ref.path / "state.json").write_text(json.dumps(state), encoding="utf-8")
    outcome = debug_job(ws, ref.job_id, emit=lambda line: None, timeout=60.0, alternative=alternative)
    assert outcome.exit_code == DEBUG_EXIT_SUCCEEDED and outcome.state == "succeeded"
    record = _record(ws, ref.job_id)
    assert (record["resource_alternative"], record["resources"]) == (expected[0], {"procs": expected[1]})


@pytest.mark.usefixtures("_isolated_logging")
def test_job_debug_runs_the_first_alternative_and_ignores_a_stored_gpu_share(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    ref = _submit(ws, installed, [{"procs": [[2, 4]], "gpu_share": 25}, {"procs": 1}])
    # A stored frame whose gpu_share is bad: job debug drops the label before it validates the frame.
    state = {**StateDoc.empty(ref.job_id).as_mapping(), "resources": [{"procs": 3, "gpu_share": "bad"}, {"procs": 1}]}
    (ref.path / "state.json").write_text(json.dumps(state), encoding="utf-8")
    outcome = debug_job(ws, ref.job_id, emit=lambda line: None)
    assert outcome.exit_code == DEBUG_EXIT_SUCCEEDED and outcome.state == "succeeded"
    # Sized to the first alternative's minimum: the stored frame's 3 processors, as if it asked for no GPU share.
    assert _record(ws, ref.job_id) == {
        "resources": {"procs": 3},
        "resource_alternative": 0,
        "environment": ["procs=3", "0"],
    }

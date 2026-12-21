"""Authoring resource alternatives, value domains and ``reselect_resources``: the manifest, the SDK, the Bash bridge,
jobflow, the diagnostics and ``job debug``."""

import json
import time
from collections.abc import Iterator, Mapping
from dataclasses import replace
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Any, cast

import pytest
from httk.core.cli import CLIContext
from test_bash_sdk import _fixture, _runner
from test_compat_jobflow import NEEDS_JOBFLOW, _drive, _jobflow_package, _set_pythonpath
from test_resource_alternatives_manager import RECORDER, _document, _record
from test_resource_alternatives_pin import _attempts, _manager, _Once, _pin, _settle
from test_sdk import _attempt as _sdk_attempt
from test_sdk import _published

import v3_helpers as h
from attempt_fixtures import CALL_SUB_RUNNER, every_job, fabricate, package
from attempt_fixtures import new_job as installing_new_job
from attempt_fixtures import state as state_of
from httk.workflow import Attempt, ChildSpec, TaskManager, _manager_scheduling, _shell_bridge
from httk.workflow._job import JobDefinition
from httk.workflow._logging import reset_logging
from httk.workflow._resource_model import RequirementError
from httk.workflow._state import StateDoc, encode_state
from httk.workflow.compat.jobflow import _job_resources, jobflow_runner
from httk.workflow.introspection import DEBUG_EXIT_SUCCEEDED, debug_job
from httk.workflow.introspection._diagnosis import ManagerRecord, claim_requirements, explain_job, manager_refusals
from httk.workflow.manager import _ConfinementBlocked
from httk.workflow.packages import parse_workflow_manifest
from httk.workflow.runtime_builders import JobSpec
from httk.workflow.scaffold import ResolvedWorkflow, WorkflowProvider, _provider_resolution, new_job
from httk.workflow.workflow_cli import command
from httk.workflow.workflow_cli._describe import _render_text, _workflow_description

#: Records each attempt's context and environment in ``attempts.jsonl``, then does ``parameters.actions[<n>]`` for
#: the job's n-th attempt (else ``parameters.actions["*"]``): ``succeed`` or ``retry``.
RUNNER = """#!/usr/bin/env python3
import json, os, pathlib
context = json.loads(os.environ["HTTK_WORKFLOW_CONTEXT"])
job = json.loads((pathlib.Path(os.environ["HTTK_WORKFLOW_JOB_DIR"]) / "job.json").read_text())
log = pathlib.Path(os.environ["HTTK_WORKFLOW_JOB_DIR"]) / "attempts.jsonl"
number = len(log.read_text().splitlines()) + 1 if log.exists() else 1
record = {
    "alternative": context["resource_alternative"],
    "resources": context["resources"],
    "environment": [os.environ["HTTK_WORKFLOW_RESOURCES"], os.environ["HTTK_WORKFLOW_RESOURCE_ALTERNATIVE"]],
}
with open(log, "a") as stream:
    stream.write(json.dumps(record) + "\\n")
actions = job["parameters"]["actions"]
action = actions.get(str(number), actions["*"])
control = pathlib.Path(os.environ["HTTK_WORKFLOW_CONTROL_DIR"])
outcome = {key: context[key] for key in ("job_id", "activation_id", "attempt_id")}
outcome.update(format="httk-workflow-outcome", format_version=2, action=action)
if action == "retry":
    outcome["retry"] = {"reason": "try_again"}
draft = control / "outcome.tmp.x"
draft.mkdir()
(draft / "outcome.json").write_text(json.dumps(outcome))
draft.rename(control / "outcome.ready")
"""

#: The manifest of the plan: a GPU alternative, else 16 to 32 processors with 64000 of memory.
ALTERNATIVES = """
[[workflow.resources]]
gpus = 1
procs = 4
maxtime = "2:00:00"

[[workflow.resources]]
procs = "16-32"
mem = 64000
maxtime = "12:00:00"

[workflow.retry_policy]
maximum_attempts_per_activation = 3
"""

#: :data:`ALTERNATIVES` in protocol form.
PROTOCOL = [{"gpus": 1, "procs": 4, "maxtime": 7200}, {"procs": [[16, 32]], "mem": 64000, "maxtime": 43200}]


@pytest.fixture
def _isolated_logging() -> Iterator[None]:
    """Keep the console handler ``job debug`` installs out of other tests."""

    reset_logging()
    yield
    reset_logging()


def _package(root: Path, workflow: str = "", manifest: str = "") -> Path:
    """Write a directory package of :data:`RUNNER` at *root* (not installed)."""

    root.mkdir(parents=True)
    (root / "httk_workflow.toml").write_text(
        f'[workflow]\nname = "demo"\n{workflow}\n[workflow.runner]\nsteps = ["start", "finish"]\n{manifest}',
        encoding="utf-8",
    )
    (root / "run").write_text(RUNNER, encoding="utf-8")
    (root / "run").chmod(0o755)
    return root


# -- end to end --------------------------------------------------------------------------------------------------------


def test_a_manifest_with_alternatives_runs_its_first_fitting_alternative_scaled_and_keeps_it(tmp_path: Path) -> None:
    ws = h.workspace(tmp_path / "workspace")
    h.install(
        ws,
        tmp_path / "package",
        workflow="reselect_resources = false",
        manifest=ALTERNATIVES,
        executables={"run": RUNNER},
    )
    job_id = new_job(ws, "demo", parameters={"actions": {"1": "retry", "*": "succeed"}}).job_id
    document = json.loads((h.find(ws, job_id).path / "job.json").read_text(encoding="utf-8"))
    assert document["resources"] == PROTOCOL and document["reselect_resources"] is False

    # No GPU, 24 processors: the second alternative, its range scaled to every free processor; the retry stays.
    with _manager(ws, 24, 64000, workers=1, scheduling=_Once({})) as first:
        _settle(first, ws, job_id, {"ready"})
    chosen = {"procs": 24, "mem": 64000, "maxtime": 43200}
    assert _pin(ws, job_id) == {"alternative": 1, "requirement": chosen}
    seen = {"alternative": 1, "resources": chosen, "environment": ["maxtime=43200,mem=64000,procs=24", "1"]}
    assert _attempts(ws, job_id) == [seen]

    # Sixteen processors would fit the range, but the retry keeps the pinned 24: it waits.
    with _manager(ws, 16, 64000, workers=1) as small:
        ref = h.find(ws, job_id)
        job = JobDefinition.from_path(ref.path / "job.json")
        assert _manager_scheduling.assess(small, job, h.state_of(ref)).blocker == ("resources", "pinned")
        small.tick()
        assert h.find(ws, job_id).state == "ready" and len(_attempts(ws, job_id)) == 1

    # More of everything: exactly the pinned requirement again.
    with _manager(ws, 32, 128000, workers=1) as large:
        _settle(large, ws, job_id, {"succeeded"})
    assert _attempts(ws, job_id) == [seen, seen]


def test_a_mapping_form_manifest_writes_the_job_json_bytes_it_always_did(tmp_path: Path) -> None:
    ws = h.workspace(tmp_path / "workspace")
    manifest = (
        '[workflow.resources]\nprocs = 2\nmem = 1000\nmaxtime = "1:00:00"\nmintime = "10:00"\n\n'
        '[workflow.steps.finish]\nresources = { procs = 4, maxtime = "30:00" }\n'
    )
    installed = h.install(ws, tmp_path / "package", manifest=manifest)
    job = new_job(ws, "demo", tag="bytes", placement="p")
    data = (h.find(ws, job.job_id).path / "job.json").read_bytes()
    # The bytes the commit before alternatives could be authored wrote for this manifest.
    expected = (
        b'{"claim":{"pool":"default","required_capabilities":[]},"declarations":{"workflow":{"inputs":[],'
        b'"outputs":[]}},"declared":{"inputs":{}},"environment":{"declared":{},"overrides":{}},'
        b'"format":"httk-workflow-job","format_version":3,"id":"JOBID","initial_step":"start","name":"demo: bytes",'
        b'"parameters":{},"parent":null,"placement":"p","priority":500,'
        b'"resources":{"maxtime":3600,"mem":1000,"mintime":600,"procs":2},"retry_policy":{"retry_on":[]},'
        b'"seal_succeeded":null,"step_resources":{"finish":{"maxtime":1800,"procs":4}},"tag":"bytes",'
        b'"workflow":{"id":"WFID","name":"demo"}}\n'
    )
    assert data == expected.replace(b"JOBID", job.job_id.encode()).replace(b"WFID", installed.id.encode())


# -- the manifest ------------------------------------------------------------------------------------------------------


def test_manifest_resources_take_a_table_an_array_of_tables_or_an_inline_list_per_workflow_and_step(
    tmp_path: Path,
) -> None:
    table = parse_workflow_manifest(_package(tmp_path / "table", manifest='[workflow.resources]\nprocs = "8-16,32-"\n'))
    assert table.reselect_resources is True
    assert _provider_resolution(table).resources == {"procs": ((8, 16), (32, None))}

    steps = (
        '[[workflow.steps.finish.resources]]\nprocs = 1\n\n[[workflow.steps.finish.resources]]\ngpus = "1-2"\n'
        '[workflow.steps.start]\nresources = [{ mem = 100 }]\n'
    )
    manifest = ALTERNATIVES.replace("[workflow.retry_policy]\nmaximum_attempts_per_activation = 3\n", "") + steps
    provider = parse_workflow_manifest(_package(tmp_path / "array", "reselect_resources = false", manifest))
    assert provider.reselect_resources is False
    # The provider keeps what was authored, read-only; the resolution is in protocol form.
    assert provider.resources == (
        MappingProxyType({"gpus": 1, "procs": 4, "maxtime": "2:00:00"}),
        MappingProxyType({"procs": "16-32", "mem": 64000, "maxtime": "12:00:00"}),
    )
    resolved = _provider_resolution(provider)
    assert resolved.reselect_resources is False
    assert [dict(item) for item in cast(Any, resolved.resources)] == [
        {"gpus": 1, "procs": 4, "maxtime": 7200},
        {"procs": ((16, 32),), "mem": 64000, "maxtime": 43200},
    ]
    # A one-element list is the mapping form.
    assert resolved.step_resources["start"] == {"mem": 100}
    assert [dict(item) for item in cast(Any, resolved.step_resources["finish"])] == [{"procs": 1}, {"gpus": ((1, 2),)}]

    inline = parse_workflow_manifest(
        _package(tmp_path / "inline", 'resources = [{ procs = 1 }, { procs = [[2, 4]], maxtime = "1:00" }]')
    )
    assert [dict(item) for item in cast(Any, _provider_resolution(inline).resources)] == [
        {"procs": 1},
        {"procs": ((2, 4),), "maxtime": 60},
    ]


@pytest.mark.parametrize(
    ("workflow", "manifest", "message"),
    [
        ("resources = []", "", r"\[workflow.resources\] must hold 1 to 16 alternatives"),
        ('resources = "procs=1"', "", "must be a mapping or a sequence of mappings"),
        ("resources = [{ procs = 1 }, { procs = 1 }]", "", "lists two equal alternatives"),
        ('resources = [{ procs = 1 }, { nodes = "1-2" }]', "", r"\[1\]\.nodes takes no domain"),
        ('resources = { procs = "5--3" }', "", "is not N, MIN-MAX or MIN-"),
        ('resources = { procs = "0,4" }', "", "domain values must be at least 1"),
        ('resources = { procs = "4-8,6" }', "", "domain items overlap"),
        ("resources = [{ maxtime = 60 }, { procs = 1 }]", "", r"\[0\]\.maxtime must be a Slurm duration"),
        ('reselect_resources = "no"', "", r"\[workflow\]\.reselect_resources must be a boolean"),
        ("", "[workflow.steps.finish]\nresources = []\n", r"\[workflow.steps.finish\].resources must hold 1 to 16"),
        ("", '[[workflow.steps.finish.resources]]\nprocs = "x"\n', r"steps.finish\]\.resources\.procs: 'x'"),
    ],
)
def test_manifest_resources_and_reselect_resources_are_refused_clearly(
    tmp_path: Path, workflow: str, manifest: str, message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        parse_workflow_manifest(_package(tmp_path / "package", workflow, manifest))


def test_the_providers_and_job_spec_validate_their_own_level_and_freeze(tmp_path: Path) -> None:
    root = tmp_path / "package"
    root.mkdir()
    with pytest.raises(ValueError, match="maxtime must be a Slurm duration"):
        WorkflowProvider("w", directory=root, resources=[{"procs": 1}, {"maxtime": 60}])
    with pytest.raises(ValueError, match="reselect_resources must be a boolean"):
        WorkflowProvider("w", directory=root, reselect_resources=cast(Any, "no"))
    authored: list[dict[str, object]] = [{"procs": [[2, 4]]}, {"gpus": 1}]
    provider = WorkflowProvider("w", directory=root, resources=authored)
    authored[0]["procs"] = 1
    assert provider.resources == (MappingProxyType({"procs": ((2, 4),)}), MappingProxyType({"gpus": 1}))
    # The resolution and JobSpec are in protocol form: a Slurm string or a domain text is refused there.
    with pytest.raises(ValueError, match="must be an integer"):
        ResolvedWorkflow(Path("w"), "w", "start", resources=[{"procs": 1}, {"maxtime": "1:00"}])
    with pytest.raises(ValueError, match="must be an integer or a domain"):
        JobSpec("n", "w", "w", resources={"procs": "2-4"})
    with pytest.raises(ValueError, match="reselect_resources must be a boolean"):
        JobSpec("n", "w", "w", reselect_resources=cast(Any, 0))
    protocol: list[dict[str, object]] = [{"procs": [[2, 4]], "maxtime": 60}, {"gpus": 1}]
    spec = JobSpec("n", "local:w", "w", resources=protocol, step_resources={"start": [{"mem": 1}, {"mem": 2}]})
    protocol[1]["gpus"] = 2
    assert spec.resources == (MappingProxyType({"procs": ((2, 4),), "maxtime": 60}), MappingProxyType({"gpus": 1}))
    written = spec.as_mapping()
    assert written["resources"] == [{"procs": [[2, 4]], "maxtime": 60}, {"gpus": 1}]
    assert written["step_resources"] == {"start": [{"mem": 1}, {"mem": 2}]}
    assert "reselect_resources" not in written
    assert JobSpec("n", "local:w", "w", reselect_resources=False).as_mapping()["reselect_resources"] is False


def test_workflow_describe_shows_alternatives_domains_as_text_and_reselect_resources(tmp_path: Path) -> None:
    root = _package(tmp_path / "package", "reselect_resources = false", ALTERNATIVES)
    description = _workflow_description(str(root))
    assert description["resources"] == PROTOCOL and description["reselect_resources"] is False
    text = _render_text(description)
    assert (
        'resources: [{"gpus": 1, "maxtime": "02:00:00", "procs": 4}, '
        '{"maxtime": "12:00:00", "mem": 64000, "procs": "16-32"}]'
    ) in text
    assert "reselect_resources: false" in text.splitlines()
    plain = _workflow_description(str(_package(tmp_path / "plain", manifest="[workflow.resources]\nprocs = 2\n")))
    assert "reselect_resources" not in plain and "reselect_resources" not in _render_text(plain)


# -- the Python SDK and children ---------------------------------------------------------------------------------------


def test_advance_and_gather_take_alternatives_and_domain_text(tmp_path: Path) -> None:
    advanced = _sdk_attempt(tmp_path / "advance", step="start")
    advanced.advance("next", resources=[{"procs": "8-16", "maxtime": "1:00:00"}, {"gpus": 1}])
    assert _published(advanced)["resources"] == [{"procs": [[8, 16]], "maxtime": 3600}, {"gpus": 1}]

    single = _sdk_attempt(tmp_path / "single", step="start")
    single.advance("next", resources=[{"procs": "4"}])
    assert _published(single)["resources"] == {"procs": 4}

    gathering = _sdk_attempt(tmp_path / "gather", step="start")
    gathering.spawn(ChildSpec(step="start"), label="child")
    gathering.gather("start", resources=({"procs": 1}, {"procs": "2-"}))
    assert _published(gathering)["resources"] == [{"procs": 1}, {"procs": [[2, None]]}]

    refused = _sdk_attempt(tmp_path / "refused", step="start")
    with pytest.raises(ValueError, match="two equal alternatives"):
        refused.advance("next", resources=[{"procs": 1}, {"procs": "1"}])


def test_a_child_spec_takes_explicit_alternatives_and_inherits_reselect_resources() -> None:
    parent = JobDefinition.from_mapping(_document(resources=[{"procs": 2}, {"gpus": 1}], reselect_resources=False))
    inherited = ChildSpec(step="start")._job_spec(parent, ("local:tests", "tests"), "child").as_mapping()
    assert inherited["resources"] == [{"procs": 2}, {"gpus": 1}] and inherited["reselect_resources"] is False
    explicit = ChildSpec(
        step="start",
        resources=[{"procs": "1-4", "mintime": "10:00", "maxtime": "3:00:00"}, {"gpus": 1}],
        step_resources={"run": [{"mem": 1}, {"mem": "2-3"}]},
        reselect_resources=True,
    )._job_spec(parent, ("local:tests", "tests"), "child", 3600)
    written = explicit.as_mapping()
    # An explicit requirement keeps its mintime; every maxtime is capped at the spawning attempt's.
    assert written["resources"] == [{"procs": [[1, 4]], "mintime": 600, "maxtime": 3600}, {"gpus": 1, "maxtime": 3600}]
    assert written["step_resources"] == {"run": [{"mem": 1}, {"mem": [[2, 3]]}]}
    assert "reselect_resources" not in written
    reselecting = JobDefinition.from_mapping(_document())
    child = ChildSpec(step="start", reselect_resources=False)._job_spec(reselecting, ("local:tests", "tests"), "c")
    assert child.as_mapping()["reselect_resources"] is False


@pytest.mark.parametrize(("callee", "caller"), [(False, True), (True, False)])
def test_a_called_child_takes_the_called_workflows_reselect_resources(
    tmp_path: Path, callee: bool, caller: bool
) -> None:
    sub = package(tmp_path / "sub", "tests.sub", ["run_sub"], runner=CALL_SUB_RUNNER)
    manifest = sub / "httk_workflow.toml"
    manifest.write_text(
        manifest.read_text(encoding="utf-8").replace(
            'name = "tests.sub"\n', f'name = "tests.sub"\nreselect_resources = {str(callee).lower()}\n'
        ),
        encoding="utf-8",
    )
    fabricated = fabricate(tmp_path / "caller", step="start", calls={"sub": sub})
    job_json = fabricated.payload / "job.json"
    document = json.loads(job_json.read_text(encoding="utf-8"))
    document.pop("reselect_resources", None)
    job_json.write_text(json.dumps({**document, **({} if caller else {"reselect_resources": False})}), "utf-8")

    reference = Attempt.initialize(fabricated.environment).call("sub", label="sub")
    (staged,) = fabricated.control.glob(f"outcome.tmp.*/children/jobs/{reference.job_key}/job.json")
    assert json.loads(staged.read_text(encoding="utf-8")).get("reselect_resources", True) is callee


# -- the Bash bridge ---------------------------------------------------------------------------------------------------


def _stream(*arguments: str) -> object:
    parsed = _shell_bridge._parser().parse_args(["advance", "next", *arguments])
    return _shell_bridge._resources(parsed.resources)


def test_the_bridge_groups_resource_arguments_into_alternatives_with_or() -> None:
    assert _stream() is None
    assert _stream("--resource", "procs=0", "--resource", "maxtime=1:00") == {"procs": "0", "maxtime": "1:00"}
    assert _stream("--resource", "gpus=1", "--or", "--resource", "procs=16-32", "--resource", "gpus=0") == [
        {"gpus": "1"},
        {"procs": "16-32", "gpus": "0"},
    ]
    for arguments, message in (
        (("--or", "--resource", "procs=1"), "none may be empty"),
        (("--resource", "procs=1", "--or"), "none may be empty"),
        (("--resource", "procs=1", "--or", "--or", "--resource", "procs=2"), "none may be empty"),
        (("--resource", "procs=1", "--resource", "procs=2"), "procs is given twice in one alternative"),
        (("--resource", "procs"), "NAME=VALUE"),
        (("--resource", "procs=1", "--or", "--resource", "procs=1"), "two equal alternatives"),
        (("--resource", "nodes=1-2"), "takes no domain"),
    ):
        with pytest.raises(_shell_bridge._Refused, match=message):
            _stream(*arguments)


def test_a_bash_step_advances_with_alternatives_and_spawns_a_child_from_a_json_array(tmp_path: Path) -> None:
    fixture = _fixture(tmp_path, step="branch")
    (fixture.workdir / "child.json").write_text(
        json.dumps([{"procs": [[1, 4]], "maxtime": "1:00:00"}, {"gpus": 1}]), encoding="utf-8"
    )
    (fixture.workdir / "steps.json").write_text(json.dumps({"relax": [{"mem": 1}, {"mem": 2}]}), encoding="utf-8")
    body = """step_branch() {
    httk_workflow_spawn one --step relax --resources @child.json --step-resources @steps.json >/dev/null
    httk_workflow_gather relax --resource gpus=1 --resource maxtime=2:00:00 --or --resource procs=16-32
}
step_relax() { :; }"""
    completed = fixture.run(_runner("branch", "relax", body=body))
    assert completed.returncode == 0, completed.stderr
    assert fixture.outcome()["resources"] == [{"gpus": 1, "maxtime": 7200}, {"procs": [[16, 32]]}]
    (path,) = (fixture.control / "outcome.ready" / "children" / "jobs").glob("*/job.json")
    child = json.loads(path.read_text(encoding="utf-8"))
    assert child["resources"] == [{"procs": [[1, 4]], "maxtime": 3600}, {"gpus": 1}]
    assert child["step_resources"] == {"relax": [{"mem": 1}, {"mem": 2}]}

    refused = _fixture(tmp_path, step="branch", name="refused")
    (refused.workdir / "child.json").write_text('"procs"', encoding="utf-8")
    body = "step_branch() { httk_workflow_spawn one --step relax --resources @child.json; }\nstep_relax() { :; }"
    completed = refused.run(_runner("branch", "relax", body=body))
    assert completed.returncode == 2 and "expected a JSON object or array" in completed.stderr
    doubled = _fixture(tmp_path, step="branch", name="doubled")
    body = "step_branch() { httk_workflow_advance relax --resource procs=1 --or --or --resource procs=2; }"
    completed = doubled.run(_runner("branch", "relax", body=body + "\nstep_relax() { :; }"))
    assert completed.returncode == 2 and "none may be empty" in completed.stderr


# -- jobflow -----------------------------------------------------------------------------------------------------------


def test_jobflow_rows_keep_whether_a_table_overlays_or_a_list_replaces() -> None:
    rows = _job_resources(
        {
            "relax*": {"procs": "2-4", "maxtime": "1:00:00"},
            "static": [{"procs": 1}],
            "band*": [{"gpus": 1}, {"procs": 8}],
        }
    )
    assert rows == [
        ["relax*", {"procs": [[2, 4]], "maxtime": 3600}],
        ["static", [{"procs": 1}]],
        ["band*", [{"gpus": 1}, {"procs": 8}]],
    ]
    with pytest.raises(ValueError, match="two equal alternatives"):
        _job_resources({"x": [{"procs": 1}, {"procs": 1}]})


def _child_resources(
    row: object, parent: tuple[Mapping[str, object], ...], name: str = "relax 1", manager_config: object = None
) -> object:
    """Return the requirement and warnings of a jobflow job of *name*: *row* the matching resources row (``None``
    for none), *manager_config* the job's own."""

    warnings: list[str] = []
    attempt = SimpleNamespace(
        parameter=lambda key, default=None: [] if row is None else [["relax*", row]],
        context=SimpleNamespace(resources={"maxtime": 3600}),
        job=SimpleNamespace(_declared_resources=parent),
        log=SimpleNamespace(append=lambda kind, message: warnings.append(message)),
    )
    job = SimpleNamespace(name=name, config=SimpleNamespace(manager_config=manager_config or {}))
    return jobflow_runner._child_resources(cast(Attempt, attempt), job), warnings


def test_a_jobflow_table_overlays_each_parent_alternative_and_a_list_replaces_them() -> None:
    parent = ({"gpus": 1, "mintime": 60, "maxtime": 3600}, {"procs": ((2, 8),), "maxtime": 3600})
    overlaid, warnings = cast(Any, _child_resources({"mem": 10, "maxtime": 7200}, parent))
    assert overlaid == [
        {"gpus": 1, "mem": 10, "maxtime": "02:00:00"},
        {"procs": [[2, 8]], "mem": 10, "maxtime": "02:00:00"},
    ]
    # Only what the row asks for warns, once.
    assert len(warnings) == 1 and "asks for maxtime 02:00:00" in warnings[0]
    _, warnings = cast(Any, _child_resources({"mem": 10}, ({"procs": 1, "maxtime": 7200},)))
    assert warnings == []
    _, warnings = cast(Any, _child_resources([{"procs": 1, "maxtime": 7200}, {"gpus": 1, "maxtime": 5400}], parent))
    assert [warning.split(",")[0] for warning in warnings] == [
        "jobflow job 'relax 1' asks for maxtime 01:30:00",
        "jobflow job 'relax 1' asks for maxtime 02:00:00",
    ]
    # An overlay that makes two alternatives equal keeps the first.
    merged, _ = cast(Any, _child_resources({"gpus": 0, "procs": 4}, ({"gpus": 1}, {"procs": 2})))
    assert merged == {"gpus": 0, "procs": 4}
    replaced, _ = cast(Any, _child_resources([{"procs": 1}], parent))
    assert replaced == {"procs": 1}
    replaced, _ = cast(Any, _child_resources([{"gpus": 2}, {"procs": [[1, 2]]}], parent))
    assert replaced == [{"gpus": 2}, {"procs": [[1, 2]]}]
    # The job's own manager_config, when no row matches: a list replaces, a table overlays.
    own = {"httk": {"resources": [{"procs": "1-2"}, {"gpus": 1, "maxtime": "30:00"}]}}
    replaced, _ = cast(Any, _child_resources(None, parent, manager_config=own))
    assert replaced == [{"procs": [[1, 2]]}, {"gpus": 1, "maxtime": "00:30:00"}]
    overlaid, _ = cast(Any, _child_resources(None, parent, manager_config={"httk": {"resources": {"mem": 5}}}))
    assert overlaid == [
        {"gpus": 1, "mem": 5, "maxtime": "01:00:00"},
        {"procs": [[2, 8]], "mem": 5, "maxtime": "01:00:00"},
    ]
    assert _child_resources(None, parent, manager_config={"httk": {}}) == (None, [])
    with pytest.raises(ValueError, match=r"jobflow job 'relax 1' resources\[0\].mintime must not exceed"):
        _child_resources({"mintime": 5400}, ({"maxtime": 3600}, {"procs": 1, "maxtime": 7200}))


@NEEDS_JOBFLOW
def test_a_jobflow_overlay_that_makes_an_alternative_invalid_fails_the_flow_before_any_child_spawns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    package = _jobflow_package(
        tmp_path / "overlay-package",
        """from jobflow import Flow, JobConfig, job

@job
def fine():
    return 1

@job(config=JobConfig(manager_config={"httk": {"resources": {"mintime": "1:30:00"}}}))
def late():
    return 2

class Maker:
    def make(self):
        jobs = [fine(), late()]
        return Flow(jobs, output=[item.output for item in jobs])
""",
        parameters=(
            '[[workflow.resources]]\nprocs = 1\nmaxtime = "1:00:00"\n\n'
            '[[workflow.resources]]\nprocs = 2\nmaxtime = "2:00:00"\n'
        ),
    )
    _set_pythonpath(monkeypatch, package)
    workspace = h.workspace(tmp_path / "workspace")
    job = installing_new_job(workspace, package)
    _drive(workspace, resources={"procs": 2})
    (parent,) = every_job(workspace)
    document = state_of(parent)
    assert parent.state == "failed" and document.failure is not None
    assert document.failure["code"] == "jobflow.resources_invalid" and not document.children
    assert "'late'" in str(document.failure["message"]) and parent.job_id == job.job_id


# -- diagnostics and debug ---------------------------------------------------------------------------------------------


def test_job_why_shows_the_alternatives_the_pin_and_the_mintime_of_each(tmp_path: Path) -> None:
    ws = h.workspace(tmp_path / "workspace")
    installed = h.install(ws, tmp_path / "package")
    alternatives = [
        {"gpus": 1, "procs": 4, "maxtime": 7200, "mintime": 3600},
        {"procs": [[16, 32]], "mem": 64000, "maxtime": 43200, "mintime": 7200},
    ]
    mapping = {**h.job_mapping(installed, {"start": "succeed"}), "reselect_resources": False}
    ref = h.submit_mapping(ws, {**mapping, "resources": alternatives})
    (check,) = (item for item in explain_job(ws, ref).checks if item.name == "resources")
    assert check.satisfied is None
    assert check.detail.startswith(
        "alternative 0: gpus=1 procs=4 maxtime=02:00:00 mintime=01:00:00; "
        "alternative 1: mem=64000 procs=16-32 maxtime=12:00:00 mintime=02:00:00; reselect_resources is false"
    )
    assert "not known here" in check.detail

    job = JobDefinition.from_path(ref.path / "job.json")
    record = ManagerRecord("m", "host", 1, frozenset({"default"}), frozenset(), (), None, None, None)
    ending = replace(record, end_time=time.time() + 1800)
    (reason,) = manager_refusals(ending, claim_requirements(job), job=job)
    assert reason.endswith("no alternative's mintime fits: alternative 0 needs 01:00:00, alternative 1 needs 02:00:00")
    assert manager_refusals(replace(record, end_time=time.time() + 5400), claim_requirements(job), job=job) == []

    pinned = StateDoc.empty(ref.job_id).next_activation("start", "initial")
    pinned = pinned.with_resource_choice(1, {"procs": 24, "mem": 64000, "maxtime": 43200, "mintime": 7200})
    (ref.path / "state.json").write_bytes(encode_state(pinned))
    diagnosis = explain_job(ws, h.find(ws, ref.job_id))
    (check,) = (item for item in diagnosis.checks if item.name == "resources")
    assert check.detail.startswith("pinned to alternative 1: mem=64000 procs=24 maxtime=12:00:00 mintime=02:00:00")
    assert any("override_step" in hint for hint in diagnosis.hints)

    plain = h.submit_mapping(ws, h.job_mapping(installed, {"start": "succeed"}, resources={"procs": 2}, tag="plain"))
    assert not [item for item in explain_job(ws, plain).checks if item.name == "resources"]


@pytest.mark.usefixtures("_isolated_logging")
def test_job_debug_runs_the_declared_alternative_it_names_at_its_minimum(tmp_path: Path) -> None:
    ws = h.workspace(tmp_path / "workspace")
    installed = h.install(ws, tmp_path / "package", executables={"run": RECORDER})
    # Without its gpu_share the first is the second: each keeps its declared index all the same.
    declared = [{"procs": 1, "gpu_share": 25}, {"procs": 1}, {"procs": [[2, 3]]}]

    def submit(tag: str) -> str:
        mapping = h.job_mapping(installed, {"start": "succeed"}, tag=tag)
        return h.submit_mapping(ws, {**mapping, "resources": declared}).job_id

    for alternative, expected in ((None, (0, 1)), (1, (1, 1)), (2, (2, 2))):
        job_id = submit(f"alternative-{expected[0]}")
        outcome = debug_job(ws, job_id, emit=lambda line: None, timeout=60.0, alternative=alternative)
        assert outcome.exit_code == DEBUG_EXIT_SUCCEEDED
        record = _record(ws, job_id)
        assert (record["resource_alternative"], record["resources"]) == (expected[0], {"procs": expected[1]})
        assert _pin(ws, job_id) is None
    with pytest.raises(ValueError, match="the job has no alternative 3; its alternatives are 0, 1, 2"):
        debug_job(ws, submit("out-of-range"), emit=lambda line: None, timeout=60.0, alternative=3)

    job_id = submit("cli")
    argv = ["job", "debug", "--workspace", str(ws.root), "--alternative", "1", "--timeout", "60", job_id]
    assert command(argv, CLIContext("httk", tmp_path)) == 0
    assert _record(ws, job_id)["resource_alternative"] == 1


@pytest.mark.usefixtures("_isolated_logging")
def test_job_debug_refuses_another_alternative_than_a_pin_and_fails_fast_on_a_blocker(tmp_path: Path) -> None:
    ws = h.workspace(tmp_path / "workspace")
    installed = h.install(ws, tmp_path / "package", executables={"run": RECORDER})
    mapping = h.job_mapping(installed, {"start": "succeed"}, tag="pinned")
    ref = h.submit_mapping(
        ws, {**mapping, "resources": [{"gpus": 1}, {"procs": [[1, 4]]}], "reselect_resources": False}
    )
    pinned = StateDoc.empty(ref.job_id).next_activation("start", "initial").with_resource_choice(1, {"procs": 2})
    (ref.path / "state.json").write_bytes(encode_state(pinned))
    with pytest.raises(ValueError, match="pinned to alternative 1"):
        debug_job(ws, ref.job_id, emit=lambda line: None, timeout=60.0, alternative=0)

    # A stored frame no manager can read: refused at once, with the reason printed once, not claimed until timeout.
    broken = h.submit_mapping(ws, h.job_mapping(installed, {"start": "succeed"}, tag="broken"))
    state = {**StateDoc.empty(broken.job_id).as_mapping(), "resources": {"procs": "many"}}
    (broken.path / "state.json").write_text(json.dumps(state), encoding="utf-8")
    lines: list[str] = []
    started = time.monotonic()
    with pytest.raises(ValueError, match="cannot start: resources: invalid"):
        debug_job(ws, broken.job_id, emit=lines.append, timeout=60.0)
    assert time.monotonic() - started < 30.0
    assert len([line for line in lines if "cannot start here: resources: invalid" in line]) == 1
    assert h.find(ws, broken.job_id).state == "ready"


def test_a_stored_frame_whose_only_problem_is_gpu_share_is_read_by_debug_at_every_position() -> None:
    stored = _manager_scheduling.stored_requirement
    assert stored(None, keep_gpu_share=False) is None
    # Valid as stored: kept whole, positions included; resolution leaves gpu_share out.
    assert [dict(item) for item in cast(Any, stored([{"procs": 1, "gpu_share": 25}, {"procs": 1}]))] == [
        {"procs": 1, "gpu_share": 25},
        {"procs": 1},
    ]
    bad = [{"procs": 1, "gpu_share": "x"}, {"procs": 1}]
    with pytest.raises(RequirementError) as refused:
        stored(bad)
    assert refused.value.kind == "gpu_sharing"
    assert [dict(item) for item in cast(Any, stored(bad, keep_gpu_share=False))] == [{"procs": 1}, {"procs": 1}]
    assert [dict(item) for item in cast(Any, stored({"gpu_share": 101, "gpus": 1}, keep_gpu_share=False))] == [
        {"gpus": 1}
    ]
    # Anything else wrong still refuses it.
    for frame in ([{"gpu_share": "x"}], [{"procs": -1, "gpu_share": "x"}, {"procs": 1}], [{"gpu_share": "x"}, "x"]):
        with pytest.raises(RequirementError):
            stored(frame, keep_gpu_share=False)


def test_job_why_shows_an_invalid_stored_frame_as_a_failed_resources_check(tmp_path: Path) -> None:
    ws = h.workspace(tmp_path / "workspace")
    installed = h.install(ws, tmp_path / "package")
    ref = h.submit_mapping(ws, h.job_mapping(installed, {"start": "succeed"}))
    state = {**StateDoc.empty(ref.job_id).as_mapping(), "resources": [{"procs": 1}]}
    (ref.path / "state.json").write_text(json.dumps(state), encoding="utf-8")
    diagnosis = explain_job(ws, h.find(ws, ref.job_id))
    (check,) = (item for item in diagnosis.checks if item.name == "resources")
    assert check.satisfied is False and "list of 2 to 16 objects" in check.detail


@pytest.mark.usefixtures("_isolated_logging")
@pytest.mark.parametrize(("alternative", "expected"), [(None, (0, 1)), (1, (1, 2))])
def test_job_debug_names_the_alternatives_of_the_step_level(
    tmp_path: Path, alternative: int | None, expected: tuple[int, int]
) -> None:
    ws = h.workspace(tmp_path / "workspace")
    installed = h.install(ws, tmp_path / "package", executables={"run": RECORDER})
    mapping = h.job_mapping(installed, {"start": "succeed"})
    ref = h.submit_mapping(
        ws, {**mapping, "resources": {"procs": 4}, "step_resources": {"start": [{"procs": 1}, {"procs": [[2, 3]]}]}}
    )
    outcome = debug_job(ws, ref.job_id, emit=lambda line: None, timeout=60.0, alternative=alternative)
    assert outcome.exit_code == DEBUG_EXIT_SUCCEEDED
    record = _record(ws, ref.job_id)
    assert (record["resource_alternative"], record["resources"]) == (expected[0], {"procs": expected[1]})


@pytest.mark.usefixtures("_isolated_logging")
def test_job_debug_names_why_a_held_job_cannot_start(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ws = h.workspace(tmp_path / "workspace")
    installed = h.install(ws, tmp_path / "package", executables={"run": RECORDER})
    ref = h.submit_mapping(ws, h.job_mapping(installed, {"start": "succeed"}))
    confinement = TaskManager._confinement

    def blocked(self: TaskManager, settings: Mapping[str, Any], *, at_start: bool = False) -> Any:
        if at_start:
            return confinement(self, settings, at_start=True)
        raise _ConfinementBlocked("test: Bubblewrap is unusable")

    monkeypatch.setattr(TaskManager, "_confinement", blocked)
    with pytest.raises(ValueError, match="cannot start: held: test: Bubblewrap is unusable"):
        debug_job(ws, ref.job_id, emit=lambda line: None, timeout=60.0)
    assert h.find(ws, ref.job_id).state == "ready"

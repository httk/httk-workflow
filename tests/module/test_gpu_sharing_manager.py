"""GPU shares (``gpu_share``) in a manager: the sharing decision, the blockers, the binding and ``job debug``.

No GPU is needed: the MPS control program is a stand-in written at run time and the UUID resolution is replaced.
"""

import json
import logging
import os
import signal
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any, ClassVar, cast

import pytest
from test_binding import HOST, _Campaign
from test_manager_scheduling import _drive_until, _post
from test_scheduling_actions import _pass, _Scripted, _start_first

import v3_helpers as h
from fake_mps_control import write_tool
from httk.workflow import TaskManager, Workspace, _kernel, _manager_scheduling, _mps
from httk.workflow._allocation import Allocation, Node
from httk.workflow._logging import reset_logging
from httk.workflow._state import StateDoc
from httk.workflow.introspection import DEBUG_EXIT_SUCCEEDED, debug_job
from httk.workflow.manager import _Confinement
from httk.workflow.scheduling import (
    LiveAttempt,
    ResourceBinding,
    SchedulingAlgorithm,
    SchedulingInterface,
    StartResult,
)
from httk.workflow.scheduling_algorithms import AgingScheduling

CUDA = "CUDA_VISIBLE_DEVICES"
UUIDS = {"0": "GPU-00000000-0000-0000-0000-000000000000", "1": "GPU-11111111-1111-1111-1111-111111111111"}
SHARE = {"gpu_share": 25, "procs": 1}

_SEEN = """
seen = {"binding": context.get("binding"), "gpu": os.environ.get("CUDA_VISIBLE_DEVICES")}
seen["file"] = json.loads(Path(seen["binding"]["file"]).read_text())
Path(os.environ["HTTK_WORKFLOW_WORKDIR"], "seen.json").write_text(json.dumps(seen))
go = Path(os.environ["HTTK_WORKFLOW_WORKDIR"], "go")
while not go.exists():
    time.sleep(0.02)
publish("succeed")
"""


class _Seen(_Campaign):
    body = _SEEN


@pytest.fixture(autouse=True)
def _isolated_logging() -> Iterator[None]:
    """Keep records propagating to the capture handlers pytest installs (``job debug`` installs a console)."""

    reset_logging()
    yield
    reset_logging()


@pytest.fixture
def tool(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """Put a stand-in ``nvidia-cuda-mps-control`` on ``PATH``; resolve GPU ids to :data:`UUIDS`; kill what the
    stand-in left running."""

    directory = tmp_path / "bin"
    directory.mkdir()
    program = write_tool(directory / _mps.MPS_CONTROL)
    pids = tmp_path / "fake-mps-pids"
    monkeypatch.setenv("PATH", f"{directory}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("FAKE_MPS_PIDS", str(pids))
    monkeypatch.setattr(_mps, "_resolve_gpu_uuids", lambda ids: {gpu: (UUIDS[gpu], -1) for gpu in ids})
    yield program
    kill_fakes(pids)


def kill_fakes(pids: Path) -> None:
    """Kill every process the stand-in recorded in *pids* that still runs it."""

    for word in pids.read_text().split() if pids.exists() else ():
        try:
            if b"fake_mps_control" in Path(f"/proc/{word}/cmdline").read_bytes():
                os.kill(int(word), signal.SIGKILL)
        except (OSError, ValueError):
            continue


def warm(manager: TaskManager, gpu: str = "0") -> None:
    """Tick until the MPS daemon of *gpu* is ready."""

    assert manager._inventory is not None
    deadline = time.monotonic() + 15.0
    while manager._inventory.nodes[0].daemons.get(gpu) != "running":
        assert time.monotonic() < deadline, f"the MPS daemon of GPU {gpu} never became ready"
        manager.tick()
        time.sleep(0.02)


def _allocation(kind: str = "host") -> Allocation:
    return Allocation(kind, None, (Node(HOST, 4, None, 2, gpu_ids=("0", "1"), gpu_variable=CUDA, local=True),), {})


def _manager(ws: Workspace, *, sharing: str | None = "mps", allocation: Allocation | None = None, **options: Any):
    if sharing is not None:
        ws.set_setting("manager.gpu_sharing", sharing)
    allocation = _allocation() if allocation is None else allocation
    return TaskManager(
        ws,
        resources=allocation.capacity(),
        allocation=allocation,
        maximum_workers=4,
        heartbeat_interval=0.01,
        **options,
    )


def _without_tool(monkeypatch: pytest.MonkeyPatch) -> None:
    path = os.environ.get("PATH", "").split(os.pathsep)
    monkeypatch.setenv("PATH", os.pathsep.join(item for item in path if not Path(item, _mps.MPS_CONTROL).exists()))


def _workspace(tmp_path: Path) -> tuple[Workspace, Any]:
    ws = h.workspace(tmp_path / "workspace")
    return ws, h.install(ws, tmp_path / "package")


def test_a_node_shares_only_with_the_tool_and_distinct_uuids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    ws, _ = _workspace(tmp_path)
    with _manager(ws, sharing=None) as manager:
        assert manager._gpu_sharing == "off"
        assert manager._inventory is not None and not manager._inventory.nodes[0].shares_gpus
    # mps without the tool: warned once, and nothing shares.
    _without_tool(monkeypatch)
    path = os.environ["PATH"]
    with caplog.at_level(logging.WARNING, logger="httk.workflow.manager"), _manager(ws) as manager:
        assert manager._inventory is not None and not manager._inventory.nodes[0].shares_gpus
    assert [r.getMessage() for r in caplog.records if getattr(r, "event", None) == "gpu_sharing_unavailable"] == [
        "manager.gpu_sharing=mps, but this manager does not share GPUs: nvidia-cuda-mps-control is not on PATH"
    ]
    caplog.clear()
    tool_dir = tmp_path / "bin"
    tool_dir.mkdir()
    (tool_dir / _mps.MPS_CONTROL).write_text("#!/bin/sh\n")
    (tool_dir / _mps.MPS_CONTROL).chmod(0o755)
    monkeypatch.setenv("PATH", f"{tool_dir}{os.pathsep}{path}")
    # The tool, but no resolution (the stub), duplicate UUIDs, or missing ids: still no sharing.
    for resolved in (None, {"0": ("GPU-x", -1), "1": ("GPU-x", -1)}, {"0": ("GPU-x", -1)}):
        monkeypatch.setattr(_mps, "_resolve_gpu_uuids", lambda ids, resolved=resolved: resolved)
        with caplog.at_level(logging.WARNING, logger="httk.workflow.manager"), _manager(ws) as manager:
            assert manager._inventory is not None and not manager._inventory.nodes[0].shares_gpus
        assert "do not resolve to distinct UUIDs" in caplog.text
        caplog.clear()
    monkeypatch.setattr(_mps, "_resolve_gpu_uuids", lambda ids: {gpu: (UUIDS[gpu], -1) for gpu in ids})
    with _manager(ws) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        assert (free.shares_gpus, free.step_exclusive) == (True, False)
        assert (manager._sharing_host, manager._gpu_uuids) == (HOST, UUIDS)
    # A node whose ids are not CUDA devices does not share.
    other = Allocation("host", None, (Node(HOST, 4, None, 2, gpu_ids=("0", "1"), gpu_variable="ZE_AFFINITY_MASK"),), {})
    with caplog.at_level(logging.WARNING, logger="httk.workflow._mps"), _manager(ws, allocation=other) as manager:
        assert manager._inventory is not None and not manager._inventory.nodes[0].shares_gpus
    assert "CUDA device ids" in caplog.text


@pytest.mark.usefixtures("tool")
def test_a_scheduler_step_allocation_is_step_exclusive(tmp_path: Path) -> None:
    ws, _ = _workspace(tmp_path)
    with _manager(ws, allocation=_allocation("slurm")) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        assert free.shares_gpus and free.step_exclusive


def test_an_invalid_sharing_setting_refuses_the_start(tmp_path: Path) -> None:
    ws, _ = _workspace(tmp_path)
    with pytest.raises(ValueError, match="manager.gpu_sharing must be off or mps"):
        _manager(ws, sharing="on")


@pytest.mark.parametrize("reason", ["off", "no_inventory", "confined", "too_large", "unavailable", "quarantined"])
def test_a_share_this_manager_cannot_offer_is_blocked_with_the_reason(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    request: pytest.FixtureRequest,
    reason: str,
) -> None:
    ws, installed = _workspace(tmp_path)
    share = {"gpu_share": 25, "procs": 6} if reason == "too_large" else SHARE
    h.submit(ws, installed, {"start": "succeed"}, placement="p/share", resources=share)
    h.submit(ws, installed, {"start": "succeed"}, placement="p/cpu", resources={"procs": 1})
    if reason == "off":
        # The setting is on, but without the tool no node shares.
        _without_tool(monkeypatch)
    else:
        request.getfixturevalue("tool")
    if reason == "no_inventory":
        ws.set_setting("manager.gpu_sharing", "mps")
        manager = TaskManager(ws, resources={"procs": 4}, maximum_workers=4, heartbeat_interval=0.01)
    elif reason == "too_large":
        # 8 procs in all, but the share's 6 procs do not fit the 4 of the node that shares its GPUs.
        nodes = (*_allocation().nodes, Node("cpu-host", 4, None, 0))
        manager = _manager(ws, allocation=Allocation("host", None, nodes, {}))
    else:
        manager = _manager(ws)
    with caplog.at_level(logging.WARNING), manager:
        if reason == "confined":
            # Turned on after the start (which would probe Bubblewrap): read by the confinement check every tick
            # starts with, whether Bubblewrap then works here or not.
            assert not manager._attempts_confined
            assert _manager_scheduling.work_census(manager).ready_blocked == {}
            ws.set_setting("manager.confine", "bwrap")
        if reason in ("unavailable", "quarantined"):
            assert manager._inventory is not None
            manager._inventory.nodes[0].gpu_health.update({"0": reason, "1": reason})  # type: ignore[dict-item]
        census = _manager_scheduling.work_census(manager)
        assert census.ready_blocked == {"gpu_sharing": {reason: 1}}
        assert census.ready_claimable == 1
        kind = "health" if reason in ("unavailable", "quarantined") else "sharing"
        assert f"GPU {kind} {reason}: 1" in census.summary_line()
        advice = str(census.mismatch_advice())
        assert f"GPU {kind} ({reason})" in advice and "--worker-resource" not in advice
        _manager_scheduling.work_census(manager)
    reports = [record for record in caplog.records if "not starting jobs that need GPU sharing" in record.message]
    assert len(reports) == 1 and reports[0].levelno == logging.WARNING
    assert getattr(reports[0], "reason", None) == reason
    if reason == "too_large":
        assert "give gpu_share jobs procs and mem that fit on the node that shares GPUs, or pass" in advice
        assert "must fit on the node that shares GPUs" in reports[0].message
    if reason == "no_inventory":
        assert "run the manager inside an allocation with GPU ids and manager.gpu_sharing=mps, or pass" in advice


@pytest.mark.usefixtures("tool")
def test_an_invalid_stored_share_is_blocked_before_anything_plans_it(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    ws, installed = _workspace(tmp_path)
    probes: list[dict[str, object]] = [
        {"gpu_share": 150, "procs": 1},
        {"gpu_share": -5, "procs": 1},
        {"gpu_share": 50, "gpus": 1},
        {"gpu_share": "25", "procs": 1},
    ]
    refs = []
    for index, resources in enumerate(probes):
        ref = h.submit(ws, installed, {"start": "succeed"}, placement=f"p/probe{index}", resources=SHARE)
        # The dynamic requirement an outcome declared, stored opaquely in state.json.
        state = {**StateDoc.empty(ref.job_id).as_mapping(), "resources": resources}
        (ref.path / "state.json").write_text(json.dumps(state), encoding="utf-8")
        refs.append(ref)
    with caplog.at_level(logging.WARNING), _manager(ws) as manager:
        for _ in range(3):
            manager.tick()
        census = _manager_scheduling.work_census(manager)
        assert census.ready_blocked == {"gpu_sharing": {"invalid": 4}} and not manager._running
        assert "fix the jobs whose stored resources carry an invalid gpu_share, or pass" in str(
            census.mismatch_advice()
        )
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        assert (free.gpu_ids, free.share_used, free.holders, free.procs) == (["0", "1"], {}, 0, 4)
    assert [h.find(ws, ref.job_id).state for ref in refs] == ["ready"] * 4
    reports = [record for record in caplog.records if getattr(record, "event", None) == "gpu_sharing_blocked"]
    assert len(reports) == 1 and "stored resources carry an invalid gpu_share" in reports[0].getMessage()


def test_an_idle_manager_counts_blocked_shares_as_not_its_work(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    ref = h.submit(ws, installed, {"start": "succeed"}, resources=SHARE)
    with _manager(ws, sharing=None) as manager:
        census = manager.run_until_idle(timeout=30.0)
    assert census.ready_blocked == {"gpu_sharing": {"off": 1}} and not census.actionable
    assert "does not serve GPU sharing (off)" in str(census.mismatch_advice())
    assert h.find(ws, ref.job_id).state == "ready"


@pytest.mark.usefixtures("tool")
def test_a_share_is_held_when_confinement_is_turned_on_before_its_launch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    ws, installed = _workspace(tmp_path)
    ref = h.submit(ws, installed, {"start": "succeed"}, resources=SHARE)
    algorithm = _Scripted({})
    with caplog.at_level(logging.WARNING), _manager(ws, scheduling=algorithm) as manager:
        # The tick read confinement off; the launch reads it on.
        confined = _Confinement(cast(Any, object()), False, None)
        monkeypatch.setattr(manager, "_confinement", lambda settings, **_: confined)
        result = _pass(manager, algorithm, _start_first)
        assert result == StartResult("held", detail="GPU shares are not offered under manager.confine=bwrap")
        assert not manager._running
        assert manager._inventory is not None and manager._inventory.nodes[0].gpu_ids == ["0", "1"]
    assert h.find(ws, ref.job_id).state == "ready"
    (report,) = [record for record in caplog.records if getattr(record, "event", None) == "gpu_sharing_blocked"]
    assert getattr(report, "reason", None) == "confined"


def test_health_that_starves_a_job_blocks_it_and_lets_the_rest_run(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    # Oldest first: aging would reserve the node for the two-GPU job, which can never start while a GPU is
    # quarantined.
    whole = h.submit(ws, installed, {"start": "succeed"}, placement="p/whole", resources={"gpus": 2, "procs": 1})
    time.sleep(0.01)
    small = h.submit(ws, installed, {"start": "succeed"}, placement="p/small", resources={"procs": 1})
    with _manager(ws, sharing=None, scheduling=AgingScheduling({"reserve_after": "0"})) as manager:
        assert manager._inventory is not None
        manager._inventory.nodes[0].gpu_health["1"] = "quarantined"
        census = manager.run_until_idle(timeout=30.0)
    assert census.ready_blocked == {"gpu_sharing": {"quarantined": 1}}
    assert "restore the health of the GPUs" in str(census.mismatch_advice())
    assert (h.find(ws, small.job_id).state, h.find(ws, whole.job_id).state) == ("succeeded", "ready")


class _DefaultBinding(SchedulingAlgorithm):
    """Start every ready job with the binding the built-in placement offers it."""

    name: ClassVar[str] = "default_binding"

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self.results: list[tuple[ResourceBinding | None, str, LiveAttempt | None]] = []

    def schedule(self, interface: SchedulingInterface) -> None:
        for job in interface.ready_jobs():
            binding = interface.default_binding(job)
            result = interface.start(job, binding=binding)
            self.results.append((binding, result.status, result.attempt))


@pytest.mark.usefixtures("tool")
def test_a_default_binding_of_a_share_starts_it_explicitly(tmp_path: Path) -> None:
    ws, installed = _workspace(tmp_path)
    ref = h.submit(ws, installed, {"start": "succeed"}, resources=SHARE)
    algorithm = _DefaultBinding({})
    with _manager(ws, scheduling=algorithm) as manager:
        manager.tick()
        # The first launch starts the GPU's MPS daemon; the job starts once it is ready.
        assert [status for _, status, _ in algorithm.results] == ["held"]
        deadline = time.monotonic() + 15.0
        while algorithm.results[-1][1] != "started":
            assert time.monotonic() < deadline, f"never started: {algorithm.results}"
            manager.tick()
            time.sleep(0.02)
        (binding, status, attempt) = algorithm.results[-1]
        assert binding is not None and status == "started" and attempt is not None
        (node,) = binding.nodes
        assert (node.gpu_share, node.gpus, node.gpu_ids, binding.gpu_variable) == (25, 0, ("0",), CUDA)
        assert attempt.binding == binding and dict(attempt.choice.requirement)["gpu_share"] == 25
        assert manager._inventory is not None and manager._inventory.nodes[0].share_used == {"0": 25}
        # A what-if copy as if the share had ended: its MPS daemons stop too, the modes and health stay.
        live = manager._inventory.nodes[0]
        live.gpu_mode["1"] = "whole"
        _, copied = manager._scheduling_interface._what_if(frozenset({attempt.attempt_id}))
        assert copied is not None
        (free,) = copied.nodes
        assert (free.daemons, free.gpu_mode, free.share_used, free.gpu_ids) == ({}, {"1": "whole"}, {}, ["0", "1"])
        assert live.daemons == {"0": "running"}
        live.gpu_mode.clear()
        manager.run_until_idle(timeout=30.0)
        (free,) = manager._inventory.nodes
        assert (free.gpu_ids, free.gpus, free.share_used) == (["0", "1"], 2, {})
    assert h.find(ws, ref.job_id).state == "succeeded"


@pytest.mark.usefixtures("tool")
def test_shares_run_side_by_side_on_one_gpu_that_they_still_see(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(CUDA, "inherited")
    campaign = _Seen(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    campaign.submit("b", gpu_share=50, procs=1)
    with _manager(campaign.workspace) as manager:
        seen = [campaign.seen(manager, tag) for tag in ("a", "b")]
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        assert (free.share_used, free.holders, free.gpu_ids) == ({"0": 100}, 2, ["1"])
        for one in seen:
            # Not hidden by an empty mask: an MPS client of the GPU, by its UUID.
            assert one["gpu"] == UUIDS["0"]
            assert one["binding"]["nodes"] == [{"host": HOST, "procs": 1, "gpus": 0, "gpu_share": 50}]
            assert one["file"]["nodes"][0]["gpu_ids"] == ["0"] and one["file"]["nodes"][0]["gpu_share"] == 50
        campaign.finish(manager, "a", "b")
        assert (free.share_used, free.gpu_ids) == ({}, ["0", "1"])
        # The whole-GPU baseline is unchanged on a sharing node, but for the GPU whose MPS daemon still runs.
        campaign.submit("whole", gpus=1, procs=1)
        assert campaign.seen(manager, "whole")["gpu"] == "1"
        campaign.finish(manager, "whole")


@pytest.mark.usefixtures("tool")
@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="suspension reads Linux /proc")
def test_a_suspended_share_keeps_its_gpu_until_it_ends(tmp_path: Path) -> None:
    campaign = _Seen(tmp_path)
    campaign.submit("a", gpu_share=25, procs=1)
    algorithm = _Scripted({})
    with _manager(campaign.workspace, scheduling=algorithm) as manager:
        assert _pass(manager, algorithm, _start_first) == StartResult("held", detail="starting MPS for GPU 0")
        warm(manager)
        assert _pass(manager, algorithm, _start_first).status == "started"
        campaign.seen(manager, "a")
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        assert (free.procs, free.share_used, free.gpu_ids) == (3, {"0": 25}, ["1"])

        def suspend(interface: SchedulingInterface) -> Any:
            (attempt,) = interface.running()
            return interface.suspend(attempt)

        assert _pass(manager, algorithm, suspend).status == "done"
        assert (free.procs, free.share_used, free.gpu_ids) == (4, {"0": 25}, ["1"])
        _post(campaign.workspace, campaign.jobs["a"], "cancel")
        _drive_until(campaign.workspace, manager, campaign.jobs["a"], {"cancelled", "failed"})
        deadline = time.monotonic() + 20.0
        while manager._running:
            assert time.monotonic() < deadline, "the attempt was never reaped"
            manager.tick()
        assert (free.procs, free.gpus, free.share_used, free.gpu_ids, free.holders) == (4, 2, {}, ["0", "1"], 0)
    assert campaign.kind("a") == "cancelled"


@pytest.mark.parametrize("resources", [SHARE, {"gpu_share": 25}])
def test_debug_runs_a_share_job_as_if_it_asked_for_none(tmp_path: Path, resources: dict[str, int]) -> None:
    ws, installed = _workspace(tmp_path)
    ref = h.submit(ws, installed, {"start": "succeed"}, resources=resources)
    outcome = debug_job(ws, ref.job_id, emit=lambda line: None)
    assert outcome.exit_code == DEBUG_EXIT_SUCCEEDED and outcome.state == "succeeded"
    assert _kernel.locate(ws, ref.job_id, placement_hint=None, exhaustive=True) is not None

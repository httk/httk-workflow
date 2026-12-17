"""Locality in a manager: the startup line, ``binding.json`` domains, the plugin views and pinned confined launches.

The NUMA tree is fake (``NODE_ROOT`` is patched): it splits this process's real CPU affinity into two domains, so
attempts and launches can really be pinned, and no test depends on the test host's own topology.
"""

import logging
import os
import shutil
import socket
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from test_binding import HOST
from test_gpu_sharing_manager import CUDA, UUIDS, _Seen, kill_fakes
from test_manager_launches import _Bench
from test_scheduling_actions import _pass, _Scripted, _start_first

from fake_bwrap import require_namespaces
from fake_mps_control import write_tool
from httk.workflow import TaskManager, Workspace, _mps, _topology
from httk.workflow._allocation import Allocation, Node, format_cpulist, parse_cpulist
from httk.workflow._logging import reset_logging
from httk.workflow.scheduling import DomainView, NodeBinding, ResourceBinding, SchedulingInterface

_AFFINITY = sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else []
pytestmark = pytest.mark.skipif(
    len(_AFFINITY) < 4 or not hasattr(os, "sched_setaffinity"),
    reason="needs a CPU affinity of four or more CPUs to split into two fake NUMA domains",
)
#: The two fake domains: the first and second half of this process's affinity.
_HALVES = (_AFFINITY[: len(_AFFINITY) // 2], _AFFINITY[len(_AFFINITY) // 2 :])
#: Two one-CPU slots in each domain, domain 0's first.
SLOTS = tuple(str(cpu) for half in _HALVES for cpu in half[:2])
#: GPU 0 is attached to domain 1, GPU 1 to domain 0.
_NUMA = {"0": 1, "1": 0}
_REASON = "the CUDA UUID probe failed (status 1): no driver"


@pytest.fixture(autouse=True)
def _isolated_logging() -> Iterator[None]:
    reset_logging()
    yield
    reset_logging()


@pytest.fixture
def numa(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Write the fake two-domain tree (domain 0: 1000 MiB, 300 free; domain 1: 2000 MiB, 700 free), point
    ``NODE_ROOT`` at it and make the UUID probe place the GPUs by :data:`_NUMA`; return the tree."""

    root = tmp_path / "numa"
    for index, (half, total, free) in enumerate(zip(_HALVES, (1000, 2000), (300, 700), strict=True)):
        (root / f"node{index}").mkdir(parents=True)
        (root / f"node{index}" / "cpulist").write_text(format_cpulist(half) + "\n")
        (root / f"node{index}" / "meminfo").write_text(
            f"Node {index} MemTotal:       {total * 1024} kB\nNode {index} MemFree:        {free * 1024} kB\n"
        )
    monkeypatch.setattr(_topology, "NODE_ROOT", root)
    monkeypatch.setattr(_mps, "_resolve_gpu_uuids", lambda ids: {gpu: (UUIDS[gpu], _NUMA[gpu]) for gpu in ids})
    return root


def _allocation() -> Allocation:
    return Allocation("host", None, (Node(HOST, 4, None, 2, SLOTS, ("0", "1"), CUDA, local=True),), {})


def _manager(ws: Workspace, allocation: Allocation | None = None, **resources: int) -> TaskManager:
    allocation = _allocation() if allocation is None else allocation
    return TaskManager(
        ws,
        resources={**allocation.capacity(), **resources},
        allocation=allocation,
        maximum_workers=4,
        heartbeat_interval=0.01,
    )


def _locality(caplog: pytest.LogCaptureFixture) -> list[tuple[str, str, dict[str, Any]]]:
    return [
        (
            getattr(record, "event", ""),
            record.getMessage(),
            {
                key: getattr(record, key)
                for key in ("host", "domains", "unlocalized", "gpu_reason", "reason", "context")
                if hasattr(record, key)
            },
        )
        for record in caplog.records
        if getattr(record, "event", "").startswith("locality_")
    ]


def _bound(tmp_path: Path) -> _Seen:
    campaign = _Seen(tmp_path)
    campaign.workspace.set_setting("manager.bind_cpus", "true")
    return campaign


# -- the startup line ------------------------------------------------------------------------------------------------


@pytest.mark.usefixtures("numa")
def test_the_startup_line_lists_the_domains_of_the_cut_inventory(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    campaign = _bound(tmp_path)
    cpus = [format_cpulist(half) for half in _HALVES]
    with caplog.at_level(logging.INFO, logger="httk.workflow.manager"), _manager(campaign.workspace, procs=3):
        pass
    # The procs cut keeps both slots of domain 0 and one of domain 1.
    assert _locality(caplog) == [
        (
            "locality_started",
            (
                f"placing by locality on {HOST}: domain 0 (CPUs {cpus[0]}, 2 slots, GPUs 1), "
                f"domain 1 (CPUs {cpus[1]}, 1 slot, GPUs 0); unlocalized: 0 slots, GPUs none"
            ),
            {
                "host": HOST,
                "domains": [
                    {"index": 0, "cpus": cpus[0], "slots": 2, "gpu_ids": ["1"]},
                    {"index": 1, "cpus": cpus[1], "slots": 1, "gpu_ids": ["0"]},
                ],
                "unlocalized": {"slots": 0, "gpu_ids": []},
                "context": "locality",
            },
        )
    ]


@pytest.mark.usefixtures("numa")
def test_a_failed_probe_is_named_in_the_startup_line(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    calls: list[object] = []

    def fail(ids: object) -> str:
        calls.append(ids)
        return _REASON

    monkeypatch.setattr(_mps, "_resolve_gpu_uuids", fail)
    campaign = _bound(tmp_path)
    with caplog.at_level(logging.INFO, logger="httk.workflow.manager"), _manager(campaign.workspace):
        pass
    ((event, message, fields),) = _locality(caplog)
    assert event == "locality_started" and len(calls) == 1  # recalled, never probed again
    assert message.endswith(
        "2 slots, GPUs none); unlocalized: 0 slots, GPUs 0, 1 (GPUs unlocalized: " + _REASON + ")"
    ), message
    assert (fields["unlocalized"], fields["gpu_reason"]) == ({"slots": 0, "gpu_ids": ["0", "1"]}, _REASON)


def test_why_no_locality_and_nothing_with_bind_cpus_off(
    tmp_path: Path, numa: Path, caplog: pytest.LogCaptureFixture
) -> None:
    campaign = _Seen(tmp_path)
    with caplog.at_level(logging.INFO, logger="httk.workflow.manager"), _manager(campaign.workspace):
        pass
    assert _locality(caplog) == []
    campaign.workspace.set_setting("manager.bind_cpus", "true")
    with caplog.at_level(logging.INFO, logger="httk.workflow.manager"), TaskManager(campaign.workspace):
        pass
    # Overlapping NUMA nodes.
    (numa / "node1" / "cpulist").write_text(format_cpulist([_HALVES[0][-1], *_HALVES[1]]) + "\n")
    with caplog.at_level(logging.INFO, logger="httk.workflow.manager"), _manager(campaign.workspace):
        pass
    reason = "this host's NUMA nodes do not partition the manager's CPUs"
    assert _locality(caplog) == [
        (
            "locality_unavailable",
            "not placing by locality on this host: it has no allocation",
            {"host": None, "reason": "it has no allocation", "context": "locality"},
        ),
        (
            "locality_unavailable",
            f"not placing by locality on {HOST}: {reason}",
            {"host": HOST, "reason": reason, "context": "locality"},
        ),
    ]


@pytest.mark.usefixtures("numa")
@pytest.mark.parametrize(
    ("resources", "reason"),
    [({"procs": 4}, "its node on this host no CPU slots"), ({"nodes": 1, "procs": 4}, "no node on this host")],
)
def test_a_capacity_that_cuts_away_the_local_slots_is_named(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, resources: dict[str, int], reason: str
) -> None:
    campaign = _bound(tmp_path)
    # The cuts take from the last nodes: this host's node loses its slots, or the node itself.
    allocation = Allocation("host", None, (Node("other-node", 4), Node(HOST, 4, cpu_slots=SLOTS, local=True)), {})
    with (
        caplog.at_level(logging.INFO, logger="httk.workflow.manager"),
        _manager(campaign.workspace, allocation, **resources),
    ):
        pass
    reason = f"the manager's capacity leaves {reason}"
    assert _locality(caplog) == [
        (
            "locality_unavailable",
            f"not placing by locality on {HOST}: {reason}",
            {"host": HOST, "reason": reason, "context": "locality"},
        )
    ]


# -- binding.json ------------------------------------------------------------------------------------------------


@pytest.mark.usefixtures("numa")
@pytest.mark.parametrize("bind", [True, False])
def test_binding_json_names_the_domains_of_the_cpus_and_gpus(tmp_path: Path, bind: bool) -> None:
    campaign = _bound(tmp_path) if bind else _Seen(tmp_path)
    campaign.submit("near", procs=1, gpus=1)
    with _manager(campaign.workspace) as manager:
        seen = campaign.seen(manager, "near")
        campaign.finish(manager, "near")
    (node,) = seen["file"]["nodes"]
    # GPU 0 (domain 1) with today's free slots tied: the slot is domain 1's first. Without locality: the first slot.
    located = {"cpus": [SLOTS[2]], "cpu_domains": [1], "gpu_domains": [1]} if bind else {"cpus": [SLOTS[0]]}
    assert node == {"host": HOST, "procs": 1, "gpus": 1, "gpu_ids": ["0"], **located}
    assert seen["binding"]["nodes"] == [{"host": HOST, "procs": 1, "gpus": 1}]
    assert seen["gpu"] == "0"


@pytest.mark.usefixtures("numa")
@pytest.mark.parametrize(
    ("resources", "gpu_ids", "located"),
    [
        # CPU only: the one domain holding both slots, domain 0 by its index (both have one unheld GPU).
        ({"procs": 2}, ("0", "1"), {"gpus": 0, "gpu_ids": [], "cpus": list(SLOTS[:2]), "cpu_domains": [0, 0]}),
        # A GPU share: GPU 0 and a slot of its domain 1.
        (
            {"gpu_share": 25, "procs": 1},
            ("0", "1"),
            {"gpus": 0, "gpu_share": 25, "gpu_ids": ["0"], "cpus": [SLOTS[2]], "cpu_domains": [1]},
        ),
        # Repeated GPU ids have no domains: null, and the slot by the CPU-only rule.
        ({"procs": 1, "gpus": 1}, ("0", "0"), {"gpus": 1, "gpu_ids": ["0"], "cpus": [SLOTS[0]], "cpu_domains": [0]}),
    ],
    ids=["cpu-only", "gpu-share", "repeated-gpu-ids"],
)
def test_binding_json_domains_align_for_every_shape(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    resources: dict[str, int],
    gpu_ids: tuple[str, ...],
    located: dict[str, Any],
) -> None:
    campaign = _bound(tmp_path)
    if "gpu_share" in resources:
        directory = tmp_path / "bin"
        directory.mkdir()
        write_tool(directory / _mps.MPS_CONTROL)
        monkeypatch.setenv("PATH", f"{directory}{os.pathsep}{os.environ.get('PATH', '')}")
        monkeypatch.setenv("FAKE_MPS_PIDS", str(tmp_path / "fake-mps-pids"))
        campaign.workspace.set_setting("manager.gpu_sharing", "mps")
    campaign.submit("shape", **resources)
    allocation = Allocation("host", None, (Node(HOST, 4, None, 2, SLOTS, gpu_ids, CUDA, local=True),), {})
    try:
        with _manager(campaign.workspace, allocation) as manager:
            seen = campaign.seen(manager, "shape")
            campaign.finish(manager, "shape")
    finally:
        kill_fakes(tmp_path / "fake-mps-pids")
    (node,) = seen["file"]["nodes"]
    gpu_domains = [None if len(set(gpu_ids)) < len(gpu_ids) else _NUMA[gpu] for gpu in located["gpu_ids"]]
    assert node == {"host": HOST, "procs": resources["procs"], **located, "gpu_domains": gpu_domains}
    assert not {"cpus", "gpu_ids", "cpu_domains", "gpu_domains"} & set(seen["binding"]["nodes"][0])


# -- plugin views ----------------------------------------------------------------------------------------------------


@pytest.mark.usefixtures("numa")
def test_plugins_see_the_domains_and_each_gpus_domain(tmp_path: Path) -> None:
    campaign = _bound(tmp_path)
    campaign.submit("held", procs=1, gpus=1)
    algorithm = _Scripted({})
    allocation = _allocation()
    with TaskManager(
        campaign.workspace,
        resources=allocation.capacity(),
        allocation=allocation,
        maximum_workers=4,
        heartbeat_interval=0.01,
        scheduling=algorithm,
    ) as manager:
        assert _pass(manager, algorithm, _start_first).status == "started"
        campaign.seen(manager, "held")

        def nodes(interface: SchedulingInterface) -> object:
            return interface.nodes()

        (view,) = _pass(manager, algorithm, nodes)
        campaign.finish(manager, "held")
    cpus = [format_cpulist(half) for half in _HALVES]
    assert view.domains == (
        DomainView(0, cpus[0], 1000, 300, ("1",), SLOTS[:2], SLOTS[:2]),
        DomainView(1, cpus[1], 2000, 700, ("0",), SLOTS[2:], SLOTS[3:]),
    )
    assert [(gpu.gpu_id, gpu.domain) for gpu in view.gpu_devices] == [("0", 1), ("1", 0)]


# -- confined launches -------------------------------------------------------------------------------------------


_PINNED = """
result["mine"] = sorted(os.sched_getaffinity(0))
result["first"] = run([*launch, "grep", "Cpus_allowed_list", "/proc/self/status"])
"""


def _launched(bench: _Bench, slot: str | None = None) -> tuple[set[int], set[int]]:
    """Run one confined attempt, with ``manager.bind_cpus`` or else started on the explicit CPU *slot*; return its
    CPUs and its launch's."""

    host = socket.gethostname()
    bench.allocation = Allocation("host", None, (Node(host, 4, cpu_slots=SLOTS),), {})
    job_id = bench.submit("pinned", _PINNED)
    if slot is None:
        bench.settings["manager.bind_cpus"] = "true"
        with bench.manager() as manager:
            manager.run_until_idle(timeout=60.0)
    else:
        binding = ResourceBinding((NodeBinding(host, 1, None, 0, None, (slot,), False),), None)
        algorithm = _Scripted({})

        def start(interface: SchedulingInterface) -> object:
            return interface.start(interface.ready_jobs()[0], binding=binding)

        with bench.manager(scheduling=algorithm) as manager:
            assert _pass(manager, algorithm, start).status == "started"
            manager.run_until_idle(timeout=60.0)
    result = bench.result(job_id)
    assert result["first"]["code"] == 0, result
    key, _, value = result["first"]["stdout"].strip().partition(":")
    assert key == "Cpus_allowed_list"
    return set(result["mine"]), parse_cpulist(value.strip())


@pytest.mark.usefixtures("numa")
@pytest.mark.parametrize("slot", [None, SLOTS[3]], ids=["bind-cpus", "explicit-binding"])
def test_a_confined_launch_is_pinned_to_the_attempts_cpus(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, slot: str | None
) -> None:
    require_namespaces()
    bench = _Bench(tmp_path.resolve(), monkeypatch)
    try:
        mine, launched = _launched(bench, slot)
    finally:
        bench.kill_recorded()
        shutil.rmtree(bench.shm, ignore_errors=True)
    # The explicit binding's slot pins without manager.bind_cpus, as it pins the runner.
    assert mine == {int(SLOTS[0] if slot is None else slot)} and launched == mine


@pytest.mark.usefixtures("numa")
def test_a_failed_launch_pin_warns_and_the_launch_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    require_namespaces()

    def refuse(pid: int, cpus: object) -> None:
        raise OSError(22, "Invalid argument")

    monkeypatch.setattr(os, "sched_setaffinity", refuse)
    bench = _Bench(tmp_path.resolve(), monkeypatch)
    try:
        with caplog.at_level(logging.WARNING, logger="httk.workflow"):
            mine, launched = _launched(bench)
    finally:
        bench.kill_recorded()
        shutil.rmtree(bench.shm, ignore_errors=True)
    assert mine == launched == set(_AFFINITY)
    assert any(
        record.getMessage().startswith("cannot pin launch ") and f"to CPUs {SLOTS[0]}: " in record.getMessage()
        for record in caplog.records
    )

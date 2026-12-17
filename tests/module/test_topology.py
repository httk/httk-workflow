"""Topology discovery: the NUMA domains of the manager's host and the domain of each GPU.

Every test reads fake sysfs, ``/proc`` and PCI trees under ``tmp_path`` (the module roots are patched), so no
test depends on the test host's topology.
"""

import logging
import os
import shutil
from collections.abc import Mapping
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from test_binding import HOST
from test_gpu_sharing_manager import CUDA, UUIDS, _manager, _workspace

from httk.workflow import TaskManager, _mps, _topology
from httk.workflow._allocation import Allocation, Node
from httk.workflow._topology import Domain, gpu_domains, numa_domains


def _nodes(root: Path, cpulists: Mapping[int, str | None], mem: Mapping[int, int] | None = None) -> Path:
    """Write ``node<N>/cpulist`` (none for ``None``) and, for *mem*, ``node<N>/meminfo`` in kB under *root*."""

    root.mkdir(parents=True, exist_ok=True)
    (root / "online").write_text("0-1\n")
    for index, cpulist in cpulists.items():
        directory = root / f"node{index}"
        directory.mkdir()
        if cpulist is not None:
            (directory / "cpulist").write_text(cpulist + "\n")
        if mem is not None and index in mem:
            (directory / "meminfo").write_text(
                f"Node {index} MemTotal:       {mem[index]} kB\nNode {index} MemFree:        1024 kB\n"
            )
    return root


@pytest.fixture
def sysfs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Point the module roots into *tmp_path* and return the NUMA node root (not yet created)."""

    monkeypatch.setattr(_topology, "NODE_ROOT", tmp_path / "node")
    monkeypatch.setattr(_topology, "PROC_GPUS", tmp_path / "gpus")
    monkeypatch.setattr(_topology, "PCI_ROOT", tmp_path / "pci")
    return tmp_path / "node"


def _cpus(domains: tuple[Domain, ...]) -> list[tuple[int, list[int]]]:
    return [(domain.index, sorted(domain.cpus)) for domain in domains]


def test_two_contiguous_domains_with_their_memory(sysfs: Path) -> None:
    _nodes(sysfs, {0: "0-3", 1: "4-7"}, {0: 2048 * 1024, 1: 4096 * 1024 + 1023})
    assert numa_domains(range(8)) == (
        Domain(0, frozenset(range(4)), 2048),
        Domain(1, frozenset(range(4, 8)), 4096),
    )


def test_four_interleaved_domains_in_numeric_order(sysfs: Path) -> None:
    _nodes(sysfs, {index: ",".join(str(cpu) for cpu in range(index, 16, 4)) for index in (3, 1, 0, 2)})
    domains = numa_domains(range(16))
    assert _cpus(domains) == [(index, list(range(index, 16, 4))) for index in range(4)]
    assert all(domain.mem is None for domain in domains)


def test_nodes_are_ordered_numerically_not_by_name(sysfs: Path) -> None:
    _nodes(sysfs, {0: "0-1", 2: "2-3", 10: "4-5"})
    assert [domain.index for domain in numa_domains(range(6))] == [0, 2, 10]


def test_cpu_less_malformed_unreadable_and_foreign_nodes_are_skipped(sysfs: Path) -> None:
    # node2/node3: GPU memory or CXL without CPUs; node4: malformed; node5: no cpulist; node6: outside the affinity
    # (a domain keeps CPUs outside the affinity too).
    _nodes(sysfs, {0: "0-3,16", 1: "4-7", 2: "", 3: "  ", 4: "0-x", 5: None, 6: "8-11"}, {0: 1024, 1: 2048})
    (sysfs / "node1" / "meminfo").write_text("Node 1 MemFree: 5 kB\n")
    (sysfs / "notanode").mkdir()
    assert numa_domains(range(8)) == (
        Domain(0, frozenset({0, 1, 2, 3, 16}), 1),
        Domain(1, frozenset(range(4, 8)), None),
    )


def test_no_topology_unless_two_disjoint_domains_cover_the_affinity(
    sysfs: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="httk.workflow._topology")
    assert numa_domains(range(4)) == ()
    assert f"{sysfs} cannot be listed" in caplog.text
    _nodes(sysfs, {0: "0-3", 1: "4-7", 2: "8-9"})
    # A single domain holds the affinity; a CPU outside every node.
    assert numa_domains(range(4)) == ()
    assert numa_domains(range(11)) == () == numa_domains([*range(8), 12])
    assert "1 NUMA domain(s)" in caplog.text and "do not cover the manager's affinity" in caplog.text
    (sysfs / "node2" / "cpulist").write_text("3-8\n")
    assert numa_domains(range(9)) == ()
    assert "the NUMA domains overlap" in caplog.text


def _gpu(
    tmp_path: Path,
    address: str,
    uuid: str,
    numa_node: str | None,
    local_cpulist: str | None = None,
    *,
    pci: bool = True,
) -> None:
    # The NVIDIA driver's information file and the PCI device's numa_node and local_cpulist (each when given).
    information = tmp_path / "gpus" / address
    information.mkdir(parents=True)
    (information / "information").write_text(
        f"Model: \t\t NVIDIA GH200\nIRQ:   \t\t 42\nGPU UUID: \t {uuid}\nBus Location: \t {address}\n"
    )
    if not pci:
        return
    device = tmp_path / "pci" / address
    device.mkdir(parents=True)
    if numa_node is not None:
        (device / "numa_node").write_text(numa_node + "\n")
    if local_cpulist is not None:
        (device / "local_cpulist").write_text(local_cpulist + "\n")


DOMAINS = (Domain(0, frozenset(range(4)), None), Domain(1, frozenset(range(4, 8)), None))


@pytest.mark.usefixtures("sysfs")
def test_gpu_domains_by_attribute_then_pci_device(tmp_path: Path) -> None:
    uuids = [f"GPU-{index}{'0' * 7}-0000-0000-0000-000000000000" for index in range(8)]
    _gpu(tmp_path, "0000:01:00.0", uuids[1], "1")
    _gpu(tmp_path, "0000:02:00.0", uuids[2], "-1", "4-5")
    _gpu(tmp_path, "0000:03:00.0", uuids[3], "-1", "2-5")
    _gpu(tmp_path, "0000:04:00.0", uuids[4], "3")
    _gpu(tmp_path, "0000:06:00.0", uuids[6], None, "0-1")
    _gpu(tmp_path, "0000:07:00.0", uuids[7], None, pci=False)
    found = gpu_domains(
        {
            "0": (uuids[0], 0),  # the attribute names a domain
            "1": (uuids[1], -1),  # numa_node
            "2": (uuids[2], 7),  # not a domain (e.g. the GPU's own memory node): local_cpulist in domain 1
            "3": (uuids[3], -1),  # local_cpulist spans two domains
            "4": (uuids[4], -1),  # numa_node is not a domain
            "5": (uuids[5], 9),  # not a domain, and no driver entry
            "6": (uuids[6], -1),  # numa_node unreadable: local_cpulist in domain 0
            "7": (uuids[7], -1),  # no PCI device directory
        },
        DOMAINS,
    )
    assert found == {"0": 0, "1": 1, "2": 1, "3": None, "4": None, "5": None, "6": 0, "7": None}


@pytest.mark.usefixtures("sysfs")
def test_gpu_domains_without_the_driver_tree() -> None:
    assert gpu_domains({"0": (UUIDS["0"], 1), "1": (UUIDS["1"], -1)}, DOMAINS) == {"0": 1, "1": None}


# The manager: the probe runs at most once, and only for GPU sharing or locality.

SLOTS = ("0-1", "2-3", "4-5", "6-7")


def _node(
    cpu_slots: tuple[str, ...] | None = SLOTS, gpu_ids: tuple[str, ...] | None = ("0", "1"), gpu_variable: str = CUDA
) -> Allocation:
    node = Node(HOST, 4, None, len(gpu_ids or ()), cpu_slots, gpu_ids, gpu_variable, local=True)
    return Allocation("host", None, (node,), {})


def _unread(affinity: object) -> None:
    raise AssertionError("the topology is read only with manager.bind_cpus")


@pytest.fixture
def probes(sysfs: Path, monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, ...]]:
    """A host with two domains of four CPUs, a manager affinity of all eight, and a recorded UUID probe that
    places GPU ``n`` in domain ``n``."""

    _nodes(sysfs, {0: "0-3", 1: "4-7"})
    monkeypatch.setattr(_topology, "os", SimpleNamespace(sched_getaffinity=lambda pid: set(range(8))))
    calls: list[tuple[str, ...]] = []

    def probe(ids: tuple[str, ...]) -> dict[str, tuple[str, int]]:
        calls.append(tuple(ids))
        return {gpu: (UUIDS[gpu], int(gpu)) for gpu in ids}

    monkeypatch.setattr(_mps, "_resolve_gpu_uuids", probe)
    return calls


def test_sharing_and_locality_share_one_probe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, probes: list[tuple[str, ...]]
) -> None:
    tool = tmp_path / "bin" / _mps.MPS_CONTROL
    tool.parent.mkdir()
    tool.write_text("#!/bin/sh\n")
    tool.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tool.parent}{os.pathsep}{os.environ.get('PATH', '')}")
    ws, _ = _workspace(tmp_path)
    ws.set_setting("manager.bind_cpus", "true")
    with _manager(ws, allocation=_node()) as manager:
        assert probes == [("0", "1")]
        assert manager._gpu_uuids == UUIDS
        assert manager._topology == (HOST, DOMAINS, {"0": 0, "1": 1})
        assert manager._no_topology is None
    # Locality alone runs it too; sharing alone does not read the topology.
    probes.clear()
    with _manager(ws, sharing="off", allocation=_node()) as manager:
        assert probes == [("0", "1")] and manager._topology == (HOST, DOMAINS, {"0": 0, "1": 1})
    ws.set_setting("manager.bind_cpus", "false")
    monkeypatch.setattr(_topology, "_partition", _unread)
    probes.clear()
    with _manager(ws, allocation=_node()) as manager:
        assert probes == [("0", "1")] and (manager._topology, manager._no_topology) == (None, None)


def test_without_sharing_and_bind_cpus_nothing_is_probed_or_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, probes: list[tuple[str, ...]]
) -> None:
    monkeypatch.setattr(_topology, "_partition", _unread)
    ws, _ = _workspace(tmp_path)
    with _manager(ws, sharing="off", allocation=_node()) as manager:
        assert probes == [] and (manager._topology, manager._no_topology) == (None, None)


@pytest.mark.parametrize(
    ("changes", "gpus", "probed"),
    [
        ({"gpu_ids": None}, {}, False),
        ({"gpu_variable": "ZE_AFFINITY_MASK"}, {"0": None, "1": None}, False),
        ({"gpu_ids": ("MIG-a", "MIG-b")}, {"MIG-a": None, "MIG-b": None}, False),
    ],
)
def test_gpus_the_probe_cannot_place_have_no_domain(
    tmp_path: Path, probes: list[tuple[str, ...]], changes: dict[str, Any], gpus: dict[str, None], probed: bool
) -> None:
    ws, _ = _workspace(tmp_path)
    ws.set_setting("manager.bind_cpus", "true")
    with _manager(ws, sharing="off", allocation=_node(**changes)) as manager:
        assert manager._topology == (HOST, DOMAINS, gpus)
    assert bool(probes) == probed


def test_a_failed_probe_leaves_the_gpus_without_a_domain(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, probes: list[tuple[str, ...]]
) -> None:
    monkeypatch.setattr(_mps, "_resolve_gpu_uuids", lambda ids: "the CUDA UUID probe failed (status 1): no driver")
    ws, _ = _workspace(tmp_path)
    ws.set_setting("manager.bind_cpus", "true")
    with _manager(ws, sharing="off", allocation=_node()) as manager:
        assert manager._topology == (HOST, DOMAINS, {"0": None, "1": None})


@pytest.mark.usefixtures("probes")
def test_why_a_manager_with_bind_cpus_has_no_topology(sysfs: Path, tmp_path: Path) -> None:
    ws, _ = _workspace(tmp_path)
    ws.set_setting("manager.bind_cpus", "true")
    elsewhere = Allocation("host", None, (Node("elsewhere.invalid", 4, cpu_slots=SLOTS),), {})
    slots = "the CPU slots of the node on this host are unknown or differ in width"
    for allocation, reason in (
        (elsewhere, "the allocation has no node on this host"),
        (_node(cpu_slots=None), slots),
        (_node(cpu_slots=("0-1", "2-3", "4-5", "6")), slots),
    ):
        with _manager(ws, sharing="off", allocation=allocation) as manager:
            assert (manager._topology, manager._no_topology) == (None, reason)
    with TaskManager(ws, maximum_workers=1) as manager:
        assert (manager._topology, manager._no_topology) == (None, "it has no allocation")
    # Overlapping (or non-covering) NUMA nodes are a reason.
    (sysfs / "node1" / "cpulist").write_text("3-7\n")
    with _manager(ws, sharing="off", allocation=_node()) as manager:
        assert (manager._topology, manager._no_topology) == (
            None,
            "this host's NUMA nodes do not partition the manager's CPUs",
        )
    # A host with fewer than two domains (one NUMA node with CPUs, or no sysfs tree) has nothing to report, also
    # where it would otherwise have a reason.
    (sysfs / "node1" / "cpulist").write_text("\n")
    (sysfs / "node0" / "cpulist").write_text("0-7\n")
    for allocation in (_node(), elsewhere, _node(cpu_slots=None)):
        with _manager(ws, sharing="off", allocation=allocation) as manager:
            assert (manager._topology, manager._no_topology) == (None, None)
    with TaskManager(ws, maximum_workers=1) as manager:
        assert (manager._topology, manager._no_topology) == (None, None)
    shutil.rmtree(sysfs)
    with _manager(ws, sharing="off", allocation=_node()) as manager:
        assert (manager._topology, manager._no_topology) == (None, None)


@pytest.mark.usefixtures("probes")
def test_a_platform_without_cpu_affinity_has_nothing_to_report(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_topology, "os", SimpleNamespace())
    ws, _ = _workspace(tmp_path)
    ws.set_setting("manager.bind_cpus", "true")
    with _manager(ws, sharing="off", allocation=_node()) as manager:
        assert (manager._topology, manager._no_topology) == (None, None)

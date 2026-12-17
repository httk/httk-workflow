"""Locality-aware placement: domain-aligned CPU slots, topology-aware cuts, slot choice and interchangeable GPUs.

No test depends on the test host's topology: slots read a fake ``NODE_ROOT`` tree or stand-in domains, and the
inventories get their topology as an argument.
"""

import os
import random
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from httk.workflow import _topology
from httk.workflow._allocation import Allocation, Node, format_cpulist, local_cpu_slots, parse_cpulist
from httk.workflow._manager_binding import Inventory, Placement, _Free, assign, can_assign, fits, release
from httk.workflow._topology import Domain, Topology
from httk.workflow.scheduling import GpuDaemonState, GpuHealth, GpuMode

HOST = "numa-host"
CUDA = "CUDA_VISIBLE_DEVICES"

# -- slots -----------------------------------------------------------------------------------------------------------


def _numbered(sizes: Sequence[int], *, interleaved: bool) -> list[list[int]]:
    """The CPUs of domains of *sizes*: consecutive blocks, or dealt round-robin until each domain is full."""

    if not interleaved:
        starts = [sum(sizes[:index]) for index in range(len(sizes))]
        return [list(range(start, start + size)) for start, size in zip(starts, sizes, strict=True)]
    cpus: list[list[int]] = [[] for _ in sizes]
    cpu = 0
    while any(len(mine) < size for mine, size in zip(cpus, sizes, strict=True)):
        for mine, size in zip(cpus, sizes, strict=True):
            if len(mine) < size:
                mine.append(cpu)
                cpu += 1
    return cpus


def _check_slots(cpus: Sequence[Sequence[int]], procs: int, slots: tuple[str, ...] | None) -> None:
    affinity = {cpu for mine in cpus for cpu in mine}
    width = len(affinity) // procs
    if width == 0:
        assert slots is None
        return
    assert slots is not None and len(slots) == procs
    sets = [parse_cpulist(slot) for slot in slots]
    assert all(len(one) == width and one <= affinity for one in sets)
    assert len(set[int]().union(*sets)) == procs * width  # disjoint
    domains = [next((index for index, mine in enumerate(cpus) if one <= set(mine)), None) for one in sets]
    fitting = [len(mine) // width for mine in cpus]
    counts = [domains.count(index) for index in range(len(cpus))]
    localized = sum(counts)
    # Domain-major: every domain's slots in turn, then the pool's, each in CPU order.
    assert domains[:localized] == sorted(domains[:localized])  # type: ignore[type-var]
    assert domains[localized:] == [None] * (procs - localized)
    assert all(count <= fit for count, fit in zip(counts, fitting, strict=True))
    if (total := sum(fitting)) >= procs:
        # Largest remainder of procs * fit / total, ties to the lower index.
        expected = [procs * fit // total for fit in fitting]
        by_remainder = sorted(range(len(fitting)), key=lambda index: (-(procs * fitting[index] % total), index))
        for index in by_remainder[: procs - sum(expected)]:
            expected[index] += 1
        assert counts == expected
    else:
        assert counts == fitting
    for index in range(len(slots) - 1):
        if domains[index] == domains[index + 1]:
            assert max(sets[index]) < min(sets[index + 1])


@pytest.mark.parametrize("interleaved", [False, True], ids=["contiguous", "interleaved"])
@pytest.mark.parametrize("count", [2, 3])
def test_slots_are_domain_aligned_for_every_small_partition(
    monkeypatch: pytest.MonkeyPatch, count: int, interleaved: bool
) -> None:
    current: list[list[int]] = []
    monkeypatch.setattr(os, "sched_getaffinity", lambda pid: {cpu for mine in current for cpu in mine}, raising=False)
    monkeypatch.setattr(
        _topology,
        "numa_domains",
        # Each domain also has a CPU outside the affinity: slots count only those within it.
        lambda affinity: tuple(
            Domain(index, frozenset({*mine, 1000 + index}), None) for index, mine in enumerate(current)
        ),
    )
    sizes: list[tuple[int, ...]] = [()]
    for _ in range(count):
        sizes = [(*prefix, size) for prefix in sizes for size in range(1, 11)]
    for partition in sizes:
        current[:] = _numbered(partition, interleaved=interleaved)
        for procs in range(1, sum(partition) + 1):
            _check_slots(current, procs, local_cpu_slots(procs))


def _sysfs(root: Path, cpulists: Mapping[int, str]) -> None:
    for index, cpulist in cpulists.items():
        (root / f"node{index}").mkdir(parents=True)
        (root / f"node{index}" / "cpulist").write_text(cpulist + "\n")


def test_slots_read_the_domains_and_count_only_cpus_of_the_affinity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(_topology, "NODE_ROOT", tmp_path)
    _sysfs(tmp_path, {0: "0-7", 1: "8-15"})
    monkeypatch.setattr(os, "sched_getaffinity", lambda pid: {*range(6), *range(8, 16)}, raising=False)
    assert local_cpu_slots(4) == ("0-2", "3-5", "8-10", "11-13")
    # Seven of width two: three in domain 0, four in domain 1.
    assert local_cpu_slots(7) == ("0-1", "2-3", "4-5", "8-9", "10-11", "12-13", "14-15")
    # Width three, one slot fits each domain: the third is cut from the CPUs left over.
    monkeypatch.setattr(os, "sched_getaffinity", lambda pid: {*range(5), *range(8, 13)}, raising=False)
    assert local_cpu_slots(3) == ("0-2", "8-10", "3-4,11")


def test_slots_are_todays_with_one_domain_or_no_sysfs(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(os, "sched_getaffinity", lambda pid: {0, 1, 2, 3, 4, 5, 6, 7}, raising=False)
    today = ("0-1", "2-3", "4-5", "6-7")
    monkeypatch.setattr(_topology, "NODE_ROOT", tmp_path / "absent")
    assert local_cpu_slots(4) == today
    monkeypatch.setattr(_topology, "NODE_ROOT", tmp_path / "one")
    _sysfs(tmp_path / "one", {0: "0-7", 1: "8-15"})
    assert local_cpu_slots(4) == today
    monkeypatch.setattr(_topology, "NODE_ROOT", tmp_path / "two")
    _sysfs(tmp_path / "two", {0: "0,2,4,6", 1: "1,3,5,7"})
    assert local_cpu_slots(4) == ("0,2", "4,6", "1,3", "5,7")
    assert local_cpu_slots(3) == ("0,2", "4,6", "1,3")
    assert local_cpu_slots(9) is None and local_cpu_slots(0) is None


# -- inventories -----------------------------------------------------------------------------------------------------


def _node(
    slots: Sequence[int], gpus: Mapping[str, int | None], *, pool: int = 0, mem: int | None = None
) -> tuple[Node, Topology]:
    """A node whose domain *d* has ``slots[d]`` two-CPU slots (plus *pool* slots spanning two domains), with the
    GPUs of *gpus* in their domains, and its topology."""

    cpus: list[list[int]] = []
    names: list[str] = []
    cpu = 0
    for count in slots:
        mine = list(range(cpu, cpu + 2 * count + pool))
        cpu += len(mine)
        cpus.append(mine)
        names += [format_cpulist(mine[2 * index : 2 * index + 2]) for index in range(count)]
    names += [format_cpulist([cpus[0][-1 - index], cpus[1][-1 - index]]) for index in range(pool)]
    domains = tuple(Domain(index, frozenset(mine), None) for index, mine in enumerate(cpus))
    node = Node(HOST, len(names), mem, len(gpus), tuple(names), tuple(gpus), CUDA, local=True)
    return node, (HOST, domains, dict(gpus))


def _inventories(
    node: Node, topology: Topology, *, share: bool = True, step_exclusive: bool = False, procs: int | None = None
) -> tuple[Inventory, Inventory]:
    """The inventory without and with locality."""

    allocation = Allocation("host", None, (node,), {})
    capacity = allocation.capacity() | ({} if procs is None else {"procs": procs})
    made = [
        Inventory.from_allocation(
            allocation,
            capacity,
            sharing_host=HOST if share else None,
            step_exclusive=step_exclusive,
            topology=one,
        )
        for one in (None, topology)
    ]
    assert made[0] is not None and made[1] is not None
    return made[0], made[1]


def _slots_of(placement: Placement | None) -> tuple[str, ...]:
    assert placement is not None
    return placement.nodes[0].cpu_slots or ()


def _gpus_of(placement: Placement | None) -> tuple[str, ...]:
    assert placement is not None
    return placement.nodes[0].gpu_ids or ()


FOUR = {"g0": 0, "g1": 1, "g2": 2, "g3": 3}
DOMAIN = [("0-1", "2-3", "4-5", "6-7"), ("8-9", "10-11", "12-13", "14-15")]
DOMAIN += [("16-17", "18-19", "20-21", "22-23"), ("24-25", "26-27", "28-29", "30-31")]


def test_the_inventory_classifies_its_slots_and_gpus() -> None:
    node, topology = _node([2, 2], {"a": 1, "b": None, "c": 7}, pool=1)
    plain, local = _inventories(node, topology)
    assert (plain.nodes[0].slot_domain, plain.nodes[0].gpu_domain, plain.nodes[0].today_order) == ({}, {}, None)
    free = local.nodes[0]
    assert free.slot_domain == {"0-1": 0, "2-3": 0, "5-6": 1, "7-8": 1, "4,9": None}
    assert free.gpu_domain == {"a": 1, "b": None, "c": 7} and free.today_order == ["a", "b", "c"]
    assert local.empty().nodes[0].slot_domain is free.slot_domain
    other = Node("other", 2, None, 0, ("0", "1"))
    allocation = Allocation("host", None, (node, other), {})
    both = Inventory.from_allocation(allocation, allocation.capacity(), topology=topology)
    assert both is not None and both.nodes[1].slot_domain == {} and both.nodes[1].today_order is None


def test_a_cut_keeps_slots_in_every_domain() -> None:
    node, topology = _node([4, 4, 4, 4], FOUR)
    plain, local = _inventories(node, topology, procs=4)
    assert plain.nodes[0].cpu_slots == list(DOMAIN[0])
    assert local.nodes[0].cpu_slots == [DOMAIN[0][0], DOMAIN[1][0], DOMAIN[2][0], DOMAIN[3][0]]
    _, six = _inventories(node, topology, procs=6)
    assert six.nodes[0].cpu_slots == [*DOMAIN[0][:2], *DOMAIN[1][:2], DOMAIN[2][0], DOMAIN[3][0]]
    # Unlocalized slots go last: kept only once every localized one is.
    pooled, pool_topology = _node([1, 1], {"a": 0}, pool=1)
    _, kept = _inventories(pooled, pool_topology, procs=2)
    assert kept.nodes[0].cpu_slots == ["0-1", "3-4"]
    _, all_kept = _inventories(pooled, pool_topology, procs=3)
    assert all_kept.nodes[0].cpu_slots == ["0-1", "3-4", "2,5"]


def test_one_gpu_jobs_take_their_slots_in_their_gpus_domain() -> None:
    node, topology = _node([4, 4, 4, 4], FOUR)
    _, local = _inventories(node, topology, share=False)
    first = assign(local, {"gpus": 1, "procs": 4})
    assert (_gpus_of(first), _slots_of(first)) == (("g0",), DOMAIN[0])
    # Today's choice is g1, already the best: its domain is free.
    second = assign(local, {"gpus": 1, "procs": 2})
    assert (_gpus_of(second), _slots_of(second)) == (("g1",), DOMAIN[1][:2])
    # A CPU-only job best-fits the domain whose GPU is held: domain 1 (two free) over the free ones.
    cpu = assign(local, {"procs": 2})
    assert _slots_of(cpu) == DOMAIN[1][2:]
    # A job too large for a domain spills to the domains with the fewest unheld GPUs, then the most free slots.
    big = assign(local, {"gpus": 1, "procs": 6})
    assert (_gpus_of(big), _slots_of(big)) == (("g2",), (*DOMAIN[2], *DOMAIN[3][:2]))
    # Without a GPU and without a domain holding them all: the domains with the most free slots.
    release(local, first)  # type: ignore[arg-type]
    spread = assign(local, {"procs": 5})
    assert _slots_of(spread) == (*DOMAIN[0], DOMAIN[3][2])


def test_a_gpu_job_trades_todays_gpu_for_one_whose_domain_is_free() -> None:
    node, topology = _node([4, 4, 4, 4], FOUR)
    plain, local = _inventories(node, topology, share=False)
    for inventory in (plain, local):
        assert assign(inventory, {"procs": 4}) is not None  # best fit: domain 0
    # Today's choice is g0, whose domain is full: g1 is interchangeable and has its domain free.
    assert _gpus_of(assign(plain, {"gpus": 1, "procs": 2})) == ("g0",)
    placed = assign(local, {"gpus": 1, "procs": 2})
    assert (_gpus_of(placed), _slots_of(placed)) == (("g1",), DOMAIN[1][:2])
    assert local.nodes[0].today_order == ["g1", "g0", "g2", "g3"]
    # Multi-GPU: the domains' order, one quota each; can_assign changes nothing.
    assert can_assign(local, {"gpus": 2, "procs": 4}) and local.nodes[0].today_order == ["g1", "g0", "g2", "g3"]
    pair = assign(local, {"gpus": 2, "procs": 5})
    assert (_gpus_of(pair), _slots_of(pair)) == (("g2", "g3"), (*DOMAIN[2][:3], *DOMAIN[3][:2]))


def test_a_scheduler_step_node_keeps_todays_gpus_but_chooses_slots() -> None:
    node, topology = _node([4, 4], {"a": 0, "b": 1})
    _, local = _inventories(node, topology, share=False, step_exclusive=True)
    assert assign(local, {"procs": 4}) is not None
    placed = assign(local, {"gpus": 1, "procs": 2})
    assert (_gpus_of(placed), _slots_of(placed)) == (("a",), ("8-9", "10-11"))
    assert local.nodes[0].today_order == ["a", "b"]


def test_gpu_shares_go_to_the_idle_gpu_whose_domain_is_free() -> None:
    node, topology = _node([4, 4, 4, 4], FOUR)
    _, local = _inventories(node, topology)
    assert _slots_of(assign(local, {"procs": 4})) == DOMAIN[0]
    share = assign(local, {"gpu_share": 50, "procs": 2})
    assert (_gpus_of(share), _slots_of(share)) == (("g1",), DOMAIN[1][:2])
    # The next share packs on g1 as today (the fullest that fits); its slots spill from the full domain.
    assert _slots_of(assign(local, {"procs": 2})) == DOMAIN[1][2:]
    packed = assign(local, {"gpu_share": 50, "procs": 1})
    assert (_gpus_of(packed), _slots_of(packed)) == (("g1",), (DOMAIN[2][0],))


# -- the reviews' counterexamples: admission as today ----------------------------------------------------------------


def _both(plain: Inventory, local: Inventory, requirement: Mapping[str, int]) -> tuple[Placement, Placement]:
    one, other = assign(plain, requirement), assign(local, requirement)
    assert one is not None and other is not None
    return one, other


def test_a_share_packs_on_its_gpu_even_when_its_domain_is_full() -> None:
    node, topology = _node([2, 2], {"0": 0, "1": 1})
    plain, local = _inventories(node, topology)
    a = _both(plain, local, {"gpu_share": 30, "procs": 2})
    assert _gpus_of(a[1]) == ("0",) and _slots_of(a[1]) == ("0-1", "2-3")
    b = _both(plain, local, {"gpu_share": 30, "procs": 1})
    assert _gpus_of(b[0]) == _gpus_of(b[1]) == ("0",) and _slots_of(b[1]) == ("4-5",)
    c = _both(plain, local, {"gpu_share": 100})
    assert _gpus_of(c[0]) == _gpus_of(c[1]) == ("1",)


def test_a_whole_mode_gpu_is_not_traded_for_an_auto_one() -> None:
    node, topology = _node([2, 2], {"A": 0, "B": 1})
    plain, local = _inventories(node, topology)
    for inventory in (plain, local):
        inventory.nodes[0].gpu_mode["A"] = "whole"
    _both(plain, local, {"procs": 2})
    job = _both(plain, local, {"gpus": 1, "procs": 1})
    assert _gpus_of(job[0]) == _gpus_of(job[1]) == ("A",)
    share = _both(plain, local, {"gpu_share": 10})
    assert _gpus_of(share[0]) == _gpus_of(share[1]) == ("B",)


def test_a_share_is_never_moved_off_a_gpu_with_a_running_daemon() -> None:
    node, topology = _node([2, 2], {"0": 0, "1": 1})
    plain, local = _inventories(node, topology)
    for inventory in (plain, local):
        inventory.nodes[0].daemons["0"] = "running"
    _both(plain, local, {"procs": 2})
    share = _both(plain, local, {"gpu_share": 20, "procs": 1})
    assert _gpus_of(share[0]) == _gpus_of(share[1]) == ("0",)


def _traded() -> tuple[Inventory, Inventory, tuple[Placement, Placement]]:
    # Domain 0 full, then a share today on 0 goes to 1: the bijection swaps 0 and 1.
    node, topology = _node([2, 2], {"0": 0, "1": 1})
    plain, local = _inventories(node, topology)
    _both(plain, local, {"procs": 2})
    s1 = _both(plain, local, {"gpu_share": 50, "procs": 1})
    assert (_gpus_of(s1[0]), _gpus_of(s1[1])) == (("0",), ("1",))
    assert local.nodes[0].today_order == ["1", "0"]
    return plain, local, s1


def _release(plain: Inventory, local: Inventory, held: tuple[Placement, Placement]) -> None:
    release(plain, held[0])
    release(local, held[1])


def test_idle_daemons_are_chosen_in_todays_order() -> None:
    # Regression: each GPU's idle-stop clock follows its identity, so after a trade the share must go where today's
    # would, through the bijection, not to the first GPU in node order.
    plain, local, s1 = _traded()
    plain.nodes[0].daemons["0"] = "running"
    local.nodes[0].daemons["1"] = "running"
    s2 = _both(plain, local, {"gpu_share": 100, "procs": 1})
    assert (_gpus_of(s2[0]), _gpus_of(s2[1])) == (("1",), ("0",))
    plain.nodes[0].daemons["1"] = "running"
    local.nodes[0].daemons["0"] = "running"
    # s1 ends first, s2 later: today's daemon 0 (local 1) idles longest.
    _release(plain, local, s1)
    _release(plain, local, s2)
    s3 = _both(plain, local, {"gpu_share": 10})
    assert (_gpus_of(s3[0]), _gpus_of(s3[1])) == (("0",), ("1",))


def test_modes_set_through_the_bijection_keep_todays_classes() -> None:
    # Regression: a mode set on today's GPU 0 is set on the local inventory's GPU 1; today's whole-GPU choice is
    # then that GPU (class whole), not the first in node order (class auto).
    plain, local, s1 = _traded()
    _release(plain, local, s1)
    plain.nodes[0].gpu_mode["0"] = "whole"
    local.nodes[0].gpu_mode["1"] = "whole"
    plain.nodes[0].gpu_health["1"] = "unavailable"
    local.nodes[0].gpu_health["0"] = "unavailable"
    job = _both(plain, local, {"gpus": 1, "procs": 1})
    assert (_gpus_of(job[0]), _gpus_of(job[1])) == (("0",), ("1",))


def test_a_gpu_holding_shares_is_never_traded() -> None:
    # Its shares stay on it: had S gone to GPU 1, releasing A would free GPU 0 here but not today.
    node, topology = _node([2, 2], {"0": 0, "1": 1})
    plain, local = _inventories(node, topology)
    a = _both(plain, local, {"gpu_share": 70, "procs": 1})
    _both(plain, local, {"gpu_share": 70})
    _both(plain, local, {"procs": 1})
    # GPU 0's domain is full now, GPU 1's is free: S still packs on GPU 0, as today.
    s = _both(plain, local, {"gpu_share": 25, "procs": 1})
    assert _gpus_of(s[0]) == _gpus_of(s[1]) == ("0",)
    _release(plain, local, a)
    assert assign(plain, {"gpus": 1}) is None and assign(local, {"gpus": 1}) is None


def test_a_gpu_in_a_domain_without_slots_spills_its_block() -> None:
    # A procs cut keeps no slot in domain 1.
    node, topology = _node([2, 2], {"a": 0, "b": 1})
    _, cut = _inventories(node, topology, share=False, procs=1)
    assert cut.nodes[0].cpu_slots == ["0-1"]
    assert _gpus_of(assign(cut, {"gpus": 1})) == ("a",)
    placed = assign(cut, {"gpus": 1, "procs": 1})
    assert (_gpus_of(placed), _slots_of(placed)) == (("b",), ("0-1",))
    # One wide slot, or only unlocalized ones: every block comes from them; zero procs take none.
    domains = (Domain(0, frozenset(range(4)), None), Domain(1, frozenset(range(4, 8)), None))
    for slots in (("0-7",), ("0,4", "1,5")):
        wide = Node(HOST, len(slots), None, 2, slots, ("a", "b"), CUDA, local=True)
        plain, local = _inventories(wide, (HOST, domains, {"a": 0, "b": 1}))
        assert local.nodes[0].slot_domain == dict.fromkeys(slots)
        assert _slots_of(_both(plain, local, {"gpu_share": 50})[1]) == ()
        assert _slots_of(_both(plain, local, {"gpus": 1, "procs": len(slots)})[1]) == slots


def test_a_short_block_spills_next_to_another_gpu_of_the_placement() -> None:
    # The placement's own GPUs count as held: domain 2 (its g2, two free) before domain 1 (a free g1, four free).
    node, topology = _node([1, 4, 4], {"g0": 0, "g1": 1, "g2": 2})
    _, local = _inventories(node, topology, share=False)
    local.nodes[0].gpu_mode["g1"] = "shared"  # free but not for whole use
    placed = assign(local, {"gpus": 2, "procs": 4})
    assert (_gpus_of(placed), _slots_of(placed)) == (("g0", "g2"), ("0-1", "10-11", "12-13", "14-15"))


def test_repeated_gpu_ids_keep_todays_gpu_choice() -> None:
    node, topology = _node([2, 2], {"0": 1})
    node = Node(HOST, node.procs, None, 2, node.cpu_slots, ("0", "0"), CUDA, local=True)
    plain, local = _inventories(node, topology, share=False)
    free = local.nodes[0]
    assert (free.today_order, free.gpu_domain) == (None, {}) and free.slot_domain
    for _ in range(2):
        placed = _both(plain, local, {"gpus": 1, "procs": 1})
        assert _gpus_of(placed[0]) == _gpus_of(placed[1]) == ("0",)
    assert assign(local, {"gpus": 1}) is None


# -- admission equivalence -------------------------------------------------------------------------------------------

_MODES: tuple[GpuMode | None, ...] = ("auto", "whole", "shared", None)
_HEALTH: tuple[GpuHealth | None, ...] = ("unavailable", "quarantined", None, None)
_DAEMONS: tuple[GpuDaemonState | None, ...] = ("starting", "running", "running", "stopping", None, None)
_KEPT: tuple[GpuHealth, ...] = ("unavailable", "quarantined")


def _mapped[T](values: Mapping[str, T], bijection: Mapping[str, str]) -> dict[str, T]:
    return {bijection[gpu]: value for gpu, value in values.items()}


def _set[T](values: dict[str, T], gpu: str, value: T | None) -> None:
    if value is None:
        values.pop(gpu, None)
    else:
        values[gpu] = value


def _equivalent(
    plain: _Free, local: _Free, bijection: Mapping[str, str], held: Sequence[tuple[Placement, Placement]]
) -> None:
    assert (plain.procs, plain.gpus, plain.mem, plain.holders, plain.whole) == (
        local.procs,
        local.gpus,
        local.mem,
        local.holders,
        local.whole,
    )
    assert plain.whole_gpu_holders == local.whole_gpu_holders
    assert len(plain.cpu_slots or ()) == len(local.cpu_slots or ())
    assert {bijection[gpu] for gpu in plain.gpu_ids or ()} == set(local.gpu_ids or ())
    assert _mapped(plain.share_used, bijection) == local.share_used
    assert _mapped(plain.gpu_mode, bijection) == local.gpu_mode
    assert _mapped(plain.gpu_health, bijection) == local.gpu_health
    assert _mapped(plain.daemons, bijection) == local.daemons
    assert [bijection[gpu] for gpu in plain.node.gpu_ids or ()] == (local.today_order or [])
    for ours, theirs in held:
        for mine, other in zip(ours.nodes, theirs.nodes, strict=True):
            assert (mine.host, mine.procs, mine.gpus, mine.mem, mine.whole, mine.gpu_share) == (
                other.host,
                other.procs,
                other.gpus,
                other.mem,
                other.whole,
                other.gpu_share,
            )
            assert {bijection[gpu] for gpu in mine.gpu_ids or ()} == set(other.gpu_ids or ())
            assert len(other.cpu_slots or ()) == other.procs


def _trade(bijection: dict[str, str], local: _Free, today: Sequence[str], chosen: Sequence[str]) -> int:
    """Pair the GPUs *chosen* instead of *today*'s (local ids), mode class by mode class, into the bijection."""

    inverse = {mine: theirs for theirs, mine in bijection.items()}
    given = [gpu for gpu in chosen if gpu not in today]
    dropped = [gpu for gpu in today if gpu not in chosen]
    for mode in dict.fromkeys(local.gpu_mode.get(gpu) for gpu in given):
        olds = [gpu for gpu in dropped if local.gpu_mode.get(gpu) == mode]
        news = [gpu for gpu in given if local.gpu_mode.get(gpu) == mode]
        assert len(olds) == len(news)
        for old, new in zip(olds, news, strict=True):
            bijection[inverse[old]], bijection[inverse[new]] = new, old
            inverse[old], inverse[new] = inverse[new], inverse[old]
    return len(given)


def _requirement(rng: random.Random, big: int) -> dict[str, int]:
    # Shares mostly of one large size and its complement, so that GPUs often hold equal share sums.
    kind = rng.choice(["share", "share", "share", "gpus", "gpus", "procs", "nodes"])
    requirement = {
        "share": {"gpu_share": rng.choice([big, big, 100 - big, rng.randint(1, 100)]), "procs": rng.randint(0, 3)},
        "gpus": {"gpus": rng.randint(1, 3), "procs": rng.randint(0, 6)},
        "procs": {"procs": rng.randint(1, 6)},
        "nodes": {"nodes": 1},
    }[kind]
    if rng.random() < 0.3:
        requirement["mem"] = rng.randint(1, 40)
    return requirement


def _random_node(rng: random.Random) -> tuple[Node, Topology]:
    """A node of 2-4 domains with slots within domains (some domains without any), one wide slot, or only
    unlocalized slots; GPUs in random domains (or none), sometimes count-only."""

    count = rng.randint(2, 4)
    cpus = _numbered([rng.randint(1, 8) for _ in range(count)], interleaved=rng.random() < 0.5)
    layout = rng.choice(["domains", "domains", "domains", "wide", "pool"])
    if layout == "domains":
        slots = [mine[index : index + 2] for mine in cpus for index in range(0, len(mine) - 1, 2)]
        if len(leftovers := [mine[-1] for mine in cpus if len(mine) % 2]) >= 2:
            slots.append(leftovers[:2])
    elif layout == "pool":
        slots = [[first, second] for first, second in zip(cpus[0], cpus[1], strict=False)]
    else:
        slots = []
    slots = slots or [[cpu for mine in cpus for cpu in mine]]
    names = tuple(format_cpulist(slot) for slot in slots)
    gpus = {f"g{index}": rng.choice([*range(count), None]) for index in range(rng.randint(2, 4))}
    ids = None if rng.random() < 0.1 else tuple(gpus)
    node = Node(HOST, len(names), 64, len(gpus), names, ids, CUDA if ids else None, local=True)
    domains = tuple(Domain(index, frozenset(mine), None) for index, mine in enumerate(cpus))
    return node, (HOST, domains, gpus)


def _history(seed: int) -> tuple[int, int]:
    """Run one random history on an inventory without and one with locality; return the GPUs traded and the shares
    whose today's GPU already held shares."""

    rng = random.Random(seed)
    node, topology = _random_node(rng)
    big = rng.choice([50, 60, 70, 75, 80])
    procs = rng.randint(1, node.procs) if rng.random() < 0.4 else None
    plain_inventory, local_inventory = _inventories(node, topology, step_exclusive=rng.random() < 0.25, procs=procs)
    plain, local = plain_inventory.nodes[0], local_inventory.nodes[0]
    gpus = list(node.gpu_ids or ())
    bijection = {gpu: gpu for gpu in gpus}
    held: list[tuple[Placement, Placement]] = []
    traded = active = 0
    for _ in range(40):
        roll = rng.random()
        if roll < 0.5:
            requirement = _requirement(rng, big)
            possible = can_assign(local_inventory, requirement)
            assert fits(plain_inventory, requirement) == fits(local_inventory, requirement)
            kept = (plain_inventory, local_inventory)
            assert fits(kept[0], requirement, health=_KEPT, modes=True) == fits(
                kept[1], requirement, health=_KEPT, modes=True
            )
            assert (local.today_order or []) == [bijection[gpu] for gpu in gpus]  # planning changes nothing
            # Today's choice on the local inventory, in its today's order; and which GPUs hold shares before.
            if gpu_share := requirement.get("gpu_share", 0):
                today = [] if (one := local.share_gpu(gpu_share)) is None else [one]
            else:
                today = (local.whole_gpu_ids() or [])[: requirement.get("gpus", 0)]
            sharing = set(local.share_used)
            ours = assign(plain_inventory, requirement)
            theirs = assign(local_inventory, requirement)
            assert (ours is None) == (theirs is None) == (not possible)
            if ours is not None and theirs is not None:
                (mine,), (other,) = ours.nodes, theirs.nodes
                mapped = [bijection[gpu] for gpu in mine.gpu_ids or ()]
                if not other.whole:
                    # Today's inventory took the bijection's image of the local inventory's today's choice.
                    assert mapped == today
                    swapped = set(today) ^ set(other.gpu_ids or ())
                    assert not swapped & sharing  # a GPU holding shares never trades
                    active += bool(gpu_share and set(today) & sharing)
                    traded += _trade(bijection, local, today, other.gpu_ids or ())
                held.append((ours, theirs))
        elif roll < 0.75 and held:
            ours, theirs = held.pop(rng.randrange(len(held)))
            release(plain_inventory, ours)
            release(local_inventory, theirs)
        elif gpus:
            gpu = rng.choice(gpus)
            event = rng.choice(["mode", "health", "daemon"])
            values: Any = {"mode": _MODES, "health": _HEALTH, "daemon": _DAEMONS}[event]
            value = rng.choice(values)
            for free, name in ((plain, gpu), (local, bijection[gpu])):
                target: Any = {"mode": free.gpu_mode, "health": free.gpu_health, "daemon": free.daemons}[event]
                _set(target, name, value)
        _equivalent(plain, local, bijection, held)
    return traded, active


@pytest.mark.parametrize("histories", [1000, pytest.param(5000, marks=pytest.mark.extended)])
def test_locality_admits_exactly_what_todays_placement_admits(histories: int) -> None:
    traded, active = map(sum, zip(*(_history(seed) for seed in range(histories)), strict=True))
    # The histories do trade GPUs, and do place shares on GPUs that already hold some.
    assert traded > histories // 10 and active > histories // 4

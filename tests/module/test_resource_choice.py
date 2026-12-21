"""The resource choice rule against a brute-force oracle over today's admission predicate."""

import random
from types import SimpleNamespace
from typing import Any, cast

from conftest import TestProfile as _TestProfile
from httk.workflow._allocation import Allocation, Node
from httk.workflow._manager_binding import Inventory, assign
from httk.workflow._manager_scheduling import unplaceable_resource
from httk.workflow._resource_choice import choose, feasible, fits_free, unplaceable_label
from httk.workflow._resource_model import Alternative, Domain, Value, parse_domain
from httk.workflow._topology import Domain as NumaDomain
from httk.workflow.scheduling import GpuDaemonState, GpuHealth, GpuMode

_ORDER = ("gpus", "procs", "mem")
#: Far above any free total the generator makes (procs <= 24, gpus <= 12, mem <= 96, counted <= 12).
_BOUND = {"mem": 130}
_DEFAULT_BOUND = 40


def _inventory(*nodes: Node, **options: Any) -> Inventory:
    allocation = Allocation("test", None, nodes, {})
    inventory = Inventory.from_allocation(allocation, allocation.capacity(), **options)
    assert inventory is not None
    return inventory


def _alternative(**values: int | str) -> Alternative:
    allowed: dict[str, Domain] = {}
    for label, value in values.items():
        parsed = parse_domain(value, label) if isinstance(value, str) else value
        allowed[label] = ((parsed, parsed),) if isinstance(parsed, int) else parsed
    return Alternative(0, allowed, {})


def _random_inventory(rng: random.Random) -> tuple[Inventory, bool]:
    with_mem, ids, slots = rng.random() < 0.75, rng.random() < 0.7, rng.random() < 0.4
    nodes = []
    for index in range(rng.randint(1, 4)):
        gpus, procs = rng.randint(0, 3), rng.randint(0, 6)
        nodes.append(
            Node(
                f"n{index}",
                procs,
                rng.randint(0, 24) if with_mem or rng.random() < 0.5 else None,
                gpus,
                cpu_slots=tuple(str(cpu) for cpu in range(procs)) if slots else None,
                gpu_ids=tuple(f"g{index}{gpu}" for gpu in range(gpus)) if ids else None,
            )
        )
    sharing = ids and rng.random() < 0.6
    topology = None
    if slots and ids and nodes[0].procs >= 2 and rng.random() < 0.5:
        half = nodes[0].procs // 2
        domains = (
            NumaDomain(0, frozenset(range(half)), None),
            NumaDomain(1, frozenset(range(half, nodes[0].procs)), None),
        )
        topology = ("n0", domains, {gpu: rng.choice((0, 1, None)) for gpu in nodes[0].gpu_ids or ()})
    inventory = _inventory(
        *nodes,
        sharing_host="n0" if sharing else None,
        step_exclusive=rng.random() < 0.3,
        topology=topology,
    )
    for _ in range(rng.choice((0, 0, 1, 2, 3))):
        draw = rng.random()
        if draw < 0.15:
            reservation = {"nodes": 1}
        elif draw < 0.45 and sharing:
            reservation = {"gpu_share": rng.choice((25, 50, 100)), "procs": rng.randint(0, 2), "mem": rng.randint(0, 4)}
        else:
            reservation = {"procs": rng.randint(0, 2), "gpus": rng.randint(0, 1), "mem": rng.randint(0, 6)}
        assign(inventory, reservation)
    if ids and rng.random() < 0.6:
        for free in inventory.nodes:
            for gpu in free.node.gpu_ids or ():
                if rng.random() < 0.15:
                    free.gpu_mode[gpu] = rng.choice(cast(tuple[GpuMode, ...], ("whole", "shared")))
                if rng.random() < 0.12:
                    free.gpu_health[gpu] = rng.choice(cast(tuple[GpuHealth, ...], ("unavailable", "quarantined")))
                if free.shares_gpus and rng.random() < 0.12:
                    states = cast(tuple[GpuDaemonState, ...], ("starting", "running", "stopping"))
                    free.daemons[gpu] = rng.choice(states)
    return inventory, sharing


def _random_value(rng: random.Random, scale: int) -> Value:
    if rng.random() < 0.3:
        return rng.randint(0, 3) * scale
    values = sorted(rng.sample(range(1, 9), rng.randint(1, 3)))
    items = [
        f"{value * scale}" if rng.random() < 0.5 else f"{value * scale}-{value * scale + rng.randint(0, 2 * scale)}"
        for value in values
    ]
    if rng.random() < 0.3:
        items.append(f"{(values[-1] + 3) * scale}-")
    try:
        return parse_domain(",".join(items), "x")
    except ValueError:  # overlapping items
        return values[0] * scale


def _spread_case(rng: random.Random) -> tuple[Alternative, dict[str, int], Inventory | None]:
    # Memory split over similar nodes: procs fit non-monotonically (each node's share is rounded down).
    count, mem = rng.randint(2, 4), rng.randint(8, 24)
    inventory = _inventory(*(Node(f"n{index}", rng.randint(2, 6), mem, rng.randint(0, 1)) for index in range(count)))
    procs = rng.choice(("1-", f"1-{rng.randint(2, 12)}", f"{rng.randint(1, 4)}-{rng.randint(5, 16)}"))
    values: dict[str, int | str] = {"procs": procs, "mem": rng.randint(mem + 1, count * mem)}
    if rng.random() < 0.3:
        values["gpus"] = rng.choice((1, "1-", "1-2"))
    return _alternative(**values), {}, inventory


def _random_case(rng: random.Random) -> tuple[Alternative, dict[str, int], Inventory | None]:
    if rng.random() < 0.15:
        return _spread_case(rng)
    inventory, sharing = _random_inventory(rng)
    values: dict[str, Value] = {}
    gpu_share = sharing and rng.random() < 0.3
    if gpu_share:
        values["gpu_share"] = rng.choice((25, 50, 100))
    elif rng.random() < 0.55:
        values["gpus"] = _random_value(rng, 1)
    if rng.random() < 0.8:
        values["procs"] = _random_value(rng, 1)
    if rng.random() < 0.6:
        values["mem"] = _random_value(rng, rng.choice((1, 2, 3)))
    if not gpu_share and rng.random() < 0.2:
        values["nodes"] = rng.randint(1, 2)
    if rng.random() < 0.2:
        values["licenses"] = _random_value(rng, 1)
    allowed = {label: ((value, value),) if isinstance(value, int) else value for label, value in values.items()}
    available = {label: rng.randint(0, 12) for label in ("licenses", "procs", "gpus") if rng.random() < 0.85}
    if rng.random() < 0.85:
        available["mem"] = rng.randint(0, 40)
    return Alternative(0, allowed, {}), available, None if rng.random() < 0.1 else inventory


def _oracle(alternative: Alternative, available: dict[str, int], inventory: Inventory | None) -> dict[str, int] | None:
    # The minimum must fit; then each label in order takes the largest allowed value (up to a generous bound) that
    # fits with the earlier labels at their chosen values and the later ones at their minimum.
    choice = {label: pairs[0][0] for label, pairs in alternative.allowed.items()}
    if not fits_free(available, inventory, choice):
        return None
    for label in sorted(alternative.allowed, key=lambda name: (_ORDER.index(name) if name in _ORDER else 3, name)):
        bound = _BOUND.get(label, _DEFAULT_BOUND)
        values = {
            value
            for low, high in alternative.allowed[label]
            for value in range(low, (bound if high is None else high) + 1)
        }
        choice[label] = next(
            value for value in sorted(values, reverse=True) if fits_free(available, inventory, choice | {label: value})
        )
    return choice


def test_choice_scales_label_by_label_like_the_oracle(test_profile: _TestProfile) -> None:
    rng = random.Random(20261221)
    for _ in range(test_profile.scale(normal=4000, extended=40000)):
        alternative, available, inventory = _random_case(rng)
        expected = _oracle(alternative, available, inventory)
        assert choose(alternative, available, inventory) == expected, (alternative, available, inventory)
        assert feasible(alternative, available, inventory) == (expected is not None)


def test_choice_regressions() -> None:
    # gpus scale before procs: two GPUs on the node with two processors, not eight processors with one GPU.
    mixed = _inventory(Node("a", 8, 100, 1), Node("b", 2, 100, 2))
    assert choose(_alternative(gpus="1-2", procs="1-8", nodes=1), {}, mixed) == {"gpus": 2, "procs": 2, "nodes": 1}
    # The minimum decides: a larger procs that would spread the memory does not make the alternative fit.
    two_mem = _inventory(Node("a", 4, 50), Node("b", 4, 50))
    assert choose(_alternative(procs="1-2", mem=100), {}, two_mem) is None
    assert choose(_alternative(procs="2-4", mem=100), {}, two_mem) == {"procs": 4, "mem": 100}  # 3 does not fit
    two_gpu = _inventory(Node("a", 2, 100, 1), Node("b", 2, 100, 1))
    assert choose(_alternative(gpus="1-2", procs="1-2"), {}, two_gpu) == {"gpus": 1, "procs": 2}
    assert choose(_alternative(gpus="1-2", procs="2-4", mem="1-"), {}, two_gpu) == {"gpus": 2, "procs": 4, "mem": 200}
    # A counted label the manager lacks never fits.
    assert not feasible(_alternative(licenses="1-3"), {}, two_gpu)
    assert not feasible(_alternative(licenses="1-3"), {"licenses": 0}, None)
    # Without an inventory every label is counted: each takes its largest value within its free count.
    free = {"procs": 10, "mem": 1000, "gpus": 3}
    assert choose(_alternative(procs="4-8,16-", mem="100-", gpus="1,2,4", gpu_share=50), free, None) == {
        "procs": 8,
        "mem": 1000,
        "gpus": 2,
        "gpu_share": 50,
    }
    assert choose(_alternative(procs="16-"), free, None) is None


def test_unplaceable_label_is_unplaceable_resource_of_the_minimum(test_profile: _TestProfile) -> None:
    rng = random.Random(20261222)
    for _ in range(test_profile.scale(normal=3000, extended=30000)):
        alternative, available, inventory = _random_case(rng)
        capacity = dict(available)
        if inventory is not None:
            capacity |= {label: rng.randint(0, 12) for label in inventory.labels if rng.random() < 0.8}
        manager = SimpleNamespace(resources=capacity, _inventory=inventory)
        expected = unplaceable_resource(cast(Any, manager), alternative.minimum)
        assert unplaceable_label(alternative, capacity, inventory) == expected, (alternative, capacity, inventory)

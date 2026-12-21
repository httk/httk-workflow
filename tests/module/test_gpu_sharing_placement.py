"""GPU shares (``gpu_share``): the reserved label, and their placement in a node inventory."""

import copy
import dataclasses
import random
import uuid
from collections import Counter

import pytest

from httk.workflow._allocation import Allocation, Node, gpu_sharing_setting
from httk.workflow._job import JobDefinition
from httk.workflow._manager_binding import (
    Inventory,
    NodeShare,
    Placement,
    assign,
    can_assign,
    describe,
    fits,
    release,
    release_processors,
    reserve_exact,
    reserve_processors,
    validate_placement,
)
from httk.workflow._manager_scheduling import effective_alternatives, fits_free, health_blocker, unfit_resource
from httk.workflow._scheduling_interface import _placement_of, _planned, resource_binding
from httk.workflow.errors import FormatError
from httk.workflow.models import validate_capacity, validate_resources
from httk.workflow.scheduling import GpuHealth, NodeBinding, ResourceBinding

HOST = "gpu-host"
CUDA = "CUDA_VISIBLE_DEVICES"


def _inventory(
    gpus: int = 2,
    *,
    procs: int = 8,
    mem: int | None = None,
    share: bool = True,
    step_exclusive: bool = False,
    slots: bool = False,
    others: tuple[Node, ...] = (),
    capacity: dict[str, int] | None = None,
) -> Inventory:
    ids = tuple(str(index) for index in range(gpus))
    cpu_slots = tuple(str(index) for index in range(procs)) if slots else None
    node = Node(HOST, procs, mem, gpus, cpu_slots=cpu_slots, gpu_ids=ids, gpu_variable=CUDA, local=True)
    allocation = Allocation("host", None, (node, *others), {})
    inventory = Inventory.from_allocation(
        allocation,
        capacity or allocation.capacity(),
        sharing_host=HOST if share else None,
        step_exclusive=step_exclusive,
    )
    assert inventory is not None
    return inventory


def _check(inventory: Inventory, *held: NodeShare) -> None:
    """Compare the inventory with the shares held in it (as held now: a suspended one with no processors)."""

    for free in inventory.nodes:
        mine = [share for share in held if share.host == free.node.host]
        used = Counter[str]()
        for share in mine:
            if share.gpu_share:
                assert share.gpu_ids is not None
                used[share.gpu_ids[0]] += share.gpu_share
        taken = {gpu for share in mine for gpu in share.gpu_ids or ()}
        slots = [slot for share in mine for slot in share.cpu_slots or ()]
        assert all(used_now <= 100 for used_now in used.values())
        assert free.share_used == dict(used)
        assert free.holders == len(mine)
        assert free.whole_gpu_holders == sum(1 for share in mine if share.gpus and not share.whole)
        assert free.whole is any(share.whole for share in mine)
        gpu_ids = [gpu for gpu in free.node.gpu_ids or () if gpu not in taken]
        assert (free.gpu_ids, free.gpus) == (gpu_ids, len(gpu_ids))
        assert free.procs == free.node.procs - sum(share.procs for share in mine)
        # Scheduler steps cannot see shares: never both on a step-exclusive node.
        assert not (free.step_exclusive and free.whole_gpu_holders and free.share_used)
        if free.node.cpu_slots is not None:
            assert free.cpu_slots == [slot for slot in free.node.cpu_slots if slot not in slots]


def _share(placement: Placement | None) -> NodeShare:
    assert placement is not None and len(placement.nodes) == 1
    return placement.nodes[0]


# -- the label -------------------------------------------------------------------------------------------------------


def test_gpu_share_is_a_percentage_that_excludes_gpus_and_nodes() -> None:
    assert validate_resources({"gpu_share": 0, "gpus": 2, "nodes": 1}) == {"gpu_share": 0, "gpus": 2, "nodes": 1}
    assert validate_resources({"gpu_share": 100, "gpus": 0, "procs": 2}) == {"gpu_share": 100, "gpus": 0, "procs": 2}
    with pytest.raises(FormatError, match="from 0 to 100"):
        validate_resources({"gpu_share": 101})
    with pytest.raises(FormatError, match="non-negative"):
        validate_resources({"gpu_share": -1})
    with pytest.raises(FormatError, match="integer"):
        validate_resources({"gpu_share": 2.5})
    for other in ("gpus", "nodes"):
        with pytest.raises(FormatError, match="gpu_share is a share of one GPU; it excludes gpus and nodes"):
            validate_resources({"gpu_share": 25, other: 1})
    with pytest.raises(FormatError, match="gpu_share is a job requirement, not a manager capacity"):
        validate_capacity({"procs": 4, "gpus": 1, "gpu_share": 100}, "manager.resources")


def test_a_zero_share_is_no_share_and_debug_drops_any_share() -> None:
    def requirement(resources: dict[str, int], **options: bool) -> dict[str, int]:
        mapping = {
            "format": "httk-workflow-job",
            "format_version": 3,
            "id": str(uuid.uuid4()),
            "tag": None,
            "name": "share",
            "placement": "p",
            "workflow": {"id": "local:tests", "name": "tests"},
            "initial_step": "start",
            "priority": 500,
            "claim": {"pool": "default", "required_capabilities": []},
            "retry_policy": {"maximum_attempts_per_activation": 1},
            "resources": resources,
            "step_resources": {},
            "parameters": {},
            "declarations": {},
            "declared": {},
            "environment": {},
            "parent": None,
            "seal_succeeded": None,
        }
        (alternative,) = effective_alternatives(JobDefinition.from_mapping(mapping), None, {"procs": 4}, 2, **options)
        return alternative.minimum | dict(alternative.times)

    assert requirement({"gpu_share": 0, "procs": 1}) == {"procs": 1}
    assert requirement({"gpu_share": 25}) == {"gpu_share": 25, "procs": 2}
    assert requirement({"gpu_share": 25, "procs": 1}, keep_gpu_share=False) == {"procs": 1}
    # Placed, never counted against capacity.
    assert unfit_resource({"gpu_share": 25, "procs": 1}, {"procs": 4}) is None


def test_the_sharing_setting_is_off_or_mps() -> None:
    assert gpu_sharing_setting({}) == "off"
    assert gpu_sharing_setting({"manager.gpu_sharing": "off"}) == "off"
    assert gpu_sharing_setting({"manager.gpu_sharing": "mps"}) == "mps"
    for bad in ("MPS", "on", True, ""):
        with pytest.raises(ValueError, match="manager.gpu_sharing must be off or mps"):
            gpu_sharing_setting({"manager.gpu_sharing": bad})


# -- placement -------------------------------------------------------------------------------------------------------


def test_two_halves_pack_on_one_gpu_and_a_third_waits() -> None:
    inventory = _inventory(1)
    first = _share(assign(inventory, {"gpu_share": 50, "procs": 1}))
    second = _share(assign(inventory, {"gpu_share": 50, "procs": 1}))
    assert (first.gpus, first.gpu_ids, first.gpu_share, first.whole) == (0, ("0",), 50, False)
    assert second.gpu_ids == ("0",)
    free = inventory.nodes[0]
    assert (free.gpus, free.gpu_ids, free.share_used, free.holders) == (0, [], {"0": 100}, 2)
    assert assign(inventory, {"gpu_share": 50, "procs": 1}) is None
    assert assign(inventory, {"gpu_share": 1}) is None
    _check(inventory, first, second)
    release(inventory, Placement((first,), CUDA))
    assert (free.gpus, free.share_used) == (0, {"0": 50})
    third = _share(assign(inventory, {"gpu_share": 50, "procs": 1}))
    assert third.gpu_ids == ("0",)
    _check(inventory, second, third)


def test_a_share_takes_the_fullest_gpu_it_fits_then_a_running_daemon_then_a_kept_one_then_the_first_idle() -> None:
    inventory = _inventory(5)
    held = [_share(assign(inventory, {"gpu_share": share})) for share in (50, 70)]
    assert [share.gpu_ids for share in held] == [("0",), ("1",)]
    # (a) Both active GPUs hold 20 more: the one with the least room (70 used) takes it.
    held.append(_share(assign(inventory, {"gpu_share": 20})))
    held.append(_share(assign(inventory, {"gpu_share": 40})))
    assert [share.gpu_ids for share in held[2:]] == [("1",), ("0",)]
    # (b) No active GPU holds 60: an idle GPU whose daemon runs is preferred, (c) then one kept for shared use,
    # (d) then the first idle one in allocation order.
    free = inventory.nodes[0]
    free.daemons["4"] = "running"
    free.gpu_mode["3"] = "shared"
    held += [_share(assign(inventory, {"gpu_share": 60})) for _ in range(3)]
    assert [share.gpu_ids for share in held[4:]] == [("4",), ("3",), ("2",)]
    _check(inventory, *held)


def test_a_gpu_is_used_whole_or_shared_never_both() -> None:
    inventory = _inventory(1)
    shared = assign(inventory, {"gpu_share": 10})
    assert shared is not None and not can_assign(inventory, {"gpus": 1})
    whole = Placement((NodeShare(HOST, 0, None, 1, ("0",), None, False),), CUDA)
    assert str(validate_placement(inventory, {"gpus": 1}, whole)).startswith(f"{HOST}: gpu_ids 0 are taken")
    release(inventory, shared)
    placed = assign(inventory, {"gpus": 1})
    assert placed is not None and placed.nodes[0].gpu_ids == ("0",)
    assert not can_assign(inventory, {"gpu_share": 10})
    problem = validate_placement(inventory, {"gpu_share": 10}, Placement((dataclasses.replace(_share(shared)),), CUDA))
    assert problem == f"{HOST}: GPU 0 is in whole use"
    release(inventory, placed)
    assert can_assign(inventory, {"gpu_share": 10})
    _check(inventory)


@pytest.mark.parametrize("step_exclusive", [False, True])
def test_scheduler_step_nodes_never_hold_shares_and_whole_gpus_together(step_exclusive: bool) -> None:
    inventory = _inventory(2, step_exclusive=step_exclusive)
    shared = assign(inventory, {"gpu_share": 25, "procs": 1})
    assert shared is not None
    assert can_assign(inventory, {"gpus": 1, "procs": 1}) is not step_exclusive
    whole = Placement((NodeShare(HOST, 1, None, 1, ("1",), None, False),), CUDA)
    problem = validate_placement(inventory, {"gpus": 1, "procs": 1}, whole)
    assert (problem is not None and "scheduler steps" in problem) is step_exclusive
    # A GPU-less placement is not restricted.
    assert can_assign(inventory, {"procs": 1})
    release(inventory, shared)
    # An MPS daemon anywhere on the node excludes whole GPUs there too.
    inventory.nodes[0].daemons["1"] = "stopping"
    assert can_assign(inventory, {"gpus": 1, "procs": 1}) is not step_exclusive
    inventory.nodes[0].daemons.clear()
    held = assign(inventory, {"gpus": 1, "procs": 1})
    assert held is not None and held.nodes[0].gpu_ids == ("0",)
    assert can_assign(inventory, {"gpu_share": 25}) is not step_exclusive
    problem = validate_placement(inventory, {"gpu_share": 25, "procs": 1}, Placement((_share(shared),), CUDA))
    assert (problem is not None and "scheduler steps" in problem) is step_exclusive
    release(inventory, held)
    assert inventory.nodes[0].whole_gpu_holders == 0 and can_assign(inventory, {"gpu_share": 25})
    _check(inventory)


def test_modes_filter_placements_made_now_but_not_the_static_fit() -> None:
    inventory = _inventory(2)
    modes = inventory.nodes[0].gpu_mode
    modes["0"] = "shared"
    assert _share(assign(inventory, {"gpus": 1})).gpu_ids == ("1",)
    assert not can_assign(inventory, {"gpus": 1})
    assert fits(inventory, {"gpus": 2})
    release(inventory, Placement((NodeShare(HOST, 0, None, 1, ("1",), None, False),), CUDA))
    whole = Placement((NodeShare(HOST, 0, None, 1, ("0",), None, False),), CUDA)
    assert validate_placement(inventory, {"gpus": 1}, whole) == f"{HOST}: GPU 0 is kept for shared use"
    modes.update({"0": "whole", "1": "whole"})
    assert not can_assign(inventory, {"gpu_share": 30})
    assert fits(inventory, {"gpu_share": 30})
    share = Placement((NodeShare(HOST, 0, None, 0, ("1",), None, False, 30),), CUDA)
    assert validate_placement(inventory, {"gpu_share": 30}, share) == f"{HOST}: GPU 1 is kept for whole use"
    assert inventory.nodes[0].gpu_ids == ["0", "1"]
    _check(inventory)


def test_health_filters_the_placements_but_not_the_static_fit() -> None:
    inventory = _inventory(2)
    health = inventory.nodes[0].gpu_health
    health["0"] = "unavailable"
    assert _share(assign(inventory, {"gpu_share": 30})).gpu_ids == ("1",)
    # An unavailable GPU only refuses shares.
    assert _share(assign(inventory, {"gpus": 1})).gpu_ids == ("0",)
    inventory = _inventory(2)
    health = inventory.nodes[0].gpu_health
    health.update({"0": "unavailable", "1": "unavailable"})
    assert not can_assign(inventory, {"gpu_share": 30}) and fits(inventory, {"gpu_share": 30})
    share = Placement((NodeShare(HOST, 0, None, 0, ("1",), None, False, 30),), CUDA)
    assert validate_placement(inventory, {"gpu_share": 30}, share) == f"{HOST}: GPU 1 is unavailable"
    health.update({"0": "quarantined", "1": "ok"})
    assert not can_assign(inventory, {"gpus": 2}) and fits(inventory, {"gpus": 2})
    assert _share(assign(inventory, {"gpus": 1})).gpu_ids == ("1",)
    # A quarantined GPU refuses a whole node too.
    inventory = _inventory(2)
    inventory.nodes[0].gpu_health["0"] = "quarantined"
    assert not can_assign(inventory, {"nodes": 1}) and fits(inventory, {"nodes": 1})
    whole = Placement((NodeShare(HOST, 8, None, 2, ("0", "1"), None, True),), CUDA)
    assert validate_placement(inventory, {"nodes": 1}, whole) == f"{HOST} has a quarantined GPU"
    assert validate_placement(_inventory(2), {"nodes": 1}, whole) is None
    placed = _share(assign(inventory, {"gpu_share": 30}))
    assert placed.gpu_ids == ("1",)
    _check(inventory, placed)


def test_health_that_keeps_a_requirement_from_ever_fitting_is_its_blocker() -> None:
    inventory = _inventory(2)
    health = inventory.nodes[0].gpu_health
    health["1"] = "quarantined"
    assert [health_blocker(inventory, requirement) for requirement in ({"gpus": 2}, {"nodes": 1})] == [
        "quarantined",
        "quarantined",
    ]
    for requirement in ({"gpus": 1}, {"procs": 8}, {"gpu_share": 30}):
        assert health_blocker(inventory, requirement) is None
    # Health cannot affect a requirement of no GPUs.
    health["0"] = "quarantined"
    assert health_blocker(inventory, {"procs": 8, "gpus": 0, "nodes": 0}) is None
    health["0"] = "ok"
    health["0"] = "unavailable"
    assert health_blocker(inventory, {"gpu_share": 30}) == "unavailable"
    assert health_blocker(inventory, {"gpus": 1}) is None
    health["0"] = "quarantined"
    assert health_blocker(inventory, {"gpus": 1}) == "quarantined"
    # Not what is held or the modes: only health.
    inventory = _inventory(1)
    inventory.nodes[0].gpu_mode["0"] = "whole"
    assert assign(inventory, {"gpus": 1}) is not None and health_blocker(inventory, {"gpus": 1}) is None


@pytest.mark.parametrize("state", ["starting", "running", "stopping"])
def test_an_mps_daemon_blocks_whole_placements_and_shares_wait_while_it_is_not_running(state: str) -> None:
    inventory = _inventory(1)
    inventory.nodes[0].daemons["0"] = state  # type: ignore[assignment]
    assert not can_assign(inventory, {"gpus": 1}) and not can_assign(inventory, {"nodes": 1})
    assert fits(inventory, {"gpus": 1}) and fits(inventory, {"nodes": 1})
    whole = Placement((NodeShare(HOST, 0, None, 1, ("0",), None, False),), CUDA)
    assert validate_placement(inventory, {"gpus": 1}, whole) == f"{HOST}: GPU 0 has an MPS daemon"
    assert can_assign(inventory, {"gpu_share": 40}) is (state == "running")
    share = Placement((NodeShare(HOST, 0, None, 0, ("0",), None, False, 40),), CUDA)
    problem = validate_placement(inventory, {"gpu_share": 40}, share)
    assert problem == (None if state == "running" else f"{HOST}: GPU 0 has its MPS daemon {state}")
    _check(inventory)


def test_a_whole_node_takes_every_gpu_whatever_its_mode() -> None:
    inventory = _inventory(2)
    inventory.nodes[0].gpu_mode.update({"0": "shared", "1": "whole"})
    placed = _share(assign(inventory, {"nodes": 1}))
    assert (placed.whole, placed.gpus, placed.gpu_ids) == (True, 2, ("0", "1"))
    assert not can_assign(inventory, {"gpu_share": 10})
    _check(inventory, placed)


def test_shares_need_a_sharing_node_with_their_procs_and_mem() -> None:
    plain = _inventory(2, share=False)
    assert not plain.nodes[0].shares_gpus
    assert assign(plain, {"gpu_share": 10}) is None and not fits(plain, {"gpu_share": 10})
    other = Node("other", 16, 4000, 2, gpu_ids=("0", "1"), gpu_variable=CUDA)
    inventory = _inventory(2, procs=4, mem=1000, others=(other,))
    # Never spilled, never on the node that does not share.
    assert not fits(inventory, {"gpu_share": 10, "procs": 8})
    assert not fits(inventory, {"gpu_share": 10, "procs": 1, "mem": 2000})
    placed = _share(assign(inventory, {"gpu_share": 10, "procs": 4, "mem": 1000}))
    assert (placed.host, placed.procs, placed.mem, placed.gpu_ids) == (HOST, 4, 1000, ("0",))
    assert assign(inventory, {"gpu_share": 10, "procs": 1}) is None
    _check(inventory, placed)


def test_a_capacity_cut_drops_the_sharing_records_of_cut_gpus() -> None:
    inventory = _inventory(3, capacity={"procs": 8, "gpus": 1, "nodes": 1})
    free = inventory.nodes[0]
    assert (free.gpu_ids, free.shares_gpus) == (["0"], True)
    assert _share(assign(inventory, {"gpu_share": 10})).gpu_ids == ("0",)
    # The cut GPUs are never shared.
    assert _share(assign(inventory, {"gpu_share": 90})).gpu_ids == ("0",)
    assert assign(inventory, {"gpu_share": 10}) is None
    none = _inventory(2, capacity={"procs": 8, "gpus": 0, "nodes": 1})
    assert not none.nodes[0].shares_gpus and not fits(none, {"gpu_share": 10})


def test_empty_is_a_clean_node_that_keeps_only_the_sharing_flags() -> None:
    inventory = _inventory(2, step_exclusive=True)
    free = inventory.nodes[0]
    free.gpu_mode["0"] = "shared"
    free.gpu_health["1"] = "quarantined"
    free.daemons["0"] = "running"
    assert assign(inventory, {"gpu_share": 30}) is not None
    (empty,) = inventory.empty().nodes
    assert (empty.shares_gpus, empty.step_exclusive) == (True, True)
    assert (empty.gpu_mode, empty.gpu_health, empty.daemons, empty.share_used) == ({}, {}, {}, {})
    assert (empty.gpu_ids, empty.gpus, empty.holders, empty.whole_gpu_holders) == (["0", "1"], 2, 0, 0)
    assert free.gpu_mode == {"0": "shared"} and free.share_used == {"0": 30}
    free.gpu_health["0"] = "unavailable"
    quarantined: tuple[GpuHealth, ...] = ("quarantined",)
    assert inventory.empty(health=quarantined).nodes[0].gpu_health == {"1": "quarantined"}
    assert inventory.empty(health=("unavailable", "quarantined")).nodes[0].gpu_health == free.gpu_health


# -- explicit placements ---------------------------------------------------------------------------------------------


def test_explicit_shares_round_trip_and_stale_shapes_raise() -> None:
    inventory = _inventory(2, mem=1000, slots=True)
    requirement = {"gpu_share": 40, "procs": 2, "mem": 500}
    placed = assign(inventory, requirement)
    share = _share(placed)
    assert share == NodeShare(HOST, 2, 500, 0, ("0",), ("0", "1"), False, 40)
    assert placed is not None and placed.gpu_variable == CUDA
    release(inventory, placed)
    _check(inventory)
    assert inventory.nodes[0].gpu_ids == ["0", "1"] and inventory.nodes[0].share_used == {}
    assert validate_placement(inventory, requirement, placed) is None
    reserve_exact(inventory, placed)
    assert inventory.nodes[0].share_used == {"0": 40} and inventory.nodes[0].gpu_ids == ["1"]
    second = Placement((dataclasses.replace(share, cpu_slots=("2", "3"), gpu_share=60),), CUDA)
    assert validate_placement(inventory, {**requirement, "gpu_share": 60}, second) is None
    reserve_exact(inventory, second)
    third = Placement((dataclasses.replace(share, cpu_slots=("4", "5"), gpu_share=1),), CUDA)
    problem = validate_placement(inventory, {**requirement, "gpu_share": 1}, third)
    assert str(problem).startswith(f"{HOST}: GPU 0 is full (100% shared)")
    _check(inventory, share, *second.nodes)
    stale = [
        (requirement, dataclasses.replace(share, gpus=1)),
        (requirement, dataclasses.replace(share, whole=True)),
        (requirement, dataclasses.replace(share, gpu_share=41)),
        (requirement, dataclasses.replace(share, gpu_ids=("0", "1"))),
        (requirement, dataclasses.replace(share, gpu_ids=("7",))),
        (requirement, dataclasses.replace(share, gpu_ids=None)),
        (requirement, dataclasses.replace(share, procs=1, cpu_slots=("6",))),
        (requirement, dataclasses.replace(share, gpu_share=0)),
        ({"procs": 2, "mem": 500}, share),
    ]
    for wanted, node_share in stale:
        with pytest.raises(ValueError):
            validate_placement(inventory, wanted, Placement((node_share,), CUDA))
    with pytest.raises(ValueError):
        validate_placement(inventory, requirement, Placement((share, dataclasses.replace(share, host="x")), CUDA))
    plain = _inventory(2, mem=1000, slots=True, share=False)
    with pytest.raises(ValueError, match="node that shares GPUs"):
        validate_placement(plain, requirement, Placement((share,), CUDA))


def test_a_suspended_share_keeps_its_gpu_and_returns_it_once() -> None:
    inventory = _inventory(1, procs=4, slots=True)
    share = _share(assign(inventory, {"gpu_share": 50, "procs": 2}))
    free = inventory.nodes[0]
    release_processors(inventory, share)
    assert (free.procs, free.share_used, free.gpus) == (4, {"0": 50}, 0)
    moved = dataclasses.replace(share, cpu_slots=("2", "3"))
    assert moved.gpu_share == 50
    assert reserve_processors(inventory, moved)
    release_processors(inventory, moved)
    # Ending while suspended returns what is still held: the GPU share, without processors.
    release(inventory, Placement((dataclasses.replace(moved, procs=0, cpu_slots=()),), CUDA))
    assert (free.procs, free.gpus, free.gpu_ids, free.share_used, free.holders) == (4, 1, ["0"], {}, 0)
    _check(inventory)


def test_fits_free_plans_a_share_and_never_counts_it() -> None:
    inventory = _inventory(1)
    available = {"procs": 8, "gpus": 1, "nodes": 1}
    requirement = {"gpu_share": 50, "procs": 1}
    assert fits_free(available, inventory, requirement)
    # Without the inventory (an explicit placement, validated against it instead) the other labels are counted.
    assert fits_free(available, None, requirement)
    assert not fits_free({"procs": 0}, None, requirement)
    assign(inventory, {"gpu_share": 60})
    assert not fits_free(available, inventory, requirement)


def test_bindings_carry_the_share_both_ways() -> None:
    inventory = _inventory(2)
    requirement = {"gpu_share": 25, "procs": 1}
    planned = _planned(inventory, requirement)
    expected = ResourceBinding((NodeBinding(HOST, 1, None, 0, ("0",), None, False, 25),), CUDA)
    assert planned == expected
    placement = _placement_of(inventory, expected)
    assert placement == Placement((NodeShare(HOST, 1, None, 0, ("0",), None, False, 25),), CUDA)
    assert resource_binding(placement) == expected
    assert describe(placement) == [{"host": HOST, "procs": 1, "gpus": 0, "gpu_share": 25, "gpu_ids": ["0"]}]
    whole = ResourceBinding((NodeBinding(HOST, 1, None, 0, None, None, False),), None)
    assert _placement_of(inventory, whole).nodes[0].gpu_share == 0
    with pytest.raises(ValueError, match="integer counts"):
        _placement_of(inventory, ResourceBinding((dataclasses.replace(expected.nodes[0], gpu_share="25"),), None))  # type: ignore[arg-type]


def _held(held: list[tuple[Placement, bool]]) -> list[NodeShare]:
    """The shares *held* hold now: a suspended placement holds no processors."""

    return [
        dataclasses.replace(share, procs=0, cpu_slots=()) if suspended else share
        for placement, suspended in held
        for share in placement.nodes
    ]


@pytest.mark.parametrize("seed", range(6))
def test_the_inventory_stays_consistent_under_random_operations(seed: int) -> None:
    rng = random.Random(seed)
    other = Node("other", 4, None, 2, gpu_ids=("a", "b"), gpu_variable=CUDA)
    inventory = _inventory(3, procs=6, slots=True, step_exclusive=seed % 2 == 1, others=(other,))
    # Each placement held, and whether it is suspended (its processors returned).
    held: list[tuple[Placement, bool]] = []
    for _ in range(400):
        free = inventory.nodes[0]
        roll = rng.random()
        if roll < 0.4:
            kind = rng.choice(["share", "share", "gpus", "procs", "nodes"])
            requirement = {
                "share": {"gpu_share": rng.randint(1, 100), "procs": rng.randint(0, 2)},
                "gpus": {"gpus": rng.randint(1, 3), "procs": rng.randint(1, 3)},
                "procs": {"procs": rng.randint(1, 4)},
                "nodes": {"nodes": 1},
            }[kind]
            possible = can_assign(inventory, requirement)
            if rng.random() < 0.5:
                placed = assign(inventory, requirement)
            else:
                # Explicit: planned on a what-if copy, then validated and reserved by identity.
                placed = assign(copy.deepcopy(inventory), requirement)
                if placed is not None:
                    assert validate_placement(inventory, requirement, placed) is None
                    reserve_exact(inventory, placed)
            assert (placed is not None) is possible
            if placed is not None:
                if requirement.get("gpu_share"):
                    share = _share(placed)
                    assert (share.host, share.gpus, share.whole) == (HOST, 0, False)
                held.append((placed, False))
        elif roll < 0.65 and held:
            placement, suspended = held.pop(rng.randrange(len(held)))
            # Ending while suspended returns what is still held, as the manager does.
            release(inventory, Placement(tuple(_held([(placement, suspended)])), placement.gpu_variable))
        elif roll < 0.8 and held:
            index = rng.randrange(len(held))
            placement, suspended = held[index]
            if len(placement.nodes) == 1 and not placement.nodes[0].whole:
                if not suspended:
                    release_processors(inventory, placement.nodes[0])
                    held[index] = (placement, True)
                elif reserve_processors(inventory, placement.nodes[0]):
                    held[index] = (placement, False)
        elif roll < 0.85 and held:
            # A what-if copy as if some placements had ended leaves the inventory as it was.
            ended = set(rng.sample(range(len(held)), rng.randint(1, len(held))))
            what_if = copy.deepcopy(inventory)
            for index in ended:
                release(what_if, Placement(tuple(_held([held[index]])), held[index][0].gpu_variable))
            _check(what_if, *_held([one for index, one in enumerate(held) if index not in ended]))
        elif roll < 0.91:
            gpu = rng.choice(["0", "1", "2"])
            free.gpu_mode[gpu] = rng.choice(["auto", "whole", "shared"])
        elif roll < 0.96:
            gpu = rng.choice(["0", "1", "2"])
            if rng.random() < 0.5:
                free.gpu_health.pop(gpu, None)
            else:
                free.gpu_health[gpu] = rng.choice(["unavailable", "quarantined"])
        else:
            gpu = rng.choice(["0", "1", "2"])
            if gpu in free.daemons:
                del free.daemons[gpu]
            else:
                free.daemons[gpu] = rng.choice(["starting", "running", "stopping"])
        _check(inventory, *_held(held))
    for placement, suspended in held:
        release(inventory, Placement(tuple(_held([(placement, suspended)])), placement.gpu_variable))
    _check(inventory)

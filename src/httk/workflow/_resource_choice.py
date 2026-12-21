"""Whether a resolved resource alternative fits, and the built-in choice of its values.

An alternative fits when its minimum (every label at its smallest allowed value) fits the free counts and the node
inventory (:func:`fits_free`). The choice then scales its labels one at a time in the order ``gpus``, ``procs``,
``mem``, then the others by name, each to the largest allowed value that fits with the earlier labels at their chosen
values and the later ones at their minimum. The result is the largest value of each label given the earlier ones,
not a global optimum. The placement model's memory split can make a larger ``procs`` fit where the minimum does not;
such an alternative counts as not fitting.
"""

from collections.abc import Callable, Iterator, Mapping

from ._durations import TIME_RESOURCES
from ._manager_binding import INVENTORY_LABELS, Inventory, _Free, can_assign, fits
from ._resource_model import Alternative, Domain

_FIRST = ("gpus", "procs", "mem")


def consumable(requirement: Mapping[str, int]) -> dict[str, int]:
    """Return the part of *requirement* counted against manager capacity.

    :param requirement: A requirement.
    :return: Its non-time labels.
    """

    return {name: value for name, value in requirement.items() if name not in TIME_RESOURCES}


def fits_free(available: Mapping[str, int], inventory: Inventory | None, requirement: Mapping[str, int]) -> bool:
    """Return whether *requirement* fits the given free counts and node inventory.

    The labels the inventory places are planned on it instead of counted; ``gpu_share`` is never counted (without an
    inventory, it is an explicit placement's, checked against the inventory by
    :func:`~httk.workflow._manager_binding.validate_placement`).

    :param available: The free counts.
    :param inventory: The free part of the nodes, or ``None`` without an inventory.
    :param requirement: The requirement.
    :return: Whether it fits.
    """

    placed = {"gpu_share", *(() if inventory is None else inventory.labels)}
    if any(value > available.get(name, 0) for name, value in consumable(requirement).items() if name not in placed):
        return False
    return inventory is None or can_assign(inventory, requirement)


def feasible(alternative: Alternative, available: Mapping[str, int], inventory: Inventory | None) -> bool:
    """Return whether the alternative's minimum fits.

    :param alternative: The alternative.
    :param available: The free counts.
    :param inventory: The free part of the nodes, or ``None`` without an inventory.
    :return: Whether it fits.
    """

    return fits_free(available, inventory, alternative.minimum)


def choose(
    alternative: Alternative, available: Mapping[str, int], inventory: Inventory | None
) -> dict[str, int] | None:
    """Return the alternative's built-in choice: its minimum scaled label by label, or ``None`` when it does not fit.

    Labels the inventory does not place take their largest value within the free count; a placed ``mem`` is
    bisected (it fits monotonically at fixed other labels); placed ``gpus`` and ``procs`` are scanned downwards. Open
    domains are capped at the free count, or at the inventory's free total of a placed label.

    :param alternative: The alternative.
    :param available: The free counts.
    :param inventory: The free part of the nodes, or ``None`` without an inventory.
    :return: The consumable labels' values, or ``None``.
    """

    minimum = alternative.minimum
    if not fits_free(available, inventory, minimum):
        return None
    choice = dict(minimum)
    if alternative.fixed:
        return choice
    placed = {"gpu_share", *(() if inventory is None else inventory.labels)}
    for label in sorted(alternative.allowed, key=lambda name: (_FIRST.index(name) if name in _FIRST else 3, name)):
        domain = alternative.allowed[label]
        if domain[0][0] == domain[-1][1]:
            continue

        def fit(value: int, label: str = label) -> bool:
            return fits_free(available, inventory, choice | {label: value})

        if label not in placed:
            # Counted labels are compared one by one with their free counts, so the minimum's fit stays.
            choice[label] = next(_descending(domain, available.get(label, 0)), choice[label])
        elif inventory is None:  # a gpu_share, which validation keeps single-valued
            continue
        elif label == "mem":
            choice[label] = _bisect(domain, _cap(inventory, choice, label), choice[label], fit)
        else:
            # ponytail: one plan per value tried; a large open domain on a nearly full inventory scans far.
            minimum_value = choice[label]
            choice[label] = next(
                (
                    value
                    for value in _descending(domain, _cap(inventory, choice, label))
                    if value == minimum_value or fit(value)
                ),
                minimum_value,
            )
    return choice


def _cap(inventory: Inventory, requirement: Mapping[str, int], label: str) -> int:
    # The most of one placed label (procs, gpus or mem) any plan of requirement with that label varied can give,
    # read off _plan's branches.
    def amount(free: _Free) -> int:
        return free.procs if label == "procs" else free.gpus if label == "gpus" else free.mem or 0

    candidates = [free for free in inventory.nodes if not free.whole]
    if requirement.get("gpu_share", 0):
        # The share branch puts all procs and mem on one candidate node (validation keeps gpus out of it).
        return max(map(amount, candidates), default=0)
    if requirement.get("nodes", 0) >= 1:
        # Both the window and _whole_fallback take exactly `nodes` idle, unrefused candidates whole.
        idle = [free for free in candidates if free.idle and free.node_refusal() is None]
        return sum(sorted(map(amount, idle), reverse=True)[: requirement["nodes"]])
    if label == "gpus":
        # One node gives at most its usable GPUs; a spill with procs gives each GPU node one processor of procs.
        usable = sorted((free.whole_gpus() for free in candidates), reverse=True)
        procs = requirement.get("procs", 0)
        return sum(usable[:procs] if procs else usable)
    if label == "mem" and not requirement.get("procs", 0) and not requirement.get("gpus", 0):
        # Memory alone never spills: one node holds it.
        return max(map(amount, candidates), default=0)
    # One node, or a spill over candidates, each giving at most its free amount.
    return sum(map(amount, candidates))


def unplaceable_label(alternative: Alternative, capacity: Mapping[str, int], inventory: Inventory | None) -> str | None:
    """Return the first label that keeps the alternative's minimum from ever fitting this manager.

    As :func:`~httk.workflow._manager_scheduling.unplaceable_resource` for the minimum: the first sorted consumable
    label (but ``gpu_share``) the capacity lacks or holds too little of, then the first of ``nodes``, ``procs``,
    ``gpus``, ``mem`` (those the alternative names and the inventory places) whose addition keeps the minimum from
    fitting the clean inventory.

    :param alternative: The alternative.
    :param capacity: The manager's capacity.
    :param inventory: The manager's inventory, or ``None``.
    :return: The label, or ``None``.
    """

    requirement = alternative.minimum
    for name in sorted(requirement):
        value = requirement[name]
        if name != "gpu_share" and (name not in capacity or capacity[name] <= 0 or value > capacity[name]):
            return name
    if inventory is None:
        return None
    labels = [name for name in INVENTORY_LABELS if name in requirement and name in inventory.labels]
    for index, label in enumerate(labels):
        if not fits(inventory, {name: requirement[name] for name in labels[: index + 1]}):
            return label
    return None


def _descending(domain: Domain, cap: int) -> Iterator[int]:
    # The domain's values up to cap, largest first.
    for low, high in reversed(domain):
        yield from range(cap if high is None else min(high, cap), low - 1, -1)


def _bisect(domain: Domain, cap: int, minimum: int, fit: Callable[[int], bool]) -> int:
    # The largest value up to cap that fits, fit being monotone and true at minimum.
    for low, high in reversed(domain):
        top = cap if high is None else min(high, cap)
        if top < low or (low != minimum and not fit(low)):
            continue
        while low < top:
            middle = (low + top + 1) // 2
            if fit(middle):
                low = middle
            else:
                top = middle - 1
        return low
    return minimum

"""Place attempts on the nodes of a manager's allocation.

An :class:`Inventory` tracks what is free on every node of the allocation; it is
in-memory only, so a replacement manager re-derives it from its own probe.
:func:`assign` reserves one attempt's ``procs``, ``gpus``, ``mem`` and ``nodes``
(or its ``gpu_share`` of one GPU) and returns the :class:`Placement` the attempt
is told about; :func:`release` returns it.

GPU sharing: a node that shares GPUs (``shares_gpus``) places a ``gpu_share``
requirement on one of its GPUs, with the attempt's ``procs`` and ``mem``. A GPU
is used whole or shared, never both at once: it leaves the free ``gpu_ids`` when
its first share lands and returns when its last share ends. Modes
(``gpu_mode``), health (``gpu_health``) and MPS daemons (``daemons``) govern
only placements made now: the static fit of :func:`fits` plans on a clean node.

Locality: on the manager's own node, when its NUMA topology is known, a placement takes CPU slots in the domains
of its GPUs (or best-fitting one domain) and trades today's free, idle GPUs for interchangeable ones nearer free
slots. Both change only which slots and GPUs are named: for placements :func:`assign` makes, by algorithms that never
name slot or GPU identities, what is admitted and when stay as without locality.
"""

import re
import shlex
from collections import Counter, defaultdict
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any, Self

from ._allocation import Allocation, Node, apportion, format_cpulist, parse_cpulist
from ._scheduler import scheduler_for
from ._topology import Domain, Topology
from .scheduling import GpuDaemonState, GpuHealth, GpuMode

#: The requirement labels an inventory places, checked in this order when
#: reporting which one can never fit.
INVENTORY_LABELS = ("nodes", "procs", "gpus", "mem")
_PLACEHOLDER = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")
_ARGUMENTS = "{launch_arguments}"


@dataclass(frozen=True)
class NodeShare:
    """What one attempt was given on one node.

    :param host: The node's host name.
    :param procs: The processor slots given.
    :param mem: The memory given in MB, or ``None`` when the attempt has no ``mem``.
    :param gpus: The GPUs given.
    :param gpu_ids: The device ids of those GPUs, when the node knows them.
    :param cpu_slots: The cpulists of those processor slots, when the node knows them.
    :param whole: Whether the attempt has the whole node to itself.
    :param gpu_share: The percentage of the one GPU in *gpu_ids* given, sharing it (*gpus* is then 0); 0 for none.
    """

    host: str
    procs: int
    mem: int | None
    gpus: int
    gpu_ids: tuple[str, ...] | None
    cpu_slots: tuple[str, ...] | None
    whole: bool
    gpu_share: int = 0


@dataclass(frozen=True)
class Placement:
    """The node shares of one attempt.

    :param nodes: One share per node the attempt was placed on.
    :param gpu_variable: The environment variable the GPU ids belong in, when known.
    """

    nodes: tuple[NodeShare, ...]
    gpu_variable: str | None


@dataclass
class _Free:
    """The unreserved part of one node and how many placements hold part of it.

    ``gpus``/``gpu_ids`` are the GPUs no placement holds. The GPU sharing members: whether the node shares its GPUs
    and whether its scheduler steps choose GPUs themselves (``step_exclusive``: shares and whole-GPU placements,
    or MPS daemons, are then never on the node at the same time), the live share sum per shared GPU, the modes and
    health set per GPU, the state of each GPU's MPS daemon (``starting``, ``running`` or ``stopping``; absent for
    none), and the count of held non-whole-node placements with GPUs.

    Locality, only on the manager's own node with a known topology: the domain of each CPU slot and GPU (``None``
    when unlocalized; both fixed at construction), and *today_order*, the GPU ids in the order an inventory without
    locality would list the GPUs in the same states: each GPU a placement takes instead of today's choice swaps
    places with it, so today's choice, computed in this order, admits exactly what it would without locality.
    """

    node: Node
    procs: int
    mem: int | None
    gpus: int
    gpu_ids: list[str] | None
    cpu_slots: list[str] | None
    holders: int = 0
    whole: bool = False
    shares_gpus: bool = False
    step_exclusive: bool = False
    share_used: dict[str, int] = field(default_factory=dict[str, int])
    gpu_mode: dict[str, GpuMode] = field(default_factory=dict[str, GpuMode])
    gpu_health: dict[str, GpuHealth] = field(default_factory=dict[str, GpuHealth])
    daemons: dict[str, GpuDaemonState] = field(default_factory=dict[str, GpuDaemonState])
    whole_gpu_holders: int = 0
    slot_domain: dict[str, int | None] = field(default_factory=dict[str, int | None])
    gpu_domain: dict[str, int | None] = field(default_factory=dict[str, int | None])
    today_order: list[str] | None = None

    @classmethod
    def of(cls, node: Node) -> Self:
        return cls(
            node,
            node.procs,
            node.mem,
            node.gpus,
            None if node.gpu_ids is None else list(node.gpu_ids),
            None if node.cpu_slots is None else list(node.cpu_slots),
        )

    @property
    def idle(self) -> bool:
        return self.holders == 0 and not self.whole

    def share(self, procs: int, gpus: int, mem: int | None, *, whole: bool = False) -> NodeShare:
        """Return the share taking the first free slots and placeable ids (on a node with locality and not whole:
        interchangeable ids and slots near them), without reserving it."""

        if self.slot_domain and not whole:
            today = self.whole_gpu_ids()
            chosen = None if today is None else today[:gpus]
            if chosen is not None and self.today_order is not None:
                chosen = self._listed(chosen if self.step_exclusive else self._substitute(chosen))
            return NodeShare(
                self.node.host,
                procs,
                mem,
                gpus,
                None if chosen is None else tuple(chosen),
                self.local_slots(procs, chosen or ()),
                False,
            )
        slots = None if self.cpu_slots is None else tuple(self.cpu_slots[:procs])
        free_ids = self.gpu_ids if whole else self.whole_gpu_ids()
        ids = None if free_ids is None else tuple(free_ids[:gpus])
        return NodeShare(self.node.host, procs, mem, gpus, ids, slots, whole)

    def whole_refusal(self, gpu: str) -> str | None:
        """Return why a free GPU cannot be placed whole now, or ``None``."""

        if self.gpu_health.get(gpu) == "quarantined":
            return "is quarantined"
        if self.gpu_mode.get(gpu) == "shared":
            return "is kept for shared use"
        if gpu in self.daemons:
            return "has an MPS daemon"
        return None

    def whole_gpu_ids(self) -> list[str] | None:
        """Return the free GPU ids a non-whole-node placement may take now, ``None`` when the node does not know
        them."""

        if self.gpu_ids is None:
            return None
        if self.step_exclusive and (self.share_used or self.daemons):
            return []
        if self.today_order is not None:
            free = set(self.gpu_ids)
            return [gpu for gpu in self.today_order if gpu in free and self.whole_refusal(gpu) is None]
        if not (self.gpu_health or self.gpu_mode or self.daemons):
            return self.gpu_ids
        return [gpu for gpu in self.gpu_ids if self.whole_refusal(gpu) is None]

    def whole_gpus(self) -> int:
        """Return how many GPUs a non-whole-node placement may take now."""

        ids = self.whole_gpu_ids()
        return self.gpus if ids is None else len(ids)

    def node_refusal(self) -> str | None:
        """Return why the node, idle, cannot be placed whole now, or ``None``."""

        if any(health == "quarantined" for health in self.gpu_health.values()):
            return "has a quarantined GPU"
        if self.daemons:
            return "has an MPS daemon"
        return None

    def share_refusal(self, gpu: str, share: int) -> str | None:
        """Return why a *share* percent of one of the node's GPUs cannot be placed now, or ``None``."""

        health = self.gpu_health.get(gpu, "ok")
        if health != "ok":
            return f"is {health}"
        if self.gpu_mode.get(gpu) == "whole":
            return "is kept for whole use"
        if (daemon := self.daemons.get(gpu, "running")) != "running":
            return f"has its MPS daemon {daemon}"
        if gpu not in self.daemons and "starting" in self.daemons.values():
            # One daemon starts at a time: a share waiting for it is not sent on to start another.
            return "waits for the MPS daemon starting on its node"
        if self.step_exclusive and self.whole_gpu_holders:
            return "is on a node whose scheduler steps hold GPUs"
        if gpu in self.share_used:
            used = self.share_used[gpu]
            return None if used + share <= 100 else f"is full ({used}% shared)"
        return None if gpu in (self.gpu_ids or ()) else "is in whole use"

    def share_gpu(self, share: int) -> str | None:
        """Return the GPU a *share* goes on now, or ``None``: the shared one with the least room that fits, then an
        idle one whose MPS daemon runs, then an idle one kept for shared use, then an idle one in allocation order (on
        a node with locality: in today's order)."""

        if not self.shares_gpus:
            return None
        order = self.node.gpu_ids if self.today_order is None else self.today_order
        placeable = [gpu for gpu in order or () if self.share_refusal(gpu, share) is None]
        active = [gpu for gpu in placeable if gpu in self.share_used]
        if active:
            return max(active, key=lambda gpu: self.share_used[gpu])
        running = [gpu for gpu in placeable if gpu in self.daemons]
        kept = [gpu for gpu in placeable if self.gpu_mode.get(gpu) == "shared"]
        return next(iter(running or kept or placeable), None)

    def _rank(self, gpu: str, cap: int | None = None) -> tuple[int, bool, int]:
        # Most free slots in the GPU's domain (at most cap), localized first, then node order.
        domain = self.gpu_domain.get(gpu)
        slots = 0 if domain is None else sum(self.slot_domain[slot] == domain for slot in self.cpu_slots or ())
        return (-(slots if cap is None else min(slots, cap)), domain is None, (self.node.gpu_ids or ()).index(gpu))

    def _listed(self, gpus: Sequence[str]) -> list[str]:
        # By domain (unlocalized last), then node order.
        index = (self.node.gpu_ids or ()).index
        return sorted(
            gpus, key=lambda gpu: (self.gpu_domain.get(gpu) is None, self.gpu_domain.get(gpu) or 0, index(gpu))
        )

    def _substitute(self, today: Sequence[str]) -> list[str]:
        # Today's whole GPUs, those with health ok traded for the best-ranked ok ones of their mode class.
        ok = [gpu for gpu in self.whole_gpu_ids() or () if gpu not in self.gpu_health]
        chosen = [gpu for gpu in today if gpu in self.gpu_health]
        for mode in dict.fromkeys(self.gpu_mode.get(gpu) for gpu in today if gpu not in self.gpu_health):
            count = sum(gpu not in self.gpu_health and self.gpu_mode.get(gpu) == mode for gpu in today)
            chosen += sorted((gpu for gpu in ok if self.gpu_mode.get(gpu) == mode), key=self._rank)[:count]
        return chosen

    def substitute_share(self, gpu: str, share: int, procs: int) -> str:
        """Return the GPU a *share* with *procs* takes instead of today's *gpu*: when *gpu* is idle without an MPS
        daemon and its health is ok, the placeable such GPU of the same mode whose domain has the most free slots
        (at most *procs*); otherwise *gpu* itself. A GPU holding shares is never traded: its shares stay on it, so
        a later release would tell the two apart."""

        if gpu in self.share_used or gpu in self.daemons or gpu in self.gpu_health:
            return gpu
        mode = self.gpu_mode.get(gpu)
        candidates = [
            other
            for other in self.node.gpu_ids or ()
            if other not in self.share_used
            and other not in self.daemons
            and other not in self.gpu_health
            and self.gpu_mode.get(other) == mode
            and self.share_refusal(other, share) is None
        ]
        return min(candidates, key=lambda other: self._rank(other, procs))

    def local_slots(self, procs: int, gpus: Sequence[str]) -> tuple[str, ...]:
        """Return *procs* free CPU slots for a placement with *gpus*, by domain, in node order.

        With GPUs, each GPU in turn gets its quota of the slots from its own domain; what falls short comes from the
        domains with the fewest unheld GPUs, then the most free slots, then the unlocalized slots. Without GPUs:
        the one domain holding them all with the fewest unheld GPUs and then the fewest free slots, else the domains
        with the most free slots, then the unlocalized slots.
        """

        free = self.cpu_slots or []
        domains = sorted({domain for domain in self.slot_domain.values() if domain is not None})
        # A GPU's domain may hold no slot (a cut, wide or unlocalized slots): it has none free.
        left = defaultdict[int | None, list[str]](list)
        for slot in free:
            left[self.slot_domain[slot]].append(slot)
        # The placement's own GPUs count as held: a block that falls short spills next to another of them.
        unheld = Counter(self.gpu_domain.get(gpu) for gpu in self.gpu_ids or () if gpu not in gpus)
        taken: set[str] = set()

        def take(domain: int | None, count: int) -> int:
            got = left[domain][:count]
            del left[domain][:count]
            taken.update(got)
            return len(got)

        short = procs
        if gpus:
            for position, gpu in enumerate(gpus):
                quota = procs // len(gpus) + (position < procs % len(gpus))
                domain = self.gpu_domain.get(gpu)
                short -= 0 if domain is None else take(domain, quota)
            order = sorted(domains, key=lambda domain: (unheld[domain], -len(left[domain]), domain))
        elif holding := [domain for domain in domains if len(left[domain]) >= procs]:
            order = [min(holding, key=lambda domain: (unheld[domain], len(left[domain]), domain))]
        else:
            order = sorted(domains, key=lambda domain: (-len(left[domain]), domain))
        for domain in (*order, None):
            short -= take(domain, short)
        return tuple(slot for slot in free if slot in taken)

    def today_gpus(self, share: NodeShare) -> list[str]:
        """Return the GPU ids an inventory without locality gives a share planned now (before it is reserved)."""

        if share.gpu_share:
            gpu = self.share_gpu(share.gpu_share)
            return [] if gpu is None else [gpu]
        return (self.whole_gpu_ids() or [])[: share.gpus]

    def trade(self, today: Sequence[str], chosen: Sequence[str]) -> None:
        """Swap each GPU *chosen* instead of one of *today*'s with it in *today_order*, mode class by mode class."""

        assert self.today_order is not None
        given = [gpu for gpu in chosen if gpu not in today]
        dropped = [gpu for gpu in today if gpu not in chosen]
        for mode in dict.fromkeys(self.gpu_mode.get(gpu) for gpu in given):
            pairs = zip(
                [gpu for gpu in dropped if self.gpu_mode.get(gpu) == mode],
                [gpu for gpu in given if self.gpu_mode.get(gpu) == mode],
                strict=True,
            )
            for old, new in pairs:
                first, second = self.today_order.index(old), self.today_order.index(new)
                self.today_order[first], self.today_order[second] = new, old

    def reserve(self, share: NodeShare) -> None:
        # By identity: the share names the slots and ids it takes.
        if self.cpu_slots is not None:
            for slot in share.cpu_slots or ():
                self.cpu_slots.remove(slot)
        if share.gpu_share:
            assert share.gpu_ids is not None and self.gpu_ids is not None
            gpu = share.gpu_ids[0]
            if gpu not in self.share_used:
                self.gpu_ids.remove(gpu)
                self.gpus -= 1
            self.share_used[gpu] = self.share_used.get(gpu, 0) + share.gpu_share
        else:
            if self.gpu_ids is not None:
                for gpu in share.gpu_ids or ():
                    self.gpu_ids.remove(gpu)
            self.gpus -= share.gpus
            if share.gpus and not share.whole:
                self.whole_gpu_holders += 1
        self.procs -= share.procs
        if self.mem is not None and share.mem is not None:
            self.mem -= share.mem
        self.holders += 1
        self.whole = self.whole or share.whole


@dataclass
class Inventory:
    """The free part of every node of one manager's allocation.

    :param nodes: The free part of each node, in allocation order.
    :param labels: The requirement labels this inventory places: ``nodes``,
        ``procs``, ``gpus`` and, only when every node knows its memory, ``mem``.
    """

    nodes: list[_Free]
    labels: frozenset[str]

    @classmethod
    def from_allocation(
        cls,
        allocation: Allocation | None,
        capacity: Mapping[str, int],
        *,
        sharing_host: str | None = None,
        step_exclusive: bool = False,
        topology: Topology | None = None,
    ) -> Self | None:
        """Build the empty inventory of an allocation, cut down to the manager's capacity.

        A capacity of a placed label that differs from the allocation's own sum
        overrides it: a smaller one drops the trailing nodes (``nodes``) or takes
        the excess from the last nodes backwards; a larger one cannot be placed,
        so there is no inventory. ``mem`` is placed only when every node knows
        it; otherwise it is left to the manager's counters, override or not.
        The GPUs of the *sharing_host* node that survive those cuts are shared.
        A *topology* places by locality on its host's node when that node knows its CPU slots; a ``procs`` cut
        there spreads the retained slots over the domains in proportion to their slots (largest remainder), unlocalized
        slots last, instead of keeping the first ones. GPU locality needs the node's GPU ids, each named once.

        :param allocation: The manager's allocation.
        :param capacity: The manager's validated capacity.
        :param sharing_host: The host of the node that shares its GPUs, or ``None``.
        :param step_exclusive: Whether the allocation's scheduler steps choose their GPUs themselves.
        :param topology: The manager host's NUMA topology, or ``None`` to place without locality.
        :return: The inventory, or ``None`` without an allocation, without nodes,
            or when the capacity exceeds the nodes.
        """

        if allocation is None or not allocation.nodes:
            return None
        nodes = list(allocation.nodes)
        labels = frozenset(INVENTORY_LABELS)
        if any(node.mem is None for node in nodes):
            labels -= {"mem"}
            nodes = [replace(node, mem=None) for node in nodes]
        overrides = {
            label: capacity[label]
            for label in INVENTORY_LABELS
            if label in labels and label in capacity and capacity[label] != _total(nodes, label)
        }
        if "nodes" in overrides:
            if overrides["nodes"] > len(nodes):
                return None
            nodes = nodes[: overrides["nodes"]]
        for label in ("procs", "gpus", "mem"):
            if label not in overrides:
                continue
            excess = _total(nodes, label) - overrides[label]
            if excess < 0:
                return None
            for index in reversed(range(len(nodes))):
                node = nodes[index]
                value = getattr(node, label) or 0
                keep = value - min(value, excess)
                excess -= value - keep
                if label == "procs":
                    slots = None if node.cpu_slots is None else node.cpu_slots[:keep]
                    if topology is not None and node.host == topology[0] and node.cpu_slots is not None:
                        slots = _spread(node.cpu_slots, keep, topology[1])
                    nodes[index] = replace(node, procs=keep, cpu_slots=slots)
                elif label == "gpus":
                    ids = None if node.gpu_ids is None else node.gpu_ids[:keep]
                    nodes[index] = replace(node, gpus=keep, gpu_ids=ids)
                else:
                    nodes[index] = replace(node, mem=keep)
        frees = [_Free.of(node) for node in nodes]
        for free in frees:
            free.step_exclusive = step_exclusive
            free.shares_gpus = free.node.host == sharing_host and bool(free.node.gpu_ids)
            if topology is not None and free.node.host == topology[0] and free.node.cpu_slots:
                free.slot_domain = {slot: _slot_domain(slot, topology[1]) for slot in free.node.cpu_slots}
                ids = free.node.gpu_ids
                if ids is not None and len(set(ids)) == len(ids):
                    free.gpu_domain = {gpu: topology[2].get(gpu) for gpu in ids}
                    free.today_order = list(ids)
        return cls(frees, labels)

    def empty(self, *, health: Collection[GpuHealth] = (), modes: bool = False) -> Self:
        """Return a clean copy of this inventory: nothing reserved, no GPU modes, health or MPS daemons (whether a
        node shares its GPUs, whether it is step-exclusive, its locality and today's GPU order are kept).

        :param health: The GPU health values that are kept.
        :param modes: Whether the GPU modes are kept.
        :return: The copy.
        """

        return type(self)(
            [
                replace(
                    _Free.of(free.node),
                    shares_gpus=free.shares_gpus,
                    step_exclusive=free.step_exclusive,
                    gpu_health={gpu: value for gpu, value in free.gpu_health.items() if value in health},
                    gpu_mode=dict(free.gpu_mode) if modes else {},
                    slot_domain=free.slot_domain,
                    gpu_domain=free.gpu_domain,
                    today_order=None if free.today_order is None else list(free.today_order),
                )
                for free in self.nodes
            ],
            self.labels,
        )

    def free(self) -> dict[str, int]:
        """Return the free amount of every placed label; ``nodes`` counts idle nodes."""

        totals = {
            "procs": sum(free.procs for free in self.nodes),
            "gpus": sum(free.gpus for free in self.nodes),
            "nodes": sum(free.idle for free in self.nodes),
            "mem": sum(free.mem or 0 for free in self.nodes),
        }
        return {label: value for label, value in totals.items() if label in self.labels}


def on_host(node: Node, hostname: str) -> bool:
    """Return whether an allocation node is the host named *hostname* (by the probe, full or short name).

    :param node: The node.
    :param hostname: The host name.
    :return: Whether it is that host.
    """

    return node.local or node.host == hostname or node.host.split(".")[0] == hostname.split(".")[0]


def _slot_domain(slot: str, domains: Sequence[Domain]) -> int | None:
    # The domain holding all of the slot's CPUs, or None.
    cpus = parse_cpulist(slot)
    return next((domain.index for domain in domains if cpus <= domain.cpus), None)


def _spread(slots: Sequence[str], keep: int, domains: Sequence[Domain]) -> tuple[str, ...]:
    # The first slots of each domain, as many per domain as the largest remainder over their slot counts gives, the
    # unlocalized ones last; in node order.
    located = [_slot_domain(slot, domains) for slot in slots]
    indices = sorted({domain for domain in located if domain is not None})
    counts = [located.count(domain) for domain in indices]
    localized = min(keep, sum(counts))
    quota: dict[int | None, int] = dict(zip(indices, apportion(localized, counts) if counts else [], strict=True))
    quota[None] = keep - localized
    kept: list[str] = []
    for slot, domain in zip(slots, located, strict=True):
        if quota[domain] > 0:
            kept.append(slot)
            quota[domain] -= 1
    return tuple(kept)


def _total(nodes: Sequence[Node], label: str) -> int:
    return len(nodes) if label == "nodes" else sum(getattr(node, label) or 0 for node in nodes)


def _memory_shares(
    plan: Sequence[tuple[_Free, int, int]], mem: int | None, denominator: int, *, by_gpus: bool = False
) -> list[int | None] | None:
    """Return proportional memory shares that fit each selected node."""

    if mem is None:
        empty_shares: list[int | None] = [None] * len(plan)
        return empty_shares
    if denominator <= 0:
        return None
    shares = [mem * (taken_gpus if by_gpus else taken_procs) // denominator for _, taken_procs, taken_gpus in plan]
    if any(share > (free.mem or 0) for (free, _, _), share in zip(plan, shares, strict=True)):
        return None
    remainder = mem - sum(shares)
    for index, (free, _, _) in enumerate(plan):
        room = (free.mem or 0) - shares[index]
        if room and remainder:
            shares[index] += 1
            remainder -= 1
    result: list[int | None] = list(shares)
    return None if remainder else result


def _whole_fallback(idle: Sequence[_Free], count: int, procs: int, gpus: int, mem: int | None) -> list[_Free] | None:
    """Find an exact whole-node combination after the ordered-window fast path."""

    # ponytail: this exact fallback is exponential for adversarial node mixes;
    # the ordered-window fast path keeps ordinary homogeneous allocations linear.
    suffix: list[tuple[int, int, int]] = [(0, 0, 0)] * (len(idle) + 1)
    for index in reversed(range(len(idle))):
        node = idle[index]
        old = suffix[index + 1]
        suffix[index] = (
            old[0] + node.procs,
            old[1] + node.gpus,
            old[2] + (node.mem or 0),
        )
    memo: set[tuple[int, int, int, int, int]] = set()
    stack: list[tuple[int, int, int, int, int, tuple[int, ...]]] = [(0, count, procs, gpus, mem or 0, ())]
    selected: tuple[int, ...] | None = None
    while stack:
        index, left, need_procs, need_gpus, need_mem, chosen = stack.pop()
        key = (index, left, max(0, need_procs), max(0, need_gpus), max(0, need_mem))
        if key in memo:
            continue
        memo.add(key)
        if left == 0:
            if need_procs <= 0 and need_gpus <= 0 and need_mem <= 0:
                selected = chosen
                break
            continue
        if len(idle) - index < left:
            continue
        available = suffix[index]
        if available[0] < need_procs or available[1] < need_gpus or available[2] < need_mem:
            continue
        if any(
            sum(sorted((getattr(item.node, label) or 0 for item in idle[index:]), reverse=True)[:left]) < need
            for label, need in (("procs", need_procs), ("gpus", need_gpus), ("mem", need_mem))
            if need
        ):
            continue
        node = idle[index]
        # Push the skip branch first so the preferred include-first order is
        # retained when the stack pops the next state.
        stack.append((index + 1, left, need_procs, need_gpus, need_mem, chosen))
        stack.append(
            (
                index + 1,
                left - 1,
                need_procs - node.procs,
                need_gpus - node.gpus,
                need_mem - (node.mem or 0),
                (*chosen, index),
            )
        )
    return None if selected is None else [idle[index] for index in selected]


def _plan(inventory: Inventory, requirement: Mapping[str, int]) -> list[tuple[_Free, NodeShare]] | None:
    """Choose one attempt's node shares without reserving them (see :func:`assign`)."""

    procs, gpus, count = (requirement.get(name, 0) for name in ("procs", "gpus", "nodes"))
    mem = requirement.get("mem") if "mem" in inventory.labels else None
    candidates = [free for free in inventory.nodes if not free.whole]
    if gpu_share := requirement.get("gpu_share", 0):
        # One GPU of a sharing node, with all of the attempt's procs and mem on that node.
        for free in candidates:
            if free.procs < procs or (mem is not None and (free.mem or 0) < mem):
                continue
            if (gpu := free.share_gpu(gpu_share)) is not None:
                slots: tuple[str, ...] | None = None if free.cpu_slots is None else tuple(free.cpu_slots[:procs])
                if free.slot_domain:
                    if free.today_order is not None:
                        gpu = free.substitute_share(gpu, gpu_share, procs)
                    slots = free.local_slots(procs, (gpu,))
                return [(free, NodeShare(free.node.host, procs, mem, 0, (gpu,), slots, False, gpu_share))]
        return None
    if count >= 1:
        idle = sorted(
            (free for free in candidates if free.idle and free.node_refusal() is None),
            key=lambda free: (free.node.procs, free.node.gpus, free.node.mem or 0),
        )
        for start in range(len(idle) - count + 1):
            chosen = idle[start : start + count]
            if (
                sum(free.procs for free in chosen) >= procs
                and sum(free.gpus for free in chosen) >= gpus
                and (mem is None or sum(free.mem or 0 for free in chosen) >= mem)
            ):
                kept = {id(free) for free in chosen}
                chosen = [free for free in inventory.nodes if id(free) in kept]
                return [(free, free.share(free.procs, free.gpus, free.mem, whole=True)) for free in chosen]
        fallback_chosen = _whole_fallback(idle, count, procs, gpus, mem)
        if fallback_chosen is None:
            return None
        return [(free, free.share(free.procs, free.gpus, free.mem, whole=True)) for free in fallback_chosen]
    if procs == gpus == 0 and not mem:
        if not candidates:
            return None
        best = max(candidates, key=lambda free: free.procs)
        return [(best, best.share(0, 0, mem))]
    # The GPUs each node may give a placement now (all its free ones unless sharing or modes keep some).
    usable = [free.whole_gpus() for free in candidates]
    fitting = [
        free
        for free, free_gpus in zip(candidates, usable, strict=True)
        if free.procs >= procs and free_gpus >= gpus and (mem is None or (free.mem or 0) >= mem)
    ]
    if fitting:
        best = min(fitting, key=lambda free: free.procs)
        return [(best, best.share(procs, gpus, mem))]
    if procs == gpus == 0:
        # ponytail: mem alone never spills over nodes; an attempt that needs it
        # should declare the procs that come with the memory.
        return None
    need = procs or gpus
    limits = [free.procs if procs else free_gpus for free, free_gpus in zip(candidates, usable, strict=True)]
    caps = [
        limit if not mem else min(limit, (free.mem or 0) * need // mem)
        for free, limit in zip(candidates, limits, strict=True)
    ]
    eligible = [index for index, cap in enumerate(caps) if cap >= 1]
    taken_procs, taken_gpus = [0] * len(candidates), [0] * len(candidates)
    left = gpus if procs else 0
    if left:
        gpu_nodes = [index for index in eligible if usable[index]]
        for index in sorted(gpu_nodes, key=lambda index: (-usable[index], -caps[index])):
            if not left:
                break
            taken_gpus[index] = min(usable[index], left)
            taken_procs[index] = 1
            left -= taken_gpus[index]
    filled = taken_procs if procs else taken_gpus
    if left or sum(filled) > need:
        return None
    left = need - sum(filled)
    for index in sorted(eligible, key=lambda index: filled[index] - caps[index]):
        more = min(caps[index] - filled[index], left)
        filled[index] += more
        left -= more
    if left:
        return None
    plan = [
        (free, used_procs, used_gpus)
        for free, used_procs, used_gpus in zip(candidates, taken_procs, taken_gpus, strict=True)
        if used_procs or used_gpus
    ]
    shares = _memory_shares(plan, mem, need, by_gpus=not procs)
    if shares is None:  # cannot happen: every share fits rounded up
        return None
    return [
        (free, free.share(used_procs, used_gpus, share))
        for (free, used_procs, used_gpus), share in zip(plan, shares, strict=True)
    ]


def assign(inventory: Inventory, requirement: Mapping[str, int]) -> Placement | None:
    """Reserve one attempt's place in the inventory.

    ``nodes=N`` takes N idle nodes whole, the smallest that together hold the
    ``procs``, ``gpus`` and ``mem``. Otherwise the attempt goes on the one node
    with the fewest free ``procs`` that holds it all, else it spills: when it
    needs ``gpus`` (and ``procs``), the nodes with the most free ``gpus`` are
    taken first with one processor slot each, then the remaining ``procs`` are
    filled from the largest remaining per-node capacity, a node's capacity
    being its free ``procs`` limited so that its proportional ``mem`` share,
    rounded up, fits its free memory (``gpus`` stand in for ``procs`` when it
    needs none). ``mem`` is split in proportion to what each node takes. This
    prefers few nodes without guaranteeing the fewest, and finds a placement
    whenever one exists under that rule. An attempt needing none of them gets
    no ``procs`` on the node with the most free ones. ``mem`` counts only when
    the inventory places it. A ``gpu_share`` goes with all ``procs`` and ``mem``
    on one GPU of a node that shares GPUs: the shared GPU with the least room
    that holds it, else an idle one whose MPS daemon runs, else an idle one kept
    for shared use, else the first idle one. On a node with locality the slots
    are taken near the GPUs, and the GPUs (except whole-node ones) may be
    swapped for free, idle ones in the same state nearer free slots; for an
    algorithm that never names slot or GPU identities, admission is the same.

    :param inventory: The inventory, changed only when the attempt is placed.
    :param requirement: The attempt's effective requirement; other labels are ignored.
    :return: The placement, or ``None`` when the attempt does not fit now.
    """

    shares = _plan(inventory, requirement)
    if shares is None:
        return None
    for free, share in shares:
        if free.today_order is not None and not share.whole and share.gpu_ids:
            free.trade(free.today_gpus(share), share.gpu_ids)
        free.reserve(share)
    return Placement(tuple(share for _, share in shares), gpu_variable(shares))


def gpu_variable(shares: Sequence[tuple[_Free, NodeShare]]) -> str | None:
    """Return the GPU visibility variable of planned shares: their first node's that gives GPUs or a GPU share.

    :param shares: The planned node shares.
    :return: The variable, or ``None``.
    """

    return next(
        (
            free.node.gpu_variable
            for free, share in shares
            if (share.gpus or share.gpu_share) and free.node.gpu_variable
        ),
        None,
    )


def validate_placement(inventory: Inventory, requirement: Mapping[str, int], placement: Placement) -> str | None:
    """Check an explicit placement against a requirement and the inventory, before :func:`reserve_exact`.

    Shapes no reservation could ever satisfy raise: no share, an unknown or repeated host, negative counts or
    counts beyond the node, identities (``cpu_slots``, ``gpu_ids``) given although the node does not know them
    or missing although it does, not matching the counts, repeated or not the node's, ``mem`` given where the
    attempt's memory is not placed (the inventory places it only when every node knows its memory) or missing
    where it is, whole shares that are not the node's full ``procs``, ``gpus`` and ``mem`` or whose number is
    not the requirement's ``nodes``, GPUs on a node without processor slots when the requirement has ``procs``,
    and totals that differ from the requirement (whole shares: that fall short of it). A ``gpu_share``
    requirement takes exactly one non-whole share with that ``gpu_share``, no ``gpus`` and one GPU id the node
    shares, on a node that shares GPUs; a share without that requirement raises too. Resources that are taken
    now, and GPUs whose mode or health refuses the placement, are reported instead.

    :param inventory: The inventory.
    :param requirement: The attempt's effective requirement.
    :param placement: The placement.
    :return: Why it cannot be reserved now, or ``None`` when it can.
    :raises ValueError: If the placement does not match the requirement or the nodes.
    """

    by_host = {free.node.host: free for free in inventory.nodes}
    procs, gpus, count = (requirement.get(name, 0) for name in ("procs", "gpus", "nodes"))
    mem = requirement.get("mem") if "mem" in inventory.labels else None
    gpu_share = requirement.get("gpu_share", 0)
    shares = placement.nodes
    hosts = [share.host for share in shares]
    if not shares:
        raise ValueError("a binding needs at least one node share")
    if len(set(hosts)) != len(hosts):
        raise ValueError(f"a binding names a host more than once: {', '.join(hosts)}")
    if sum(share.whole for share in shares) != count or (count and len(shares) != count):
        raise ValueError(f"a requirement of nodes={count} takes exactly {count} whole node shares and no others")
    if (gpu_share or any(share.gpu_share for share in shares)) and (
        len(shares) != 1 or shares[0].whole or shares[0].gpus or shares[0].gpu_share != gpu_share
    ):
        raise ValueError(
            f"a requirement of gpu_share={gpu_share} takes exactly one node share of gpu_share={gpu_share}, "
            "not whole, with gpus=0"
        )
    problems: list[str] = []
    for share in shares:
        free = by_host.get(share.host)
        if free is None:
            raise ValueError(f"unknown host {share.host!r}")
        node, host = free.node, share.host
        if min(share.procs, share.gpus, share.mem or 0) < 0:
            raise ValueError(f"{host}: negative counts")
        if not share.whole and (share.mem is None) != (mem is None):
            raise ValueError(f"{host}: mem is given exactly when the attempt's mem is placed on the nodes")
        if share.procs > node.procs or share.gpus > node.gpus or (share.mem or 0) > (node.mem or 0):
            raise ValueError(f"{host}: more than the node has")
        if share.whole and (share.procs, share.gpus, share.mem) != (node.procs, node.gpus, node.mem):
            raise ValueError(f"{host}: a whole share takes the node's full procs, gpus and mem")
        if procs and share.gpus and not share.procs:
            raise ValueError(f"{host}: GPUs go only on nodes that also get processor slots")
        checks = [("cpu_slots", share.cpu_slots, node.cpu_slots, share.procs, free.cpu_slots)]
        if gpu_share:
            # One GPU the node shares, checked by its share use, never as a free whole GPU.
            shared = share.gpu_ids
            if shared is None or len(shared) != 1 or not free.shares_gpus or shared[0] not in (node.gpu_ids or ()):
                raise ValueError(f"{host}: a GPU share takes one GPU id of a node that shares GPUs")
            if (refusal := free.share_refusal(shared[0], gpu_share)) is not None:
                problems.append(f"{host}: GPU {shared[0]} {refusal}")
        else:
            checks.append(("gpu_ids", share.gpu_ids, node.gpu_ids, share.gpus, free.gpu_ids))
        for label, ids, known, wanted, available in checks:
            if (ids is None) != (known is None):
                raise ValueError(f"{host}: {label} are given exactly when the node knows them")
            if ids is None or known is None or available is None:
                continue
            if len(ids) != wanted or len(set(ids)) != len(ids) or not set(ids) <= set(known):
                raise ValueError(f"{host}: {label} must be {wanted} distinct ones of the node's")
            if taken := [item for item in ids if item not in available]:
                problems.append(f"{host}: {label} {', '.join(taken)} are taken")
            if label == "gpu_ids" and not share.whole:
                refused = [(gpu, free.whole_refusal(gpu)) for gpu in ids if gpu in available]
                problems += [f"{host}: GPU {gpu} {refusal}" for gpu, refusal in refused if refusal is not None]
                if ids and free.step_exclusive and (free.share_used or free.daemons):
                    problems.append(f"{host} holds GPU shares or MPS daemons, which its scheduler steps cannot see")
        if share.whole and not free.idle:
            problems.append(f"{host} is not idle")
        elif share.whole and (refusal := free.node_refusal()) is not None:
            problems.append(f"{host} {refusal}")
        elif not share.whole and (
            free.whole or share.procs > free.procs or share.gpus > free.gpus or (share.mem or 0) > (free.mem or 0)
        ):
            problems.append(f"{host} has not that much free")
    totals = (
        sum(share.procs for share in shares),
        sum(share.gpus for share in shares),
        sum(share.mem or 0 for share in shares),
    )
    needed = (procs, gpus, mem or 0)
    if any(total < need for total, need in zip(totals, needed, strict=True)) or (not count and totals != needed):
        raise ValueError(
            f"the shares total procs={totals[0]}, gpus={totals[1]}, mem={totals[2]}; the requirement is "
            f"procs={procs}, gpus={gpus}, mem={mem or 0}" + (" at least" if count else "")
        )
    return "; ".join(problems) or None


def reserve_exact(inventory: Inventory, placement: Placement) -> None:
    """Reserve a placement :func:`validate_placement` accepted, by the slots and ids it names.

    An explicit binding (``default_binding``, ``start(binding=)``) names its own identities: it is outside the
    locality admission guarantee and leaves today's GPU order as it is.

    :param inventory: The inventory.
    :param placement: The placement.
    """

    by_host = {free.node.host: free for free in inventory.nodes}
    for share in placement.nodes:
        by_host[share.host].reserve(share)


def swap_slots(inventory: Inventory, share: NodeShare, cpus: frozenset[int]) -> NodeShare:
    """Move one reserved share to the CPU slots that make up *cpus*, freeing those it no longer uses.

    :param inventory: The inventory the share is reserved in.
    :param share: The share, on a node that knows its slots.
    :param cpus: The CPUs: exactly a union of as many whole slots as the share holds, each its own or free.
    :return: The share with the new slots.
    :raises ValueError: If *cpus* is not such a union.
    """

    free = next(free for free in inventory.nodes if free.node.host == share.host)
    assert free.node.cpu_slots is not None and free.cpu_slots is not None and share.cpu_slots is not None
    usable = set(share.cpu_slots) | set(free.cpu_slots)
    slots = tuple(slot for slot in free.node.cpu_slots if slot in usable and parse_cpulist(slot) <= cpus)
    if len(slots) != len(share.cpu_slots) or set[int]().union(*(parse_cpulist(slot) for slot in slots)) != cpus:
        raise ValueError(
            f"CPUs {format_cpulist(cpus)} are not a union of {len(share.cpu_slots)} whole CPU slots of {share.host} "
            "that are the attempt's own or free"
        )
    free.cpu_slots = _restore(free.node.cpu_slots, free.cpu_slots, share.cpu_slots)
    assert free.cpu_slots is not None
    for slot in slots:
        free.cpu_slots.remove(slot)
    return replace(share, cpu_slots=slots)


def _restore(
    base: tuple[str, ...] | None, free: list[str] | None, returned: tuple[str, ...] | None
) -> list[str] | None:
    """Merge returned slots or ids back into the free ones, in the node's own order."""

    if base is None:
        return None
    pool = Counter(free or ()) + Counter(returned or ())
    restored: list[str] = []
    for item in base:
        if pool[item] > 0:
            restored.append(item)
            pool[item] -= 1
    return restored


def release(inventory: Inventory, placement: Placement) -> None:
    """Return everything :func:`assign` reserved for one placement.

    :param inventory: The inventory the placement was assigned from.
    :param placement: The placement to return.
    """

    by_host = {free.node.host: free for free in inventory.nodes}
    for share in placement.nodes:
        free = by_host[share.host]
        free.holders -= 1
        if share.whole:
            free.whole = False
        free.procs += share.procs
        if free.mem is not None and share.mem is not None:
            free.mem += share.mem
        free.cpu_slots = _restore(free.node.cpu_slots, free.cpu_slots, share.cpu_slots)
        if share.gpu_share:
            assert share.gpu_ids is not None
            gpu = share.gpu_ids[0]
            free.share_used[gpu] -= share.gpu_share
            if free.share_used[gpu]:
                continue
            # Its last share ended (every share is at least 1%): the GPU is free again, whole or shared.
            del free.share_used[gpu]
            free.gpus += 1
        else:
            free.gpus += share.gpus
            if share.gpus and not share.whole:
                free.whole_gpu_holders -= 1
        free.gpu_ids = _restore(free.node.gpu_ids, free.gpu_ids, share.gpu_ids)


def release_processors(inventory: Inventory, share: NodeShare) -> None:
    """Return the processor slots of one reserved, non-whole share; the rest of it stays reserved.

    :param inventory: The inventory the share is reserved in.
    :param share: The share.
    """

    free = next(free for free in inventory.nodes if free.node.host == share.host)
    free.procs += share.procs
    free.cpu_slots = _restore(free.node.cpu_slots, free.cpu_slots, share.cpu_slots)


def reserve_processors(inventory: Inventory, share: NodeShare) -> bool:
    """Reserve again the processor slots of a share :func:`release_processors` returned, by the slots it names.

    :param inventory: The inventory.
    :param share: The share (its other resources are still reserved).
    :return: Whether they were free and are reserved now.
    """

    free = next(free for free in inventory.nodes if free.node.host == share.host)
    slots = share.cpu_slots or ()
    if free.whole or share.procs > free.procs or (free.cpu_slots is not None and not set(slots) <= set(free.cpu_slots)):
        return False
    free.procs -= share.procs
    if free.cpu_slots is not None:
        for slot in slots:
            free.cpu_slots.remove(slot)
    return True


def can_assign(inventory: Inventory, requirement: Mapping[str, int]) -> bool:
    """Return whether :func:`assign` would place *requirement* now, without reserving it."""

    return _plan(inventory, requirement) is not None


def fits(
    inventory: Inventory, requirement: Mapping[str, int], *, health: Collection[GpuHealth] = (), modes: bool = False
) -> bool:
    """Return whether *requirement* fits the inventory once nothing else is running, on clean nodes (no GPU modes,
    health or MPS daemons) but for the GPU *health* values kept and, with *modes*, the GPU modes."""

    return _plan(inventory.empty(health=health, modes=modes), requirement) is not None


def nodefile_lines(placement: Placement) -> list[str]:
    """Return one host line per processor slot in a placement.

    :param placement: The placement.
    :return: The host lines, without line ends.
    """

    return [share.host for share in placement.nodes for _ in range(share.procs)]


def describe(placement: Placement, inventory: Inventory | None = None) -> list[dict[str, Any]]:
    """Return the context ``binding.nodes`` of a placement, omitting unknown members.

    On a node of *inventory* that places by locality, each share also lists the NUMA domain of each of its
    ``cpus`` (``cpu_domains``) and, with GPU ids, of each of its ``gpu_ids`` (``gpu_domains``): a domain index,
    or ``None`` where unlocalized.

    :param placement: The placement.
    :param inventory: The inventory it was placed in, or ``None`` to list no domains.
    :return: One member mapping per share.
    """

    local = {} if inventory is None else {free.node.host: free for free in inventory.nodes if free.slot_domain}
    nodes: list[dict[str, Any]] = []
    for share in placement.nodes:
        item: dict[str, Any] = {"host": share.host, "procs": share.procs, "gpus": share.gpus}
        if share.gpu_share:
            item["gpu_share"] = share.gpu_share
        if share.mem is not None:
            item["mem"] = share.mem
        if share.gpu_ids is not None:
            item["gpu_ids"] = list(share.gpu_ids)
        if share.cpu_slots is not None:
            item["cpus"] = list(share.cpu_slots)
        if (free := local.get(share.host)) is not None:
            item["cpu_domains"] = [free.slot_domain.get(slot) for slot in share.cpu_slots or ()]
            if share.gpu_ids is not None:
                item["gpu_domains"] = [free.gpu_domain.get(gpu) for gpu in share.gpu_ids]
        nodes.append(item)
    return nodes


def _cpulist_size(cpulist: str) -> int:
    size = 0
    for item in cpulist.split(","):
        first, _, last = item.partition("-")
        size += int(last or first) - int(first) + 1
    return size


def render_launch(
    placement: Placement,
    *,
    kind: str,
    template: str | None,
    nodefile: str,
    gpus_present: bool = False,
    cpus_per_proc: int = 1,
    mem: int | None = None,
    mpi: str | None = None,
    static_arguments: Sequence[str] = (),
    launch_arguments: Sequence[str] = (),
) -> list[str] | None:
    """Return the launch prefix a runner puts before its parallel command.

    A *template* (the ``manager.launch_template`` setting) is split like a shell
    word list and ``{procs}``, ``{nodes}``, ``{hosts}``, ``{nodefile}``,
    ``{gpus}``, ``{mem}`` (MB on the first node, or empty) and
    ``{cpus_per_proc}`` are substituted in each word; other braces stay as
    written. A word that is exactly ``{launch_arguments}`` becomes the
    *static_arguments* followed by the *launch_arguments* (zero or more words);
    without that word the *launch_arguments* are appended, and
    *static_arguments* are refused. Without a template, the allocation scheduler
    supplies its default step arguments from the placement and normalized
    allocation metadata, with *mpi* as the step's MPI plugin, followed by the
    *static_arguments* and then the *launch_arguments*; the template owns its
    argv, so *mpi* is ignored with one.

    :param placement: The attempt's placement.
    :param kind: The allocation kind.
    :param template: The launch template, or ``None``.
    :param nodefile: The path of the attempt's nodefile.
    :param gpus_present: Whether the allocation has GPUs.
    :param cpus_per_proc: The allocation's normalized CPUs per processor slot.
    :param mem: The attempt's ``mem`` requirement, the step memory when the
        shares carry none because the inventory does not place memory.
    :param mpi: The ``manager.launch_mpi`` plugin of the default step, or ``None``.
    :param static_arguments: The ``manager.launch_arguments`` words.
    :param launch_arguments: Further launch arguments the scheduling algorithm chose.
    :return: The prefix, or ``None`` when no default scheduler step applies.
    :raises ValueError: If the template is invalid or has no ``{launch_arguments}`` word for non-empty
        *static_arguments*, or the scheduler cannot launch the placement.
    """

    shares = placement.nodes
    hosts = ",".join(share.host for share in shares)
    gpus = sum(share.gpus for share in shares)
    if template is not None:
        slots = shares[0].cpu_slots
        values = {
            "procs": str(sum(share.procs for share in shares)),
            "nodes": str(len(shares)),
            "hosts": hosts,
            "nodefile": nodefile,
            "gpus": str(gpus),
            "mem": "" if shares[0].mem is None else str(shares[0].mem),
            "cpus_per_proc": str(_cpulist_size(slots[0]) if slots else cpus_per_proc),
        }

        def substitute(match: re.Match[str]) -> str:
            if match.group(1) not in values:
                raise ValueError(f"unknown launch template placeholder {match.group(0)}")
            return values[match.group(1)]

        words: list[str] = []
        placed = False
        for token in shlex.split(template):
            if token == _ARGUMENTS:
                words.extend((*static_arguments, *launch_arguments))
                placed = True
            elif _ARGUMENTS in token:
                raise ValueError(f"the launch template placeholder {_ARGUMENTS} must be a word of its own")
            else:
                words.append(_PLACEHOLDER.sub(substitute, token))
        if placed:
            return words
        if static_arguments:
            raise ValueError("manager.launch_arguments needs a {launch_arguments} word in manager.launch_template")
        return [*words, *launch_arguments]
    scheduler = scheduler_for(kind)
    if scheduler is None:
        return None
    argv = scheduler.step_argv(
        placement, nodefile=nodefile, gpus_present=gpus_present, cpus_per_proc=cpus_per_proc, mem=mem, mpi=mpi
    )
    return None if argv is None else [*argv, *static_arguments, *launch_arguments]

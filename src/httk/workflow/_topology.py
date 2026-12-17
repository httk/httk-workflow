"""The NUMA domains of the manager's host and the domain of each of its GPUs.

A domain is a NUMA node with at least one CPU in the manager's affinity; CPU-less nodes (GPU memory, CXL) are
not domains. Discovery reads sysfs (and, for GPUs whose host NUMA id is unknown, ``/proc/driver/nvidia``) once
at manager start. The roots are module constants, read at call time, so tests point them at fake trees.
"""

import logging
import os
import re
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from ._allocation import Node, parse_cpulist

_LOGGER = logging.getLogger(__name__)

#: The sysfs directory of the host's NUMA nodes.
NODE_ROOT = Path("/sys/devices/system/node")
#: The NVIDIA driver's per-GPU directories, named by PCI address.
PROC_GPUS = Path("/proc/driver/nvidia/gpus")
#: The sysfs directory of PCI devices, named by PCI address.
PCI_ROOT = Path("/sys/bus/pci/devices")
_NODE = re.compile(r"node([0-9]+)")


@dataclass(frozen=True)
class Domain:
    """One NUMA domain of the manager's host.

    :param index: The NUMA node number.
    :param cpus: All of its CPUs (its full ``cpulist``, also those outside the manager's affinity).
    :param mem: Its physical memory in MiB, or ``None`` when unknown.
    """

    index: int
    cpus: frozenset[int]
    mem: int | None


def _cpus(path: Path) -> set[int] | None:
    # A cpulist file's CPUs (empty for an empty file), or None when it is unreadable or malformed.
    try:
        text = path.read_text(encoding="ascii").strip()
        return parse_cpulist(text) if text else set()
    except (OSError, UnicodeDecodeError, ValueError):
        return None


def _memory(directory: Path, index: int, key: str = "MemTotal") -> int | None:
    try:
        text = (directory / "meminfo").read_text(encoding="ascii")
    except (OSError, UnicodeDecodeError):
        return None
    found = re.search(rf"^Node {index} {key}:\s+([0-9]+) kB$", text, re.MULTILINE)
    return None if found is None else int(found[1]) // 1024


def free_memory(index: int) -> int | None:
    """Return the kernel's ``MemFree`` of one NUMA node now, which excludes reclaimable page cache.

    :param index: The NUMA node number.
    :return: The free memory in MiB, or ``None`` when unreadable.
    """

    return _memory(NODE_ROOT / f"node{index}", index, "MemFree")


def numa_domains(affinity: Collection[int]) -> tuple[Domain, ...]:
    """Return the NUMA domains of this host that hold the CPUs of *affinity*, in node order.

    :param affinity: The manager's CPU affinity.
    :return: The domains, or ``()`` when fewer than two hold a CPU of *affinity*, when they overlap, or when they
        do not cover *affinity* (the reason is logged at debug level).
    """

    found = _partition(affinity)
    return found if isinstance(found, tuple) else ()


def _partition(affinity: Collection[int]) -> tuple[Domain, ...] | str | None:
    # The domains; None when fewer than two hold a CPU of the affinity (nothing to report); else why they do not
    # partition it.
    try:
        found = sorted(
            (int(match[1]), entry) for entry in NODE_ROOT.iterdir() if (match := _NODE.fullmatch(entry.name))
        )
    except OSError as exc:
        _LOGGER.debug("no NUMA topology: %s cannot be listed: %s", NODE_ROOT, exc)
        return None
    wanted = set(affinity)
    domains: list[Domain] = []
    for index, directory in found:
        cpus = _cpus(directory / "cpulist")
        if cpus is None:
            _LOGGER.debug("NUMA node %d skipped: its cpulist is unreadable or malformed", index)
        elif cpus & wanted:
            domains.append(Domain(index, frozenset(cpus), _memory(directory, index)))
    covered = set[int]().union(*(domain.cpus for domain in domains))
    if len(domains) < 2:
        _LOGGER.debug("no NUMA topology: %d NUMA domain(s) with CPUs of the manager's affinity", len(domains))
        return None
    if sum(len(domain.cpus) for domain in domains) != len(covered):
        reason = "the NUMA domains overlap"
    elif not wanted <= covered:
        reason = "the NUMA domains do not cover the manager's affinity"
    else:
        return tuple(domains)
    _LOGGER.debug("no NUMA topology: %s", reason)
    return reason


def _read(path: Path) -> str | None:
    try:
        return path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None


def _pci_domain(uuid: str, domains: Sequence[Domain]) -> int | None:
    # The domain of the GPU with this UUID by its PCI device: its numa_node when known, else its local_cpulist when
    # that lies within exactly one domain.
    try:
        entries = sorted(PROC_GPUS.iterdir())
    except OSError:
        return None
    address = next(
        (
            entry.name
            for entry in entries
            if any(
                key.strip() == "GPU UUID" and value.strip() == uuid
                for key, _, value in (line.partition(":") for line in (_read(entry / "information") or "").splitlines())
            )
        ),
        None,
    )
    if address is None:
        return None
    device = PCI_ROOT / address
    node = (_read(device / "numa_node") or "").strip()
    if re.fullmatch(r"[0-9]+", node):
        return int(node) if any(domain.index == int(node) for domain in domains) else None
    # -1, unreadable or empty: the CPUs local to the device.
    cpus = _cpus(device / "local_cpulist")
    within = [domain.index for domain in domains if cpus and cpus <= domain.cpus]
    return within[0] if len(within) == 1 else None


def gpu_domains(uuid_numa: Mapping[str, tuple[str, int]], domains: Sequence[Domain]) -> dict[str, int | None]:
    """Return the domain of each GPU, by its host NUMA id or else by its PCI device.

    :param uuid_numa: ``{gpu_id: (uuid, host NUMA id)}`` as the UUID probe printed them (``-1`` when unknown).
    :param domains: The host's domains (:func:`numa_domains`).
    :return: ``{gpu_id: domain index}``, ``None`` for a GPU whose domain is not known.
    """

    indices = {domain.index for domain in domains}
    return {gpu: numa if numa in indices else _pci_domain(uuid, domains) for gpu, (uuid, numa) in uuid_numa.items()}


#: The manager's host, its domains, and the domain of each of its GPU ids (``None`` when not known).
type Topology = tuple[str, tuple[Domain, ...], dict[str, int | None]]


def local_topology(node: Node | str, probe: Callable[[], Mapping[str, tuple[str, int]] | str]) -> Topology | str | None:
    """Return the topology of the manager's own node, why it has none, or ``None`` when this host has fewer than
    two NUMA domains (nothing to report).

    The host needs two or more domains that partition this process's affinity (:func:`numa_domains`), and the
    node's CPU slots must all have the same width. CUDA device ids (not MIG) are placed by the UUID probe and
    :func:`gpu_domains`; other GPUs, and every GPU when the probe fails, have no domain.

    :param node: The allocation's node on this host, or why there is none.
    :param probe: Runs (or recalls) the UUID probe for the node's GPU ids; called only for CUDA ids.
    :return: ``(host, domains, {gpu_id: domain index or None})``, the reason the node has no topology, or
        ``None``.
    """

    try:
        affinity = os.sched_getaffinity(0)
    except AttributeError:
        return None  # no affinity on this platform: nothing to place by locality
    except OSError:
        return "the manager's CPU affinity is unknown"
    domains = _partition(affinity)
    if domains is None:
        return None
    if isinstance(domains, str):
        return "this host's NUMA nodes do not partition the manager's CPUs"
    if isinstance(node, str):
        return node
    try:
        widths = {len(parse_cpulist(slot)) for slot in node.cpu_slots or ()}
    except ValueError:
        widths = set()
    if len(widths) != 1:
        return "the CPU slots of the node on this host are unknown or differ in width"
    ids = node.gpu_ids or ()
    cuda = node.gpu_variable == "CUDA_VISIBLE_DEVICES" and not any(gpu.startswith("MIG-") for gpu in ids)
    found = probe() if ids and cuda else None
    located = gpu_domains(found, domains) if isinstance(found, Mapping) else {}
    return node.host, domains, {gpu: located.get(gpu) for gpu in ids}

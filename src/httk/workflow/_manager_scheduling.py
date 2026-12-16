"""Private scheduling decisions used by :mod:`httk.workflow.manager`: eligibility, resources and the census."""

import functools
import logging
import os
import time
from collections import Counter
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from httk.core.requirements import parse_requirements, unmet_requirements

from . import _kernel
from ._durations import TIME_RESOURCES
from ._job import JobDefinition
from ._manager_binding import INVENTORY_LABELS, Inventory, can_assign, fits
from ._state import StateDoc, read_state_unowned
from .errors import FormatError
from .scheduling import GpuHealth

if TYPE_CHECKING:
    from .manager import TaskManager, WorkCensus


#: Why a job is not this manager's work: ``(kind, name)``, the :class:`~httk.workflow.manager.WorkCensus` keys.
type Blocker = tuple[str, str]
#: Files changed this recently (ns) are not memoized: an edit within one timestamp tick would keep their identity.
_RACY_NS = 1_000_000_000
#: What the claim pass read of a ready job, by job directory: the identity of the files read, then the reading.
type ReadyMemo = dict[Path, tuple[tuple[tuple[int, ...] | None, ...], JobDefinition, StateDoc | None]]


@functools.cache
def unmet_job_requirements(requires: tuple[str, ...]) -> tuple[str, ...]:
    """Return which of a workflow's ``requires`` this process's environment does not meet.

    Memoized for the process lifetime: installed distributions do not change
    under a running manager, and one campaign repeats one requirement tuple.

    :param requires: The requirement strings.
    :return: The unmet ones.
    """

    return unmet_requirements(parse_requirements(list(requires), "requires")) if requires else ()


def current_step(job: JobDefinition, doc: StateDoc | None) -> str:
    """Return the step the job's next attempt runs: its activation's, or the initial step before any.

    :param job: The job.
    :param doc: Its ``state.json``, or ``None`` before the first claim.
    :return: The step name.
    """

    step = None if doc is None or doc.activation is None else doc.activation.get("step")
    return step if isinstance(step, str) else job.initial_step


def effective_workflow(job: JobDefinition, doc: StateDoc | None) -> tuple[str, str]:
    """Return the installed workflow the job runs: ``state.json``'s ``workflow_override``, else ``job.json``'s.

    Every place that runs a job resolves its installation through this; ``job.json`` keeps the declared one.

    :param job: The job.
    :param doc: Its ``state.json``, or ``None`` before the first claim.
    :return: The workflow's ``(id, name)``.
    """

    override = None if doc is None else doc.workflow_override
    if override is None:
        return job.workflow_id, job.workflow_name
    return str(override["id"]), str(override["name"])


def bound_workflows(job: JobDefinition) -> tuple[str, ...]:
    """Return the installed ids the job depends on beside its workflow's own calls.

    Those are the workflows its call slot bindings name and, for a job that embeds its workflow (which no store
    installation records), the fixed calls ``job.json``'s ``embedded`` member froze.

    :param job: The job.
    :return: The ids, sorted and distinct.
    """

    bindings = (cast(Mapping[str, object], binding) for binding in (job.calls or {}).values())
    fixed = () if job.embedded is None else cast(Mapping[str, object], job.embedded["calls"]).values()
    return tuple(sorted({*(str(binding["workflow"]) for binding in bindings), *(str(callee) for callee in fixed)}))


def binding_problem(job: JobDefinition, workflow_id: str, record: Mapping[str, object]) -> str | None:
    """Return why the job's call slot bindings are not exactly the call slots of its workflow, or ``None``.

    A job arriving through the exchange was never bound by job creation, so the whole binding set is checked here.

    :param job: The job.
    :param workflow_id: The job's effective workflow id.
    :param record: That workflow's ``install.json`` record, or an embedded-workflow job's ``embedded`` member.
    :return: The problem, or ``None``.
    """

    recorded = record.get("slots")
    slots = sorted(recorded) if isinstance(recorded, Mapping) else []
    bound = sorted(job.calls or {})
    if bound == slots:
        return None
    return f"the job binds call slots {bound or 'none'}, but workflow {workflow_id} has call slots {slots or 'none'}"


def effective_requirement(
    job: JobDefinition,
    doc: StateDoc | None,
    capacity: Mapping[str, int],
    maximum_workers: int,
    *,
    whole_nodes: bool = False,
    keep_gpu_share: bool = True,
) -> dict[str, int]:
    """Return the resource requirement selected for the job's next attempt.

    Consumable resources resolve wholesale (the dynamic requirement an outcome
    declared, then the step's, then the job's) and gain this manager's fair
    share of ``procs`` and ``mem``; a mapping that names only time labels leaves
    that choice to the next level. The time labels resolve one label at a time
    through the same precedence. With *whole_nodes* (a manager placing on a node
    inventory), a requirement of ``nodes`` gets no fair share. A ``gpu_share``
    of 0 is no share and is left out; it never gets a fair share.

    :param job: The job.
    :param doc: Its ``state.json``, or ``None``.
    :param capacity: The manager's capacity.
    :param maximum_workers: The manager's worker count.
    :param whole_nodes: Whether nodes are given whole.
    :param keep_gpu_share: Whether a ``gpu_share`` is kept (``job debug`` treats it as absent).
    :return: The requirement.
    """

    levels = _levels(job, doc)
    selected = next(mapping for mapping in (*levels, {}) if not mapping or mapping.keys() - TIME_RESOURCES)
    requirement = consumable(selected)
    if not keep_gpu_share or requirement.get("gpu_share") == 0:
        requirement.pop("gpu_share", None)
    for name in ("procs", "mem"):
        if whole_nodes and requirement.get("nodes", 0) >= 1:
            break
        if name in capacity and name not in requirement:
            share = capacity[name] // maximum_workers
            if share == 0 and capacity[name] > 0:
                share = capacity[name]
            requirement[name] = share
    times: dict[str, int] = {}
    for name in sorted(TIME_RESOURCES):
        found = next((mapping[name] for mapping in levels if name in mapping), None)
        if found is not None:
            times[name] = found
    if "maxtime" in times and times.get("mintime", 0) > times["maxtime"]:
        times["mintime"] = times["maxtime"]
    return requirement | times


def _levels(job: JobDefinition, doc: StateDoc | None) -> list[Mapping[str, int]]:
    # The frozen JSON values below are validated resource mappings: names to integers.
    step = job.step_resources.get(current_step(job, doc))
    candidates: list[object] = [None if doc is None else doc.resources, step, job.resources]
    return [mapping for mapping in candidates if isinstance(mapping, Mapping)]


def consumable(requirement: Mapping[str, int]) -> dict[str, int]:
    """Return the part of *requirement* counted against manager capacity.

    :param requirement: A requirement.
    :return: Its non-time labels.
    """

    return {name: value for name, value in requirement.items() if name not in TIME_RESOURCES}


def unfit_resource(requirement: Mapping[str, int], capacity: Mapping[str, int]) -> str | None:
    """Return the first sorted consumable resource key that cannot fit the capacity (``gpu_share`` is placed, never
    counted).

    :param requirement: A requirement.
    :param capacity: A capacity.
    :return: The resource, or ``None``.
    """

    for name in sorted(consumable(requirement)):
        value = requirement[name]
        if name != "gpu_share" and (name not in capacity or capacity[name] <= 0 or value > capacity[name]):
            return name
    return None


def unplaceable_resource(manager: "TaskManager", requirement: Mapping[str, int]) -> str | None:
    """Return the first resource that keeps *requirement* from ever fitting this manager.

    Beyond :func:`unfit_resource`, a manager with a node inventory also needs the
    labels it places to fit its nodes; the first of ``nodes``, ``procs``, ``gpus``,
    ``mem`` whose addition makes them not fit is reported (a ``gpu_share`` is
    checked by :func:`gpu_sharing_blocker` first).

    :param manager: The manager.
    :param requirement: A requirement.
    :return: The resource, or ``None``.
    """

    missing = unfit_resource(requirement, manager.resources)
    inventory = manager._inventory
    if missing is not None or inventory is None:
        return missing
    labels = [name for name in INVENTORY_LABELS if name in requirement and name in inventory.labels]
    for index, label in enumerate(labels):
        if not fits(inventory, {name: requirement[name] for name in labels[: index + 1]}):
            return label
    return None


def available_resources(capacity: Mapping[str, int], running: Iterable[Any]) -> dict[str, int]:
    """Return capacity remaining after reservations of locally running attempts.

    A suspended attempt has released its ``procs``.

    :param capacity: The manager's capacity.
    :param running: The running attempts (each with ``resources`` and ``suspended``).
    :return: The remaining capacity.
    """

    available = dict(capacity)
    for attempt in running:
        for name, value in attempt.resources.items():
            if name in available and not (name == "procs" and attempt.suspended):
                available[name] = max(0, available[name] - value)
    return available


def time_left(manager: "TaskManager") -> float | None:
    """Return the seconds until the manager's drain start, negative once past, or ``None`` when unknown.

    :param manager: The manager.
    :return: The seconds left.
    """

    return None if manager.drain_start is None else manager.drain_start - time.time()


def assess(
    manager: "TaskManager", job: JobDefinition, doc: StateDoc | None
) -> tuple[dict[str, int] | None, Blocker | None]:
    """Decide whether this manager may run the job's next attempt, before claiming it (plan §7.7).

    The checks run in a fixed order, so a job this manager cannot run is
    attributed to exactly one blocker: pool, capability, the installed workflow
    and its call closure, the job's call slot bindings and theirs (``calls``), the installed manifest's ``requires``,
    an invalid stored ``gpu_share`` (``gpu_sharing``: ``invalid``), a ``gpu_share`` this manager cannot place
    (``gpu_sharing``, see :func:`gpu_sharing_blocker`), resources, GPU
    health that keeps a requirement fitting clean nodes from fitting now (``gpu_sharing``: ``unavailable`` or
    ``quarantined``), and ``mintime`` against the drain point.

    :param manager: The manager.
    :param job: The job.
    :param doc: Its ``state.json``, or ``None``.
    :return: ``(requirement, None)`` when eligible, otherwise ``(None, blocker)``.
    """

    if not manager.accept_any_pool and job.claim_pool not in manager.pools:
        return None, ("pool", job.claim_pool)
    if missing := job.required_capabilities - manager.capabilities:
        return None, ("capability", min(missing))
    workflow_id, _name = effective_workflow(job, doc)
    record: Mapping[str, object]
    if job.embedded is not None:
        # The job's own workflow/ is read only once the job is owned: here job.json's frozen settings alone.
        workflow_id, record = job.workflow_id, job.embedded
    else:
        installed, problem = manager._workflow(workflow_id)
        if installed is None:
            return None, ("calls", problem or f"workflow {workflow_id} is not installed")
        record = installed.record
    if (problem := binding_problem(job, workflow_id, record)) is not None:
        return None, ("calls", problem)
    for bound in bound_workflows(job):
        # Cached per workflow id: the facts about one installation, never the job-specific union.
        found, problem = manager._workflow(bound)
        if found is None:
            return None, ("calls", problem or f"workflow {bound} is not installed")
    requires = record.get("requires")
    unmet = unmet_job_requirements(tuple(str(item) for item in requires) if isinstance(requires, list | tuple) else ())
    if unmet:
        return None, ("requirements", unmet[0])
    requirement = effective_requirement(
        job,
        doc,
        manager.resources,
        manager.maximum_workers,
        whole_nodes=manager._inventory is not None,
        keep_gpu_share=not manager._debugging,
    )
    share = requirement.get("gpu_share", 0)
    if "gpu_share" in requirement and (
        # State.json resources are opaque: a stored share is checked here, before anything plans it.
        type(share) is not int or not 1 <= share <= 100 or requirement.get("gpus") or requirement.get("nodes")
    ):
        report_gpu_sharing(manager, "invalid")
        return None, ("gpu_sharing", "invalid")
    if share and (reason := gpu_sharing_blocker(manager, requirement)) is not None:
        report_gpu_sharing(manager, reason)
        return None, ("gpu_sharing", reason)
    if (resource := unplaceable_resource(manager, requirement)) is not None:
        return None, ("resources", resource)
    inventory = manager._inventory
    if inventory is not None and (reason := health_blocker(inventory, requirement)) is not None:
        report_gpu_sharing(manager, reason)
        return None, ("gpu_sharing", reason)
    left = time_left(manager)
    if left is not None and requirement.get("mintime", 0) > left:
        return None, ("time", "drain_point" if left <= 0 else "mintime")
    if share and manager._mps is not None and waits_for_room(manager, requirement):
        # A share job this manager could run waits for room: its MPS daemons are not idle.
        manager._mps.note_demand()
    return requirement, None


def gpu_sharing_blocker(manager: "TaskManager", requirement: Mapping[str, int]) -> str | None:
    """Return why this manager cannot place a ``gpu_share`` requirement, or ``None``.

    The reasons are ``off`` (``manager.gpu_sharing`` is off, or no node of the manager shares its GPUs),
    ``no_inventory``, ``confined`` (the effective ``manager.confine`` is ``bwrap``, as read this tick) and
    ``too_large`` (the share with its ``procs`` and ``mem`` does not fit the sharing node even when it is idle).

    :param manager: The manager.
    :param requirement: The requirement, with a positive ``gpu_share``.
    :return: The reason, or ``None``.
    """

    inventory = manager._inventory
    if manager._gpu_sharing == "off":
        return "off"
    if inventory is None:
        return "no_inventory"
    if not any(free.shares_gpus for free in inventory.nodes):
        return "off"
    if manager._attempts_confined:
        return "confined"
    return None if fits(inventory, requirement) else "too_large"


def health_blocker(inventory: Inventory, requirement: Mapping[str, int]) -> str | None:
    """Return why GPU health keeps a requirement that fits clean nodes from fitting the inventory, or ``None``.

    Both checks keep the GPU modes the scheduling algorithm set: a requirement that only the modes keep from fitting
    waits for the algorithm, not for GPU health (``None``), and one that the modes leave only unhealthy GPUs for is
    blocked by their health.

    :param inventory: The inventory.
    :param requirement: A requirement that fits its clean nodes.
    :return: ``quarantined`` when the quarantined GPUs alone keep it from fitting, ``unavailable`` when the GPUs
        unavailable for shares do too, or ``None``.
    """

    if not any(requirement.get(name, 0) > 0 for name in ("gpus", "nodes", "gpu_share")):
        # Health only affects GPUs, held whole, as a share or with a whole node.
        return None
    if not any(free.gpu_health for free in inventory.nodes):
        return None
    if any(free.gpu_mode for free in inventory.nodes) and not fits(inventory, requirement, modes=True):
        # Without modes it fits, as the caller checked: a plan is spent only when a mode is set.
        return None
    unhealthy: tuple[GpuHealth, ...] = ("unavailable", "quarantined")
    if fits(inventory, requirement, health=unhealthy, modes=True):
        return None
    return "unavailable" if fits(inventory, requirement, health=unhealthy[1:], modes=True) else "quarantined"


_SHARING_REASONS = {
    "invalid": "the job's stored resources carry an invalid gpu_share",
    "off": "GPU sharing is off (manager.gpu_sharing, or no node of this manager shares its GPUs)",
    "no_inventory": "GPU sharing is unavailable without a node inventory",
    "confined": "GPU sharing is unavailable to confined attempts (manager.confine=bwrap)",
    "too_large": "a GPU share with its procs and mem must fit on the node that shares GPUs",
    "unavailable": "GPUs this needs are unavailable for GPU shares",
    "quarantined": "GPUs this needs are quarantined",
}


def report_gpu_sharing(manager: "TaskManager", reason: str) -> None:
    """Report a ``gpu_sharing`` blocker reason, loudly once per reason.

    :param manager: The manager.
    :param reason: The reason.
    """

    manager._report_anomaly(
        f"gpu_sharing:{reason}",
        f"not starting jobs that need GPU sharing or healthy GPUs: {_SHARING_REASONS[reason]}",
        manager._event("gpu_sharing_blocked", reason=reason),
        level=logging.WARNING,
    )


def read_ready(manager: "TaskManager", ref: _kernel.JobRef) -> tuple[JobDefinition, StateDoc | None] | None:
    """Read an unowned job's ``job.json`` and ``state.json`` before claiming it; the reads are hints.

    :param manager: The manager.
    :param ref: The job reference.
    :return: The job and its state, or ``None`` for a job this manager may not or cannot read.
    """

    if not manager._owns(ref.path):
        return None
    try:
        job = JobDefinition.from_path(ref.path / "job.json")
    except FormatError as exc:
        if ref.path.exists():
            manager._report_anomaly(
                f"ready:{ref.job_key}", f"skipping ready job {ref.job_key}: {exc}", {"event": "job_unusable"}
            )
        return None
    # A damaged state.json is claimed anyway: reconcile fails the job with protocol_error.
    doc, _damaged = read_state_unowned(ref.path / "state.json")
    return job, doc


def read_ready_memoized(
    manager: "TaskManager", ref: _kernel.JobRef, memo: ReadyMemo
) -> tuple[tuple[JobDefinition, StateDoc | None] | None, float | None]:
    """Read a ready job like :func:`read_ready`, reusing the previous pass's reading of unchanged files.

    The previous pass's reading is reused while the job directory, ``job.json`` and ``state.json`` are the same
    files (owner, inode, size, mtime, ctime); a reading kept for the next pass goes to *memo*.

    :param manager: The manager; its ``_ready_memo`` holds the previous pass's readings.
    :param ref: The job reference.
    :param memo: This pass's readings.
    :return: The job and its state (``None`` as :func:`read_ready`), and the job directory's ctime (epoch
        seconds, ``None`` when it could not be read).
    """

    # A job is rewritten only once claimed, which renames it (names are never reused). An edit in place shows in
    # the timestamps only across a timestamp tick (1 ms locally, 1 s on coarse NFS), so a reading whose files
    # changed within _RACY_NS of now is not kept (git's racy-index rule; it assumes the file server's clock agrees
    # with ours). The identity is taken before reading, so a file replaced meanwhile differs next pass. Only the
    # reading is reused: assess() and the fit checks run on every pass.
    identity: list[tuple[int, ...] | None] = []
    newest = 0
    directory = os.fspath(ref.path)
    for path in (directory, f"{directory}/job.json", f"{directory}/state.json"):
        try:
            info = os.lstat(path)
        except OSError:
            identity.append(None)
        else:
            identity.append((info.st_uid, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns))
            newest = max(newest, info.st_mtime_ns, info.st_ctime_ns)
    key = tuple(identity)
    previous = manager._ready_memo.get(ref.path)
    # The owner check of read_ready passed for that identity (the uids are part of it).
    if previous is not None and previous[0] == key and None not in key[:2]:
        loaded: tuple[JobDefinition, StateDoc | None] | None = previous[1:]
    else:
        loaded = read_ready(manager, ref)
    if loaded is not None and time.time_ns() - newest >= _RACY_NS:
        memo[ref.path] = (key, *loaded)
    return loaded, None if key[0] is None else key[0][4] / 1e9


def claim_pass(manager: "TaskManager") -> bool:
    """Run one pass of the manager's scheduling algorithm unless it drains (plan §7.7 step 8).

    The algorithm decides which ready jobs to start through the manager's
    scheduling interface; with the default greedy algorithm, one bounded window
    of ``ready`` (``discovery_budget`` jobs, resumed from a cursor on the next
    pass) is read and assessed before any claim, and the fitting jobs are
    claimed in priority order.

    :param manager: The manager.
    :return: Whether the pass changed workflow state.
    """

    if manager._draining:
        return False
    return manager._scheduling_interface.run_pass()


def has_room(manager: "TaskManager") -> bool:
    """Return whether a worker slot is free and neither ``procs`` nor ``mem`` is exhausted.

    Suspended attempts hold no worker slot.

    :param manager: The manager.
    :return: Whether there is room to start anything.
    """

    if manager._busy_workers() >= manager.maximum_workers:
        return False
    available = manager._available_resources()
    return not any(name in manager.resources and available[name] == 0 for name in ("procs", "mem"))


def waits_for_room(manager: "TaskManager", requirement: Mapping[str, int]) -> bool:
    """Return whether an eligible *requirement* cannot start now for want of room: no free worker slot or
    ``procs``/``mem``, or it does not fit what is free (a share whose daemon is starting included).

    :param manager: The manager.
    :param requirement: The requirement.
    :return: Whether it waits for room.
    """

    return not has_room(manager) or not fits_now(manager, requirement)


def fits_now(manager: "TaskManager", requirement: Mapping[str, int]) -> bool:
    """Return whether *requirement* fits what the manager has free right now.

    :param manager: The manager.
    :param requirement: The requirement.
    :return: Whether it fits.
    """

    return fits_free(manager._available_resources(), manager._inventory, requirement)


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


def work_census(manager: "TaskManager") -> "WorkCensus":
    """Scan the workspace once and tag every job by why it is or is not this manager's work.

    Actionability applies exactly the claim predicates of :func:`assess`: a
    ready job counts as actionable only if this manager could claim it.

    :param manager: The manager.
    :return: The census.
    """

    from .manager import WorkCensus

    workspace, prefixes = manager.workspace, manager.placement_prefixes
    # ponytail: the terminal and resting states are counted by an exhaustive listing; it runs only on a
    # settled tick or at idle exit, never in the hot claim path.
    counts = {
        state: sum(1 for _ in _kernel.list_jobs(workspace, state, prefixes=prefixes))
        for state in ("succeeded", "failed", "waiting", "paused")
    }
    blocked: dict[str, Counter[str]] = {}
    claimable = 0
    # Read whether attempts are confined now, as a tick does first.
    manager._confinement_blocked()
    for ref in _kernel.list_jobs(workspace, "ready", prefixes=prefixes):
        loaded = read_ready(manager, ref)
        if loaded is None:
            continue
        job, doc = loaded
        _, blocker = assess(manager, job, doc)
        if blocker is None:
            claimable += 1
        else:
            blocked.setdefault(blocker[0], Counter())[blocker[1]] += 1
    return WorkCensus(
        succeeded=counts["succeeded"],
        failed=counts["failed"],
        ready_claimable=claimable,
        ready_blocked={kind: dict(counter) for kind, counter in blocked.items()},
        waiting=counts["waiting"],
        paused=counts["paused"],
        # Every job in owned/<self>/ (running, or left for self-healing) is still this manager's work.
        actionable_count=claimable + len(manager.owner.owned()),
    )

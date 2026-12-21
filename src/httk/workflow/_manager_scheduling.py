"""Private scheduling decisions used by :mod:`httk.workflow.manager`: eligibility, resources and the census."""

import functools
import logging
import os
import time
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, NamedTuple, cast

from httk.core.requirements import parse_requirements, unmet_requirements

from . import _kernel
from ._durations import TIME_RESOURCES
from ._job import JobDefinition
from ._manager_binding import INVENTORY_LABELS, Inventory, fits
from ._resource_choice import choose, consumable, fits_free, unplaceable_label
from ._resource_model import (
    MAXIMUM_ALTERNATIVES,
    Alternative,
    Declared,
    RequirementError,
    resolve_levels,
    validate_stored_requirement,
)
from ._state import StateDoc, read_state_unowned
from .errors import FormatError
from .models import validate_resources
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


def resource_pin(job: JobDefinition, doc: StateDoc | None) -> tuple[int, dict[str, int]] | None:
    """Return the resource choice the job's current activation keeps, or ``None`` when its attempts choose afresh.

    Only a job with ``reselect_resources`` false keeps a choice: its activation's ``resource_choice``, which the
    first running attempt recorded.

    :param job: The job.
    :param doc: Its ``state.json``, or ``None`` before the first claim.
    :return: The chosen alternative's index and the concrete requirement (time labels included), or ``None``.
    :raises httk.workflow._resource_model.RequirementError: For a malformed ``resource_choice``.
    """

    if job.reselect_resources or doc is None or doc.activation is None or "resource_choice" not in doc.activation:
        return None
    pin = doc.activation["resource_choice"]
    if not isinstance(pin, Mapping) or set(pin) != {"alternative", "requirement"}:
        raise RequirementError("resource_choice must be {alternative, requirement}")
    index = pin["alternative"]
    if isinstance(index, bool) or not isinstance(index, int) or not 0 <= index < MAXIMUM_ALTERNATIVES:
        raise RequirementError("resource_choice.alternative must be an alternative's index")
    try:
        return index, validate_resources(pin["requirement"], "resource_choice.requirement")
    except FormatError as exc:
        raise RequirementError(str(exc)) from exc


def effective_alternatives(
    job: JobDefinition,
    doc: StateDoc | None,
    capacity: Mapping[str, int],
    maximum_workers: int,
    *,
    whole_nodes: bool = False,
    keep_gpu_share: bool = True,
) -> tuple[Alternative, ...]:
    """Return the alternatives the job's next attempt chooses from, ignoring a pin (see :func:`resource_pin`).

    The levels are the dynamic requirement an outcome declared (``state.json``'s opaque frame, validated here), the
    current step's and the job's, resolved by :func:`~httk.workflow._resource_model.resolve_levels`.

    :param job: The job.
    :param doc: Its ``state.json``, or ``None``.
    :param capacity: The manager's capacity.
    :param maximum_workers: The manager's worker count.
    :param whole_nodes: Whether nodes are given whole.
    :param keep_gpu_share: Whether a ``gpu_share`` is kept (``job debug`` treats it as absent, also in the frame).
    :return: The alternatives, in declared order.
    :raises httk.workflow._resource_model.RequirementError: For an invalid frame.
    """

    stored = stored_requirement(None if doc is None else doc.resources, keep_gpu_share=keep_gpu_share)
    step = job._declared_step_resources.get(current_step(job, doc))
    return resolve_levels(
        [stored, step, job._declared_resources],
        capacity,
        maximum_workers,
        whole_nodes=whole_nodes,
        keep_gpu_share=keep_gpu_share,
    )


def stored_requirement(frame: object, *, keep_gpu_share: bool = True) -> Declared | None:
    """Validate a state frame's opaque requirement, ``None`` when there is none.

    Without *keep_gpu_share* (``job debug``) a problem in ``gpu_share`` alone does not refuse the frame: each
    alternative is then validated without its ``gpu_share``, at its own position, so alternatives that differ only
    by it keep their declared indices (resolution leaves the label out either way).

    :param frame: The opaque stored requirement.
    :param keep_gpu_share: Whether a ``gpu_share`` is kept.
    :return: The requirement's alternatives, or ``None``.
    :raises httk.workflow._resource_model.RequirementError: For an invalid frame.
    """

    if frame is None:
        return None
    try:
        return validate_stored_requirement(frame, "resources")
    except RequirementError as exc:
        if keep_gpu_share or exc.kind != "gpu_sharing":
            raise
        if isinstance(frame, Mapping):
            return validate_stored_requirement(_without_share(frame), "resources")
        if not isinstance(frame, (list, tuple)) or not 2 <= len(frame) <= MAXIMUM_ALTERNATIVES:
            raise
        return tuple(
            validate_stored_requirement(_without_share(item), f"resources[{i}]")[0] for i, item in enumerate(frame)
        )


def _without_share(item: object) -> object:
    # A stored alternative without its gpu_share; anything else as is, for validation to refuse.
    if not isinstance(item, Mapping):
        return item
    return {name: value for name, value in cast(Mapping[str, object], item).items() if name != "gpu_share"}


def pinned_alternative(index: int, requirement: Mapping[str, int], *, keep_gpu_share: bool = True) -> Alternative:
    """Return the one alternative of a pinned activation: exactly its recorded requirement.

    :param index: The recorded alternative's index.
    :param requirement: The recorded concrete requirement.
    :param keep_gpu_share: Whether a ``gpu_share`` is kept.
    :return: The alternative.
    """

    allowed = {
        name: ((value, value),)
        for name, value in consumable(requirement).items()
        if keep_gpu_share or name != "gpu_share"
    }
    times = {name: value for name, value in requirement.items() if name in TIME_RESOURCES}
    return Alternative(index, MappingProxyType(allowed), MappingProxyType(times))


def builtin_choice(
    alternatives: Iterable[Alternative], available: Mapping[str, int], inventory: Inventory | None
) -> tuple[Alternative, dict[str, int]] | None:
    """Return the built-in choice: the first alternative whose minimum fits, scaled by
    :func:`~httk.workflow._resource_choice.choose`.

    :param alternatives: The eligible alternatives, in declared order.
    :param available: The free counts.
    :param inventory: The free part of the nodes, or ``None``.
    :return: The alternative and its consumable labels' values, or ``None`` when none fits.
    """

    for alternative in alternatives:
        if (chosen := choose(alternative, available, inventory)) is not None:
            return alternative, chosen
    return None


class StaleKey(NamedTuple):
    """What a start with an explicit choice, binding or launch options was decided for (see :func:`stale_key`).

    :param alternatives: Each alternative's index and :attr:`~httk.workflow._resource_model.Alternative.key`.
    :param pin: The pinned alternative's index and sorted consumable requirement, or ``None``.
    :param step: The step the attempt runs.
    :param activation_id: The current activation's id, or ``None`` before the first claim.
    :param digest: The ``job.json`` digest.
    """

    alternatives: tuple[object, ...]
    pin: tuple[int, tuple[tuple[str, int], ...]] | None
    step: str
    activation_id: str | None
    digest: str


def stale_key(
    alternatives: Iterable[Alternative],
    pin: tuple[int, Mapping[str, int]] | None,
    step: str,
    activation_id: str | None,
    digest: str,
) -> StaleKey:
    """Return the structural key a start compares once it owns the job: what it was decided for.

    :param alternatives: The job's alternatives, in declared order.
    :param pin: The pinned alternative's index and consumable requirement, or ``None``.
    :param step: The step the attempt runs.
    :param activation_id: The current activation's id, or ``None`` before the first claim.
    :param digest: The ``job.json`` digest.
    :return: The key; blockers and availability are not part of it.
    """

    pinned = None if pin is None else (pin[0], tuple(sorted(consumable(pin[1]).items())))
    keys = tuple((alternative.index, alternative.key) for alternative in alternatives)
    return StaleKey(keys, pinned, step, activation_id, digest)


def assessment_key(assessment: "Assessment", job: JobDefinition, doc: StateDoc | None) -> StaleKey:
    """Return the :func:`stale_key` of an owned job as :func:`assess` found it.

    :param assessment: The assessment.
    :param job: The job.
    :param doc: Its ``state.json``.
    :return: The key.
    """

    pin = (
        None
        if assessment.pin is None or assessment.pinned_alternative is None
        else (assessment.pinned_alternative, assessment.pin)
    )
    activation = None if doc is None or doc.activation is None else doc.activation.get("id")
    return stale_key(
        assessment.alternatives,
        pin,
        current_step(job, doc),
        activation if isinstance(activation, str) else None,
        job.digest,
    )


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


@dataclass(frozen=True)
class Assessment:
    """What :func:`assess` found: the job's alternatives and why each is or is not eligible here.

    :param alternatives: The alternatives in declared order (the pinned one alone when pinned); empty for a
        job-wide blocker.
    :param blockers: Each alternative's blocker, ``None`` for an eligible one.
    :param pin: The pinned concrete requirement (time labels included), or ``None``.
    :param pinned_alternative: The pinned alternative's index, or ``None``.
    :param blocker: The job-wide blocker or, when no alternative is eligible, the one the census counts (that of the
        alternative that got furthest down the checks, the earlier one on a tie); ``None`` when one is eligible.
    """

    alternatives: tuple[Alternative, ...] = ()
    blockers: tuple[Blocker | None, ...] = ()
    pin: Mapping[str, int] | None = None
    pinned_alternative: int | None = None
    blocker: Blocker | None = None

    @property
    def eligible(self) -> tuple[Alternative, ...]:
        """The alternatives without a blocker, in declared order."""

        return tuple(
            alternative
            for alternative, blocker in zip(self.alternatives, self.blockers, strict=True)
            if blocker is None
        )


#: Pass-scoped memo of :func:`~httk.workflow._resource_choice.unplaceable_label` by
#: :attr:`~httk.workflow._resource_model.Alternative.key` (the clean inventory does not change within a pass).
type StaticMemo = dict[object, str | None]


def assess(
    manager: "TaskManager", job: JobDefinition, doc: StateDoc | None, static: StaticMemo | None = None
) -> Assessment:
    """Decide whether this manager may run the job's next attempt, before claiming it (plan §7.7).

    The job-wide checks run first, in a fixed order: pool, capability, the installed workflow and its call closure,
    the job's call slot bindings and theirs (``calls``), the installed manifest's ``requires``, then a pin or the
    stored dynamic requirement that is invalid (``resources`` or ``gpu_sharing``: ``invalid``). Then each
    alternative passes, in order: a ``gpu_share`` this manager cannot place (``gpu_sharing``, see
    :func:`gpu_sharing_blocker`), its minimum never fitting this manager (``resources``: the label, or ``pinned``
    for a pinned activation), GPU health that keeps a minimum fitting clean nodes from fitting now
    (``gpu_sharing``: ``unavailable`` or ``quarantined``), and ``mintime`` against the drain point (``time``).
    The reasons ``gpu_sharing`` names are reported once per job, and the MPS demand of a share job that waits for
    room is noted.

    :param manager: The manager.
    :param job: The job.
    :param doc: Its ``state.json``, or ``None``.
    :param static: A pass's memo of the static check, or ``None``.
    :return: The assessment.
    """

    if (blocker := _job_blocker(manager, job, doc)) is not None:
        return Assessment(blocker=blocker)
    keep_gpu_share = not manager._debugging
    try:
        pin = resource_pin(job, doc)
        alternatives = (
            effective_alternatives(
                job,
                doc,
                manager.resources,
                manager.maximum_workers,
                whole_nodes=manager._inventory is not None,
                keep_gpu_share=keep_gpu_share,
            )
            if pin is None
            else (pinned_alternative(*pin, keep_gpu_share=keep_gpu_share),)
        )
    except RequirementError as exc:
        # State.json is opaque: what it stores is checked here, before anything plans it.
        if exc.kind == "gpu_sharing":
            report_gpu_sharing(manager, "invalid")
        return Assessment(blocker=(exc.kind, "invalid"))
    left = time_left(manager)
    checked = [
        _alternative_blocker(manager, alternative, left, pin is not None, static) for alternative in alternatives
    ]
    blockers = tuple(blocker for _, blocker in checked)
    attributed = None
    if all(blocker is not None for blocker in blockers):
        # Furthest down the checks, the earlier alternative on a tie: self-clearing reasons win over static ones.
        attributed = blockers[max(range(len(checked)), key=lambda index: (checked[index][0], -index))]
        if attributed is not None and attributed[0] == "gpu_sharing":
            report_gpu_sharing(manager, attributed[1])
    assessment = Assessment(
        alternatives, blockers, None if pin is None else pin[1], None if pin is None else pin[0], attributed
    )
    eligible = assessment.eligible
    if (
        manager._mps is not None
        and eligible
        and eligible[0].minimum.get("gpu_share", 0)
        and (not has_room(manager) or not any(fits_now(manager, alternative.minimum) for alternative in eligible))
    ):
        # The share the job would run with waits for room: its MPS daemons are not idle.
        manager._mps.note_demand()
    return assessment


def _job_blocker(manager: "TaskManager", job: JobDefinition, doc: StateDoc | None) -> Blocker | None:
    # The checks that hold for every alternative: pool, capability, workflow, calls and requires.
    if not manager.accept_any_pool and job.claim_pool not in manager.pools:
        return "pool", job.claim_pool
    if missing := job.required_capabilities - manager.capabilities:
        return "capability", min(missing)
    workflow_id, _name = effective_workflow(job, doc)
    record: Mapping[str, object]
    if job.embedded is not None:
        # The job's own workflow/ is read only once the job is owned: here job.json's frozen settings alone.
        workflow_id, record = job.workflow_id, job.embedded
    else:
        installed, problem = manager._workflow(workflow_id)
        if installed is None:
            return "calls", problem or f"workflow {workflow_id} is not installed"
        record = installed.record
    if (problem := binding_problem(job, workflow_id, record)) is not None:
        return "calls", problem
    for bound in bound_workflows(job):
        # Cached per workflow id: the facts about one installation, never the job-specific union.
        found, problem = manager._workflow(bound)
        if found is None:
            return "calls", problem or f"workflow {bound} is not installed"
    requires = record.get("requires")
    unmet = unmet_job_requirements(tuple(str(item) for item in requires) if isinstance(requires, list | tuple) else ())
    return ("requirements", unmet[0]) if unmet else None


def _alternative_blocker(
    manager: "TaskManager", alternative: Alternative, left: float | None, pinned: bool, static: StaticMemo | None
) -> tuple[int, Blocker | None]:
    # How far the alternative's minimum gets down the per-alternative checks, and what stopped it.
    minimum = alternative.minimum
    inventory = manager._inventory
    if minimum.get("gpu_share", 0) and (reason := gpu_sharing_blocker(manager, minimum)) is not None:
        return 0, ("gpu_sharing", reason)
    if static is not None and alternative.key in static:
        label = static[alternative.key]
    else:
        label = unplaceable_label(alternative, manager.resources, inventory)
        if static is not None:
            static[alternative.key] = label
    if label is not None:
        return 1, ("resources", "pinned" if pinned else label)
    if inventory is not None and (reason := health_blocker(inventory, minimum)) is not None:
        return 2, ("gpu_sharing", reason)
    if left is not None and alternative.times.get("mintime", 0) > left:
        return 3, ("time", "drain_point" if left <= 0 else "mintime")
    return 4, None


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
        blocker = assess(manager, job, doc).blocker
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

"""Pluggable scheduling algorithms of the workflow task manager.

A manager runs one :class:`SchedulingAlgorithm`. The algorithm *decides*: once
per non-draining tick the manager calls :meth:`SchedulingAlgorithm.schedule`
with a :class:`SchedulingInterface`, through which the algorithm reads the
waiting and running work and *acts* (starts attempts, requests its next pass).
The interface re-checks every manager invariant itself, so an algorithm cannot
overcommit workers or resources, start work while the manager drains, or touch
a job it does not own.

Views (:class:`ReadyJob`, :class:`LiveAttempt`, :class:`ManagerView`,
:class:`NodeView`, :class:`DomainView`, :class:`GpuView`) are immutable snapshots, valid for the pass that produced
them; every action re-validates the view it is given. The built-in algorithms
live in :mod:`httk.workflow.scheduling_algorithms`.
"""

import logging
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import ClassVar, Literal

from .protocol import JobDefinition, StateDoc

__all__ = [
    "AttemptEnding",
    "AttemptPhase",
    "BlockedJob",
    "Blocker",
    "ControlResult",
    "ControlStatus",
    "DomainView",
    "GpuDaemonState",
    "GpuHealth",
    "GpuMode",
    "GpuModeResult",
    "GpuModeStatus",
    "GpuUse",
    "GpuView",
    "LaunchOptions",
    "LaunchVeto",
    "LiveAttempt",
    "ManagerView",
    "NodeBinding",
    "NodeView",
    "PriorityResult",
    "PriorityStatus",
    "ReadyJob",
    "RebindResult",
    "RebindStatus",
    "ResourceAlternative",
    "ResourceBinding",
    "ResourceChoice",
    "ResourceDomain",
    "SchedulingAlgorithm",
    "SchedulingError",
    "SchedulingInterface",
    "StartResult",
    "StartStatus",
    "StopCause",
    "StopResult",
    "StopStatus",
]

#: How :meth:`SchedulingInterface.start` ended.
type StartStatus = Literal[
    "started",
    "lost",
    "consumed",
    "stale",
    "ineligible",
    "no_room",
    "held",
    "budget_exhausted",
    "launch_failed",
    "vetoed",
]
#: How :meth:`SchedulingInterface.stop` ended.
type StopStatus = Literal["stopping", "already_stopping", "ended", "would_fail"]
#: How :meth:`SchedulingInterface.set_priority` ended.
type PriorityStatus = Literal["changed", "lost", "consumed", "unchanged"]
#: How :meth:`SchedulingInterface.suspend` or :meth:`SchedulingInterface.resume` ended.
type ControlStatus = Literal["done", "already", "ended", "no_room", "limit", "failed", "unsupported"]
#: How :meth:`SchedulingInterface.set_gpu_mode` ended.
type GpuModeStatus = Literal["changed", "unchanged"]
#: How :meth:`SchedulingInterface.rebind` ended.
type RebindStatus = Literal["applied", "ended", "unsupported"]
#: Why a running attempt is being stopped; ``exiting`` when its runner already exited (its process group is reaped).
type StopCause = Literal["cancel", "timeout", "drain", "scheduling", "exiting"]
#: Whether an attempt is still being started (its runner has not run) or runs.
type AttemptPhase = Literal["starting", "running"]
#: How a GPU may be placed: ``auto`` (whole or shared, the default), only ``whole`` or only ``shared`` (on a node
#: that shares its GPUs); a whole node takes every GPU whatever its mode. ``whole`` on a node that does not share
#: its GPUs changes nothing.
type GpuMode = Literal["auto", "whole", "shared"]
#: Whether a GPU takes placements: ``ok`` (the default), ``unavailable`` (no GPU shares until a retry) or
#: ``quarantined`` (neither whole nor shared placements until resolved).
type GpuHealth = Literal["ok", "unavailable", "quarantined"]
#: How a GPU is used now: ``idle`` (held by no placement), ``whole`` (held by a whole-GPU or whole-node placement)
#: or ``shared`` (holding GPU shares).
type GpuUse = Literal["idle", "whole", "shared"]
#: The state of a GPU's MPS control daemon: ``starting``, ``running`` (ready for clients) or ``stopping``.
type GpuDaemonState = Literal["starting", "running", "stopping"]
#: Why a ready job is not this manager's work: ``(kind, name)``, as in the manager's work census; for example
#: ``("gpu_sharing", reason)`` for a ``gpu_share`` the manager cannot place (``off``, ``no_inventory``,
#: ``confined`` or ``too_large``) or whose stored value is invalid (``invalid``), or for GPU health that keeps a
#: requirement fitting idle nodes from fitting (``unavailable`` or ``quarantined``), ``("resources", "pinned")`` for
#: a pinned activation whose recorded requirement never fits this manager, and ``("resources", "invalid")`` for an
#: invalid stored requirement or pin.
type Blocker = tuple[str, str]
#: The allowed values of one label: ascending, disjoint ``(min, max)`` pairs, ``max`` ``None`` when open; a fixed
#: value ``v`` is ``((v, v),)``.
type ResourceDomain = tuple[tuple[int, int | None], ...]

_EMPTY: Mapping[str, str] = MappingProxyType({})


class SchedulingError(Exception):
    """An action was used where it is not legal, such as a mutating action outside a scheduling pass."""


class LaunchVeto(Exception):
    """Raised by :meth:`SchedulingAlgorithm.attempt_starting` to refuse a launch without charging an attempt."""


@dataclass(frozen=True)
class NodeBinding:
    """What one attempt is given, or would be given, on one node.

    :param host: The node's host name.
    :param procs: The processor slots.
    :param mem: The memory in MB, or ``None`` when the attempt has no ``mem``.
    :param gpus: The GPUs.
    :param gpu_ids: The device ids of those GPUs, when the node knows them.
    :param cpu_slots: The Linux cpulists of those processor slots, when the node knows them.
    :param whole: Whether the attempt has the whole node to itself.
    :param gpu_share: The percentage of the one GPU in *gpu_ids* that the attempt shares (*gpus* is then 0), as its
        ``gpu_share`` requirement asks; 0 for none.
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
class ResourceBinding:
    """The node shares of one attempt.

    :param nodes: One share per node.
    :param gpu_variable: The environment variable the GPU ids belong in, when known.
    """

    nodes: tuple[NodeBinding, ...]
    gpu_variable: str | None


@dataclass(frozen=True)
class LaunchOptions:
    """Steering of one attempt's launch, beyond its binding; :meth:`SchedulingInterface.start` validates it
    before claiming the job and raises :class:`ValueError` for options that cannot apply.

    Limitation: steering at start (the hooks, *wrapper*, *cpus*, *environment*) applies to the runner's process
    tree; the ranks of a confined attempt's parallel launches, started later by the manager, are steered only
    through *launch_arguments*.

    :param environment: Extra runner environment variables, merged over the manager's runner environment and
        winning over its own values (such as ``PATH`` or the GPU-hiding ``CUDA_VISIBLE_DEVICES`` of an attempt
        given no GPUs): names are variable names not starting with ``HTTK_``, values strings without NUL. For a
        confined attempt, a variable the confinement would drop or replace (``HOME``, ``TMPDIR``, ``SLURM_*``,
        ``PMI_*``, ...) is refused; it does not reach the ranks of confined parallel launches.
    :param cpus: The CPU affinity of the launcher, set before its gate opens, for attempts whose binding has no
        CPU slot identities on this host (a subset of :attr:`ManagerView.permitted_cpus`); where it has them, the
        binding's ``cpu_slots`` choose the CPUs and pin the attempt even without ``manager.bind_cpus``.
    :param wrapper: An argv the launcher execs after its gate opens and before the attempt's sandbox and command,
        outside the sandbox, in the same process and session with the same descriptors, with the working
        directory ``/``; it must exec its remaining arguments (for example
        ``("numactl", "--cpunodebind=0", "--")``), and the attempt's working directory is entered after it. Its
        program is resolved to an absolute path with the manager's ``PATH``. ``None`` or empty: no wrapper.
    :param launch_arguments: Arguments added to the rendered parallel-launch prefix, at a
        ``{launch_arguments}`` word of ``manager.launch_template`` or else at its end; no effect without a
        rendered prefix.
    """

    environment: Mapping[str, str] = field(default_factory=lambda: _EMPTY)
    cpus: frozenset[int] | None = None
    wrapper: tuple[str, ...] | None = None
    launch_arguments: tuple[str, ...] = ()


@dataclass(frozen=True, eq=False)
class ManagerView:
    """The manager an algorithm schedules for (compared by identity).

    :param manager_id: The manager's owner id.
    :param hostname: The manager's host.
    :param scheduling: The algorithm's name.
    :param options: The algorithm's options.
    :param pools: The pools the manager accepts.
    :param accept_any_pool: Whether it accepts every pool.
    :param capabilities: Its capabilities.
    :param placement_prefixes: The placement subtrees it is restricted to (empty: none).
    :param maximum_workers: Its worker slots.
    :param capacity: Its resource capacity.
    :param end_time: The epoch second its allocation ends, or ``None``.
    :param drain_start: The epoch second it stops claiming work, or ``None``.
    :param draining: Whether it drains now.
    :param allocation_kind: The probe kind of its allocation, or ``None`` without one.
    :param cpus_per_proc: The CPUs of each scheduler process.
    :param permitted_cpus: The CPUs the manager process may run on.
    :param has_inventory: Whether it places attempts on a node inventory.
    :param cpu_binding: Whether the setting ``manager.bind_cpus`` pins attempts to their CPU slots.
    :param confined: Whether attempts are confined (``manager.confine=bwrap``).
    :param cancel_grace_seconds: How long a stopped attempt has after ``SIGTERM``.
    """

    manager_id: str
    hostname: str
    scheduling: str
    options: Mapping[str, str]
    pools: frozenset[str]
    accept_any_pool: bool
    capabilities: frozenset[str]
    placement_prefixes: tuple[str, ...]
    maximum_workers: int
    capacity: Mapping[str, int]
    end_time: float | None
    drain_start: float | None
    draining: bool
    allocation_kind: str | None
    cpus_per_proc: int
    permitted_cpus: frozenset[int]
    has_inventory: bool
    cpu_binding: bool
    confined: bool
    cancel_grace_seconds: float


@dataclass(frozen=True)
class GpuView:
    """One GPU of a node of the manager's inventory.

    :param gpu_id: The device id.
    :param uuid: The full UUID, on the node that shares its GPUs; otherwise ``None``.
    :param mode: How it may be placed (see :meth:`SchedulingInterface.set_gpu_mode`).
    :param use: How it is used now.
    :param share_used: The sum of the GPU shares it holds, in percent.
    :param health: Whether it takes placements.
    :param daemon: The state of its MPS control daemon, or ``None`` without one.
    :param domain: The NUMA domain it is attached to, on the manager's own node when it places by locality, or
        ``None`` when unlocalized.
    """

    gpu_id: str
    uuid: str | None
    mode: GpuMode
    use: GpuUse
    share_used: int
    health: GpuHealth
    daemon: GpuDaemonState | None
    domain: int | None = None


@dataclass(frozen=True)
class DomainView:
    """One NUMA domain of the manager's own node, when the manager places by locality.

    :param index: The NUMA node number.
    :param cpus: All of its CPUs, as a cpulist; it may include CPUs outside the manager's affinity (see
        :attr:`ManagerView.permitted_cpus`).
    :param mem: Its physical memory in MiB, or ``None`` when unknown.
    :param kernel_mem_free: The kernel's ``MemFree`` of the NUMA node when the view was built, in MiB, or ``None``
        when unreadable. It excludes reclaimable page cache and counts every process on the host, so it is not
        comparable to :attr:`NodeView.free_mem`, the manager's own accounting.
    :param gpu_ids: The node's GPUs attached to it.
    :param cpu_slots: The node's processor slots within it, as cpulists.
    :param free_cpu_slots: Those of its processor slots that are free.
    """

    index: int
    cpus: str
    mem: int | None
    kernel_mem_free: int | None
    gpu_ids: tuple[str, ...]
    cpu_slots: tuple[str, ...]
    free_cpu_slots: tuple[str, ...]


@dataclass(frozen=True)
class NodeView:
    """One node of the manager's inventory.

    :param host: The host name.
    :param local: Whether it is the manager's own host.
    :param gpu_variable: The environment variable its GPU ids belong in, when known.
    :param procs: Its processor slots.
    :param mem: Its memory in MB, or ``None`` when unknown.
    :param gpus: Its GPUs.
    :param free_procs: The free processor slots.
    :param free_mem: The free memory in MB, or ``None`` when unknown.
    :param free_gpus: The free GPUs.
    :param free_gpu_ids: The ids of the free GPUs, when known.
    :param free_cpu_slots: The cpulists of the free processor slots, when known.
    :param holders: How many attempts hold part of it.
    :param whole: Whether one attempt holds it whole.
    :param shares_gpus: Whether it places GPU shares (``gpu_share``) on its GPUs.
    :param step_exclusive: Whether its scheduler steps choose GPUs themselves: GPU shares and whole-GPU placements
        are then never on it at the same time, and whole-GPU placements also wait for every MPS daemon on it to end.
    :param gpu_devices: Its GPUs in allocation order, held or not, when it knows their ids; otherwise empty.
    :param domains: Its NUMA domains, on the manager's own node when the manager places by locality (decided at
        start: ``manager.bind_cpus`` on and two or more domains); otherwise empty. Slots and GPUs in no domain
        are unlocalized.
    """

    host: str
    local: bool
    gpu_variable: str | None
    procs: int
    mem: int | None
    gpus: int
    free_procs: int
    free_mem: int | None
    free_gpus: int
    free_gpu_ids: tuple[str, ...] | None
    free_cpu_slots: tuple[str, ...] | None
    holders: int
    whole: bool
    shares_gpus: bool = False
    step_exclusive: bool = False
    gpu_devices: tuple[GpuView, ...] = ()
    domains: tuple[DomainView, ...] = ()


@dataclass(frozen=True)
class ResourceAlternative:
    """One alternative of a ready job's resource requirement, as this manager resolved it.

    :param index: Its index in the job's declared list of alternatives (0 for a single requirement).
    :param allowed: The allowed values of each consumable label, this manager's fair share of ``procs`` and ``mem``
        included as fixed values.
    :param minimum: Each label's smallest allowed value: the alternative fits exactly when this fits.
    :param maxtime: The ``maxtime`` in seconds, or ``None``.
    :param mintime: The ``mintime`` in seconds, or ``None``.
    :param warntime: The ``warntime`` in seconds, or ``None``.
    :param blocker: Why this manager may not run it in this pass, or ``None``; GPU health and the drain point can
        change it in a later pass.
    """

    index: int
    allowed: Mapping[str, ResourceDomain]
    minimum: Mapping[str, int]
    maxtime: int | None
    mintime: int | None
    warntime: int | None
    blocker: Blocker | None


@dataclass(frozen=True)
class ResourceChoice:
    """The concrete consumable requirement of one alternative: a value of each of its labels.

    :param alternative: The alternative's index.
    :param requirement: One allowed value of each of the alternative's consumable labels.
    """

    alternative: int
    requirement: Mapping[str, int]


@dataclass(frozen=True, eq=False)
class ReadyJob:
    """One eligible ready job of the manager's current discovery window.

    Views are compared by identity: an algorithm that remembers jobs across passes keys them by ``job_id``.

    :param job_id: The job UUID.
    :param job_key: The job key.
    :param priority: The current priority (lower runs first).
    :param order_key: The sort key within one priority (the job directory's listing cursor); stable within one
        pass only, since every claim or release renames the directory.
    :param placement: The job's placement path.
    :param pool: The job's claim pool.
    :param workflow_id: The effective workflow id.
    :param workflow_name: The effective workflow name.
    :param step: The step the next attempt runs.
    :param alternatives: Every alternative of its resource requirement in declared order, blocked ones with their
        blockers (at least one is unblocked); a pinned activation has only its pinned one.
    :param pin: The choice the job's activation keeps (its ``reselect_resources`` is false and an attempt ran), or
        ``None``: then only that choice can run.
    :param waiting_since: This manager's estimate of when the job started waiting (epoch seconds).
    :param definition: The job's ``job.json``.
    :param state: The job's ``state.json``, or ``None`` before its first claim.
    """

    job_id: str
    job_key: str
    priority: int
    order_key: str
    placement: str
    pool: str
    workflow_id: str
    workflow_name: str
    step: str
    alternatives: tuple[ResourceAlternative, ...]
    pin: ResourceChoice | None
    waiting_since: float
    definition: JobDefinition
    state: StateDoc | None


@dataclass(frozen=True, eq=False)
class BlockedJob:
    """One ready job of the manager's current discovery window that this manager may not run.

    :param job_id: The job UUID.
    :param job_key: The job key.
    :param priority: The current priority (lower runs first).
    :param placement: The job's placement path.
    :param blocker: Why this manager may not run it (for a job whose every alternative is blocked, the blocker of
        the alternative that got furthest down the checks).
    :param definition: The job's ``job.json``.
    :param state: The job's ``state.json``, or ``None`` before its first claim.
    :param alternatives: Every alternative with its blocker; empty when a job-wide check blocks it.
    """

    job_id: str
    job_key: str
    priority: int
    placement: str
    blocker: Blocker
    definition: JobDefinition
    state: StateDoc | None
    alternatives: tuple[ResourceAlternative, ...] = ()


@dataclass(frozen=True, eq=False)
class LiveAttempt:
    """One attempt this manager runs.

    Views are compared by identity: an algorithm that remembers attempts across passes keys them by
    ``attempt_id``.

    :param attempt_id: The attempt id.
    :param job_id: The job UUID.
    :param job_key: The job key.
    :param priority: The priority the job was claimed with.
    :param workflow_id: The workflow id the attempt runs.
    :param step: The step it runs.
    :param definition: The job's ``job.json``.
    :param state: The job's ``state.json`` as written at launch.
    :param reservation: The resources charged against the manager now.
    :param choice: The choice it launched with.
    :param binding: Its node shares, or ``None`` without an inventory.
    :param started_at: When it was launched (epoch seconds).
    :param elapsed: Seconds since its launch.
    :param maxtime: Its ``maxtime`` in seconds, or ``None``.
    :param deadline: The epoch second the runner was told to end by, or ``None``.
    :param stop_warning: The epoch second the runner was told to start stopping, or ``None``.
    :param pid: The launcher's pid (its session and process group).
    :param launch: The rendered parallel-launch prefix, or ``None``.
    :param confined: Whether the attempt is confined.
    :param suspended: Whether it is suspended (see :meth:`SchedulingInterface.suspend`).
    :param stopping: Why the manager stops it, ``exiting`` when its runner already exited, or ``None``.
    :param requeues_if_stopped: Whether a stop would retry the job (``owner_lost`` in its ``retry_on`` and the
        budgets allowing another attempt).
    :param phase: Whether it is still starting or runs.
    :param pinned: Whether a retry of its activation keeps its choice (the job's ``reselect_resources`` is false).
    """

    attempt_id: str
    job_id: str
    job_key: str
    priority: int
    workflow_id: str
    step: str
    definition: JobDefinition
    state: StateDoc | None
    reservation: Mapping[str, int]
    choice: ResourceChoice
    binding: ResourceBinding | None
    started_at: float
    elapsed: float
    maxtime: int | None
    deadline: int | None
    stop_warning: int | None
    pid: int
    launch: tuple[str, ...] | None
    confined: bool
    suspended: bool
    stopping: StopCause | None
    requeues_if_stopped: bool
    phase: AttemptPhase
    pinned: bool


@dataclass(frozen=True)
class AttemptEnding:
    """How an attempt :meth:`SchedulingAlgorithm.attempt_starting` saw ended.

    :param launched: Whether its runner was let run (the launch gate opened).
    :param exit_status: The launcher's exit status, when reaped.
    :param classification: The failure code, ``"outcome"`` or ``"cancelled"``, when known.
    :param manager_stopping: Whether it was still running when the manager stopped.
    """

    launched: bool
    exit_status: int | None
    classification: str | None
    manager_stopping: bool


@dataclass(frozen=True)
class StartResult:
    """The result of :meth:`SchedulingInterface.start`.

    :param status: How the start ended; ``started`` confirms admission, not runner success. ``ineligible``
        means the owned job (with an explicit choice: its chosen alternative) may no longer run here. ``stale``
        arises only for a start with an explicit choice, binding or launch options, when the owned job's
        alternatives, pin, step, activation or ``job.json`` digest no longer match the view, or the binding or
        environment no longer validates against it. ``vetoed`` means
        :meth:`SchedulingAlgorithm.attempt_starting` raised: the job went back to ``ready`` without charging an
        attempt, and its next launch reuses the attempt id.
    :param attempt: The started attempt, with ``started``.
    :param detail: An explanation, when there is one.
    """

    status: StartStatus
    attempt: LiveAttempt | None = None
    detail: str | None = None


@dataclass(frozen=True)
class StopResult:
    """The result of :meth:`SchedulingInterface.stop`.

    :param status: How the stop ended.
    :param detail: An explanation, when there is one.
    """

    status: StopStatus
    detail: str | None = None


@dataclass(frozen=True)
class PriorityResult:
    """The result of :meth:`SchedulingInterface.set_priority`.

    :param status: How the change ended.
    :param job: The job's new view, with ``changed``.
    :param detail: An explanation, when there is one.
    """

    status: PriorityStatus
    job: ReadyJob | None = None
    detail: str | None = None


@dataclass(frozen=True)
class ControlResult:
    """The result of :meth:`SchedulingInterface.suspend` or :meth:`SchedulingInterface.resume`.

    :param status: How the action ended.
    :param detail: An explanation, when there is one.
    """

    status: ControlStatus
    detail: str | None = None


@dataclass(frozen=True)
class GpuModeResult:
    """The result of :meth:`SchedulingInterface.set_gpu_mode`.

    :param status: Whether the mode changed.
    :param detail: An explanation, when there is one.
    """

    status: GpuModeStatus
    detail: str | None = None


@dataclass(frozen=True)
class RebindResult:
    """The result of :meth:`SchedulingInterface.rebind`.

    :param status: How the rebind ended.
    :param applied: The threads whose affinity was set.
    :param failed: ``(tid, errno)`` of the threads whose affinity could not be set.
    :param complete: Whether a final rescan found no thread left unseen.
    :param detail: An explanation, when there is one.
    """

    status: RebindStatus
    applied: int = 0
    failed: tuple[tuple[int, int], ...] = ()
    complete: bool = False
    detail: str | None = None


class SchedulingInterface(ABC):
    """What a scheduling algorithm reads and does through its manager.

    Queries about the manager and its running attempts may be used at any time
    on the manager thread. Listing the window (:meth:`ready_jobs`,
    :meth:`blocked_jobs`) is a pass operation, and :meth:`refresh` is legal in
    a pass and in the attempt hooks. Mutating actions (:meth:`start` and the
    other actions, except :meth:`rebind` and :meth:`request_wakeup`) are legal
    only inside :meth:`SchedulingAlgorithm.schedule`, and not inside an attempt
    hook even when it runs during a pass; elsewhere they raise
    :class:`SchedulingError`. Once a call observed that the manager lost its
    ownership, every later action raises that again and the manager stops after
    the pass or hook, whatever the algorithm caught.

    Views passed to queries and actions must be ones the interface returned: a
    fabricated view may fail the manager.
    """

    #: The logger algorithms report through (a child of ``httk.workflow``).
    logger: logging.Logger

    @property
    @abstractmethod
    def manager(self) -> ManagerView:
        """The manager, as it is now."""

    @abstractmethod
    def now(self) -> float:
        """Return the current epoch time in seconds.

        :return: The time.
        """

    @abstractmethod
    def monotonic(self) -> float:
        """Return a monotonic clock reading in seconds.

        :return: The reading.
        """

    @abstractmethod
    def free(self) -> Mapping[str, int]:
        """Return the manager's free capacity per resource.

        :return: The free capacity.
        """

    @abstractmethod
    def workers_free(self) -> int:
        """Return the free worker slots.

        :return: The count.
        """

    @abstractmethod
    def has_room(self) -> bool:
        """Return whether a start could succeed now.

        That needs a free worker slot, ``procs`` and ``mem`` not exhausted, a
        manager that is not draining, and confinement available.

        :return: Whether there is room to start anything.
        """

    @abstractmethod
    def suspended_count(self) -> int:
        """Return how many of the manager's attempts are suspended.

        :return: The count.
        """

    @abstractmethod
    def nodes(self) -> tuple[NodeView, ...]:
        """Return the nodes of the manager's inventory (empty without one).

        :return: The nodes.
        """

    @abstractmethod
    def ready_jobs(self) -> tuple[ReadyJob, ...]:
        """Return the eligible jobs of the current discovery window, in ``(priority, order_key)`` order.

        Listing is a pass operation (it advances the manager's discovery cursor): the window is listed at most
        once per pass, later calls return the same views, and outside a pass it raises.

        :return: The jobs.
        :raises SchedulingError: Outside :meth:`SchedulingAlgorithm.schedule`.
        """

    @abstractmethod
    def blocked_jobs(self) -> tuple[BlockedJob, ...]:
        """Return the jobs of the current window this manager may not run, with why (a pass operation).

        The window is the one :meth:`ready_jobs` lists: calling either first lists it.

        :return: The jobs, in ``(priority, order_key)`` order.
        :raises SchedulingError: Outside :meth:`SchedulingAlgorithm.schedule`.
        """

    @abstractmethod
    def refresh(self, job: ReadyJob) -> ReadyJob | Blocker | None:
        """Re-read one ready job without claiming it (one locate and one read; legal in a pass and in the hooks).

        :param job: The job's earlier view.
        :return: Its current view, its blocker, or ``None`` when it is no longer ready.
        :raises SchedulingError: Outside :meth:`SchedulingAlgorithm.schedule` and the attempt hooks.
        """

    @abstractmethod
    def choose(
        self, job: ReadyJob, *, alternative: int | None = None, released: Sequence[LiveAttempt] = ()
    ) -> ResourceChoice | None:
        """Return the built-in choice for the job: the first unblocked alternative whose minimum fits the free
        resources, each of its labels then raised in turn (``gpus``, ``procs``, ``mem``, then the others by name)
        to the largest allowed value that fits with the labels before it.

        :param job: The job.
        :param alternative: Choose only within this unblocked alternative's index, or ``None`` for any.
        :param released: Answer as if these running attempts had ended.
        :return: The choice, or ``None`` when no alternative fits.
        :raises ValueError: For an index that is not one of the job's unblocked alternatives.
        """

    @abstractmethod
    def fits(
        self, job: ReadyJob, choice: ResourceChoice | None = None, *, released: Sequence[LiveAttempt] = ()
    ) -> bool:
        """Return whether the job fits the free resources: some unblocked alternative's minimum, or *choice*.

        :param job: The job.
        :param choice: A choice for the job (as :meth:`start` validates it), or ``None``.
        :param released: Answer as if these running attempts had ended.
        :return: Whether it fits.
        :raises ValueError: For a choice that is not one for the job.
        """

    @abstractmethod
    def admissible(self, job: ReadyJob, choice: ResourceChoice | None = None) -> bool:
        """Return whether :meth:`start` could start the job (with *choice*) now: :meth:`has_room` and it fits.

        :param job: The job.
        :param choice: A choice for the job, or ``None``.
        :return: Whether it is admissible.
        :raises ValueError: For a choice that is not one for the job.
        """

    @abstractmethod
    def default_binding(
        self, job: ReadyJob, choice: ResourceChoice | None = None, *, released: Sequence[LiveAttempt] = ()
    ) -> ResourceBinding | None:
        """Return the binding the built-in placement would give the job, with *choice* or the built-in one, now.

        A job whose unblocked alternatives have a label of more than one allowed value needs *choice*:
        :meth:`start` takes the binding with that same choice.

        :param job: The job.
        :param choice: A choice for the job, or ``None`` for the built-in one.
        :param released: Answer as if these running attempts had ended.
        :return: The binding, or ``None`` when it does not fit or there is no inventory.
        :raises ValueError: For a choice that is not one for the job, or none for a job that needs one.
        """

    @abstractmethod
    def running(self) -> tuple[LiveAttempt, ...]:
        """Return the attempts this manager runs.

        :return: The attempts.
        """

    @abstractmethod
    def pids(self, attempt: LiveAttempt) -> tuple[int, ...]:
        """Return the processes of the attempt's execution scope on this host (legal in a pass and in the hooks).

        The scope is the launcher, its process group and session, every process whose parent chain reaches it
        and every process whose initial environment carries the attempt's control directory, among the
        processes of the manager's uid. It is best effort: a process of the job that starts a new session and
        scrubs its environment leaves it, and any process carrying the attempt's control-directory variable counts
        as its own.

        :param attempt: The attempt.
        :return: The pids, empty once it ended.
        """

    @abstractmethod
    def hold(self, reason: str) -> None:
        """Declare that this pass deliberately withholds the eligible jobs it did not start.

        While a hold is declared and nothing runs, the work census reports those
        jobs under ``ready_blocked["scheduling"]``. It expires with the pass.

        :param reason: Why, for the census.
        """

    @abstractmethod
    def request_wakeup(self, seconds: float) -> None:
        """Ask for the next pass no later than *seconds* from now (at least 0.1 s; the next sleep only).

        :param seconds: The delay.
        """

    @abstractmethod
    def start(
        self,
        job: ReadyJob,
        *,
        choice: ResourceChoice | None = None,
        binding: ResourceBinding | None = None,
        options: LaunchOptions | None = None,
    ) -> StartResult:
        """Claim the job and launch its next attempt.

        Once owned, the job is assessed again. Without *choice* it launches with the built-in choice
        (:meth:`choose`) if one fits; with *choice* it launches with exactly that choice if its alternative is still
        unblocked (else ``ineligible``) and it fits. With an explicit *choice*, *binding* or *options*, which were
        decided for the view, a job whose alternatives, pin, step, activation or ``job.json`` digest changed
        meanwhile is released untouched instead (``stale``).

        An explicit *binding* needs a node inventory and names node shares as
        :meth:`default_binding` returns them (whose output it accepts
        unchanged, given the same *choice*); it is reserved by the slot and GPU identities it names. It needs
        *choice* for a job whose unblocked alternatives have a label of more than one allowed value; otherwise it
        applies to the first unblocked alternative it matches. Shares that do not match the choice or the nodes
        raise :class:`ValueError` before the claim; resources that are taken now give ``no_room`` without claiming.

        :param job: The job.
        :param choice: The exact choice to launch with (a value of each of the alternative's labels within its
            allowed values), or ``None`` for the built-in one.
        :param binding: The exact binding to reserve, or ``None`` for the built-in placement.
        :param options: Launch steering, or ``None``.
        :return: How it ended.
        :raises ValueError: For a choice, binding or options that cannot apply to the view.
        """

    @abstractmethod
    def stop(self, attempt: LiveAttempt, reason: str, *, allow_failure: bool = False) -> StopResult:
        """Stop a running attempt: ``SIGTERM``, then ``SIGKILL`` after the manager's cancel grace.

        Without a published outcome it ends ``owner_lost``, unclean, and is retried only through the job's
        ``retry_on`` and charged to its budgets; an outcome it still publishes wins. Without *allow_failure* an
        attempt whose :attr:`LiveAttempt.requeues_if_stopped` is false is not stopped (``would_fail``).

        :param attempt: The attempt.
        :param reason: Why, for the job's failure message.
        :param allow_failure: Stop it even when that fails the job.
        :return: How it ended.
        :raises SchedulingError: Outside :meth:`SchedulingAlgorithm.schedule`.
        """

    @abstractmethod
    def set_priority(self, job: ReadyJob, priority: int) -> PriorityResult:
        """Change a ready job's priority durably: claim it, reconcile it and release it under *priority*.

        No attempt runs and no budget is charged; the job's history names the algorithm.

        :param job: The job.
        :param priority: The new priority, from 0 to 999.
        :return: How it ended; with ``changed``, the job's new view when it is still eligible here.
        :raises ValueError: For a priority outside 0 to 999.
        :raises SchedulingError: Outside :meth:`SchedulingAlgorithm.schedule`.
        """

    @abstractmethod
    def suspend(self, attempt: LiveAttempt) -> ControlResult:
        """Suspend a running attempt, freeing its worker slot and processors.

        Every process of its execution scope (:meth:`pids`) gets ``SIGSTOP``; the suspension is ``done`` once
        all of them are stopped within 1 s (the scope is scanned once more for processes started meanwhile),
        otherwise everything is continued again and it is ``failed``. A suspended attempt holds no worker slot
        and releases its ``procs`` (with a node inventory, the CPU slots of its share; a whole node stays its
        own) while it keeps its ``mem``, ``gpus`` and other labels. At most ``maximum_workers`` attempts are
        suspended at once (``limit``). Its ``maxtime`` keeps counting wall-clock time: suspended time counts,
        and an attempt that reaches it while suspended is stopped. Stopping a suspended attempt (a cancel, its
        ``maxtime``, :meth:`stop`, a drain or the manager closing) resumes it first when its processor slots
        are still free, so it gets the normal ``SIGTERM`` grace; when they went to another attempt its scope is
        killed with ``SIGKILL`` at once, without running a ``SIGTERM`` handler. A suspension record in the
        manager's launch area and a guard process continue the stopped processes if the manager dies. The
        Python :class:`~httk.workflow.supervision.ProcessSupervisor` does not count stopped time against its
        followed files' inactivity timeouts; its total ``timeout`` and the timers of the other SDKs and of the
        job's own programs are not rebased. A scope continued from outside resumes the attempt when its slots
        can be reserved and is stopped again otherwise; after 3 consecutive failed :meth:`schedule
        <SchedulingAlgorithm.schedule>` passes the manager resumes every suspended attempt it can. ``unsupported``
        for an attempt still starting, with a rendered parallel-launch prefix or confined launches, or not
        solely on this host; ``failed`` for one being stopped.

        :param attempt: The attempt.
        :return: How it ended.
        :raises SchedulingError: Outside :meth:`SchedulingAlgorithm.schedule`.
        """

    @abstractmethod
    def resume(self, attempt: LiveAttempt, binding: ResourceBinding | None = None) -> ControlResult:
        """Resume a suspended attempt: reserve its processor slots again (by identity) and a worker slot, then
        ``SIGCONT`` its scope.

        ``no_room`` when the slots or a worker slot are taken (nothing changes); ``already`` when it is not
        suspended. With *binding* (the attempt's binding with other CPU slots in the share on its node, which
        must be free) it resumes there, and its scope's affinity moves to them as :meth:`rebind` moves it.

        :param attempt: The attempt.
        :param binding: Other free CPU slots to resume it on, or ``None`` for its own.
        :return: How it ended.
        :raises ValueError: For a binding that differs from the attempt's in more than those slots, or whose slots
            are not as many distinct slots of the node as the share has processors.
        :raises SchedulingError: Outside :meth:`SchedulingAlgorithm.schedule`.
        """

    @abstractmethod
    def set_gpu_mode(self, host: str, gpu_id: str, mode: GpuMode) -> GpuModeResult:
        """Set how a GPU may be placed: ``whole`` (no GPU shares), ``shared`` (only GPU shares) or ``auto`` (both,
        the default).

        The mode governs future placements only: running attempts are never moved or stopped. :class:`NodeView`
        and :class:`GpuView` objects returned earlier predate the change (call :meth:`nodes` again); :meth:`fits`,
        :meth:`admissible` and :meth:`default_binding` answer with the new mode at once. With ``whole``, the GPU's
        idle MPS daemon stops promptly once no share runs on it. With ``shared``, the GPU is unavailable to
        whole-GPU placements; a whole-node placement still takes every GPU of an idle node whatever its mode.

        A job that only modes keep from fitting stays ready and claimable (static eligibility ignores modes): when
        deliberately keeping it waiting, declare :meth:`hold`, but only when nothing else explains the wait (no MPS
        daemon on the node and every GPU's health ``ok``); otherwise the manager may go idle while a daemon would
        stop, or hide a GPU health problem. GPU health that the modes leave no way around blocks a job as usual.
        An algorithm that reserves for a waiting job (like ``aging``) must not protect a job its own modes exclude:
        such a job stays eligible but never fits.

        Modes cannot be set in :meth:`SchedulingAlgorithm.attach`; set them in every pass (an ``unchanged`` call
        is free and silent), before listing its jobs: :meth:`ready_jobs` and :meth:`blocked_jobs` assess with the
        modes at listing time. A mode lasts for the manager's lifetime; it is not kept across restarts.

        :param host: The node's host name.
        :param gpu_id: The GPU's device id.
        :param mode: The mode.
        :return: Whether the mode changed.
        :raises ValueError: For an unknown host or GPU id, a mode that is not a :data:`GpuMode`, or ``shared`` on a
            node that does not share its GPUs.
        :raises SchedulingError: Outside :meth:`SchedulingAlgorithm.schedule`.
        """

    @abstractmethod
    def rebind(self, attempt: LiveAttempt, cpus: frozenset[int]) -> RebindResult:
        """Move a running attempt to other CPUs (legal in a pass and in the hooks).

        Every thread of every process of the attempt's execution scope (:meth:`pids`) gets the affinity *cpus*.
        The scope is best effort (see :meth:`pids`). Where the attempt's share has CPU slot identities, *cpus*
        must be exactly a union of as many whole slots as it holds, each its own or free, and its reservation
        moves to them. The attempt's ``binding.json`` and runner context keep their launch-time values.
        ``unsupported`` for an attempt still starting (steer it through :meth:`start`), with a rendered
        parallel-launch prefix or confined launches, or not solely on this host.

        :param attempt: The attempt.
        :param cpus: The CPUs, a non-empty subset of :attr:`ManagerView.permitted_cpus`.
        :return: How it ended.
        :raises ValueError: For CPUs outside that set or, on slotted nodes, not such a union of slots.
        """


class SchedulingAlgorithm(ABC):
    """A scheduling algorithm: decides which ready jobs a manager starts, and when.

    One instance serves one manager for its lifetime. Every callback runs
    synchronously on the manager thread and delays supervision while it runs.

    :param options: The algorithm's options; kept as a read-only copy in :attr:`options`.
    """

    #: The algorithm's identity (its registry name when registered).
    name: ClassVar[str]

    def __init__(self, options: Mapping[str, str]) -> None:
        self.options: Mapping[str, str] = MappingProxyType(dict(options))

    def attach(self, interface: SchedulingInterface) -> None:
        """Prepare for serving the manager, once it is registered; raising refuses the manager's start.

        :param interface: The manager's interface.
        """

    @abstractmethod
    def schedule(self, interface: SchedulingInterface) -> None:
        """Make one scheduling pass.

        :param interface: The manager's interface.
        """

    def attempt_starting(self, interface: SchedulingInterface, attempt: LiveAttempt) -> None:
        """Observe an attempt about to run, before its runner starts; raising vetoes the launch.

        :param interface: The manager's interface.
        :param attempt: The attempt.
        """

    def attempt_ended(self, interface: SchedulingInterface, attempt: LiveAttempt, ending: AttemptEnding) -> None:
        """Observe the end of an attempt :meth:`attempt_starting` saw, called after its result is committed.

        When the manager closes with the attempt still running, or the commit fails, ``ending.classification``
        is ``None``.

        :param interface: The manager's interface.
        :param attempt: The attempt.
        :param ending: How it ended.
        """

    def detach(self, interface: SchedulingInterface) -> None:
        """Release what :meth:`attach` acquired; the manager is closing.

        :param interface: The manager's interface.
        """

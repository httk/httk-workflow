"""The :class:`~httk.workflow.scheduling.SchedulingInterface` of one :class:`~httk.workflow.manager.TaskManager`."""

import copy
import dataclasses
import logging
import math
import os
import re
import shutil
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import PurePosixPath
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, get_args

from . import _confine, _kernel, _manager_scheduling, _resource_choice, _topology
from ._allocation import bind_cpus_setting, format_cpulist
from ._attempt_scope import scope_pids, set_affinity
from ._launch_protocol import RESERVED_ENVIRONMENT_NAMES
from ._manager_binding import (
    Inventory,
    NodeShare,
    Placement,
    _Free,
    _plan,
    gpu_variable,
    release,
    swap_slots,
    validate_placement,
)
from ._manager_commit import retry_budget_available
from ._manager_scheduling import (
    Assessment,
    ReadyMemo,
    StaleKey,
    StaticMemo,
    consumable,
    current_step,
    effective_workflow,
    stale_key,
)
from ._resource_model import Alternative
from .models import placement_text
from .scheduling import (
    AttemptEnding,
    BlockedJob,
    Blocker,
    ControlResult,
    DomainView,
    GpuMode,
    GpuModeResult,
    GpuView,
    LaunchOptions,
    LaunchVeto,
    LiveAttempt,
    ManagerView,
    NodeBinding,
    NodeView,
    PriorityResult,
    ReadyJob,
    RebindResult,
    ResourceAlternative,
    ResourceBinding,
    ResourceChoice,
    SchedulingAlgorithm,
    SchedulingError,
    SchedulingInterface,
    StartResult,
    StopCause,
    StopResult,
)

if TYPE_CHECKING:
    from ._job import JobDefinition
    from ._state import StateDoc
    from .manager import RunningAttempt, TaskManager

_LOGGER = logging.getLogger("httk.workflow.manager")
#: The shortest delay :meth:`ManagerSchedulingInterface.request_wakeup` grants, in seconds.
WAKEUP_FLOOR = 0.1
#: A repeating algorithm error is reported at most this often, in seconds, after its first occurrence.
_ERROR_REPORT_INTERVAL = 60.0


_VARIABLE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


@dataclass(frozen=True)
class Steering:
    """The validated explicit choice, binding and launch options of one start.

    :param expected: What they were decided for (see :func:`~httk.workflow._manager_scheduling.stale_key`).
    :param choice: The explicit choice: the alternative's index and its consumable requirement, or ``None`` for the
        built-in one.
    :param placement: The explicit placement, or ``None`` for the built-in one.
    :param environment: Extra runner environment variables.
    :param cpus: The launcher's CPU affinity, or ``None``.
    :param wrapper: The wrapper argv, its program an absolute path (empty: none).
    :param launch_arguments: Arguments appended to the rendered launch prefix.
    """

    expected: StaleKey
    choice: tuple[int, Mapping[str, int]] | None = None
    placement: Placement | None = None
    environment: Mapping[str, str] = field(default_factory=dict)
    cpus: frozenset[int] | None = None
    wrapper: tuple[str, ...] = ()
    launch_arguments: tuple[str, ...] = ()


def confined_environment_problem(environment: Mapping[str, str]) -> str | None:
    """Return which extra variables a confined attempt would drop or replace, if any.

    These are the variables its environment filter drops or replaces, and the GPU visibility variables, which the
    ranks of its launches get from their launcher instead.

    :param environment: The extra variables.
    :return: The problem, or ``None``.
    """

    filtered = _confine.filtered_attempt_environment(environment)
    # The ranks of confined launches get GPU visibility from their launcher, never from the runner.
    changed = sorted(
        name for name, value in environment.items() if filtered.get(name) != value or name in RESERVED_ENVIRONMENT_NAMES
    )
    return f"confinement drops or replaces {', '.join(changed)}" if changed else None


def permitted_cpus() -> frozenset[int]:
    """Return the CPUs this process may run on (empty where that is unknown).

    :return: The CPUs.
    """

    try:
        return frozenset(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        return frozenset[int]()


def _integer(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _alternatives(job: ReadyJob) -> list[tuple[Alternative, Blocker | None]]:
    # The view's alternatives as the engine takes them; a fabricated view's shape errors are the plugin's.
    alternatives: object = job.alternatives
    if not isinstance(alternatives, tuple) or not alternatives:
        raise ValueError(f"a job view's alternatives must be a non-empty tuple: {alternatives!r}")
    result: list[tuple[Alternative, Blocker | None]] = []
    for view in alternatives:
        allowed = view.allowed if isinstance(view, ResourceAlternative) else None
        if (
            not isinstance(view, ResourceAlternative)
            or not _integer(view.index)
            or not isinstance(allowed, Mapping)
            or not all(isinstance(name, str) and _domain(pairs) for name, pairs in allowed.items())
            or not all(value is None or (_integer(value) and value >= 0) for value in _times(view).values())
        ):
            raise ValueError(f"a job view's alternative must be a valid ResourceAlternative: {view!r}")
        times = {name: value for name, value in _times(view).items() if value is not None}
        result.append((Alternative(view.index, MappingProxyType(dict(allowed)), MappingProxyType(times)), view.blocker))
    return result


def _times(view: ResourceAlternative) -> dict[str, int | None]:
    return {"maxtime": view.maxtime, "mintime": view.mintime, "warntime": view.warntime}


def _domain(pairs: object) -> bool:
    # Ascending, disjoint (min, max) pairs of non-negative integers, only the last one open.
    if not isinstance(pairs, tuple) or not pairs:
        return False
    previous = -1
    for index, pair in enumerate(pairs):
        if not isinstance(pair, tuple) or len(pair) != 2 or not _integer(pair[0]) or pair[0] <= previous:
            return False
        low, high = pair
        if high is None and index == len(pairs) - 1:
            continue
        if not _integer(high) or high < low:
            return False
        previous = high
    return True


def _eligible(job: ReadyJob) -> list[Alternative]:
    return [alternative for alternative, blocker in _alternatives(job) if blocker is None]


def _choice(job: ReadyJob, choice: object) -> tuple[Alternative, dict[str, int]]:
    # The unblocked alternative a choice names and its requirement: one allowed value of each of its labels.
    if not isinstance(choice, ResourceChoice):
        raise ValueError(f"a choice must be a ResourceChoice: {choice!r}")
    index = choice.alternative
    found = [alternative for alternative in _eligible(job) if _integer(index) and alternative.index == index]
    if not found:
        raise ValueError(f"a choice must name an unblocked alternative of the job: {index!r}")
    alternative = found[0]
    requirement: object = choice.requirement
    if not isinstance(requirement, Mapping) or set(requirement) != set(alternative.allowed):
        labels = sorted(alternative.allowed)
        raise ValueError(f"a choice of alternative {index} must give exactly {labels}: {requirement!r}")
    chosen = dict(requirement)
    for name, value in chosen.items():
        if not _integer(value) or not any(
            low <= value and (high is None or value <= high) for low, high in alternative.allowed[name]
        ):
            raise ValueError(f"a choice of alternative {index} gives {name} a value it does not allow: {value!r}")
    return alternative, chosen


def _view_key(job: ReadyJob) -> StaleKey:
    # What a start with steering is decided for, read off the view (see stale_key).
    pin: object = job.pin
    if pin is not None and (
        not isinstance(pin, ResourceChoice)
        or not _integer(pin.alternative)
        or not isinstance(pin.requirement, Mapping)
        or not all(isinstance(name, str) and _integer(value) for name, value in pin.requirement.items())
    ):
        raise ValueError(f"a job view's pin must be a ResourceChoice or None: {pin!r}")
    activation = None if job.state is None or job.state.activation is None else job.state.activation.get("id")
    return stale_key(
        (alternative for alternative, _ in _alternatives(job)),
        None if pin is None else (pin.alternative, pin.requirement),
        job.step,
        activation if isinstance(activation, str) else None,
        job.definition.digest,
    )


def _cpus(cpus: object, permitted: frozenset[int]) -> frozenset[int]:
    if (
        not isinstance(cpus, (set, frozenset))
        or not cpus
        or not all(isinstance(cpu, int) and not isinstance(cpu, bool) for cpu in cpus)
        or not cpus <= permitted
    ):
        raise ValueError(f"cpus must be a non-empty set of the manager's CPUs {format_cpulist(permitted)}: {cpus!r}")
    return frozenset(cpus)


def _words(label: str, value: object) -> tuple[str, ...]:
    if not isinstance(value, (tuple, list)) or not all(isinstance(word, str) and "\0" not in word for word in value):
        raise ValueError(f"{label} must be a sequence of strings without NUL: {value!r}")
    return tuple(value)


def _environment(environment: object) -> dict[str, str]:
    if not isinstance(environment, Mapping):
        raise ValueError(f"environment must be a mapping: {environment!r}")
    for name, value in environment.items():
        if not isinstance(name, str) or not _VARIABLE.fullmatch(name) or name.startswith("HTTK_"):
            raise ValueError(f"environment names must be variable names not starting with HTTK_: {name!r}")
        if not isinstance(value, str) or "\0" in value:
            raise ValueError(f"environment variable {name} must be a string without NUL")
    return dict(environment)


def _wrapper(wrapper: object) -> tuple[str, ...]:
    if wrapper is None:
        return ()
    words = _words("wrapper", wrapper)
    if not words:
        return ()
    # Resolved with the manager's PATH: the launcher's working directory is the job's untrusted run/ directory.
    found = shutil.which(words[0])
    if found is None:
        raise ValueError(f"the wrapper must name an executable program on the manager's PATH: {wrapper!r}")
    return (os.path.abspath(found), *words[1:])


def _identities(value: object) -> tuple[str, ...] | None:
    if value is not None and (not isinstance(value, tuple) or not all(isinstance(item, str) for item in value)):
        raise ValueError(f"cpu_slots and gpu_ids must be tuples of strings or None: {value!r}")
    return value


def _placement_of(inventory: Inventory, binding: ResourceBinding) -> Placement:
    # The plugin gives node shares; the GPU variable comes from the inventory's nodes, as assign() takes it.
    if not isinstance(binding, ResourceBinding) or not isinstance(binding.nodes, tuple):
        raise ValueError(f"a binding must be a ResourceBinding of a tuple of NodeBinding: {binding!r}")
    shares: list[NodeShare] = []
    for node in binding.nodes:
        if (
            not isinstance(node, NodeBinding)
            or not isinstance(node.host, str)
            or not isinstance(node.whole, bool)
            or not all(
                isinstance(count, int) and not isinstance(count, bool)
                for count in (node.procs, node.gpus, node.gpu_share, 0 if node.mem is None else node.mem)
            )
        ):
            raise ValueError(f"a node share needs a host, integer counts and a whole flag: {node!r}")
        gpu_ids, cpu_slots = _identities(node.gpu_ids), _identities(node.cpu_slots)
        shares.append(
            NodeShare(node.host, node.procs, node.mem, node.gpus, gpu_ids, cpu_slots, node.whole, node.gpu_share)
        )
    frees = {free.node.host: free for free in inventory.nodes}
    return Placement(
        tuple(shares), gpu_variable([(frees[share.host], share) for share in shares if share.host in frees])
    )


def _marker(local: "RunningAttempt") -> tuple[str, str]:
    # The attempt's unique runner variable, which marks its processes in /proc (see _attempt_scope).
    return "HTTK_WORKFLOW_CONTROL_DIR", str(local.control)


def resource_binding(placement: Placement) -> ResourceBinding:
    """Return the public view of a private placement.

    :param placement: The placement.
    :return: The binding.
    """

    return ResourceBinding(
        tuple(
            NodeBinding(
                share.host,
                share.procs,
                share.mem,
                share.gpus,
                share.gpu_ids,
                share.cpu_slots,
                share.whole,
                share.gpu_share,
            )
            for share in placement.nodes
        ),
        placement.gpu_variable,
    )


def _planned(inventory: Inventory | None, requirement: Mapping[str, int]) -> ResourceBinding | None:
    # What assign() would reserve, without reserving it (so the manager's own inventory needs no copy).
    shares = None if inventory is None else _plan(inventory, requirement)
    if shares is None:
        return None
    return resource_binding(Placement(tuple(share for _, share in shares), gpu_variable(shares)))


class ManagerSchedulingInterface(SchedulingInterface):
    """The scheduling interface bound to one manager.

    It owns the per-pass state (the window listed for the pass, the fit and
    what-if caches, whether an action changed workflow state, the hold), the
    wakeup request, the latch of owner loss and of manager-internal errors, and
    the waiting-age table of the ready jobs this manager has seen. Every query
    reaching manager internals runs guarded: an exception they raise inside a
    pass is the manager's own, latched and raised again after the pass whatever
    the algorithm caught.

    :param manager: The manager.
    :param algorithm: Its algorithm.
    """

    def __init__(self, manager: "TaskManager", algorithm: SchedulingAlgorithm) -> None:
        self._manager = manager
        self._algorithm = algorithm
        self.logger = logging.getLogger("httk.workflow.scheduling." + manager.scheduling_name)
        # The thread running the current pass, or None between passes.
        self._pass_thread: int | None = None
        self._window: tuple[ReadyJob, ...] | None = None
        self._blocked: tuple[BlockedJob, ...] = ()
        # The listed reference of each job of the window, by job id.
        self._refs: dict[str, _kernel.JobRef] = {}
        self._fit_memo: dict[tuple[tuple[str, int], ...], bool] = {}
        # The built-in choice of an alternative now, by its key; cleared with _fit_memo.
        self._choice_memo: dict[object, dict[str, int] | None] = {}
        # Whether an alternative's minimum never fits this manager (its static blocker), by its key, for the pass.
        self._static: StaticMemo = {}
        # The what-if counts and inventory per set of released attempt ids.
        self._what_ifs: dict[frozenset[str], tuple[dict[str, int], Inventory | None]] = {}
        self._changed = False
        self._hold: str | None = None
        # Whether confinement blocks starts this pass (probed once per pass), or None before.
        self._confinement_held: bool | None = None
        self._latched: Exception | None = None
        # Whether an attempt hook runs now: mutating actions are refused in it, even during a pass.
        self._in_hook = False
        # The thread running the current hook: only it may use the hook's interface calls.
        self._hook_thread: int | None = None
        #: The hold the last pass declared, or ``None`` (also once a tick skipped the pass).
        self.last_hold: str | None = None
        #: The shortest delay requested for the next pass, or ``None``; the manager's next sleep consumes it.
        self.wakeup: float | None = None
        #: The consecutive passes whose ``schedule`` raised.
        self.failures = 0
        # When each algorithm error type was last reported (monotonic) and how often it repeated since.
        self._errors: dict[type[BaseException], tuple[float, int]] = {}
        # Waiting age by job id: [waiting since (epoch), attempts_total at that time, rotation last seen in].
        self._waiting: dict[str, list[float]] = {}
        self._rotation = 0

    # -- the pass -----------------------------------------------------------------------------------------------------

    def run_pass(self) -> bool:
        """Run one ``schedule`` pass of the algorithm.

        :return: Whether an action of the pass changed workflow state.
        :raises httk.workflow._kernel.OwnerLost: When an action observed the loss of the manager's ownership.
        """

        assert self._pass_thread is None, "a scheduling pass is not re-entrant"
        self._pass_thread = threading.get_ident()
        self._changed, self._hold, self._latched = False, None, None
        try:
            self._algorithm.schedule(self)
        except Exception as exc:
            if self._latched is None:
                self.failures += 1
                self._report_error(exc)
        else:
            self.failures = 0
        finally:
            self._pass_thread = None
            self.last_hold = self._hold
            self._window, self._blocked, self._refs, self._fit_memo, self._what_ifs = None, (), {}, {}, {}
            self._choice_memo, self._static = {}, {}
            self._confinement_held = None
        if self._latched is not None:
            raise self._latched
        return self._changed

    def _report_error(self, exc: Exception, *, hook: str | None = None) -> None:
        kind = type(exc)
        now = time.monotonic()
        last = self._errors.get(kind)
        if last is not None and now - last[0] < _ERROR_REPORT_INTERVAL:
            self._errors[kind] = (last[0], last[1] + 1)
            return
        name = self._manager.scheduling_name
        repeated = "" if last is None or not last[1] else f" ({last[1]} more since the last report)"
        fields = self._manager._event("scheduling_failed", algorithm=name)
        fields.update({"failures": self.failures} if hook is None else {"hook": hook})
        _LOGGER.error(
            "scheduling algorithm %s failed: %s%s",
            name,
            exc,
            repeated,
            exc_info=last is None,
            extra=fields,
        )
        self._errors[kind] = (now, 0)

    def _in_pass(self, name: str) -> None:
        if self._pass_thread != threading.get_ident():
            raise SchedulingError(f"{name} is legal only inside the algorithm's schedule()")
        if self._latched is not None:
            raise self._latched

    def _mutating(self, name: str) -> None:
        if self._in_hook:
            raise SchedulingError(f"{name} is not legal inside an attempt hook")
        self._in_pass(name)

    def _in_callback(self, name: str) -> None:
        if not self._in_hook:
            self._in_pass(name)
            return
        if self._hook_thread != threading.get_ident():
            raise SchedulingError(f"{name} is legal only on the thread running the attempt hook")
        if self._latched is not None:
            raise self._latched

    def _guarded[T](self, call: Callable[[], T]) -> T:
        # Manager internals: inside a pass or hook, the first exception they raise is latched and raised again after
        # it.
        try:
            return call()
        except Exception as exc:
            if (self._pass_thread is not None or self._in_hook) and self._latched is None:
                self._latched = exc
            raise

    @property
    def latched(self) -> Exception | None:
        """The owner loss or manager-internal error latched by the current pass or the last hook, or ``None``."""

        return self._latched

    # -- the attempt hooks --------------------------------------------------------------------------------------------

    def _hook(self, call: Callable[[], None]) -> Exception | None:
        # One hook, inside a pass (attempt_starting, from start) or outside one: the owner loss or internal error its
        # interface calls produced is raised again after it, whatever the plugin caught; its own exception is returned.
        assert not self._in_hook, "attempt hooks are not re-entrant"
        if self._pass_thread is None:
            self._latched = None
        self._in_hook, self._hook_thread = True, threading.get_ident()
        error: Exception | None = None
        try:
            call()
        except Exception as exc:
            error = exc
        finally:
            self._in_hook, self._hook_thread = False, None
        if self._latched is not None:
            raise self._latched
        return error

    def attempt_starting(self, local: "RunningAttempt") -> Exception | None:
        """Run the algorithm's ``attempt_starting`` for an attempt whose runner has not run yet.

        :param local: The attempt's provisional record (in the manager's running attempts, still starting).
        :return: What the hook raised, which vetoes the launch, or ``None``.
        :raises Exception: The owner loss or manager-internal error latched by the hook's interface calls.
        """

        local.announced = True
        view = self._live(local)
        error = self._hook(lambda: self._algorithm.attempt_starting(self, view))
        if isinstance(error, LaunchVeto):
            name = self._manager.scheduling_name
            _LOGGER.info(
                "scheduling algorithm %s vetoed attempt %s of %s: %s",
                name,
                local.attempt_id,
                local.owned.job_key,
                error,
                extra=self._manager._event("attempt_vetoed", local.owned, attempt_id=local.attempt_id, algorithm=name),
            )
        elif error is not None:
            self._report_error(error, hook="attempt_starting")
        return error

    def attempt_ended(self, local: "RunningAttempt", ending: AttemptEnding, *, quiet: bool = False) -> None:
        """Run the algorithm's ``attempt_ended``, once, for an attempt ``attempt_starting`` saw (advisory).

        The attempt's result is already committed: only an owner loss the hook's interface calls produced
        propagates; a manager-internal error they produced is reported and leaves the committed result alone.

        :param local: The attempt's record.
        :param ending: How it ended.
        :param quiet: Raise nothing, not even a latched owner loss (fail-stop, or an error already propagating).
        :raises httk.workflow._kernel.OwnerLost: Without *quiet*, when the hook's interface calls observed the loss
            of the manager's ownership.
        """

        if not local.announced:
            return
        local.announced = False
        try:
            view = self._live(local)
            error = self._hook(lambda: self._algorithm.attempt_ended(self, view, ending))
        except _kernel.OwnerLost:
            if quiet:
                return
            raise
        except Exception as exc:
            if self._latched is exc:
                # Not the pass's: it ends here.
                self._latched = None
            if not quiet:
                name = self._manager.scheduling_name
                _LOGGER.error(
                    "the manager failed while scheduling algorithm %s observed the end of attempt %s: %s",
                    name,
                    local.attempt_id,
                    exc,
                    exc_info=exc,
                    extra=self._manager._event("scheduling_failed", algorithm=name, hook="attempt_ended"),
                )
            return
        if error is not None:
            self._report_error(error, hook="attempt_ended")

    # -- queries ------------------------------------------------------------------------------------------------------

    @property
    def manager(self) -> ManagerView:
        """The manager, as it is now."""

        return self._guarded(self._manager_view)

    def _manager_view(self) -> ManagerView:
        manager = self._manager
        settings = manager._effective_settings()
        allocation = manager.allocation
        return ManagerView(
            manager_id=manager.manager_id,
            hostname=manager.hostname,
            scheduling=manager.scheduling_name,
            options=manager.scheduling_options,
            pools=manager.pools,
            accept_any_pool=manager.accept_any_pool,
            capabilities=manager.capabilities,
            placement_prefixes=tuple(placement_text(prefix) for prefix in manager.placement_prefixes),
            maximum_workers=manager.maximum_workers,
            capacity=MappingProxyType(dict(manager.resources)),
            end_time=manager.end_time,
            drain_start=manager.drain_start,
            draining=manager._draining,
            allocation_kind=None if allocation is None else allocation.kind,
            cpus_per_proc=1 if allocation is None else allocation.cpus_per_proc,
            permitted_cpus=permitted_cpus(),
            has_inventory=manager._inventory is not None,
            cpu_binding=bind_cpus_setting(settings),
            confined=self._confined(settings),
            cancel_grace_seconds=manager.cancel_grace_seconds,
        )

    def _confined(self, settings: Mapping[str, Any] | None = None) -> bool:
        # The effective manager.confine; an invalid setting holds confined starts anyway.
        manager = self._manager
        try:
            return manager._confine_mode(manager._effective_settings() if settings is None else settings) == "bwrap"
        except ValueError:
            return False

    def now(self) -> float:
        """Return the current epoch time in seconds.

        :return: The time.
        """

        return time.time()

    def monotonic(self) -> float:
        """Return a monotonic clock reading in seconds.

        :return: The reading.
        """

        return time.monotonic()

    def free(self) -> Mapping[str, int]:
        """Return the manager's free capacity per resource.

        :return: The free capacity.
        """

        return MappingProxyType(self._guarded(self._manager._available_resources))

    def workers_free(self) -> int:
        """Return the free worker slots.

        :return: The count.
        """

        manager = self._manager
        return self._guarded(lambda: max(0, manager.maximum_workers - manager._busy_workers()))

    def has_room(self) -> bool:
        """Return whether a start could succeed now: a worker slot is free, neither ``procs`` nor ``mem`` is
        exhausted, the manager is not draining and confinement is available.

        :return: Whether there is room to start anything.
        """

        return self._guarded(self._room)

    def _room(self) -> bool:
        manager = self._manager
        return not manager._draining and _manager_scheduling.has_room(manager) and not self._held_by_confinement()

    def _held_by_confinement(self) -> bool:
        # Probed once per pass (outside a pass, on every call).
        if self._confinement_held is None or self._pass_thread is None:
            self._confinement_held = self._manager._confinement_blocked() is not None
        return self._confinement_held

    def suspended_count(self) -> int:
        """Return how many of the manager's attempts are suspended.

        :return: The count.
        """

        return self._guarded(lambda: sum(local.suspended for local in self._manager._running.values()))

    def nodes(self) -> tuple[NodeView, ...]:
        """Return the nodes of the manager's inventory (empty without one).

        :return: The nodes.
        """

        return self._guarded(self._node_views)

    def _node_views(self) -> tuple[NodeView, ...]:
        manager = self._manager
        inventory = manager._inventory
        if inventory is None:
            return ()
        return tuple(
            NodeView(
                host=free.node.host,
                local=free.node.local,
                gpu_variable=free.node.gpu_variable,
                procs=free.node.procs,
                mem=free.node.mem,
                gpus=free.node.gpus,
                free_procs=free.procs,
                free_mem=free.mem,
                free_gpus=free.gpus,
                free_gpu_ids=None if free.gpu_ids is None else tuple(free.gpu_ids),
                free_cpu_slots=None if free.cpu_slots is None else tuple(free.cpu_slots),
                holders=free.holders,
                whole=free.whole,
                shares_gpus=free.shares_gpus,
                step_exclusive=free.step_exclusive,
                gpu_devices=_gpu_views(free, manager._gpu_uuids if free.shares_gpus else {}),
                domains=_domain_views(free, manager._topology),
            )
            for free in inventory.nodes
        )

    def ready_jobs(self) -> tuple[ReadyJob, ...]:
        """Return the eligible jobs of the current discovery window, in ``(priority, order_key)`` order.

        Listing is a pass operation: it advances the manager's discovery cursor.

        :return: The jobs.
        :raises httk.workflow.scheduling.SchedulingError: Outside the algorithm's ``schedule``.
        """

        self._in_pass("ready_jobs")
        if self._window is None:
            self._window = self._guarded(self._list_window)
        return self._window

    def _list_window(self) -> tuple[ReadyJob, ...]:
        # One bounded window of ready (discovery_budget jobs, resumed from the cursor next pass), each job read
        # (memoized) and assessed; the snapshot every decision of the pass starts from.
        manager = self._manager
        refs = list(
            _kernel.list_jobs(
                manager.workspace,
                "ready",
                prefixes=manager.placement_prefixes,
                limit=manager.discovery_budget,
                start=manager._cursor,
            )
        )
        # A short window reached the end: the next pass starts over.
        manager._cursor = refs[-1].cursor if len(refs) == manager.discovery_budget else None
        # ponytail: the memo keeps only this window, so a ready queue wider than discovery_budget re-reads every job;
        # keep a whole rotation's entries if such queues make ticks slow.
        memo: ReadyMemo = {}
        now = self.now()
        jobs: list[ReadyJob] = []
        blocked: list[tuple[tuple[int, str], BlockedJob]] = []
        refs_by_id: dict[str, _kernel.JobRef] = {}
        for ref in refs:
            loaded, ctime = _manager_scheduling.read_ready_memoized(manager, ref, memo)
            if loaded is None:
                continue
            job, doc = loaded
            since = self._waiting_since(ref.job_id, doc, ctime, now)
            assessment = _manager_scheduling.assess(manager, job, doc, self._static)
            if (blocker := assessment.blocker) is not None:
                _LOGGER.debug("skipping ready job %s: %s %s", ref.job_key, *blocker)
                blocked.append(((ref.priority, ref.cursor), _blocked_view(ref, job, doc, assessment, blocker)))
                continue
            refs_by_id[ref.job_id] = ref
            jobs.append(_ready_view(ref, job, doc, assessment, since))
        manager._ready_memo = memo
        self._blocked = tuple(view for _key, view in sorted(blocked, key=lambda item: item[0]))
        if manager._cursor is None:
            # A rotation ended: forget the jobs not seen in the last two full rotations (they left ready).
            self._rotation += 1
            self._waiting = {key: entry for key, entry in self._waiting.items() if entry[2] >= self._rotation - 2}
        self._refs = refs_by_id
        return tuple(sorted(jobs, key=lambda item: (item.priority, item.order_key)))

    def _waiting_since(self, job_id: str, doc: "StateDoc | None", ctime: float | None, now: float) -> float:
        # Carried across renames by job id; a new attempt (here or elsewhere) starts a new waiting episode, seeded
        # like a first observation from the directory's ctime (bounded by now).
        counters = None if doc is None else doc.counters
        attempts = counters.get("attempts_total", 0) if counters is not None else 0
        attempts = attempts if isinstance(attempts, int) else 0
        entry = self._waiting.get(job_id)
        if entry is None or entry[1] != attempts:
            entry = [now if ctime is None else min(ctime, now), attempts, self._rotation]
            self._waiting[job_id] = entry
        entry[2] = self._rotation
        return entry[0]

    def blocked_jobs(self) -> tuple[BlockedJob, ...]:
        """Return the jobs of the current window this manager may not run, with why (a pass operation).

        :return: The jobs, in ``(priority, order_key)`` order.
        :raises httk.workflow.scheduling.SchedulingError: Outside the algorithm's ``schedule``.
        """

        self._in_pass("blocked_jobs")
        self.ready_jobs()
        return self._blocked

    def refresh(self, job: ReadyJob) -> ReadyJob | Blocker | None:
        """Re-read one ready job without claiming it: one locate, one read.

        :param job: The job's earlier view.
        :return: Its current view, its blocker, or ``None`` when it is no longer ready.
        :raises httk.workflow.scheduling.SchedulingError: Outside the algorithm's ``schedule`` and the attempt hooks.
        """

        self._in_callback("refresh")
        job_id, placement = job.job_id, PurePosixPath(job.definition.placement)
        return self._guarded(lambda: self._refresh(job_id, placement))

    def _refresh(self, job_id: str, placement: PurePosixPath) -> ReadyJob | Blocker | None:
        ref = _kernel.locate(self._manager.workspace, job_id, placement_hint=placement, include_owned=False)
        return None if ref is None or ref.state != "ready" else self._view(ref)

    def _view(self, ref: _kernel.JobRef) -> ReadyJob | Blocker | None:
        # One ready job read and assessed now; inside a pass its reference serves a later start of the pass.
        manager = self._manager
        loaded, ctime = _manager_scheduling.read_ready_memoized(manager, ref, {})
        if loaded is None:
            return None
        job, doc = loaded
        in_pass = self._pass_thread is not None
        assessment = _manager_scheduling.assess(manager, job, doc, self._static if in_pass else None)
        if assessment.blocker is not None:
            return assessment.blocker
        if in_pass:
            self._refs[ref.job_id] = ref
        return _ready_view(ref, job, doc, assessment, self._waiting_since(ref.job_id, doc, ctime, self.now()))

    def choose(
        self, job: ReadyJob, *, alternative: int | None = None, released: Sequence[LiveAttempt] = ()
    ) -> ResourceChoice | None:
        """Return the built-in choice for the job: its first unblocked alternative whose minimum fits, scaled.

        :param job: The job.
        :param alternative: Choose only within this unblocked alternative's index, or ``None`` for any.
        :param released: Answer as if these running attempts had ended.
        :return: The choice, or ``None`` when no alternative fits.
        :raises ValueError: For an index that is not one of the job's unblocked alternatives.
        """

        # The plugin's arguments are read outside the guard: a bug there is the plugin's, never latched.
        candidates = _eligible(job)
        if alternative is not None:
            candidates = [item for item in candidates if _integer(alternative) and item.index == alternative]
            if not candidates:
                raise ValueError(f"not an unblocked alternative of the job: {alternative!r}")
        ids = frozenset(attempt.attempt_id for attempt in released)
        found = self._guarded(lambda: self._choose(candidates, ids))
        return None if found is None else ResourceChoice(found[0].index, MappingProxyType(found[1]))

    def _choose(
        self, candidates: Sequence[Alternative], ids: frozenset[str]
    ) -> tuple[Alternative, dict[str, int]] | None:
        if ids:
            return _manager_scheduling.builtin_choice(candidates, *self._what_if(ids))
        available, inventory = self._what_if(ids)
        for alternative in candidates:
            if alternative.key in self._choice_memo:
                chosen = self._choice_memo[alternative.key]
            else:
                chosen = _resource_choice.choose(alternative, available, inventory)
                if self._pass_thread is not None:
                    # Memoized within the pass only, until the next start changes the reservations.
                    self._choice_memo[alternative.key] = chosen
            if chosen is not None:
                return alternative, dict(chosen)
        return None

    def fits(
        self, job: ReadyJob, choice: ResourceChoice | None = None, *, released: Sequence[LiveAttempt] = ()
    ) -> bool:
        """Return whether the job fits the free resources: some unblocked alternative's minimum, or *choice*.

        :param job: The job.
        :param choice: A choice for the job, or ``None``.
        :param released: Answer as if these running attempts had ended.
        :return: Whether it fits.
        :raises ValueError: For a choice that is not one for the job.
        """

        # The plugin's arguments are read outside the guard: a bug there is the plugin's, never latched.
        ids = frozenset(attempt.attempt_id for attempt in released)
        if choice is not None:
            return self._fits(_choice(job, choice)[1], ids)
        return any(self._fits(alternative.minimum, ids) for alternative in _eligible(job))

    def _fits(self, requirement: dict[str, int], ids: frozenset[str]) -> bool:
        if ids:
            return self._guarded(lambda: _manager_scheduling.fits_free(*self._what_if(ids), requirement))
        key = tuple(sorted(requirement.items()))
        if key in self._fit_memo:
            return self._fit_memo[key]
        fits = self._guarded(lambda: _manager_scheduling.fits_now(self._manager, requirement))
        if self._pass_thread is not None:
            # Memoized within the pass only, until the next start changes the reservations.
            self._fit_memo[key] = fits
        return fits

    def _availability_changed(self) -> None:
        # A start, suspension, resumption, GPU mode change or slot swap changed what is free: forget what fit.
        self._fit_memo.clear()
        self._choice_memo.clear()
        self._what_ifs.clear()

    def _what_if(self, released: frozenset[str]) -> tuple[dict[str, int], Inventory | None]:
        # The free counts and inventory as if the released attempts had ended: the manager's own (never changed by
        # the caller) without any, else copies, cached per released set within the pass.
        manager = self._manager
        if not released:
            return manager._available_resources(), manager._inventory
        if released in self._what_ifs:
            return self._what_ifs[released]
        inventory = None if manager._inventory is None else copy.deepcopy(manager._inventory)
        for free in () if inventory is None else inventory.nodes:
            # As if the released attempts had ended, their MPS daemons stop too (modes and health stay).
            free.daemons.clear()
        kept: list[RunningAttempt] = []
        for local in manager._running.values():
            if local.attempt_id not in released:
                kept.append(local)
            elif inventory is not None and (held := manager._held_placement(local)) is not None:
                release(inventory, held)
        available = _manager_scheduling.available_resources(manager.resources, kept)
        if inventory is not None:
            available.update({name: value for name, value in inventory.free().items() if name in available})
        if self._pass_thread is not None:
            self._what_ifs[released] = (available, inventory)
        return available, inventory

    def admissible(self, job: ReadyJob, choice: ResourceChoice | None = None) -> bool:
        """Return whether :meth:`start` could start the job (with *choice*) now: :meth:`has_room` and it fits.

        :param job: The job.
        :param choice: A choice for the job, or ``None``.
        :return: Whether it is admissible.
        :raises ValueError: For a choice that is not one for the job.
        """

        if choice is not None:
            _choice(job, choice)
        return self.has_room() and self.fits(job, choice)

    def default_binding(
        self, job: ReadyJob, choice: ResourceChoice | None = None, *, released: Sequence[LiveAttempt] = ()
    ) -> ResourceBinding | None:
        """Return the binding the built-in placement would give the job, with *choice* or the built-in one, now.

        :param job: The job.
        :param choice: A choice for the job, or ``None`` for the built-in one.
        :param released: Answer as if these running attempts had ended.
        :return: The binding, or ``None`` when it does not fit or there is no inventory.
        :raises ValueError: For a choice that is not one for the job, or none for a job with a label of more than
            one allowed value.
        """

        if choice is None:
            if any(not alternative.fixed for alternative in _eligible(job)):
                raise ValueError("a job whose alternatives allow more than one value of a label needs a choice")
            picked = self.choose(job, released=released)
            if picked is None:
                return None
            requirement = dict(picked.requirement)
        else:
            requirement = _choice(job, choice)[1]
        ids = frozenset(attempt.attempt_id for attempt in released)
        if self._manager._inventory is None or not self._fits(requirement, ids):
            return None
        return self._guarded(lambda: _planned(self._what_if(ids)[1], requirement))

    def running(self) -> tuple[LiveAttempt, ...]:
        """Return the attempts this manager runs.

        :return: The attempts.
        """

        return self._guarded(lambda: tuple(self._live(local) for local in self._manager._running.values()))

    def _live(self, local: "RunningAttempt") -> LiveAttempt:
        job, doc = local.job, local.doc
        reservation = consumable(local.resources)
        if local.suspended and (local.placement is None or self._manager._released_share(local) is not None):
            # Released by the suspension; a whole node stays the attempt's.
            reservation.pop("procs", None)
        return LiveAttempt(
            attempt_id=local.attempt_id,
            job_id=job.id,
            job_key=job.job_key,
            priority=local.owned.from_priority,
            workflow_id=effective_workflow(job, doc)[0],
            step=current_step(job, doc),
            definition=job,
            state=doc,
            reservation=MappingProxyType(reservation),
            choice=ResourceChoice(local.alternative, MappingProxyType(consumable(local.resources))),
            binding=None if local.placement is None else resource_binding(local.placement),
            started_at=local.started_at,
            elapsed=time.monotonic() - local.started,
            maxtime=local.maxtime,
            deadline=local.deadline,
            stop_warning=local.stop_warning,
            pid=local.process.pid,
            launch=local.launch,
            confined=local.launches is not None,
            suspended=local.suspended,
            stopping=_stop_cause(local),
            requeues_if_stopped=_requeues(local),
            phase="starting" if local.starting else "running",
            pinned=not job.reselect_resources,
        )

    def pids(self, attempt: LiveAttempt) -> tuple[int, ...]:
        """Return the processes of the attempt's execution scope on this host (legal in a pass and in the hooks).

        :param attempt: The attempt.
        :return: The pids, empty once it ended.
        :raises httk.workflow.scheduling.SchedulingError: Outside the algorithm's ``schedule`` and the attempt hooks.
        """

        self._in_callback("pids")
        attempt_id = attempt.attempt_id
        return self._guarded(lambda: self._pids(attempt_id))

    def _pids(self, attempt_id: str) -> tuple[int, ...]:
        local = self._manager._running.get(attempt_id)
        return () if local is None else scope_pids(local.process.pid, _marker(local))

    def hold(self, reason: str) -> None:
        """Declare that this pass deliberately withholds the eligible jobs it did not start.

        :param reason: Why, for the census.
        """

        self._mutating("hold")
        self._hold = str(reason)

    def request_wakeup(self, seconds: float) -> None:
        """Ask for the next pass no later than *seconds* from now (at least 0.1 s; the next sleep only).

        :param seconds: The delay.
        :raises ValueError: If *seconds* is not a finite number.
        """

        if not math.isfinite(seconds):
            raise ValueError(f"a wakeup delay must be a finite number of seconds: {seconds!r}")
        seconds = max(WAKEUP_FLOOR, float(seconds))
        self.wakeup = seconds if self.wakeup is None else min(self.wakeup, seconds)

    # -- actions ------------------------------------------------------------------------------------------------------

    def start(
        self,
        job: ReadyJob,
        *,
        choice: ResourceChoice | None = None,
        binding: ResourceBinding | None = None,
        options: LaunchOptions | None = None,
    ) -> StartResult:
        """Claim the job and launch its next attempt.

        The job is re-assessed once owned and launched with *choice* (if its alternative is still unblocked) or the
        built-in choice, if it fits. An explicit *choice*, *binding* and the *options* are validated before the
        claim (a binding whose resources are taken now is ``no_room``, unclaimed); once owned, a job whose
        alternatives, pin, step, activation or ``job.json`` digest differ from the view, or whose binding or
        environment no longer validates, is released untouched (``stale``).

        :param job: The job.
        :param choice: The exact choice to launch with, or ``None`` for the built-in one.
        :param binding: The exact node shares to reserve (by their slot and GPU identities), or ``None`` for the
            built-in placement.
        :param options: Launch steering, or ``None``.
        :return: How it ended.
        :raises ValueError: For a choice, binding or options that cannot apply to the view (see
            :class:`~httk.workflow.scheduling.LaunchOptions`), or a binding without a node inventory.
        :raises httk.workflow.scheduling.SchedulingError: Outside the algorithm's ``schedule``.
        """

        self._mutating("start")
        job_id, placement = job.job_id, PurePosixPath(job.definition.placement)
        if choice is None and binding is None and options is None:
            return self._guarded(lambda: self._start(job_id, placement, None))
        # The plugin's arguments are checked outside the guard: their errors are the plugin's, never latched.
        steering, problem = self._steering(job, choice, binding, options)
        if problem is not None:
            return StartResult("no_room", detail=problem)
        return self._guarded(lambda: self._start(job_id, placement, steering))

    def _steering(
        self,
        job: ReadyJob,
        choice: ResourceChoice | None,
        binding: ResourceBinding | None,
        options: LaunchOptions | None,
    ) -> tuple[Steering, str | None]:
        # The validated steering, and why its binding cannot be reserved now.
        expected = _view_key(job)
        eligible = _eligible(job)
        picked = None if choice is None else _choice(job, choice)
        inventory = self._manager._inventory
        placement = problem = None
        if binding is not None:
            if inventory is None:
                raise ValueError("explicit bindings need a node inventory")
            placement = _placement_of(inventory, binding)
            if picked is None:
                if any(not alternative.fixed for alternative in eligible):
                    raise ValueError("a binding for a job whose alternatives allow more than one value needs a choice")
                # Those whose minimum fits now first (as choose and so default_binding would), else in order.
                fitting = self._guarded(
                    lambda: [item for item in eligible if _manager_scheduling.fits_now(self._manager, item.minimum)]
                )
                picked = _matched(inventory, [*fitting, *(item for item in eligible if item not in fitting)], placement)
            problem = validate_placement(inventory, picked[1], placement)
        chosen = None if picked is None else (picked[0].index, MappingProxyType(picked[1]))
        if options is None:
            return Steering(expected, chosen, placement), problem
        if not isinstance(options, LaunchOptions):
            raise ValueError(f"options must be LaunchOptions: {options!r}")
        environment = _environment(options.environment)
        confined: bool = bool(environment) and self._guarded(lambda: self._confined())
        if confined and (text := confined_environment_problem(environment)):
            raise ValueError(f"a confined attempt cannot take this environment: {text}")
        cpus = None
        if options.cpus is not None:
            cpus = _cpus(options.cpus, permitted_cpus())
            if self._guarded(lambda: self._slotted(placement, eligible, None if picked is None else picked[1])):
                raise ValueError("this binding has CPU slot identities: choose its CPUs through its cpu_slots")
        wrapper = _wrapper(options.wrapper)
        arguments = _words("launch_arguments", options.launch_arguments)
        steering = Steering(expected, chosen, placement, environment, cpus, wrapper, arguments)
        return steering, problem

    def _slotted(
        self, placement: Placement | None, eligible: Sequence[Alternative], requirement: Mapping[str, int] | None
    ) -> bool:
        # Whether the attempt's CPUs on this host have slot identities: the local share of the explicit placement,
        # or of the built-in one planned now for the choice (which the launch reserves unless the job changes, then
        # stale).
        manager = self._manager
        if manager._inventory is None:
            return False
        if placement is None:
            if requirement is None:
                found = _manager_scheduling.builtin_choice(eligible, manager._available_resources(), manager._inventory)
                if found is None:
                    return False
                requirement = found[1]
            shares = _plan(manager._inventory, requirement)
            if shares is None:
                return False
            placement = Placement(tuple(share for _, share in shares), None)
        local = manager._local_share(placement)
        return local is not None and local[0].cpu_slots is not None

    def _start(self, job_id: str, placement: PurePosixPath, steering: Steering | None) -> StartResult:
        manager = self._manager
        # Checked before claiming, so a manager without room or serving touches no job.
        if manager._draining:
            return StartResult("no_room", detail="draining")
        if not _manager_scheduling.has_room(manager):
            return StartResult("no_room")
        if self._held_by_confinement():
            return StartResult("held", detail="confinement is unavailable")
        ref = self._refs.pop(job_id, None)
        if ref is None:
            ref = _kernel.locate(manager.workspace, job_id, placement_hint=placement, include_owned=False)
            if ref is None or ref.state != "ready":
                return StartResult("lost", detail="the job is no longer ready")
        self._availability_changed()
        before = set(manager._running)
        status, detail = manager._claim_and_start(ref, steering)
        self._changed |= status != "lost"
        if status != "started":
            return StartResult(status, detail=detail)
        (attempt_id,) = set(manager._running) - before
        return StartResult(status, attempt=self._live(manager._running[attempt_id]))

    def stop(self, attempt: LiveAttempt, reason: str, *, allow_failure: bool = False) -> StopResult:
        """Stop a running attempt (the drain rule): it ends ``owner_lost``, unclean, unless it publishes an outcome.

        :param attempt: The attempt.
        :param reason: Why, for the job's failure message.
        :param allow_failure: Stop it even when that fails the job.
        :return: How it ended.
        :raises httk.workflow.scheduling.SchedulingError: Outside the algorithm's ``schedule``.
        """

        self._mutating("stop")
        attempt_id, reason = attempt.attempt_id, str(reason)
        return self._guarded(lambda: self._stop(attempt_id, reason, allow_failure))

    def _stop(self, attempt_id: str, reason: str, allow_failure: bool) -> StopResult:
        manager = self._manager
        local = manager._running.get(attempt_id)
        if local is None:
            return StopResult("ended")
        if local.process.poll() is not None:
            return StopResult("ended", detail="the runner exited; its process group is being reaped")
        if (cause := _stop_cause(local)) is not None:
            return StopResult("already_stopping", detail=cause)
        if not allow_failure and not _requeues(local):
            return StopResult("would_fail", detail="owner_lost is not retried for the job or its budgets are spent")
        manager._preempt_attempt(local, reason)
        self._changed = True
        return StopResult("stopping")

    def set_priority(self, job: ReadyJob, priority: int) -> PriorityResult:
        """Change a ready job's priority durably: claim, reconcile and release it under *priority*.

        :param job: The job.
        :param priority: The new priority, from 0 to 999.
        :return: How it ended.
        :raises ValueError: For a priority outside 0 to 999.
        :raises httk.workflow.scheduling.SchedulingError: Outside the algorithm's ``schedule``.
        """

        self._mutating("set_priority")
        if isinstance(priority, bool) or not isinstance(priority, int) or not 0 <= priority <= 999:
            raise ValueError(f"a priority must be an integer from 0 to 999: {priority!r}")
        if job.priority == priority:
            return PriorityResult("unchanged")
        job_id, placement = job.job_id, PurePosixPath(job.definition.placement)
        return self._guarded(lambda: self._set_priority(job_id, placement, priority))

    def _set_priority(self, job_id: str, placement: PurePosixPath, priority: int) -> PriorityResult:
        manager = self._manager
        ref = self._refs.pop(job_id, None)
        if ref is None:
            ref = _kernel.locate(manager.workspace, job_id, placement_hint=placement, include_owned=False)
            if ref is None or ref.state != "ready":
                return PriorityResult("lost", detail="the job is no longer ready")
        released = manager._claim_and_reprioritize(ref, priority)
        self._changed |= released != "lost"
        if isinstance(released, str):
            return PriorityResult(released)
        view = self._view(released)
        if isinstance(view, ReadyJob):
            return PriorityResult("changed", job=view)
        return PriorityResult("changed", detail=None if view is None else "no longer eligible here: " + " ".join(view))

    def suspend(self, attempt: LiveAttempt) -> ControlResult:
        """Stop a running attempt's execution scope and release its worker slot and processors.

        :param attempt: The attempt.
        :return: How it ended.
        :raises httk.workflow.scheduling.SchedulingError: Outside the algorithm's ``schedule``.
        """

        self._mutating("suspend")
        attempt_id = attempt.attempt_id
        return self._guarded(lambda: self._suspend(attempt_id))

    def _suspend(self, attempt_id: str) -> ControlResult:
        manager = self._manager
        local = manager._running.get(attempt_id)
        if local is None or local.process.poll() is not None:
            return ControlResult("ended")
        if local.suspended:
            return ControlResult("already")
        if (problem := self._unsteerable(local)) is not None:
            return ControlResult("unsupported", detail=problem)
        if (cause := _stop_cause(local)) is not None:
            return ControlResult("failed", detail=f"the attempt is stopping ({cause})")
        if sum(other.suspended for other in manager._running.values()) >= manager.maximum_workers:
            return ControlResult("limit", detail=f"at most {manager.maximum_workers} attempts may be suspended")
        problem = manager._suspend_attempt(local)
        self._availability_changed()
        return ControlResult("failed", detail=problem) if problem is not None else ControlResult("done")

    def _unsteerable(self, local: "RunningAttempt") -> str | None:
        # Why the attempt's processes are not all in its execution scope on this host, or None.
        if local.starting:
            return "the attempt is starting"
        if (local.launches is not None and local.launches.context is not None) or local.launch is not None:
            return "its parallel launches run outside its execution scope"
        if local.placement is not None and self._manager._local_share(local.placement) is None:
            return "its binding is not solely on this host"
        return None

    def resume(self, attempt: LiveAttempt, binding: ResourceBinding | None = None) -> ControlResult:
        """Resume a suspended attempt on its own processor slots, or on the other free ones *binding* names.

        :param attempt: The attempt.
        :param binding: The attempt's binding with other CPU slots on its node, or ``None``.
        :return: How it ended.
        :raises ValueError: For a binding that differs from the attempt's in more than the CPU slots of its share,
            or whose slots are not as many distinct slots of the node as it has processors.
        :raises httk.workflow.scheduling.SchedulingError: Outside the algorithm's ``schedule``.
        """

        self._mutating("resume")
        attempt_id = attempt.attempt_id
        placement = None
        if binding is not None:
            # The plugin's argument is converted outside the guard: its errors are the plugin's, never latched.
            inventory = self._manager._inventory
            if inventory is None:
                raise ValueError("resuming on other slots needs a node inventory")
            placement = _placement_of(inventory, binding)
        result = self._guarded(lambda: self._resume(attempt_id, placement))
        if isinstance(result, str):
            raise ValueError(result)
        return result

    def _resume(self, attempt_id: str, placement: Placement | None) -> ControlResult | str:
        # A binding problem is returned, to be raised outside the guard: it is the plugin's argument error.
        manager = self._manager
        local = manager._running.get(attempt_id)
        if local is None or local.process.poll() is not None:
            return ControlResult("ended")
        if not local.suspended:
            return ControlResult("already")
        share = None
        if placement is not None:
            found = _resumed_share(manager, local, placement)
            if isinstance(found, str):
                return found
            share = found
        problem = manager._resume_attempt(local, share)
        if problem is not None:
            return ControlResult("no_room", detail=problem)
        self._availability_changed()
        return ControlResult("done")

    def set_gpu_mode(self, host: str, gpu_id: str, mode: GpuMode) -> GpuModeResult:
        """Set how a GPU may be placed (``auto``, ``whole`` or ``shared``), for future placements only and for the
        manager's lifetime.

        :param host: The node's host name.
        :param gpu_id: The GPU's device id.
        :param mode: The mode.
        :return: Whether the mode changed.
        :raises ValueError: For an unknown host or GPU id, an unknown mode, or ``shared`` on a node that does not
            share its GPUs.
        :raises httk.workflow.scheduling.SchedulingError: Outside the algorithm's ``schedule``.
        """

        self._mutating("set_gpu_mode")
        if mode not in get_args(GpuMode.__value__):
            raise ValueError(f"a GPU mode must be auto, whole or shared: {mode!r}")
        inventory = self._manager._inventory
        if inventory is None:
            raise ValueError("the manager has no node inventory")
        free = next((node for node in inventory.nodes if node.node.host == host), None)
        if free is None:
            raise ValueError(f"the manager has no node {host!r}")
        if gpu_id not in (free.node.gpu_ids or ()):
            raise ValueError(f"host {host!r} has no GPU {gpu_id!r}")
        if mode == "shared" and not free.shares_gpus:
            raise ValueError(f"host {host!r} does not share its GPUs")
        old = free.gpu_mode.get(gpu_id, "auto")
        if old == mode:
            return GpuModeResult("unchanged")
        if mode == "auto":
            del free.gpu_mode[gpu_id]
        else:
            free.gpu_mode[gpu_id] = mode
        self._availability_changed()
        name = self._manager.scheduling_name
        _LOGGER.info(
            "scheduling algorithm %s set GPU %s of %s from %s to %s",
            name,
            gpu_id,
            host,
            old,
            mode,
            extra=self._manager._event(
                "gpu_mode_changed", algorithm=name, host=host, gpu_id=gpu_id, old=old, new=mode, context="gpu_sharing"
            ),
        )
        return GpuModeResult("changed")

    def rebind(self, attempt: LiveAttempt, cpus: frozenset[int]) -> RebindResult:
        """Move a running attempt to other CPUs (legal in a pass and in the hooks).

        :param attempt: The attempt.
        :param cpus: The CPUs.
        :return: How it ended.
        :raises ValueError: For CPUs that are not a non-empty subset of the manager's, or, on slotted nodes, not a
            union of whole slots that are the attempt's own or free.
        :raises httk.workflow.scheduling.SchedulingError: Outside the algorithm's ``schedule`` and the attempt hooks.
        """

        self._in_callback("rebind")
        wanted = _cpus(cpus, permitted_cpus())
        attempt_id = attempt.attempt_id
        result = self._guarded(lambda: self._rebind(attempt_id, wanted))
        if isinstance(result, str):
            raise ValueError(result)
        return result

    def _rebind(self, attempt_id: str, cpus: frozenset[int]) -> RebindResult | str:
        # A slot problem is returned, to be raised outside the guard: it is the plugin's argument error.
        manager = self._manager
        local = manager._running.get(attempt_id)
        if local is None or local.process.poll() is not None:
            return RebindResult("ended")
        if local.starting:
            return RebindResult("unsupported", detail="the attempt is starting: steer it through start()")
        if local.suspended:
            return RebindResult("unsupported", detail="the attempt is suspended: resume it on other slots instead")
        if (local.launches is not None and local.launches.context is not None) or local.launch is not None:
            return RebindResult("unsupported", detail="its parallel launches run outside its execution scope")
        if local.placement is not None:
            found = manager._local_share(local.placement)
            if found is None:
                return RebindResult("unsupported", detail="its binding is not solely on this host")
            share, node = found
            if node.cpu_slots is not None:
                assert manager._inventory is not None
                try:
                    moved = swap_slots(manager._inventory, share, cpus)
                except ValueError as exc:
                    return str(exc)
                local.placement = Placement((moved,), local.placement.gpu_variable)
                self._availability_changed()
        applied, failed, complete = set_affinity(local.process.pid, _marker(local), cpus)
        return RebindResult("applied", applied, failed, complete)


def _matched(
    inventory: Inventory, eligible: Sequence[Alternative], placement: Placement
) -> tuple[Alternative, dict[str, int]]:
    # The first fixed alternative (in the caller's order) an explicit placement matches, for a binding given without
    # a choice.
    errors: list[ValueError] = []
    for alternative in eligible:
        try:
            validate_placement(inventory, alternative.minimum, placement)
        except ValueError as exc:
            errors.append(exc)
            continue
        return alternative, alternative.minimum
    raise errors[0] if errors else ValueError("the job view has no unblocked alternative")


def _resumed_share(manager: "TaskManager", local: "RunningAttempt", placement: Placement) -> NodeShare | str:
    # The share a resume binding names: the attempt's own but for the CPU slots, which must be slots of its node.
    held = manager._released_share(local)
    if held is None or held.cpu_slots is None:
        return "only an attempt whose processors on this host have CPU slot identities can resume on other slots"
    if len(placement.nodes) != 1 or dataclasses.replace(placement.nodes[0], cpu_slots=held.cpu_slots) != held:
        return "a resume binding may differ from the attempt's binding only in the cpu_slots of its share"
    share = placement.nodes[0]
    slots = share.cpu_slots or ()
    assert manager._inventory is not None
    known = next(free.node.cpu_slots for free in manager._inventory.nodes if free.node.host == share.host) or ()
    if len(slots) != held.procs or len(set(slots)) != len(slots) or not set(slots) <= set(known):
        return f"{share.host}: cpu_slots must be {held.procs} distinct ones of the node's"
    return share


def _gpu_views(free: _Free, uuids: Mapping[str, str]) -> tuple[GpuView, ...]:
    # Every GPU of the node in allocation order: free ones are in gpu_ids, shared ones in share_used, the rest held.
    unheld = free.gpu_ids or ()
    return tuple(
        GpuView(
            gpu_id=gpu,
            uuid=uuids.get(gpu),
            mode=free.gpu_mode.get(gpu, "auto"),
            use="shared" if gpu in free.share_used else "idle" if gpu in unheld else "whole",
            share_used=free.share_used.get(gpu, 0),
            health=free.gpu_health.get(gpu, "ok"),
            daemon=free.daemons.get(gpu),
            domain=free.gpu_domain.get(gpu),
        )
        for gpu in free.node.gpu_ids or ()
    )


def _domain_views(free: _Free, topology: _topology.Topology | None) -> tuple[DomainView, ...]:
    # The topology's domains with the cut node's slots and GPUs in each, on the node that places by locality.
    if topology is None or not free.slot_domain:
        return ()
    unheld = set(free.cpu_slots or ())
    views: list[DomainView] = []
    for domain in topology[1]:
        slots = tuple(slot for slot in free.node.cpu_slots or () if free.slot_domain[slot] == domain.index)
        views.append(
            DomainView(
                index=domain.index,
                cpus=format_cpulist(domain.cpus),
                mem=domain.mem,
                kernel_mem_free=_topology.free_memory(domain.index),
                gpu_ids=tuple(gpu for gpu in free.node.gpu_ids or () if free.gpu_domain.get(gpu) == domain.index),
                cpu_slots=slots,
                free_cpu_slots=tuple(slot for slot in slots if slot in unheld),
            )
        )
    return tuple(views)


def _stop_cause(local: "RunningAttempt") -> StopCause | None:
    # In the precedence _finish_attempt classifies by: a cancel wins, a scheduling stop sits before the drain.
    if local.cancel is not None:
        return "cancel"
    if local.timed_out:
        return "timeout"
    if local.preempted is not None:
        return "scheduling"
    if local.interrupted:
        return "drain"
    # The runner exited; the attempt ends once its process group is gone.
    return "exiting" if local.process.poll() is not None else None


def _requeues(local: "RunningAttempt") -> bool:
    # Whether an owner_lost ending would be retried: the predicate failure_intent applies (budget override included).
    job, doc = local.job, local.doc
    return "owner_lost" in job.retry_policy.retry_on and doc is not None and retry_budget_available(job, doc)


def _blocked_view(
    ref: _kernel.JobRef, job: "JobDefinition", doc: "StateDoc | None", assessment: Assessment, blocker: Blocker
) -> BlockedJob:
    return BlockedJob(
        job_id=ref.job_id,
        job_key=ref.job_key,
        priority=ref.priority,
        placement=placement_text(job.placement),
        blocker=blocker,
        definition=job,
        state=doc,
        alternatives=_alternative_views(assessment),
    )


def _alternative_views(assessment: Assessment) -> tuple[ResourceAlternative, ...]:
    return tuple(
        ResourceAlternative(
            index=alternative.index,
            allowed=alternative.allowed,
            minimum=MappingProxyType(alternative.minimum),
            maxtime=alternative.times.get("maxtime"),
            mintime=alternative.times.get("mintime"),
            warntime=alternative.times.get("warntime"),
            blocker=blocker,
        )
        for alternative, blocker in zip(assessment.alternatives, assessment.blockers, strict=True)
    )


def _ready_view(
    ref: _kernel.JobRef,
    job: "JobDefinition",
    doc: "StateDoc | None",
    assessment: Assessment,
    since: float,
) -> ReadyJob:
    workflow_id, workflow_name = effective_workflow(job, doc)
    pin, index = assessment.pin, assessment.pinned_alternative
    return ReadyJob(
        job_id=ref.job_id,
        job_key=ref.job_key,
        priority=ref.priority,
        order_key=ref.cursor,
        placement=placement_text(job.placement),
        pool=job.claim_pool,
        workflow_id=workflow_id,
        workflow_name=workflow_name,
        step=current_step(job, doc),
        alternatives=_alternative_views(assessment),
        pin=None if pin is None or index is None else ResourceChoice(index, MappingProxyType(consumable(pin))),
        waiting_since=since,
        definition=job,
        state=doc,
    )

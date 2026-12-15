"""The :class:`~httk.workflow.scheduling.SchedulingInterface` of one :class:`~httk.workflow.manager.TaskManager`."""

import copy
import logging
import math
import os
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import PurePosixPath
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, NoReturn

from . import _kernel, _manager_scheduling
from ._allocation import bind_cpus_setting
from ._manager_binding import Inventory, Placement, _plan, release
from ._manager_commit import retry_budget_available
from ._manager_scheduling import ReadyMemo, consumable, current_step, effective_workflow
from .models import placement_text
from .scheduling import (
    AttemptEnding,
    BlockedJob,
    Blocker,
    ControlResult,
    LaunchOptions,
    LaunchVeto,
    LiveAttempt,
    ManagerView,
    NodeBinding,
    NodeView,
    PriorityResult,
    ReadyJob,
    RebindResult,
    ResourceBinding,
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


def _later(name: str) -> NoReturn:
    raise NotImplementedError(f"{name} arrives in a later version of httk-workflow")


def resource_binding(placement: Placement) -> ResourceBinding:
    """Return the public view of a private placement.

    :param placement: The placement.
    :return: The binding.
    """

    return ResourceBinding(
        tuple(
            NodeBinding(share.host, share.procs, share.mem, share.gpus, share.gpu_ids, share.cpu_slots, share.whole)
            for share in placement.nodes
        ),
        placement.gpu_variable,
    )


def _planned(inventory: Inventory | None, requirement: Mapping[str, int]) -> ResourceBinding | None:
    # What assign() would reserve, without reserving it (so the manager's own inventory needs no copy).
    shares = None if inventory is None else _plan(inventory, requirement)
    if shares is None:
        return None
    variable = next((free.node.gpu_variable for free, share in shares if share.gpus and free.node.gpu_variable), None)
    return resource_binding(Placement(tuple(share for _, share in shares), variable))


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
        # The what-if counts and inventory per set of released attempt ids.
        self._what_ifs: dict[frozenset[str], tuple[dict[str, int], Inventory | None]] = {}
        self._changed = False
        self._hold: str | None = None
        # Whether confinement blocks starts this pass (probed once per pass), or None before.
        self._confinement_held: bool | None = None
        self._latched: Exception | None = None
        # Whether an attempt hook runs now: mutating actions are refused in it, even during a pass.
        self._in_hook = False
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
        elif self._latched is not None:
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
        self._in_hook = True
        error: Exception | None = None
        try:
            call()
        except Exception as exc:
            error = exc
        finally:
            self._in_hook = False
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
        try:
            confined = manager._confine_mode(settings) == "bwrap"
        except ValueError:
            confined = False
        allocation = manager.allocation
        try:
            permitted = frozenset(os.sched_getaffinity(0))
        except (AttributeError, OSError):
            permitted = frozenset[int]()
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
            permitted_cpus=permitted,
            has_inventory=manager._inventory is not None,
            cpu_binding=bind_cpus_setting(settings),
            confined=confined,
            cancel_grace_seconds=manager.cancel_grace_seconds,
        )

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
        return self._guarded(lambda: max(0, manager.maximum_workers - len(manager._running)))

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
        """Return how many of the manager's attempts are suspended (none before suspension exists).

        :return: The count.
        """

        return 0

    def nodes(self) -> tuple[NodeView, ...]:
        """Return the nodes of the manager's inventory (empty without one).

        :return: The nodes.
        """

        return self._guarded(self._node_views)

    def _node_views(self) -> tuple[NodeView, ...]:
        inventory = self._manager._inventory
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
            requirement, blocker = _manager_scheduling.assess(manager, job, doc)
            if blocker is not None:
                _LOGGER.debug("skipping ready job %s: %s %s", ref.job_key, *blocker)
                blocked.append(((ref.priority, ref.cursor), _blocked_view(ref, job, doc, blocker)))
                continue
            assert requirement is not None
            refs_by_id[ref.job_id] = ref
            jobs.append(_ready_view(ref, job, doc, requirement, since))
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
        requirement, blocker = _manager_scheduling.assess(manager, job, doc)
        if blocker is not None:
            return blocker
        assert requirement is not None
        if self._pass_thread is not None:
            self._refs[ref.job_id] = ref
        return _ready_view(ref, job, doc, requirement, self._waiting_since(ref.job_id, doc, ctime, self.now()))

    def fits(self, job: ReadyJob, *, released: Sequence[LiveAttempt] = ()) -> bool:
        """Return whether the job's requirement fits the free resources.

        :param job: The job.
        :param released: Answer as if these running attempts had ended.
        :return: Whether it fits.
        """

        # The plugin's arguments are read outside the guard: a bug there is the plugin's, never latched.
        return self._fits(dict(job.requirement), frozenset(attempt.attempt_id for attempt in released))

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

    def _what_if(self, released: frozenset[str]) -> tuple[dict[str, int], Inventory | None]:
        # The free counts and inventory as if the released attempts had ended: the manager's own (never changed by
        # the caller) without any, else copies, cached per released set within the pass.
        manager = self._manager
        if not released:
            return manager._available_resources(), manager._inventory
        if released in self._what_ifs:
            return self._what_ifs[released]
        inventory = None if manager._inventory is None else copy.deepcopy(manager._inventory)
        kept: list[RunningAttempt] = []
        for local in manager._running.values():
            if local.attempt_id not in released:
                kept.append(local)
            elif inventory is not None and local.placement is not None:
                release(inventory, local.placement)
        available = _manager_scheduling.available_resources(manager.resources, kept)
        if inventory is not None:
            available.update({name: value for name, value in inventory.free().items() if name in available})
        if self._pass_thread is not None:
            self._what_ifs[released] = (available, inventory)
        return available, inventory

    def admissible(self, job: ReadyJob) -> bool:
        """Return whether :meth:`start` could start the job now: :meth:`has_room` and it fits.

        :param job: The job.
        :return: Whether it is admissible.
        """

        return self.has_room() and self.fits(job)

    def default_binding(self, job: ReadyJob, *, released: Sequence[LiveAttempt] = ()) -> ResourceBinding | None:
        """Return the binding the built-in placement would give the job now.

        :param job: The job.
        :param released: Answer as if these running attempts had ended.
        :return: The binding, or ``None`` when it does not fit or there is no inventory.
        """

        requirement = dict(job.requirement)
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
        return LiveAttempt(
            attempt_id=local.attempt_id,
            job_id=job.id,
            job_key=job.job_key,
            priority=local.owned.from_priority,
            workflow_id=effective_workflow(job, doc)[0],
            step=current_step(job, doc),
            definition=job,
            state=doc,
            reservation=MappingProxyType(consumable(local.resources)),
            requirement=MappingProxyType(dict(local.resources)),
            binding=None if local.placement is None else resource_binding(local.placement),
            started_at=local.started_at,
            elapsed=time.monotonic() - local.started,
            maxtime=local.maxtime,
            deadline=local.deadline,
            stop_warning=local.stop_warning,
            pid=local.process.pid,
            launch=local.launch,
            confined=local.launches is not None,
            suspended=False,
            stopping=_stop_cause(local),
            requeues_if_stopped=_requeues(local),
            phase="starting" if local.starting else "running",
        )

    def pids(self, attempt: LiveAttempt) -> tuple[int, ...]:
        """Not available yet.

        :param attempt: The attempt.
        :return: Never.
        """

        _later("pids")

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
        self, job: ReadyJob, *, binding: ResourceBinding | None = None, options: LaunchOptions | None = None
    ) -> StartResult:
        """Claim the job and launch its next attempt.

        The job is re-assessed once owned and launched if it is still eligible and fits.

        :param job: The job.
        :param binding: Not available yet: must be ``None``.
        :param options: Not available yet: must be ``None``.
        :return: How it ended.
        :raises httk.workflow.scheduling.SchedulingError: Outside the algorithm's ``schedule``.
        """

        self._mutating("start")
        if binding is not None or options is not None:
            # Then the owned job is compared with the view (requirement and job.json digest): stale on a change.
            _later("start with an explicit binding or launch options")
        job_id, placement = job.job_id, PurePosixPath(job.definition.placement)
        return self._guarded(lambda: self._start(job_id, placement))

    def _start(self, job_id: str, placement: PurePosixPath) -> StartResult:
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
        self._fit_memo.clear()
        self._what_ifs.clear()
        before = set(manager._running)
        status = manager._claim_and_start(ref)
        self._changed |= status != "lost"
        if status != "started":
            return StartResult(status)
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
        """Not available yet.

        :param attempt: The attempt.
        :return: Never.
        """

        _later("suspend")

    def resume(self, attempt: LiveAttempt, binding: ResourceBinding | None = None) -> ControlResult:
        """Not available yet.

        :param attempt: The attempt.
        :param binding: Other free CPU slots.
        :return: Never.
        """

        _later("resume")

    def rebind(self, attempt: LiveAttempt, cpus: frozenset[int]) -> RebindResult:
        """Not available yet.

        :param attempt: The attempt.
        :param cpus: The CPUs.
        :return: Never.
        """

        _later("rebind")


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


def _blocked_view(ref: _kernel.JobRef, job: "JobDefinition", doc: "StateDoc | None", blocker: Blocker) -> BlockedJob:
    return BlockedJob(
        job_id=ref.job_id,
        job_key=ref.job_key,
        priority=ref.priority,
        placement=placement_text(job.placement),
        blocker=blocker,
        definition=job,
        state=doc,
    )


def _ready_view(
    ref: _kernel.JobRef,
    job: "JobDefinition",
    doc: "StateDoc | None",
    requirement: Mapping[str, int],
    since: float,
) -> ReadyJob:
    workflow_id, workflow_name = effective_workflow(job, doc)
    times: dict[str, Any] = {name: requirement.get(name) for name in ("maxtime", "mintime", "warntime")}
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
        requirement=MappingProxyType(dict(requirement)),
        maxtime=times["maxtime"],
        mintime=times["mintime"],
        warntime=times["warntime"],
        waiting_since=since,
        definition=job,
        state=doc,
    )

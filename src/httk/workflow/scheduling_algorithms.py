"""The scheduling algorithms *httk-workflow* ships (see :mod:`httk.workflow.scheduling`).

:class:`AgingScheduling` uses only the public scheduling API: it doubles as an example for plugin authors.
"""

import math
from collections.abc import Mapping
from typing import ClassVar

from ._durations import parse_slurm_duration
from .scheduling import ReadyJob, SchedulingAlgorithm, SchedulingInterface

__all__ = ["AgingScheduling", "GreedyScheduling"]


class GreedyScheduling(SchedulingAlgorithm):
    """Start every eligible ready job that fits, in priority order: the default algorithm.

    The jobs of the window that fit the free resources are chosen before any
    start; they are then started in ``(priority, order_key)`` order while a
    worker slot is free and neither ``procs`` nor ``mem`` is exhausted. A large
    job can wait behind a stream of smaller ones.

    :param options: The options; greedy has none.
    """

    name: ClassVar[str] = "greedy"

    def schedule(self, interface: SchedulingInterface) -> None:
        """Start the fitting jobs of the current window in priority order.

        :param interface: The manager's interface.
        """

        # Checked before the window is listed: a full manager reads nothing.
        if not interface.workers_free() or not interface.has_room():
            return
        candidates = [job for job in interface.ready_jobs() if interface.fits(job)]
        for job in candidates:
            if not interface.has_room():
                break
            interface.start(job)


class AgingScheduling(SchedulingAlgorithm):
    """Greedy scheduling on aged priorities, serving jobs that waited too long first come, first served.

    Rules, applied in every pass with room (a full manager reads nothing unless a job is protected):

    - **Aging.** A job's effective priority is its ``priority`` minus one per full ``interval`` it has waited
      (from :attr:`~httk.workflow.scheduling.ReadyJob.waiting_since`; lower runs first). Jobs are ranked by
      ``(effective priority, waiting_since, order_key)`` and started greedily in that order while they fit.
    - **Overdue jobs first.** A job that has waited at least ``reserve_after`` is overdue. The overdue job
      that has waited longest (ties by rank) is protected: when it fits it is started before any other, and
      the pass goes on greedily; when it does not fit, no other job starts until it fits, and then it starts.
      Protection ends when the job started, left ``ready`` or became ineligible here.
    - **Bounded waiting only.** An overdue job that does not fit is protected only when the capacity it waits
      for is bound to return: every running attempt has a deadline (a ``maxtime`` or the manager's drain point)
      and, with a drain point, the job's ``mintime`` (the smallest of its unblocked alternatives') fits between the last of those deadlines and the drain
      point. Without such deadlines it is not protected (logged once each time this begins); when its
      ``mintime`` does not fit, neither (logged once per job). The next-oldest overdue job is then considered.
    - No running attempt is stopped, no priority is changed durably, and no job is started around a
      protected one (no backfill).

    Progress guarantee, while protection is permitted: an overdue job this manager sees is protected once
    every overdue job that has waited longer, and any job protected before it, has started, and a protected job starts once the running attempts
    it needs end (bounded by their deadlines). Otherwise aging alone bounds a job's wait by its priority gap
    times ``interval``. Waiting ages are this manager's estimates: the guarantee does not hold across managers
    or manager restarts.

    The algorithm asks for its next pass when an effective priority changes or a job reaches
    ``reserve_after``, so a new order takes effect without other events.

    :param options: ``interval``, the Slurm duration of one aging step (a bare number counts minutes; positive;
        default ``10:00``), and ``reserve_after``, the Slurm duration after which a job is overdue (may be
        ``0``; default ``1:00:00``).
    :raises ValueError: For an unknown option or a malformed or non-positive ``interval``.
    """

    name: ClassVar[str] = "aging"

    def __init__(self, options: Mapping[str, str]) -> None:
        super().__init__(options)
        if unknown := sorted(set(options) - {"interval", "reserve_after"}):
            raise ValueError(f"unknown aging options: {', '.join(unknown)}")
        #: The seconds of one aging step.
        self.interval = parse_slurm_duration(options.get("interval", "10:00"))
        #: The seconds after which a job is overdue.
        self.reserve_after = parse_slurm_duration(options.get("reserve_after", "1:00:00"))
        if self.interval <= 0:
            raise ValueError("the aging interval must be positive")
        self._protected: ReadyJob | None = None
        self._unbounded = False  # Whether protection was last refused for a running attempt without a deadline.
        self._unprotectable: set[str] = set()  # The overdue jobs of the window already logged as unprotectable.
        self._announced: str | None = None  # The job last logged as protected.

    def schedule(self, interface: SchedulingInterface) -> None:
        """Start the protected job once it fits, then the fitting jobs in aged order.

        :param interface: The manager's interface.
        """

        if self._protected is not None:
            current = interface.refresh(self._protected)
            # Gone (None) or ineligible here (a blocker): protection ends.
            self._protected = current if isinstance(current, ReadyJob) else None
        # A full manager reads nothing, as with greedy, unless a protected job waits.
        if self._protected is None and (not interface.workers_free() or not interface.has_room()):
            return
        now = interface.now()
        jobs = sorted(interface.ready_jobs(), key=lambda job: self._rank(job, now))
        self._request_wakeup(interface, jobs, now)
        if self._protected is None:
            self._protected = self._choose_protected(interface, jobs, now)
        if self._protected is not None:
            if not interface.admissible(self._protected):
                return
            protected, status = self._protected.job_id, interface.start(self._protected).status
            if status in ("no_room", "held"):
                return  # A transient refusal: it stays protected.
            # It started or left: protection ends and the remaining room goes to the others.
            self._protected = None
            jobs = [job for job in jobs if job.job_id != protected]
        candidates = [job for job in jobs if interface.fits(job)]
        for job in candidates:
            if not interface.has_room():
                break
            interface.start(job)

    def _waited(self, job: ReadyJob, now: float) -> float:
        return max(0.0, now - job.waiting_since)

    def _rank(self, job: ReadyJob, now: float) -> tuple[int, float, str]:
        return (job.priority - int(self._waited(job, now) // self.interval), job.waiting_since, job.order_key)

    def _choose_protected(self, interface: SchedulingInterface, jobs: list[ReadyJob], now: float) -> ReadyJob | None:
        # The overdue job that has waited longest (ties by rank; the sort is stable): one that fits now (it starts
        # first), or one whose capacity must return: every running attempt ends by its deadline and, with a drain
        # point, the job still fits before it after them.
        overdue = [job for job in jobs if self._waited(job, now) >= self.reserve_after]
        overdue.sort(key=lambda job: job.waiting_since)
        if not overdue:
            return None
        running = interface.running()
        deadlines = [attempt.deadline for attempt in running if attempt.deadline is not None]
        unbounded = len(deadlines) < len(running)
        if not unbounded:
            self._unbounded = False
        # Forget the jobs that left the window (a job seen again after a rotation may be logged again).
        self._unprotectable.intersection_update(job.job_id for job in overdue)
        drain = interface.manager.drain_start
        free_at = max(deadlines, default=now)
        for job in overdue:
            if interface.fits(job):
                return job
            if unbounded:
                if not self._unbounded:
                    self._unbounded = True
                    interface.logger.info("aging: not protecting overdue jobs while a running attempt has no deadline")
            elif drain is None or free_at + _mintime(job) <= drain:
                if job.job_id != self._announced:
                    self._announced = job.job_id
                    interface.logger.info("aging: protecting job %s until it fits", job.job_key)
                return job
            elif job.job_id not in self._unprotectable:
                self._unprotectable.add(job.job_id)
                interface.logger.info(
                    "aging: not protecting job %s: its mintime cannot end before the drain point", job.job_key
                )
        return None

    def _request_wakeup(self, interface: SchedulingInterface, jobs: list[ReadyJob], now: float) -> None:
        # The next instant an effective priority changes or a job reaches reserve_after (at most one interval away).
        delays: list[float] = []
        for job in jobs:
            waited = self._waited(job, now)
            delays.append(self.interval - math.fmod(waited, self.interval))
            if waited < self.reserve_after:
                delays.append(self.reserve_after - waited)
        if delays:
            interface.request_wakeup(min(delays))


def _mintime(job: ReadyJob) -> int:
    # The smallest mintime among the unblocked alternatives (a pinned job has only its pinned one).
    return min((alternative.mintime or 0 for alternative in job.alternatives if alternative.blocker is None), default=0)

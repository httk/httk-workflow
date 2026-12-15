"""The scheduling algorithms *httk-workflow* ships (see :mod:`httk.workflow.scheduling`)."""

from typing import ClassVar

from .scheduling import SchedulingAlgorithm, SchedulingInterface

__all__ = ["GreedyScheduling"]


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

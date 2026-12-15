"""Register the scheduling algorithms :mod:`httk.workflow` ships, for listing and setting classification."""

from httk.core.register import register_scheduling_algorithm

register_scheduling_algorithm("greedy", factory="httk.workflow.scheduling_algorithms:GreedyScheduling")
register_scheduling_algorithm(
    "aging", factory="httk.workflow.scheduling_algorithms:AgingScheduling", options=("interval", "reserve_after")
)

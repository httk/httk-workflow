"""The workflow task manager on the filesystem job kernel (plan §7.7, note §6).

A manager is one registered owner (:func:`httk.workflow._kernel.register_owner`).
Each :meth:`TaskManager.tick` checks that the owner is alive (fail-stop
otherwise), heals its own claims, recovers owners proven dead, supervises its
attempts and commits the ones that ended, and claims eligible ready jobs. Every
write to a job goes through the :class:`~httk.workflow._kernel.OwnedJob` the
claim returned; every cross-actor move goes through the kernel.
"""

import dataclasses
import functools
import json
import logging
import math
import os
import random
import shlex
import signal
import socket
import subprocess
import sys
import time
import weakref
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from types import FrameType
from typing import Any, Literal, Self

from . import (
    _attempt_process,
    _children,
    _confine,
    _data,
    _death,
    _fs,
    _joins,
    _kernel,
    _manager_launches,
    _manager_scheduling,
    _mps,
    _requests,
    _store,
    _topology,
    gc,
    removal,
    seals,
)
from ._allocation import (
    GPU_HIDING_VARIABLES,
    Allocation,
    Node,
    RecordedAllocation,
    bind_cpus_setting,
    format_cpulist,
    gpu_sharing_setting,
    parse_cpulist,
)
from ._attempt_env import attempt_context, runner_environment
from ._attempt_process import start_gated, write_marker
from ._attempt_scope import awake, scope_pids, set_affinity, signal_pids, stopped
from ._bundles import EXCHANGE_POOL_PREFIX
from ._durations import format_duration
from ._embedded import embedded_digest, embedded_problem
from ._exchange import ExchangeService
from ._job import JobDefinition
from ._kernel import OwnedJob, Release
from ._launch_protocol import RESERVED_ENVIRONMENT_NAMES, LaunchConfinement
from ._manager_binding import (
    Inventory,
    NodeShare,
    Placement,
    assign,
    describe,
    nodefile_lines,
    on_host,
    release,
    release_processors,
    render_launch,
    reserve_exact,
    reserve_processors,
    validate_placement,
)
from ._manager_commit import (
    attempt_budget_failure,
    cancel_intent,
    decide_join,
    declared_runner_steps,
    failure,
    failure_intent,
    outcome_intent,
    read_outcome,
    settle,
)
from ._manager_launches import AttemptLaunches, LaunchContext
from ._sandbox import BWRAP_USERNS_BLOCK, PreparedSandbox
from ._scheduler import scheduler_for
from ._scheduling_config import resolve_scheduling
from ._scheduling_interface import ManagerSchedulingInterface, Steering, _marker, confined_environment_problem
from ._state import StateDoc, salvage_state
from ._suspension_guard import Recorded, identify, matching, record_bytes, record_path, signal_recorded
from ._util import json_bytes, utc_now
from .codes import code_environment
from .compat import runner_path
from .errors import (
    ConfinementUnavailableError,
    FormatError,
    RunnerResolutionError,
    SealError,
    UnsupportedExtensionError,
    WorkflowError,
)
from .models import (
    EXCHANGE_EXTENSION,
    check_job_placement,
    expand_runner_command,
    normalize_placement,
    placement_text,
    validate_capacity,
)
from .packages import read_build_spec
from .scheduling import AttemptEnding, SchedulingAlgorithm, StartStatus
from .workspace import Workspace

_LOGGER = logging.getLogger(__name__)
_DRAIN_SIGNALS = (signal.SIGTERM, signal.SIGINT)
#: How many ready jobs one claim pass reads before claiming; the next pass resumes after them.
DEFAULT_DISCOVERY_BUDGET = 4096
#: How long a stopped attempt has to exit after ``SIGTERM`` before its process group is killed.
DEFAULT_CANCEL_GRACE_SECONDS = 10.0
#: How long a suspension waits for every process of the attempt's scope to stop, in seconds.
_SUSPEND_SECONDS = 1.0
#: After this many consecutive failed scheduling passes the manager resumes the suspended attempts it can.
SUSPENSION_WATCHDOG_FAILURES = 3
#: A suspended attempt's whole execution scope is rescanned every this many ticks (its recorded processes on each).
_RESCAN_EVERY = 10
#: How long a failed Bubblewrap probe stands before the manager probes again.
CONFINE_REPROBE_SECONDS = 60.0
#: At most this many foreign owners are probed per tick (plan §7.7).
_PROBES_PER_TICK = 3
#: After this many consecutive failures to reconcile or commit one job, it is given back unchanged.
_GIVE_BACK_AFTER = 5
#: How much of the end of ``logs/runlog.jsonl`` a commit replay reads for the lines already written.
_RUNLOG_TAIL_BYTES = 1 << 16
#: The ``gpu_sharing`` blocker reasons that are GPU health, which blocks any job using GPUs, not only shares.
_HEALTH_REASONS = frozenset({"unavailable", "quarantined"})
#: The remedy for each ``gpu_sharing`` blocker reason, in advice order.
_SHARING_REMEDIES = {
    "invalid": "fix the jobs whose stored resources carry an invalid gpu_share",
    "off": "serve gpu_share jobs with an unconfined manager.gpu_sharing=mps manager on a node with "
    "nvidia-cuda-mps-control",
    "no_inventory": "run the manager inside an allocation with GPU ids and manager.gpu_sharing=mps",
    "confined": "serve gpu_share jobs with a manager whose attempts are not confined (manager.confine=none)",
    "too_large": "give gpu_share jobs procs and mem that fit on the node that shares GPUs",
    "unavailable": "restore the health of the GPUs the jobs need",
    "quarantined": "restore the health of the GPUs the jobs need",
}

#: The ``resources`` blockers that name no label: a pin that never fits here, and an invalid stored requirement or pin.
_RESOURCE_REASONS = {
    "pinned": (
        "the resources their activation pinned",
        "pause such a job, then override_step to the step (its next activation chooses resources afresh)",
    ),
    "invalid": ("valid stored resources", "fix the jobs whose stored resources or resource pin are invalid"),
}

_ENROLLED_MESSAGE = (
    "this workspace has the exchange extension enabled (WORKSPACE/exchange is written by clients), so every "
    "manager on it must confine its attempts: set manager.confine=bwrap as a workspace setting or pin it with "
    "--setting manager.confine=bwrap"
)
#: Built-in realizations run the runner file shipped beside their consumer package.
_BUILTIN_RUNNERS = {
    "cwl": ("httk.workflow.compat.cwl", "cwl_runner.py"),
    "pwd": ("httk.workflow.compat.pwd", "pwd_runner.py"),
    "jobflow": ("httk.workflow.compat.jobflow", "jobflow_runner.py"),
    "httk-v1": ("httk.workflow.compat.v1", "v1_runner.py"),
}


class _ConfinementBlocked(Exception):
    """A host or operator condition prevents confined attempts; the message names it."""


class _Vetoed(Exception):
    """The scheduling algorithm's ``attempt_starting`` raised: the launch is undone without charging an attempt."""


#: The manager each algorithm instance serves, by the instance's id (a manager holds its instance, so the id is not
#: reused while the entry lives): one instance serves one manager at a time.
_SERVING: "weakref.WeakValueDictionary[int, TaskManager]" = weakref.WeakValueDictionary()


@dataclass(frozen=True, slots=True)
class _Confinement:
    """The checked confinement of attempts started now.

    :param settings: The validated settings, or ``None`` for unconfined attempts.
    :param block_userns: Whether sandboxes block nested user namespaces.
    :param launch: The rank sandbox settings of confined launches, or ``None`` when unconfined.
    """

    settings: _confine.ConfineSettings | None
    block_userns: bool
    launch: LaunchConfinement | None


@dataclass(frozen=True)
class WorkCensus:
    """What one manager's scan found, tagged by why each job is or is not its work.

    ``ready_blocked`` groups the ready jobs this manager cannot claim by the
    requirement it lacks — ``pool``, ``capability``, ``calls`` (the workflow or
    a workflow it calls is not installed or not built here), ``requirements``
    (an unmet ``requires`` of the installed workflow, checked in this manager's
    environment), ``gpu_sharing`` (a ``gpu_share`` this manager cannot place:
    ``off``, ``no_inventory``, ``confined`` or ``too_large``, or ``invalid`` for an
    invalid stored ``gpu_share``; or GPU health that
    keeps a requirement fitting idle nodes from fitting: ``unavailable`` or
    ``quarantined``),
    ``resources`` (a label no alternative's minimum fits here, ``pinned`` for an activation whose pinned
    requirement never fits here, or ``invalid`` for an invalid stored requirement or pin), ``time`` (a ``mintime``
    beyond the time left
    before this manager's drain start, or ``drain_point`` once it has passed),
    ``confinement``, or ``scheduling`` (the scheduling algorithm withholds them,
    by the reason it declared, while nothing runs) — mapping each requirement to
    the count of jobs it turns away. Every such job is attributed to exactly one
    requirement.

    :param succeeded: Terminal jobs that succeeded.
    :param failed: Terminal jobs that failed.
    :param ready_claimable: Ready jobs this manager could claim right now.
    :param ready_blocked: Requirement kind to requirement to blocked job count.
    :param waiting: Jobs waiting on their join children.
    :param paused: Jobs paused for an operator.
    :param actionable_count: Jobs this manager can still make progress on.
    :param exchange_inbox: Inbox entries this manager, serving the exchange, may still adopt.
    :param exchange_returns: Finished exchange trees of its pools whose return it can request or apply.
    :param scheduling_failing: The consecutive scheduling passes whose algorithm raised.
    """

    succeeded: int
    failed: int
    ready_claimable: int
    ready_blocked: Mapping[str, Mapping[str, int]]
    waiting: int
    paused: int
    actionable_count: int
    exchange_inbox: int = 0
    exchange_returns: int = 0
    scheduling_failing: int = 0

    @property
    def exchange_pending(self) -> bool:
        """Whether exchange work this manager can progress remains."""

        return self.exchange_inbox > 0 or self.exchange_returns > 0

    @property
    def actionable(self) -> bool:
        """Whether this manager still has work it can make progress on."""

        return self.actionable_count > 0

    @property
    def ready_blocked_total(self) -> int:
        """The number of jobs no requirement of this manager can claim here."""

        return sum(sum(group.values()) for group in self.ready_blocked.values())

    def _blocked_groups(self) -> list[str]:
        groups: list[str] = []
        kinds = ("pool", "capability", "requirements", "calls", "gpu_sharing", "resources", "time", "confinement")
        for kind in (*kinds, "scheduling"):
            for name, count in sorted(self.ready_blocked.get(kind, {}).items()):
                label = {
                    "gpu_sharing": f"GPU {'health' if name in _HEALTH_REASONS else 'sharing'} {name}",
                    "resources": f"resource={name}" if name not in _RESOURCE_REASONS else f"resources {name}",
                    "requirements": f"requires {name}",
                    "calls": name,
                    "time": "past the drain point" if name == "drain_point" else f"{name} beyond the time left",
                    "confinement": "confinement unavailable",
                    "scheduling": f"held by the scheduling algorithm ({name})",
                }.get(kind, f"{kind}={name}")
                groups.append(f"{label}: {count}")
        return groups

    def summary_line(self) -> str:
        """Render the one-line idle summary an operator reads on exit.

        :return: The idle summary line.
        """

        total = self.ready_blocked_total
        blocked = f"{total} not claimable here"
        if total:
            blocked += f" ({', '.join(self._blocked_groups())})"
        line = (
            "idle: "
            f"{self.succeeded} succeeded, {self.failed} failed, {blocked}, "
            f"{self.waiting} waiting on children, {self.paused} paused"
        )
        if self.scheduling_failing:
            line += f"; the scheduling algorithm failed in the last {self.scheduling_failing} pass(es)"
        return line

    def time_advice(self) -> str | None:
        """Explain the ready jobs held back by this manager's allocation end.

        :return: The advice, or ``None`` when no job is held back for time.
        """

        timed = self.ready_blocked.get("time", {})
        parts: list[str] = []
        if timed.get("mintime"):
            parts.append(
                f"{timed['mintime']} ready job(s) need more time than this manager has left; start a manager "
                "with a longer allocation (slurm.time_limit / --time-limit) or lower the jobs' mintime"
            )
        if timed.get("drain_point"):
            parts.append(
                f"{timed['drain_point']} ready job(s) wait because this manager is past its drain point; "
                "start a manager with a fresh allocation"
            )
        return "; ".join(parts) or None

    def mismatch_advice(self) -> str | None:
        """Name the requirements blocked jobs need that this manager lacks.

        :return: The mismatch advice, or ``None`` when nothing is blocked.
        """

        pools = sorted(self.ready_blocked.get("pool", {}))
        capabilities = sorted(self.ready_blocked.get("capability", {}))
        blocked_resources = self.ready_blocked.get("resources", {})
        resources = sorted(name for name in blocked_resources if name not in _RESOURCE_REASONS)
        reasons = sorted(name for name in blocked_resources if name in _RESOURCE_REASONS)
        requirements = sorted(self.ready_blocked.get("requirements", {}))
        calls = sorted(self.ready_blocked.get("calls", {}))
        sharing = sorted(self.ready_blocked.get("gpu_sharing", {}))
        time_advice = self.time_advice()
        timed = time_advice is not None
        if not (pools or capabilities or resources or reasons or requirements or calls or sharing):
            return time_advice
        if resources and not (pools or capabilities or reasons or requirements or calls or sharing or timed):
            count = sum(self.ready_blocked["resources"].values())
            names = ", ".join(f"`{name}`" for name in resources)
            resource_flags = " ".join(f"--worker-resource {name} COUNT" for name in resources)
            return (
                f"{count} ready job(s) need resource {names} beyond this manager's capacity; "
                f"start a manager with {resource_flags}, or pass --keep-running to keep serving"
            )
        lacks: list[str] = []
        remedies: list[str] = []
        flags: list[str] = []
        if pools:
            lacks.append("pool(s) " + ",".join(pools))
            flags += [f"--pool {name}" for name in pools]
        if capabilities:
            lacks.append("capability(ies) " + ",".join(capabilities))
            flags += [f"--capability {name}" for name in capabilities]
        if resources:
            lacks.append("resource(s) " + ",".join(resources))
            flags += [f"--worker-resource {name} COUNT" for name in resources]
        if flags:
            remedies.append("start a manager with " + " ".join(flags))
        for name in reasons:
            lacks.append(_RESOURCE_REASONS[name][0])
            remedies.append(_RESOURCE_REASONS[name][1])
        if requirements:
            lacks.append("the job requirement(s) " + "; ".join(requirements))
            remedies.append(
                "install the required distribution versions in this manager's environment and restart the manager"
            )
        if calls:
            lacks.append("the workflow(s) " + "; ".join(calls))
            remedies.append("install or build the workflows in the workspace as each problem says")
        health = [name for name in sharing if name in _HEALTH_REASONS]
        if shares := [name for name in sharing if name not in _HEALTH_REASONS]:
            lacks.append("GPU sharing (" + ", ".join(shares) + ")")
        if health:
            lacks.append("GPU health (" + ", ".join(health) + ")")
        remedies += [text for name, text in _SHARING_REMEDIES.items() if name in sharing]
        remedy = "; ".join(remedies) if remedies else "start a manager that serves them"
        advice = (
            f"{self.ready_blocked_total - sum(self.ready_blocked.get('time', {}).values())} job(s) cannot be "
            f"claimed here because this manager does not serve {'; '.join(lacks)}; {remedy}, "
            "or pass --keep-running to keep serving"
        )
        return advice if time_advice is None else f"{advice}; {time_advice}"

    def timeout_message(self, seconds: float) -> str:
        """Render the not-idle advice, naming mismatches when there are any.

        :param seconds: The idle timeout that elapsed.
        :return: The not-idle advice line.
        """

        base = f"workspace is not idle after {seconds:.0f}s"
        advice = self.mismatch_advice()
        parts = [advice] if advice is not None else []
        if self.scheduling_failing:
            parts.append(
                f"the scheduling algorithm is failing ({self.scheduling_failing} consecutive passes): see the log"
            )
        if self.exchange_pending:
            parts.append(f"exchange work pending: {self.exchange_inbox} inbox entries, {self.exchange_returns} returns")
        if advice is None and (self.actionable or not self.exchange_pending):
            parts.append(
                "jobs are still running or claimable — rerun, raise --idle-timeout, or pass --keep-running to keep serving"
            )
        return f"{base}; {'; '.join(parts)}"


class NotIdleError(TimeoutError):
    """A manager did not become idle within its timeout.

    It carries the :class:`~httk.workflow.manager.WorkCensus` of the final scan,
    so a caller can name the actual mismatches. It subclasses :class:`TimeoutError`.

    :param census: The work census of the manager's last scan.
    """

    def __init__(self, census: WorkCensus) -> None:
        super().__init__("workflow manager did not become idle")
        self.census = census


@dataclass
class RunningAttempt:
    """Track one locally running attempt of an owned job.

    :param owned: The job's handle.
    :param job: The job definition.
    :param process: The launcher process; its pid is its process group.
    :param attempt_id: The attempt.
    :param control: The attempt directory ``attempts/<attempt-id>``.
    :param resources: The resources reserved while the attempt runs.
    :param started: The monotonic launch time the ``maxtime`` is measured from.
    :param maxtime: Stop the attempt after this many seconds, or never when ``None``.
    :param timeout_kill_at: Escalate a timed-out attempt to ``SIGKILL`` at this monotonic time.
    :param timed_out: Whether this manager stopped the attempt for exceeding its ``maxtime``.
    :param interrupted: Whether this manager signalled the attempt while draining or closing.
    :param placement: The nodes and slots the attempt was given, or ``None`` without a node inventory.
    :param launches: The confined launches of the attempt, or ``None``.
    :param cancel: The ``cancel`` request stopping the attempt, which then commits as cancelled.
    :param doc: The job's ``state.json`` as written at launch.
    :param started_at: The epoch second of the launch.
    :param deadline: The epoch second the runner was told to end by, or ``None``.
    :param stop_warning: The epoch second the runner was told to start stopping, or ``None``.
    :param launch: The rendered parallel-launch prefix, or ``None``.
    :param preempted: Why the scheduling algorithm stopped the attempt, or ``None``.
    :param starting: Whether the attempt is still being started (its gate has not opened).
    :param announced: Whether the algorithm saw the attempt start and has not yet been told it ended.
    :param suspended: Whether the scheduling algorithm suspended it: its scope is stopped, and it holds no worker
        slot and, unless its share is a whole node, none of its processor slots.
    :param stopped: The processes of its scope the suspension stopped, with their start ticks.
    :param suspension_checks: How many ticks checked the suspended scope (it is rescanned every tenth).
    :param mps_frozen: The processes of its scope a stop stopped to detach its GPU share's MPS clients, with their
        start ticks, until the stop signal has been sent.
    :param alternative: The index of the declared alternative *resources* is the concrete choice of.
    """

    owned: OwnedJob
    job: JobDefinition
    process: subprocess.Popen[bytes]
    attempt_id: str
    control: Path
    resources: Mapping[str, int]
    started: float
    maxtime: int | None
    timeout_kill_at: float | None = None
    timed_out: bool = False
    interrupted: bool = False
    placement: Placement | None = None
    launches: AttemptLaunches | None = None
    cancel: _requests.Request | None = None
    doc: StateDoc | None = None
    started_at: float = 0.0
    deadline: int | None = None
    stop_warning: int | None = None
    launch: tuple[str, ...] | None = None
    preempted: str | None = None
    starting: bool = False
    announced: bool = False
    suspended: bool = False
    stopped: Recorded = ()
    suspension_checks: int = 0
    mps_frozen: Recorded = ()
    alternative: int = 0

    def __repr__(self) -> str:
        return f"RunningAttempt(attempt_id={self.attempt_id!r}, pid={self.process.pid})"


def _embedded_launch(job: JobDefinition, doc: StateDoc, payload: Path) -> tuple[_store.Installed, str | None, str]:
    """Return the view an embedded-workflow job launches from, the digest to pin and the pin's ``source``.

    A locked job's ``workflow/`` must have exactly the digest ``job.json`` froze at creation (``source``
    ``embedded``); an unlocked job launches from whatever its ``workflow/`` holds, pinned by its digest then (``null``
    when it cannot be digested) as a runner copy (``source`` ``copy``). Nothing in the tree is parsed or run here.

    :param job: The owned job, which embeds its workflow.
    :param doc: Its ``state.json``.
    :param payload: Its directory.
    :return: The embedded view, the digest to pin and the pin source.
    :raises httk.workflow.errors.RunnerResolutionError: ``protocol_error`` when ``workflow/`` is missing, refused
        or changed (locked jobs).
    """

    assert job.embedded is not None
    installed = _store.embedded(job, payload, require_tree=False)
    assert installed is not None
    tree_sha256 = str(job.embedded["tree_sha256"])
    if doc.unlocked is None:
        if (problem := embedded_problem(installed.package, tree_sha256)) is not None:
            raise RunnerResolutionError("protocol_error", problem)
        return installed, tree_sha256, "embedded"
    if _store.embedded(job, payload) is None:
        # Unverified, yet launched only from a real directory: missing, a symlink or not a directory is refused.
        problem = embedded_problem(installed.package, tree_sha256) or "the job's workflow/ is missing"
        raise RunnerResolutionError("protocol_error", problem)
    try:
        actual: str | None = embedded_digest(installed.package)
    except (FormatError, OSError):
        actual = None
    return installed, actual, "copy"


def _created_runner_copy(owned: OwnedJob, pin: Mapping[str, object] | None) -> str | None:
    """Delete a ``workflow/`` that was absent when the attempt launched, and return why its outcome is void.

    Only an operator places a runner copy, between attempts. One present at launch was read-only in a confined
    attempt (an unconfined one is trusted) and stays; one that appeared during the attempt is the job's own,
    which a later unlock or collect must never take for the operator's, so it is deleted.

    :param owned: The quiescent job.
    :param pin: The ``workflow_pin`` of the attempt's launch (``workflow_present``), or ``None``.
    :return: The protocol error message, or ``None``.
    """

    if (pin or {}).get("workflow_present") is True or not owned.discard_subtree(_store.RUNNER_COPY):
        return None
    return f"the attempt created {_store.RUNNER_COPY}/; it was removed"


def _published(owned: OwnedJob, attempt_id: str) -> bool:
    """Report whether an attempt published its outcome directory.

    :param owned: The quiescent job.
    :param attempt_id: The attempt.
    :return: Whether ``attempts/<attempt-id>/outcome.ready`` is a real directory; ``False`` when absent.
    :raises httk.workflow._fs.UnsafePath: When a component is a symlink or not a directory.
    """

    try:
        os.close(_fs.open_dir_under(owned.path, f"attempts/{attempt_id}/outcome.ready"))
    except FileNotFoundError:
        return False
    return True


def _logged_events(owned: OwnedJob, attempt_id: str) -> set[str]:
    """Return the events the tail of ``logs/runlog.jsonl`` already records for *attempt_id*."""

    try:
        data, _ = _fs.read_tail(owned.path, "logs/runlog.jsonl", _RUNLOG_TAIL_BYTES)
    except (OSError, _fs.UnsafePath):
        return set()
    events: set[str] = set()
    for line in data.splitlines():
        try:
            entry = json.loads(line)
        except ValueError:
            continue
        if isinstance(entry, dict) and entry.get("attempt_id") == attempt_id and isinstance(entry.get("event"), str):
            events.add(entry["event"])
    return events


def _text(mapping: Mapping[str, object] | None, key: str) -> str | None:
    value = None if mapping is None else mapping.get(key)
    return value if isinstance(value, str) else None


def _number(mapping: Mapping[str, object] | None, key: str) -> int | None:
    value = None if mapping is None else mapping.get(key)
    return value if type(value) is int else None


class TaskManager:
    """Execute and recover jobs in one workflow workspace as one registered owner.

    :param workspace: The workspace.
    :param pools: Accept jobs assigned to these pools.
    :param capabilities: Advertise these execution capabilities.
    :param resources: Advertise these integer resource capacities.
    :param maximum_workers: Limit the number of local attempts.
    :param heartbeat_interval: Seconds between informational heartbeats.
    :param accept_any_pool: Accept jobs without requiring a configured pool match.
    :param join_grace_seconds: Wait this long for unresolved join children.
    :param cancel_grace_seconds: Wait this long after ``SIGTERM`` before killing a stopped attempt.
    :param discovery_budget: Read at most this many ready jobs per claim pass.
    :param placement_prefixes: Restrict scheduling to these placement subtrees.
    :param gc_interval: Run :func:`httk.workflow.gc.collect_garbage` (all but ``dead_owners``, which every tick
        probes) at most this often, in seconds; ``None`` never.
    :param on_attached: Called with the owner id once the owner is registered.
    :param end_time: The epoch second this manager's allocation ends, or ``None`` when unknown.
    :param deadline_margin: Stop claiming work this many seconds before *end_time*.
    :param allocation: The probed allocation this manager runs inside, or ``None``; recorded in ``owner.json``.
    :param setting_overrides: Pinned ``manager.confine``, ``manager.confine.block_mpi_spawn``,
        ``manager.launch_template``, ``manager.launch_mpi``, ``manager.launch_arguments``, ``manager.bind_cpus``,
        ``manager.gpu_sharing``, ``confine.*``, ``manager.scheduling`` and ``manager.scheduling.*`` settings that
        win over the workspace settings for this manager's lifetime.
    :param launch_id: The launch id its launcher gave this manager (``HTTK_LAUNCH_ID``), recorded in
        ``owner.json``, or ``None`` when no launcher started it.
    :param scheduling: The scheduling algorithm deciding which ready jobs to start: an instance, used as is; a
        built-in or registered algorithm name; or ``None`` for the effective setting ``manager.scheduling``
        (default ``greedy``). A named algorithm takes its options from the effective settings
        ``manager.scheduling.<name>.<option>``. Its ``attach`` runs once the owner is registered.
    :raises ValueError: If a manager limit, a pinned setting, the effective confinement settings, the scheduling
        algorithm or the effective ``manager.gpu_sharing`` are invalid.
    :raises httk.workflow.errors.ConfinementUnavailableError: If the effective ``manager.confine`` is ``bwrap``
        and Bubblewrap cannot build the attempt sandbox here, or the workspace has the exchange extension and
        attempts are not confined.
    """

    # Set by _reset_drain() and the drain signal handler; declared here because mypy meets reads first.
    _draining: bool

    def __init__(
        self,
        workspace: Workspace,
        *,
        pools: Sequence[str] = ("default",),
        capabilities: Sequence[str] = (),
        resources: Mapping[str, int] | None = None,
        maximum_workers: int = 1,
        heartbeat_interval: float = 30.0,
        accept_any_pool: bool = False,
        join_grace_seconds: float = 3600.0,
        cancel_grace_seconds: float = DEFAULT_CANCEL_GRACE_SECONDS,
        discovery_budget: int = DEFAULT_DISCOVERY_BUDGET,
        placement_prefixes: Sequence[str] = (),
        gc_interval: float | None = None,
        on_attached: Callable[[str], None] | None = None,
        end_time: float | None = None,
        deadline_margin: float = 120.0,
        allocation: Allocation | None = None,
        setting_overrides: Mapping[str, str] | None = None,
        launch_id: str | None = None,
        scheduling: SchedulingAlgorithm | str | None = None,
    ) -> None:
        if maximum_workers < 1:
            raise ValueError("maximum_workers must be positive")
        try:
            if resources is None:
                resources = {} if allocation is None else allocation.capacity()
            validated_resources = validate_capacity(resources, "manager.resources")
        except FormatError as exc:
            raise ValueError(str(exc)) from exc
        if discovery_budget < 1:
            raise ValueError("discovery_budget must be positive")
        if gc_interval is not None and gc_interval <= 0.0:
            raise ValueError("gc_interval must be positive")
        if join_grace_seconds < 0:
            raise ValueError("join_grace_seconds cannot be negative")
        if cancel_grace_seconds < 0:
            raise ValueError("cancel_grace_seconds cannot be negative")
        if end_time is not None and not (math.isfinite(end_time) and end_time > 0):
            raise ValueError("end_time must be a finite positive epoch second")
        if not (math.isfinite(deadline_margin) and deadline_margin >= 0):
            raise ValueError("deadline_margin cannot be negative")
        overrides = dict(setting_overrides or {})
        for key, value in overrides.items():
            if not isinstance(key, str) or not _confine.is_override_key(key) or not isinstance(value, str):
                raise ValueError(
                    "a pinned setting must be manager.confine, manager.confine.block_mpi_spawn, "
                    "manager.launch_template, manager.launch_mpi, manager.launch_arguments, manager.bind_cpus, "
                    "manager.gpu_sharing, confine.*, manager.scheduling or manager.scheduling.* with a string value: "
                    f"{key!r}"
                )
        self.workspace = workspace
        #: Pinned settings that win over the workspace settings for this manager's lifetime.
        self.setting_overrides: dict[str, str] = overrides
        # Resolved once, before the owner registers: an unknown algorithm refuses the start without a trace.
        settings = self._effective_settings()
        resolved = resolve_scheduling(scheduling, settings)
        #: The scheduling algorithm's name and options, frozen for this manager's lifetime.
        self.scheduling_name: str = resolved[0]
        self.scheduling_options: Mapping[str, str] = resolved[1]
        self._scheduling = resolved[2]
        if (serving := _SERVING.get(id(self._scheduling))) is not None and serving._scheduling is self._scheduling:
            raise ValueError(f"the scheduling algorithm instance {self._scheduling!r} already serves a manager")
        # Read once, like the algorithm: how this manager places gpu_share requirements.
        self._gpu_sharing = gpu_sharing_setting(settings)
        # The functional Bubblewrap probe per probed sandbox, and the confinement settings last validated.
        self._bwrap_probes: dict[tuple[Path, bool, tuple[str, ...]], tuple[bool | str, float]] = {}
        self._confine_checked: tuple[tuple[tuple[str, str], ...], _confine.ConfineSettings | str] | None = None
        # Whether attempts started now are confined, as the last confinement check read it (GPU shares never are).
        self._attempts_confined = False
        self._confinement(settings, at_start=True)
        self.uid = os.getuid()
        self.hostname = socket.gethostname()
        self.pools = frozenset(pools)
        self.capabilities = frozenset(capabilities)
        self.resources = validated_resources
        self.maximum_workers = maximum_workers
        self.end_time = end_time
        self.allocation = allocation
        # Per-node free capacity when the allocation lists its nodes; the placed labels are then scheduled by it.
        # The node of this manager's host that shares its GPUs, and the full UUID of each of its GPU ids.
        sharing_found: tuple[str, dict[str, str], str] | str = "it has no allocation"
        # The node on this host, and its GPU UUID probe: run at most once, by whichever of sharing and locality
        # asks first.
        node = None if allocation is None else next((n for n in allocation.nodes if on_host(n, self.hostname)), None)
        ids = () if node is None else node.gpu_ids or ()
        probe = functools.cache(lambda: _mps._resolve_gpu_uuids(ids))
        # Kept so the startup line can recall the probe's failure reason; only call it where it has already run
        # (when _topology maps GPUs), never to start a probe.
        self._gpu_probe = probe
        if self._gpu_sharing == "mps" and allocation is not None:
            sharing_found = _mps.local_sharing(allocation.nodes, self.hostname, probe)
        # Locality, decided once from the start settings: this host's domains and its GPUs' domains, or why not
        # (only recorded when manager.bind_cpus is on and the host has two or more NUMA domains).
        self._topology: _topology.Topology | None = None
        self._no_topology: str | None = None
        if bind_cpus_setting(settings):
            located = _topology.local_topology(
                node or ("it has no allocation" if allocation is None else "the allocation has no node on this host"),
                probe,
            )
            if isinstance(located, str):
                self._no_topology = located
            else:
                self._topology = located
        found = sharing_found if isinstance(sharing_found, tuple) else None
        self._sharing_host: str | None = None if found is None else found[0]
        self._gpu_uuids: dict[str, str] = {} if found is None else found[1]
        self._inventory = Inventory.from_allocation(
            allocation,
            validated_resources,
            sharing_host=self._sharing_host,
            step_exclusive=allocation is not None and scheduler_for(allocation.kind) is not None,
            topology=self._topology,
        )
        # The MPS daemons of the node that shares its GPUs, started as shares land on its GPUs.
        self._mps: _mps.MpsDaemons | None = None
        sharing = None if self._inventory is None else next((f for f in self._inventory.nodes if f.shares_gpus), None)
        if found is not None and sharing is not None:
            self._mps = _mps.MpsDaemons(self, sharing, self._gpu_uuids, found[2])
        # Logged once the manager log is attached: why manager.gpu_sharing=mps shares no GPU, or None.
        self._no_sharing: str | None = None
        if self._gpu_sharing == "mps" and self._mps is None:
            self._no_sharing = (
                sharing_found
                if isinstance(sharing_found, str)
                else "it schedules by counts only, without a node inventory"
                if self._inventory is None
                else "its capacity leaves no GPU of this host's node"
            )
        # Set by job debug, which runs a gpu_share job as if it asked for none.
        self._debugging = False
        if self._inventory is None and allocation is not None and allocation.nodes:
            _LOGGER.warning(
                "the manager capacity exceeds the allocation's nodes; scheduling by counts only, without placement"
            )
        if self._inventory is not None:
            totals = self._inventory.empty().free()
            for label in self._inventory.labels & self.resources.keys():
                self.resources[label] = totals[label]
        #: The epoch second this manager stops claiming work that cannot fit, or ``None`` when unknown.
        self.drain_start = None if end_time is None else end_time - deadline_margin
        self.heartbeat_interval = heartbeat_interval
        self.join_grace_seconds = join_grace_seconds
        self.cancel_grace_seconds = cancel_grace_seconds
        self.discovery_budget = discovery_budget
        self.placement_prefixes: tuple[PurePosixPath, ...] = tuple(
            normalize_placement(prefix) for prefix in placement_prefixes
        )
        # The empty placement covers the whole state tree: it is no restriction at all.
        if any(not prefix.parts for prefix in self.placement_prefixes):
            self.placement_prefixes = ()
        self.accept_any_pool = accept_any_pool
        self.gc_interval = gc_interval
        self._next_gc = time.monotonic()
        self._running: dict[str, RunningAttempt] = {}
        # The suspension guard and the write end of its pipe, from the first suspension on.
        self._guard: subprocess.Popen[bytes] | None = None
        self._guard_fd = -1
        self._reported: dict[str, str] = {}
        # The claim pass resumes its window of ready jobs after this cursor.
        self._cursor: str | None = None
        # What the claim pass read of each ready job of its last window, reused while the files are unchanged.
        self._ready_memo: _manager_scheduling.ReadyMemo = {}
        # Installed workflows and their closure problems, by workflow id, for one tick.
        self._workflows: dict[str, tuple[_store.Installed | None, str | None]] = {}
        self._scheduler = _death.SchedulerQueries()
        # When the launch directories of the confined attempts were last scanned for requests (monotonic).
        self._last_launch_scan = -math.inf
        # The joins pass: its cursor, and when each join child was first not found (by job id).
        self._join_cursor: str | None = None
        self._unresolved: dict[str, float] = {}
        # The ids of eject requests that wait for phase D, so their jobs are not claimed on every tick (every
        # other request applies at the boundary that sees it). D2: retire this once Eject is wired in removal.
        self._deferred: set[str] = set()
        # Consecutive reconcile or commit failures by job key; a job failing _GIVE_BACK_AFTER times is given back.
        self._failures: dict[str, int] = {}
        # The requests pass: its cursor over requests/ names, and the parsed requests by name with their mtime.
        self._request_cursor: str | None = None
        self._parsed: dict[str, tuple[int, _requests.Request]] = {}
        # The listings of one tick, shared by the requests and joins passes.
        self._cache = _kernel.ListingCache()
        self._recorded_allocation = None if allocation is None else RecordedAllocation.from_allocation(allocation)
        self._lost = False
        self._closed = False
        self._last_heartbeat = time.monotonic()
        self._reset_drain()
        #: The launch id this manager was started with, or ``None``.
        self.launch_id = launch_id
        self.owner = _kernel.register_owner(
            workspace,
            kind="manager",
            label=f"manager on {self.hostname}",
            allocation=None if self._recorded_allocation is None else self._recorded_allocation.as_json(),
            advertised={
                "pools": sorted(self.pools),
                "capabilities": sorted(self.capabilities),
                "prefixes": [placement_text(prefix) for prefix in self.placement_prefixes],
                "resources": dict(self.resources),
                # When the allocation ends and when this manager stops claiming, whatever the allocation says.
                "end_time": self.end_time,
                "drain_start": self.drain_start,
                "scheduling": self.scheduling_name,
            },
            launch_id=launch_id,
        )
        #: This manager's owner id.
        self.manager_id = self.owner.owner_id
        self._scheduling_interface = ManagerSchedulingInterface(self, self._scheduling)
        if on_attached is not None:
            on_attached(self.manager_id)
        _LOGGER.info(
            "manager %s attached to workspace %s as %s pools=%s capabilities=%s workers=%d scheduling=%s",
            self.manager_id,
            workspace.workspace_id,
            self.hostname,
            ",".join(sorted(self.pools)) or "-",
            ",".join(sorted(self.capabilities)) or "-",
            self.maximum_workers,
            self.scheduling_name,
            extra=self._event("manager_started", workspace=str(workspace.root), scheduling=self.scheduling_name),
        )
        self._log_gpu_sharing()
        self._log_locality()
        if self.drain_start is not None and self.drain_start <= time.time():
            _LOGGER.warning(
                "the allocation's drain point passed %.0f s before this manager started; it will claim nothing",
                time.time() - self.drain_start,
                extra=self._event("drain_point_passed", end_time=self.end_time),
            )
        # Only an unrestricted manager or a daemon's key-scoped one serves the exchange (whether the extension is
        # enabled, and attempts are confined, is decided again on every tick): another restricted one could adopt
        # jobs no manager runs. Adoption, returns and status are global and run nobody's jobs.
        self._exchange: ExchangeService | None = None
        if not self.placement_prefixes and (
            self.accept_any_pool
            or "default" in self.pools
            or any(pool.startswith(EXCHANGE_POOL_PREFIX) for pool in self.pools)
        ):
            self._exchange = ExchangeService(workspace, self.owner, pools=None if self.accept_any_pool else self.pools)
        # Last, so the algorithm attaches to a complete manager (and its log handler exists); refusing closes the owner.
        _SERVING[id(self._scheduling)] = self
        try:
            self._scheduling.attach(self._scheduling_interface)
        except BaseException:
            _SERVING.pop(id(self._scheduling), None)
            self._closed = True
            try:
                self.owner.close()
            except WorkflowError as exc:
                _LOGGER.warning("owner %s keeps its record for recovery: %s", self.manager_id, exc)
            raise

    def __repr__(self) -> str:
        return f"TaskManager(workspace={self.workspace!r}, pools={tuple(sorted(self.pools))!r})"

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()

    @property
    def manager_directory(self) -> Path:
        """This manager's owner directory, ``.httk-workspace/owners/<owner-id>``."""

        return self.owner.path

    @property
    def running_attempts(self) -> int:
        """The number of local attempts this manager still tracks."""

        return len(self._running)

    @property
    def drained(self) -> str | None:
        """Why the last manager loop drained (``"signal"`` or ``"deadline"``), or ``None``."""

        return self._drain_reason

    def close(self) -> None:
        """Stop and reap the local attempts, commit what they left, and close the owner.

        After a fail-stop nothing is touched: the jobs wait for recovery. A job
        or launch that cannot be finished here keeps the owner record, so a
        later probe and recovery handle it.
        """

        if self._closed:
            return
        self._closed = True
        if self._lost:
            if self._mps is not None:
                self._mps.fail_stop()
            _SERVING.pop(id(self._scheduling), None)
            return
        try:
            if self._running:
                # Suspended attempts are resumed for the stop, or killed when their processors are in use.
                self._signal_running_attempts(signal.SIGTERM)
                self._wait_running(self.cancel_grace_seconds)
                self._signal_running_attempts(signal.SIGKILL)
                self._wait_running(5.0)
                self._supervise()
        finally:
            # Whatever is still recorded (an attempt that could not be reaped) is continued by the guard.
            self._stop_guard()
            if self._mps is not None:
                self._mps.close()
            for local in list(self._running.values()):
                ending = AttemptEnding(True, local.process.poll(), None, True)
                self._scheduling_interface.attempt_ended(local, ending, quiet=True)
            try:
                self._scheduling.detach(self._scheduling_interface)
            except Exception as exc:
                # Advisory: the manager closes either way.
                _LOGGER.warning("scheduling algorithm %s failed to detach: %s", self.scheduling_name, exc)
            _SERVING.pop(id(self._scheduling), None)
            try:
                self.owner.close()
            except WorkflowError as exc:
                _LOGGER.warning("owner %s keeps its record for recovery: %s", self.manager_id, exc)

    def _wait_running(self, seconds: float) -> None:
        deadline = time.monotonic() + seconds
        for local in self._running.values():
            try:
                local.process.wait(timeout=max(0.0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                continue

    def heartbeat(self, *, force: bool = False) -> None:
        """Write the informational ``heartbeat.json`` when the interval has elapsed.

        :param force: Write immediately instead of honoring the interval.
        """

        now = time.monotonic()
        if force or now - self._last_heartbeat >= self.heartbeat_interval:
            self.owner.heartbeat()
            self._last_heartbeat = now

    def _log_gpu_sharing(self) -> None:
        """Log which GPUs ``manager.gpu_sharing=mps`` shares, or why it shares none; nothing with the setting off."""

        if self._no_sharing is not None:
            _LOGGER.warning(
                "manager.gpu_sharing=mps, but this manager does not share GPUs: %s",
                self._no_sharing,
                extra=self._event("gpu_sharing_unavailable", reason=self._no_sharing, context="gpu_sharing"),
            )
        elif self._mps is not None and self._inventory is not None:
            node = next(free.node for free in self._inventory.nodes if free.shares_gpus)
            ids = list(node.gpu_ids or ())
            _LOGGER.info(
                "sharing GPUs %s of %s through NVIDIA MPS (%s)",
                ", ".join(ids),
                node.host,
                ", ".join(self._gpu_uuids[gpu] for gpu in ids),
                extra=self._event("gpu_sharing_started", host=node.host, gpu_ids=ids, context="gpu_sharing"),
            )

    def _log_locality(self) -> None:
        """Log the domains the manager places by locality on, computed from the cut inventory, or why it does not;
        nothing with ``manager.bind_cpus`` off at start or on a host with fewer than two NUMA domains. Domain CPUs
        are the domains' full cpulists, which may include CPUs outside the manager's affinity."""

        free = None if self._inventory is None else next((f for f in self._inventory.nodes if f.slot_domain), None)
        reason = self._no_topology
        host: str | None = None
        if self._topology is not None:
            host = self._topology[0]
            if free is None:
                kept = self._inventory is not None and any(f.node.host == host for f in self._inventory.nodes)
                reason = "the manager's capacity leaves " + (
                    "its node on this host no CPU slots" if kept else "no node on this host"
                )
        elif reason is not None and self.allocation is not None:
            host = next((node.host for node in self.allocation.nodes if on_host(node, self.hostname)), None)
        if reason is not None:
            _LOGGER.info(
                "not placing by locality on %s: %s",
                host or "this host",
                reason,
                extra=self._event("locality_unavailable", host=host, reason=reason, context="locality"),
            )
            return
        if self._topology is None or free is None:
            return
        slots, gpus = free.node.cpu_slots or (), free.node.gpu_ids or ()

        def counted(domain: int | None) -> tuple[int, list[str]]:
            count = sum(free.slot_domain[slot] == domain for slot in slots)
            return count, [gpu for gpu in gpus if free.gpu_domain.get(gpu) == domain]

        def text(count: int, ids: Sequence[str]) -> str:
            return f"{count} slot{'' if count == 1 else 's'}, GPUs {', '.join(ids) or 'none'}"

        domains: list[dict[str, object]] = []
        parts: list[str] = []
        for domain in self._topology[1]:
            count, ids = counted(domain.index)
            cpus = format_cpulist(domain.cpus)
            domains.append({"index": domain.index, "cpus": cpus, "slots": count, "gpu_ids": ids})
            parts.append(f"domain {domain.index} (CPUs {cpus}, {text(count, ids)})")
        count, ids = counted(None)
        line = f"placing by locality on {free.node.host}: {', '.join(parts)}; unlocalized: {text(count, ids)}"
        extra = self._event(
            "locality_started",
            host=free.node.host,
            domains=domains,
            unlocalized={"slots": count, "gpu_ids": ids},
            context="locality",
        )
        # The probe is recalled only where it ran (never started here): a failure leaves every GPU unlocalized.
        if gpus and self._gpu_probe.cache_info().currsize and isinstance(failed := self._gpu_probe(), str):
            line += f" (GPUs unlocalized: {failed})"
            extra["gpu_reason"] = failed
        _LOGGER.info("%s", line, extra=extra)

    def _event(self, event: str, owned: OwnedJob | None = None, **fields: object) -> dict[str, object]:
        """Return structured logging fields describing one manager event."""

        data: dict[str, object] = {"event": event, "manager_id": self.manager_id}
        if owned is not None:
            data.update({"job_key": owned.job_key, "job_id": owned.job_id})
        data.update(fields)
        return data

    def _report_anomaly(self, key: str, text: str, fields: Mapping[str, object], *, level: int = logging.ERROR) -> None:
        """Report a possibly repeating anomaly loudly once, then quietly."""

        if self._reported.get(key) == text:
            _LOGGER.debug("%s (unchanged)", text, extra=dict(fields))
            return
        self._reported[key] = text
        _LOGGER.log(level, "%s", text, extra=dict(fields))

    def _owns(self, path: Path) -> bool:
        """Check that this manager's uid owns a job directory and its ``job.json`` (provenance, not authentication)."""

        try:
            return all(os.lstat(item).st_uid == self.uid for item in (path, path / "job.json"))
        except OSError:
            return False

    # -- the tick ---------------------------------------------------------------------------------------------------

    def tick(self) -> bool:
        """Perform one nonblocking pass: fail-stop check, self-healing, recovery, supervision, claims.

        :return: Whether the pass changed workflow state.
        :raises httk.workflow.errors.WorkflowError: When this owner was declared dead or recovered (fail-stop:
            every attempt it started has been killed and no job was touched), or the manager is closed.
        """

        if self._lost or self._closed:
            raise WorkflowError(f"manager {self.manager_id} is closed")
        self._workflows.clear()
        try:
            self.owner.check_alive()
            changed = self._self_heal()
            changed |= self._recover_dead_owners()
            serving = not self._draining and self._confinement_blocked() is None
            if self._exchange is not None and serving and EXCHANGE_EXTENSION in self.workspace.extensions:
                # First, so an adopted job can be claimed and return requests applied in this same tick.
                changed |= self._exchange.run()
            self._cache = _kernel.ListingCache()
            changed |= self._requests_pass()
            changed |= self._joins_pass()
            changed |= self._supervise()
            if self._mps is not None:
                # Before the claims, so a daemon that became ready (or failed) counts in this tick's placements.
                self._mps.poll()
            self._check_suspensions()
            if not self._draining:
                # Also while confinement is unavailable: the algorithm then sees no room, and every start is held.
                changed |= _manager_scheduling.claim_pass(self)
                if self._scheduling_interface.failures >= SUSPENSION_WATCHDOG_FAILURES:
                    self._release_suspensions()
            else:
                # A hold expires with the pass that declared it: a skipped pass declares none.
                self._scheduling_interface.last_hold = None
            if self._mps is not None:
                # After the claims: a share that could start this tick was started, not taken for idle.
                self._mps.stop_idle()
            if changed and self._exchange is not None:
                # A job may just have finished: the next pass looks for finished exchange trees at once.
                self._exchange.invalidate()
            self._collect_garbage()
            self.heartbeat()
        except _kernel.OwnerLost:
            self._fail_stop()
            raise
        return changed

    def _collect_garbage(self) -> None:
        """Run the background collection when ``gc_interval`` has passed since the last one."""

        if self.gc_interval is None or time.monotonic() < self._next_gc:
            return
        self._next_gc = time.monotonic() + self.gc_interval
        selected = tuple(name for name in gc.GC_CATEGORIES if name != "dead_owners")
        try:
            report = gc.collect_garbage(self.workspace, owner=self.owner, categories=selected, sizes=False)
        except (WorkflowError, OSError, _fs.UnsafePath) as exc:
            if isinstance(exc, _kernel.OwnerLost):
                raise
            _LOGGER.warning("background collection failed: %s", exc, extra=self._event("gc_failed"))
            return
        if report.removed:
            _LOGGER.info("background collection removed %d entries", report.removed, extra=self._event("gc"))

    def _fail_stop(self) -> None:
        """Kill every attempt this owner started and stop serving, touching no job (plan §5.2)."""

        self._lost = True
        _LOGGER.critical(
            "owner %s was declared dead or recovered: killing %d attempt(s) and stopping",
            self.manager_id,
            len(self._running),
            extra=self._event("fail_stop"),
        )
        for local in self._running.values():
            _manager_launches.signal_all(self, local, signal.SIGKILL, "the owner was declared dead")
            _attempt_process.terminate_process(local.process.pid, signal.SIGKILL)
        self._wait_running(5.0)
        # Suspension records stay: the guard continues what is left of the suspended scopes, as after a crash.
        self._stop_guard()
        if self._mps is not None:
            # The keepers stop their MPS daemons once their command pipes close.
            self._mps.fail_stop()
        for local in self._running.values():
            # Best effort: the algorithm hears of every attempt it saw start; nothing it does stops the fail-stop.
            self._scheduling_interface.attempt_ended(
                local, AttemptEnding(True, local.process.poll(), None, True), quiet=True
            )

    def _self_heal(self) -> bool:
        """Reconcile every job in ``owned/<self>/`` this process does not hold, then return it (plan §5.4)."""

        running = {local.owned.path for local in self._running.values()}
        changed = False
        for ref in self.owner.owned():
            if ref.path in running:
                continue
            # A handle this process still holds is a commit it retries, not a claim it lost track of.
            held = self.owner.holds(ref)
            try:
                owned = self.owner.adopt_owned(ref)
            except (FormatError, _fs.UnsafePath, OSError) as exc:
                # A job won with a damaged job.json (its claim raised): no handle can release it, so quarantine.
                gc.quarantine_damaged(self.workspace, self.owner, ref.job_id, f"job.json is damaged: {exc}")
                changed = True
                continue
            if not held:
                owned.append_log("recovered", detail="self-healed")
            reconciled = self._reconcile_guarded(owned)
            if reconciled is not None:
                self._release(owned, reconciled[1], Release(owned.from_state, owned.from_priority))
            changed = True
        return changed

    def _recover_dead_owners(self) -> bool:
        """Probe a few foreign owners, chosen at random, and recover the ones proven dead."""

        candidates = [
            owner_id for owner_id in _kernel.recoverable_owners(self.workspace) if owner_id != self.manager_id
        ]
        changed = False
        for owner_id in random.sample(candidates, min(_PROBES_PER_TICK, len(candidates))):
            try:
                if _kernel.probe_owner(self.workspace, owner_id, scheduler=self._scheduler) is not _death.Liveness.DEAD:
                    continue
                report = _kernel.recover(self.workspace, self.owner, owner_id)
            except ValueError:
                # An owner of this very process (another manager or CLI owner in it) is never probed.
                continue
            except WorkflowError as exc:
                # A concurrent recoverer finished first, or entries keep appearing: the next probe retries.
                _LOGGER.debug("recovery of owner %s did not finish: %s", owner_id, exc)
                continue
            except _kernel.RecoverySealFailed as exc:
                # The recovery seal failed before anything moved: nothing was exposed, the dead owner stays recoverable
                # and the next probe retries (plan WORKFLOW_LOCAL_COMMANDS amendment 27). A later failure propagates.
                self._report_anomaly(
                    f"recover:{owner_id}",
                    f"recovery of dead owner {owner_id} did not finish; it is retried at the next probe: {exc}",
                    self._event("owner_recovery_failed", dead_owner=owner_id),
                    level=logging.WARNING,
                )
                continue
            _LOGGER.warning(
                "recovered dead owner %s: %d job(s) returned, %d quarantined",
                owner_id,
                len(report.returned),
                len(report.quarantined),
                extra=self._event("owner_recovered", dead_owner=owner_id),
            )
            changed = True
        return changed

    # -- reconcile, commit, release -----------------------------------------------------------------------------------

    def _write(self, owned: OwnedJob, doc: StateDoc) -> StateDoc:
        doc = doc.updated(owner_id=self.manager_id)
        owned.write_state(doc)
        return doc

    def _reconcile_guarded(self, owned: OwnedJob) -> tuple[JobDefinition, StateDoc] | None:
        """Run :meth:`_reconcile`, reporting a job it cannot finish instead of stopping the tick."""

        try:
            reconciled = self._reconcile(owned)
        except _kernel.OwnerLost:
            raise
        except Exception as exc:
            self._job_failed(owned, "reconcile", exc)
            return None
        self._failures.pop(owned.job_key, None)
        return reconciled

    def _job_failed(self, owned: OwnedJob, what: str, exc: Exception) -> None:
        """Report a reconcile or commit that raised; give the job back unchanged once it kept failing.

        The job stays owned for the next pass until it failed :data:`_GIVE_BACK_AFTER` times in a row. Given
        back with its intent, it is retried by whichever manager claims it next; this one gives it back again
        at its next failure and reports that only quietly.
        """

        count = self._failures[owned.job_key] = self._failures.get(owned.job_key, 0) + 1
        text = f"cannot {what} {owned.job_key}; it stays owned for the next pass: {exc}"
        if count >= _GIVE_BACK_AFTER:
            try:
                owned.give_back()
                text = f"cannot {what} {owned.job_key} after {_GIVE_BACK_AFTER} attempts; it was given back: {exc}"
            except _kernel.OwnerLost:
                raise
            except (WorkflowError, OSError) as again:
                text = f"cannot {what} {owned.job_key}, nor give it back ({again}): {exc}"
        self._report_anomaly(f"{what}:{owned.job_key}", text, self._event(f"{what}_error", owned))

    def _reconcile(self, owned: OwnedJob) -> tuple[JobDefinition, StateDoc] | None:
        """Finish whatever the job's last owner left unfinished (plan §7.7, note §6.2).

        In order: leftover write temporaries go; a pending release is finished
        and nothing else runs; a ``commit`` intent is resumed from its
        transactions; a ``job.json`` that differs from the digest pinned at the
        first activation fails the job (``protocol_error``); an attempt left
        ``launching`` never ran and is rerun without counting, while one left
        ``running`` is dead: its valid published outcome is committed,
        otherwise it is an unclean restart (``owner_lost``) under the retry
        policy; uncommitted transaction staging is discarded (every committed
        transaction was applied by its own commit); finally the pending
        requests are applied, the first that takes effect releasing the job.

        :param owned: A quiescent owned job.
        :return: The job and its state when the job may launch now, or ``None`` once it was released.
        :raises httk.workflow.errors.WorkflowError: When the job was taken from this owner.
        """

        try:
            owned.remove_leftover_temporaries()
            job = JobDefinition.from_path(owned.path / "job.json")
            doc = owned.read_state()
        except _kernel.OwnerLost:
            raise
        except (WorkflowError, OSError) as exc:
            # FormatError, UnsafePath for a symlinked or special state.json and an unreadable file (the job made
            # it so): job damage.
            self._fail_damaged(owned, str(exc))
            return None
        if (pending := owned.pending_release()) is not None and doc is not None:
            owned.append_log("released", **{"from": owned.from_state, "to": pending.state}, detail="pending")
            owned.release(doc, pending)
            return None
        if doc is None or doc.activation is None:
            # A new job (a published child carries a state.json without an activation) starts its initial step.
            doc = (doc or StateDoc.empty(owned.job_id)).next_activation(job.initial_step, "initial")
        if doc.job_digest is None:
            # Pinned at the first sight of the job (its first activation); the next write records it.
            doc = doc.updated(job_digest=job.digest)
        elif doc.unlocked is not None and doc.job_digest != job.digest:
            # An unlocked job's job.json may be edited between attempts: re-pinned (the next write records it).
            repinned = {"from": doc.job_digest, "to": job.digest}
            doc = doc.updated(job_digest=job.digest).with_history("job_digest_repinned", **repinned)
        kind, attempt_id = doc.phase["kind"], _text(doc.phase, "attempt_id")
        if (doc.commit is not None or kind != "idle") and doc.owner_id != self.manager_id:
            owned.append_log("recovered", attempt_id=attempt_id, detail=doc.owner_id)
        if doc.commit is not None:
            self._finish_commit(owned, job, doc, replay=True)
            return None
        if doc.job_digest != job.digest:
            # The job's processes rewrote job.json (note §3.3: it is not theirs to change).
            message = f"job.json changed since the job's first activation (digest {doc.job_digest}, now {job.digest})"
            failed = doc.with_phase("idle", None).with_failure(failure("protocol_error", message))
            # Its pending requests still apply, from failed: left pending, each would fail the job on every pass.
            boundary = removal.apply_requests(
                owned, job, failed, from_state="failed", cache=self._cache, deferred=self._deferred
            )
            if boundary is not None:
                self._release(owned, boundary, Release("failed", owned.from_priority))
            return None
        if kind == "launching" and doc.attempt is not None and attempt_id is not None:
            # The gate opens only after phase running is written: this attempt never ran. Its directory goes, so
            # the attempt is launched again under its own id.
            self._remove_attempt(owned, attempt_id)
            doc = self._write(owned, doc.with_phase("idle", None).updated(attempt={**doc.attempt, "started_at": None}))
        elif kind == "running" and attempt_id is not None:
            outcome_dir = owned.path / "attempts" / attempt_id / "outcome.ready"
            try:
                outcome = read_outcome(outcome_dir, doc) if _published(owned, attempt_id) else None
            except (FormatError, _fs.UnsafePath, OSError):
                outcome = None
            created = _created_runner_copy(owned, doc.workflow_pin)
            if outcome is not None and created is None:
                self._commit_outcome(owned, job, doc, outcome, outcome_dir)
                return None
            if (cancel := self._pending_cancel(owned)) is not None:
                # The dead owner was stopping the attempt for this request (or never saw it): it is cancelled.
                self._commit(owned, job, doc, cancel_intent(attempt_id, owned.from_priority, cancel))
                return None
            if created is not None:
                code, message, unclean = "protocol_error", created, False
            elif doc.owner_id == self.manager_id:
                # This process ran the attempt and saw it end, but failed before recording the commit.
                code, message, unclean = "process_failure", "the attempt ended without a committed outcome", False
            else:
                code, message, unclean = "owner_lost", "the attempt's owner died before it published an outcome", True
            intent = failure_intent(job, doc, attempt_id, code, message, priority=owned.from_priority, unclean=unclean)
            self._commit(owned, job, doc, intent)
            return None
        _data.discard_uncommitted(owned)
        applied = removal.apply_requests(owned, job, doc, cache=self._cache, deferred=self._deferred)
        return None if applied is None else (job, applied)

    def _fail_damaged(self, owned: OwnedJob, message: str) -> None:
        """Fail a job whose ``job.json`` or ``state.json`` its own processes made unreadable."""

        doc = StateDoc.empty(owned.job_id).with_failure(failure("protocol_error", message))
        salvaged = salvage_state(owned.path / "state.json")
        try:
            embedded = JobDefinition.from_path(owned.path / "job.json").embedded is not None
        except FormatError:
            embedded = True  # unknown: workflow/ may be the only copy of an embedded workflow
        if not embedded:
            # A workflow/ no readable pin shows present at the last launch may be the job's own: not kept for later.
            _created_runner_copy(owned, salvaged.get("workflow_pin"))
        # An exchange job stays one (its client still asks for it by its name), and job.json stays pinned.
        doc = doc.updated(
            **{key: salvaged[key] for key in ("origin", "exchange_name", "job_digest", "unlocked") if key in salvaged}
        )
        dropped: list[dict[str, str]] = []
        if "applied_requests" in salvaged:
            # Applied requests must stay skipped: their files may still exist (plan §3.3).
            doc = doc.updated(applied_requests=salvaged["applied_requests"])
        else:
            # Without the applied ids, no pending request can be told from an applied one: each one goes, recorded.
            directory = self.workspace.control / "requests"
            for name in _kernel.ListingCache().names(directory):
                if name.startswith(f"{owned.job_id}."):
                    request = self._parse_request(directory / name)
                    entry = {"request_id": name.split(".")[1], "action": "?" if request is None else request.action}
                    _fs.remove_file(_fs.loc(directory / name), durable=self.workspace.durable)
                    dropped.append(entry)
                    doc = doc.with_history("request_dropped", **entry, note="the job's state.json was damaged")
        _LOGGER.error(
            "failing %s: %s%s",
            owned.job_key,
            message,
            "".join(f"; dropped {item['action']} request {item['request_id']}" for item in dropped),
            extra=self._event("job_damaged", owned, dropped_requests=dropped),
        )
        try:
            self._release(owned, doc, Release("failed", owned.from_priority))
        except _kernel.OwnerLost:
            raise
        except WorkflowError as exc:
            # Without a readable placement the kernel cannot release it; fsck and an operator must.
            self._report_anomaly(
                f"damaged:{owned.job_key}",
                f"cannot release damaged job {owned.job_key}: {exc}",
                self._event("job_damaged", owned),
            )

    def _commit_outcome(
        self, owned: OwnedJob, job: JobDefinition, doc: StateDoc, outcome: Mapping[str, Any], outcome_dir: Path
    ) -> None:
        """Validate a published outcome and its children (commit step 1), then decide and execute the commit."""

        attempt_id = str(outcome["attempt_id"])
        owned.append_log("outcome", attempt_id=attempt_id, detail=outcome["action"])
        workspace_id = self.workspace.workspace_id
        try:
            plans = _children.validate_children(owned, job, doc, outcome_dir, workspace_id=workspace_id)
            intent = outcome_intent(
                job,
                doc,
                outcome,
                priority=owned.from_priority,
                plans=plans,
                workspace_id=workspace_id,
                seal=self._seal_enabled(job, doc),
            )
        except (FormatError, UnsupportedExtensionError) as exc:
            intent = failure_intent(
                job,
                doc,
                attempt_id,
                "protocol_error",
                f"published outcome is unusable: {exc}",
                priority=owned.from_priority,
            )
        steps = declared_runner_steps(owned.job_key, outcome)
        if steps is not None:
            doc = doc.updated(runner_steps=steps)
        self._commit(owned, job, doc, intent)

    def _commit(self, owned: OwnedJob, job: JobDefinition, doc: StateDoc, intent: Mapping[str, object]) -> None:
        """Write the commit intent (the decision point) and execute it."""

        self._finish_commit(owned, job, self._write(owned, doc.with_commit(intent)))

    def _finish_commit(self, owned: OwnedJob, job: JobDefinition, doc: StateDoc, *, replay: bool = False) -> None:
        """Execute the ``commit`` intent of *doc* from its transactions on; a replay resumes here (plan §7.1).

        A *replay* writes the run-log lines of the commit only where the tail of the log lacks them.
        """

        assert doc.commit is not None
        intent: dict[str, Any] = dict(doc.commit)
        attempt_id = str(intent["attempt_id"])
        logged = _logged_events(owned, attempt_id) if replay else set[str]()
        if not intent.get("transactions_failed"):
            try:
                _data.discard_uncommitted(owned)
                _data.apply_transactions(owned)
            except (_data.DataConflict, FormatError) as exc:
                # The intent is rewritten to the failure, so a replay reaches the same decision without retrying.
                code = "data_conflict" if isinstance(exc, _data.DataConflict) else "protocol_error"
                intent.update(
                    target_state="failed",
                    failure=failure(code, f"cannot apply the committed transactions: {exc}"),
                    reason=code,
                    transactions_failed=True,
                    children=[],
                    seal=False,
                )
                doc = self._write(owned, doc.with_commit(intent))
        if intent.get("transactions_failed"):
            # The unapplied staging must not reach a later commit (which would fail the job again): it goes, and
            # the failure the intent records is the evidence.
            _data.discard_transactions(owned)
        # Step 4: children are published from the intent alone; a staged child that is gone was published.
        plans = [_children.ChildPlan.from_mapping(entry) for entry in intent.get("children") or ()]
        _children.publish_children(owned, plans)
        members = ("job_id", "job_key", "label", "placement", "spawn_id")
        # The doc still holds the publishing attempt's activation: settle() below opens any next one.
        activation_id = None if doc.activation is None else doc.activation.get("id")
        entries = [
            {
                **{name: getattr(plan, name) for name in members},
                "attempt_id": attempt_id,
                "activation_id": activation_id,
            }
            for plan in plans
        ]
        # Step 5: the seal. What the job planted (a FIFO, a symlinked .httk-job) fails it for good, recorded in
        # the intent so a replay decides the same; an I/O error leaves the intent, and the commit is retried.
        seal: dict[str, object] | None = None
        if intent.get("seal"):
            try:
                sha256, signed = seals.seal_payload(
                    owned.path,
                    job_id=owned.job_id,
                    job_key=owned.job_key,
                    keys=self._seal_keys(),
                    durable=self.workspace.durable,
                    root=self.workspace.root,
                    best_effort=True,
                )
            except (ValueError, FormatError, _fs.UnsafePath) as exc:
                intent.update(
                    target_state="failed",
                    failure=failure("protocol_error", f"cannot seal the job: {exc}"),
                    reason="protocol_error",
                    seal=False,
                    seal_failed=True,
                )
                doc = self._write(owned, doc.with_commit(intent))
            else:
                if "sealed" not in logged:
                    owned.append_log("sealed", attempt_id=attempt_id, detail={"sha256": sha256, "signed": signed})
                seal = {"sha256": sha256, "signed": signed}
        target = str(intent["target_state"])
        final = settle(doc, intent)
        if entries:
            final = final.with_children([*final.children, *entries])
        if seal is not None:
            final = final.updated(seal=seal)
        elif target == "succeeded":
            final = final.updated(seal={"disabled": True})
        if target not in ("failed", "cancelled"):
            self._remove_attempt(owned, attempt_id)
        if "committed" not in logged:
            owned.append_log("committed", attempt_id=attempt_id, to=target, detail=intent["action"])
        priority = intent.get("priority")
        request_id, audit = intent.get("request_id"), intent.get("request")
        if isinstance(request_id, str):
            if "request_applied" not in logged:
                owned.append_log(
                    "request_applied", attempt_id=attempt_id, detail={"request_id": request_id, "action": "cancel"}
                )
            if isinstance(audit, Mapping):
                # As _requests.apply records a request it applies: who asked, why, and the move.
                final = final.with_history("request_applied", **audit, **{"from": owned.from_state, "to": target})
        applied = (request_id,) if isinstance(request_id, str) else ()
        released = Release(target, priority if isinstance(priority, int) else owned.from_priority, applied)
        # The owner's own boundary: requests posted while the attempt ran take effect here, from the commit's
        # target state, instead of racing other managers' claims of the released job.
        boundary = removal.apply_requests(
            owned,
            job,
            final,
            from_state=target,
            from_priority=released.priority,
            exclude=applied,
            cache=self._cache,
            deferred=self._deferred,
        )
        if boundary is not None:
            self._release(owned, boundary, released)

    def _remove_attempt(self, owned: OwnedJob, attempt_id: str) -> None:
        try:
            owned.discard_subtree(f"attempts/{attempt_id}")
        except (_fs.UnsafePath, OSError) as exc:
            _LOGGER.warning("cannot remove attempt %s of %s: %s", attempt_id, owned.job_key, exc)
            return
        _fs.remove_empty_dir(_fs.loc(owned.path / "attempts"))

    def _release(self, owned: OwnedJob, doc: StateDoc, target: Release) -> _kernel.JobRef:
        """The release rule with this owner's history entry and run-log events."""

        return removal.release(owned, doc, target)

    def _seal_enabled(self, job: JobDefinition, doc: StateDoc) -> bool:
        """Decide the seal of a ``succeed`` commit: never for an unlocked job, else the job's ``seal_succeeded``,
        else the ``seal.succeeded`` setting."""

        if doc.unlocked is not None:
            return False
        if job.seal_succeeded is not None:
            return job.seal_succeeded
        raw = self._effective_settings().get("seal.succeeded", True)
        return str(raw).strip().lower() not in {"false", "0", "no", "off"}

    def _seal_keys(self) -> tuple[seals.SealKey, ...]:
        """Return the signing keys of ``seal.keys``; none resolving means an unsigned seal.

        Key problems never fail a succeeded job: a key that cannot sign (an explicit ref that is unavailable or
        cannot sign, a key that is unreadable, of an algorithm this installation cannot sign with, designated
        twice, or a project key that is no longer the pin) is left out with a WARNING, here and again immediately
        before it signs (see :func:`~httk.workflow.seals.seal_payload`); only this best-effort sealing leaves such a
        key out rather than failing.
        """

        try:
            return seals.default_workspace_keys(self.workspace, best_effort=True).keys
        except SealError:
            return ()
        except (ValueError, OSError) as exc:
            _LOGGER.warning(
                "the seal keys of %s cannot be resolved; the job seal is unsigned: %s", self.workspace.root, exc
            )
            return ()

    # -- requests and joins -------------------------------------------------------------------------------------------

    def _requests_pass(self) -> bool:
        """Serve the request files of one bounded listing (plan §7.5).

        A ``cancel`` of an attempt this manager runs stops the attempt now, unless it is a daemon request whose
        exchange adoption changed; every other request of a running job waits for its boundary. A job found
        unowned at the request's placement is claimed, reconciled (which applies its requests) and released.
        """

        directory = self.workspace.control / "requests"
        names = [name for name in self._cache.names(directory) if not name.startswith(".")]
        # A window resumed after a cursor, like the claim pass, so deferred or unclaimable requests never starve
        # later ones.
        start = self._request_cursor
        window = [name for name in names if start is None or name > start][: self.discovery_budget]
        self._request_cursor = window[-1] if len(window) == self.discovery_budget else None
        self._parsed = {name: entry for name, entry in self._parsed.items() if name in set(names)}
        by_job: dict[str, list[Path]] = {}
        for name in window:
            by_job.setdefault(name.split(".", 1)[0], []).append(directory / name)
        running = {local.owned.job_id: local for local in self._running.values()}
        changed = False
        for job_id, paths in by_job.items():
            requests = [request for path in paths if (request := self._parse_request(path)) is not None]
            if not requests or all(request.request_id in self._deferred for request in requests):
                continue
            local = running.get(job_id)
            if local is not None:
                cancel = next(
                    (
                        request
                        for request in requests
                        if request.action == "cancel"
                        and removal.daemon_attribution_refusal(
                            self.workspace, local.owned.job_id, local.owned.placement(), request
                        )
                        is None
                    ),
                    None,
                )
                if cancel is not None and local.cancel is None:
                    self._cancel_attempt(local, cancel)
                    changed = True
                continue
            ref = _kernel.locate(
                self.workspace, job_id, placement_hint=requests[0].placement, include_owned=False, cache=self._cache
            )
            if ref is not None and self._owns(ref.path):
                changed |= self._claim_and_return(ref)
        return changed

    def _parse_request(self, path: Path) -> _requests.Request | None:
        # Parsed requests are reused while their file is unchanged: verifying a signature every tick is costly.
        try:
            stamp = os.lstat(path).st_mtime_ns
        except FileNotFoundError:
            return None
        cached = self._parsed.get(path.name)
        if cached is not None and cached[0] == stamp:
            return cached[1]
        try:
            request = _requests.parse(path)
        except FileNotFoundError:
            return None
        except FormatError as exc:
            # ponytail: a malformed request stays where it is; gc quarantines it.
            self._report_anomaly(f"request:{path.name}", f"ignoring malformed request {path}: {exc}", {})
            return None
        self._parsed[path.name] = (stamp, request)
        return request

    def _pending_cancel(self, owned: OwnedJob) -> _requests.Request | None:
        """Return the job's first pending ``cancel`` request, or ``None``."""

        for path in owned.request_files():
            request = self._parse_request(path)
            if (
                request is not None
                and request.job_id == owned.job_id
                and request.action == "cancel"
                and removal.daemon_attribution_refusal(self.workspace, owned.job_id, owned.placement(), request) is None
            ):
                return request
        return None

    def _cancel_attempt(self, local: RunningAttempt, request: _requests.Request) -> None:
        """Stop a running attempt for a ``cancel`` request: ``SIGTERM``, then ``SIGKILL`` after the grace."""

        local.cancel = request
        # A stop already under way (maxtime, the scheduling algorithm) keeps its earlier kill deadline.
        earlier = local.timeout_kill_at
        # Provisional, so the kill stays due should the stop fail midway; the grace counts from the signal, after
        # the MPS detach.
        local.timeout_kill_at = self._kill_deadline(earlier)
        self._wake_to_stop(local)
        self._signal_stopping(local)
        _manager_launches.stop_all(self, local, "the job is being cancelled")
        local.timeout_kill_at = self._kill_deadline(earlier)
        _LOGGER.info(
            "cancelling attempt %s of %s (request %s)",
            local.attempt_id,
            local.owned.job_key,
            request.request_id,
            extra=self._event("attempt_cancel", local.owned, attempt_id=local.attempt_id),
        )

    def _preempt_attempt(self, local: RunningAttempt, reason: str) -> None:
        """Stop a running attempt for the scheduling algorithm (the drain rule): ``SIGTERM``, then ``SIGKILL`` after
        the cancel grace; without an outcome it commits ``owner_lost``, unclean."""

        local.preempted = reason
        # Provisional, then counted from the signal (as for a cancel).
        local.timeout_kill_at = self._kill_deadline()
        self._wake_to_stop(local)
        self._signal_stopping(local)
        _manager_launches.stop_all(self, local, "the scheduling algorithm stopped the attempt")
        local.timeout_kill_at = self._kill_deadline()
        _LOGGER.info(
            "scheduling algorithm %s stops attempt %s of %s: %s",
            self.scheduling_name,
            local.attempt_id,
            local.owned.job_key,
            reason,
            extra=self._event(
                "attempt_preempt",
                local.owned,
                attempt_id=local.attempt_id,
                algorithm=self.scheduling_name,
                reason=reason,
            ),
        )

    # -- suspension -----------------------------------------------------------------------------------------------------

    def _busy_workers(self) -> int:
        """Return how many worker slots the local attempts hold: the suspended ones hold none."""

        return sum(not local.suspended for local in self._running.values())

    def _released_share(self, local: RunningAttempt) -> NodeShare | None:
        """Return the share whose processor slots a suspension of the attempt releases in the inventory, or ``None``
        (no inventory, or a whole node, which it keeps)."""

        found = None if local.placement is None else self._local_share(local.placement)
        return None if found is None or found[0].whole else found[0]

    def _held_placement(self, local: RunningAttempt) -> Placement | None:
        """Return what the attempt holds in the inventory now: its placement, without released processor slots."""

        share = self._released_share(local) if local.suspended else None
        if share is None or local.placement is None:
            return local.placement
        held = dataclasses.replace(share, procs=0, cpu_slots=None if share.cpu_slots is None else ())
        return Placement((held,), local.placement.gpu_variable)

    def _scope(self, local: RunningAttempt) -> tuple[int, ...]:
        return scope_pids(local.process.pid, _marker(local))

    def _ensure_guard(self) -> None:
        """Make sure the suspension guard runs (see :mod:`httk.workflow._suspension_guard`); start or respawn it.

        Its records also list the processes a stop froze to detach their MPS clients, which it continues should
        this manager die before it does.

        A guard that died (killed from outside) is reaped and replaced, with a warning: the records it acts on are
        in the launch directories, so nothing is rewritten. The write end of its pipe is close-on-exec and passed
        to no attempt: only this process holds it.
        """

        if self._guard is not None:
            if self._guard.poll() is None:
                return
            _LOGGER.warning(
                "the suspension guard pid %d exited (status %s); starting a new one",
                self._guard.pid,
                self._guard.returncode,
                extra=self._event("suspension_guard_respawned"),
            )
            os.close(self._guard_fd)
            self._guard, self._guard_fd = None, -1
        read_fd, write_fd = os.pipe()
        try:
            self._guard = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "httk.workflow._suspension_guard",
                    str(self.owner.path / "launches"),
                    str(read_fd),
                ],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                pass_fds=(read_fd,),
                start_new_session=True,
            )
        except BaseException:
            os.close(write_fd)
            raise
        finally:
            os.close(read_fd)
        self._guard_fd = write_fd

    def _stop_guard(self) -> None:
        """Close the guard's pipe, which makes it continue whatever is still recorded, and reap it."""

        if self._guard_fd >= 0:
            os.close(self._guard_fd)
            self._guard_fd = -1
        if self._guard is not None:
            try:
                self._guard.wait(timeout=10.0)
            except subprocess.TimeoutExpired:
                _LOGGER.warning("the suspension guard pid %d did not exit; killing it", self._guard.pid)
                self._guard.kill()
                self._guard.wait()
            self._guard = None

    def _write_suspension(self, local: RunningAttempt, recorded: Recorded) -> None:
        path = record_path(self.owner.path / "launches", local.attempt_id)
        data = record_bytes(local.attempt_id, local.owned.job_id, recorded)
        _fs.write_file(_fs.loc(path), data, durable=self.workspace.durable)

    def _remove_suspension(self, local: RunningAttempt) -> None:
        path = record_path(self.owner.path / "launches", local.attempt_id)
        _fs.remove_file(_fs.loc(path), durable=self.workspace.durable)

    def _run_log(self, local: RunningAttempt, event: str, **detail: object) -> None:
        try:
            local.owned.append_log(event, attempt_id=local.attempt_id, **detail)
        except _kernel.OwnerLost:
            raise
        except (WorkflowError, OSError, ValueError) as exc:
            _LOGGER.warning(
                "cannot record %s of attempt %s of %s: %s", event, local.attempt_id, local.owned.job_key, exc
            )

    def _suspend_attempt(self, local: RunningAttempt) -> str | None:
        """Stop the attempt's execution scope (verified) and release its worker slot and processors.

        The scope is scanned, its unseen processes recorded and stopped, until a scan finds no process that is not
        recorded and every recorded one is stopped, all within :data:`_SUSPEND_SECONDS`. The record is written
        before each stop, so the guard finds every stopped process even when this manager dies in between.
        Returns why the suspension failed (everything was continued again), or ``None``.
        """

        self._ensure_guard()
        recorded: Recorded = ()
        deadline = time.monotonic() + _SUSPEND_SECONDS
        problem: str | None = None
        try:
            while True:
                known = {pid for pid, _ in recorded}
                unseen = [pid for pid in self._scope(local) if pid not in known]
                if not unseen:
                    if not recorded:
                        problem = "its scope has no live process"
                    break
                if time.monotonic() >= deadline:
                    problem = f"new processes {', '.join(map(str, unseen))} kept appearing in its scope"
                    break
                recorded += identify(unseen)
                self._write_suspension(local, recorded)
                signal_pids(unseen, signal.SIGSTOP)
                pids = [pid for pid, _ in recorded]
                if not stopped(pids, max(0.0, deadline - time.monotonic())):
                    running = ", ".join(map(str, awake(pids)))
                    problem = f"processes {running} of its scope did not stop within {_SUSPEND_SECONDS:g} s"
                    break
        except BaseException:
            # Never leave a process stopped, or recorded, that no suspension accounts for.
            signal_pids((pid for pid, _ in recorded), signal.SIGCONT)
            try:
                self._remove_suspension(local)
            except (OSError, WorkflowError) as exc:
                _LOGGER.warning("cannot remove the suspension record of attempt %s: %s", local.attempt_id, exc)
            raise
        if problem is not None:
            signal_pids((pid for pid, _ in recorded), signal.SIGCONT)
            self._remove_suspension(local)
            return problem
        self._ensure_guard()
        local.suspended, local.stopped, local.suspension_checks = True, recorded, 0
        if (share := self._released_share(local)) is not None:
            assert self._inventory is not None
            release_processors(self._inventory, share)
        _LOGGER.info(
            "scheduling algorithm %s suspended attempt %s of %s (%d processes)",
            self.scheduling_name,
            local.attempt_id,
            local.owned.job_key,
            len(recorded),
            extra=self._event("attempt_suspended", local.owned, attempt_id=local.attempt_id, pids=len(recorded)),
        )
        self._run_log(local, "attempt_suspended")
        return None

    def _resume_attempt(
        self, local: RunningAttempt, share: NodeShare | None = None, *, worker: bool = True, stopping: bool = False
    ) -> str | None:
        """Reserve a suspended attempt's processor slots again (by identity; *share* names other free ones) and,
        with *worker*, a worker slot; then continue its scope and remove its record.

        With *stopping* (the attempt is resumed to be stopped, possibly outside a tick) the record's removal and
        the run-log line are best effort: an owner loss they observe is logged, and found again by the next tick's
        ownership check or the attempt's commit. Returns why it cannot resume now (nothing changed), or ``None``.
        """

        if worker and self._busy_workers() >= self.maximum_workers:
            return "no worker slot is free"
        held = self._released_share(local)
        if held is not None:
            assert self._inventory is not None and local.placement is not None
            target = held if share is None else share
            if not reserve_processors(self._inventory, target):
                return f"its processor slots on {target.host} are taken"
            if target != held:
                local.placement = Placement((target,), local.placement.gpu_variable)
                assert target.cpu_slots is not None
                set_affinity(
                    local.process.pid, _marker(local), frozenset().union(*map(parse_cpulist, target.cpu_slots))
                )
        elif local.placement is None and "procs" in self.resources:
            procs = local.resources.get("procs", 0)
            if procs > self._available_resources()["procs"]:
                return f"{procs} procs are not free"
        local.suspended = False
        self._continue(local)
        local.stopped = ()
        detail = {"detail": "resumed to stop it"} if stopping else {}
        _LOGGER.info(
            "attempt %s of %s resumed%s",
            local.attempt_id,
            local.owned.job_key,
            " to stop it" if stopping else "",
            extra=self._event("attempt_resumed", local.owned, attempt_id=local.attempt_id, **detail),
        )
        if not stopping:
            self._remove_suspension(local)
            self._run_log(local, "attempt_resumed")
            return None
        try:
            self._remove_suspension(local)
            self._run_log(local, "attempt_resumed", **detail)
        except (WorkflowError, OSError) as exc:
            _LOGGER.warning("cannot record the resumption of attempt %s to stop it: %s", local.attempt_id, exc)
        return None

    def _continue(self, local: RunningAttempt) -> None:
        """Send ``SIGCONT`` to the attempt's scope now and to the processes its suspension recorded (by identity)."""

        signal_pids(self._scope(local), signal.SIGCONT)
        signal_recorded(local.stopped)

    def _wake_to_stop(self, *attempts: RunningAttempt) -> None:
        """Prepare attempts for a stop (cancel, maxtime, preemption, drain, close); the caller signals each next with
        :meth:`_signal_stopping`.

        A suspended attempt whose processor slots are still free is resumed (without needing a worker slot) and
        the stop proceeds with the normal ``SIGTERM`` grace. Otherwise they went to another attempt: its scope is
        killed at once, so it cannot run a ``SIGTERM`` handler. Before that kill and the caller's signal, the
        attempts holding a GPU share are quiesced together (:meth:`_quiesce_shares`).
        """

        taken: list[RunningAttempt] = []
        for local in attempts:
            if local.suspended and self._resume_attempt(local, worker=False, stopping=True) is not None:
                taken.append(local)
        self._quiesce_shares(attempts)
        for local in taken:
            signal_pids(self._scope(local), signal.SIGKILL)
            signal_recorded(local.stopped, signal.SIGKILL)
            _attempt_process.terminate_process(local.process.pid, signal.SIGKILL)
            _LOGGER.warning(
                "attempt %s of %s is stopped while suspended and its processor slots are in use: killed without grace",
                local.attempt_id,
                local.owned.job_key,
                extra=self._event("attempt_suspended_killed", local.owned, attempt_id=local.attempt_id),
            )

    def _quiesce_shares(self, attempts: Sequence[RunningAttempt]) -> None:
        """Freeze the scope of each attempt holding a GPU share on this node and detach its MPS clients, all in one
        :meth:`~httk.workflow._mps.MpsDaemons.quiesce`, before the caller signals them (plan 4.6).

        A signal to an MPS client with GPU work outstanding is undefined behaviour that can take the server, and
        every share on its GPU, with it. The frozen processes are recorded by identity, also for the suspension
        guard, and stay stopped until the caller's :meth:`_signal_stopping` sent its signal and continued them, so
        the runner cannot react to its ended GPU work before it is told to stop.
        """

        if self._mps is None:
            return
        targets: dict[str, list[tuple[int, ...]]] = {}
        frozen: list[RunningAttempt] = []
        try:
            for local in attempts:
                found = None if local.placement is None else self._local_share(local.placement)
                if found is None or not found[0].gpu_share or not found[0].gpu_ids:
                    continue
                scope = self._scope(local)
                if not scope:
                    # Nothing left that could be an MPS client.
                    continue
                known = {pid for pid, _ in local.mps_frozen}
                recorded = local.mps_frozen + identify(pid for pid in scope if pid not in known)
                # Recorded before the stop, so the guard continues them should this manager die meanwhile; without
                # a guard or record the stop goes on unguarded.
                try:
                    self._ensure_guard()
                    self._write_suspension(local, local.stopped + recorded)
                except (WorkflowError, OSError) as exc:
                    _LOGGER.warning("cannot record the stop of attempt %s: %s", local.attempt_id, exc)
                signal_pids(scope, signal.SIGSTOP)
                local.mps_frozen = recorded
                frozen.append(local)
                targets.setdefault(found[0].gpu_ids[0], []).append(scope)
            if targets:
                self._mps.quiesce(targets)
        except BaseException:
            # Never leave a scope stopped that no stop signal follows.
            for local in frozen:
                self._continue_frozen(local)
            raise

    def _signal_stopping(self, local: RunningAttempt, signal_number: int = signal.SIGTERM) -> None:
        """Signal a stopping attempt's process group, then continue what :meth:`_quiesce_shares` froze, so the
        signal is delivered."""

        try:
            # Also after the leader exited: the rest of its group may still be stopping.
            _attempt_process.terminate_process(local.process.pid, signal_number)
        finally:
            self._continue_frozen(local)

    def _kill_deadline(self, earlier: float | None = None) -> float:
        """Return when a stop signalled now escalates to ``SIGKILL``: after the cancel grace, or *earlier*."""

        kill_at = time.monotonic() + self.cancel_grace_seconds
        return kill_at if earlier is None else min(earlier, kill_at)

    def _continue_frozen(self, local: RunningAttempt) -> None:
        """Continue the processes :meth:`_quiesce_shares` froze (by identity, also those that left the scope) and the
        scope, and drop their record; those of a suspended attempt join its suspension instead."""

        if not local.mps_frozen:
            return
        if local.suspended:
            # Still suspended (killed, or a stop that failed midway): never woken here; its suspension keeps the
            # frozen processes, so they are continued or killed with it.
            known = {pid for pid, _ in local.stopped}
            local.stopped += tuple(process for process in local.mps_frozen if process[0] not in known)
        else:
            signal_pids(self._scope(local), signal.SIGCONT)
            signal_recorded(local.mps_frozen)
        local.mps_frozen = ()
        try:
            if local.suspended:
                self._write_suspension(local, local.stopped)
            else:
                self._remove_suspension(local)
        except (WorkflowError, OSError) as exc:
            _LOGGER.warning("cannot update the stop record of attempt %s: %s", local.attempt_id, exc)

    def _check_suspensions(self) -> None:
        """Keep every suspended scope stopped, once per tick.

        The recorded processes still themselves (by start ticks) are checked each tick; one that ended or whose pid
        now names another process is dropped from the record. The whole ``/proc`` scope is rescanned only every
        :data:`_RESCAN_EVERY` checks of an attempt, or when a recorded process was found awake or gone. A recorded
        process continued from outside (``SIGCONT``, ``scontrol resume``) resumes the attempt when its slots can be
        reserved, and is stopped again otherwise; a new process found by the rescan is recorded and stopped.
        """

        suspended = [local for local in self._running.values() if local.suspended and local.process.poll() is None]
        if suspended:
            self._ensure_guard()
        for local in suspended:
            live = matching(local.stopped)
            changed = live != local.stopped
            continued = awake(pid for pid, _ in live)
            local.suspension_checks += 1
            new: list[int] = []
            if changed or continued or local.suspension_checks % _RESCAN_EVERY == 0:
                known = {pid for pid, _ in live}
                new = [pid for pid in self._scope(local) if pid not in known]
            local.stopped = live
            if continued and self._resume_attempt(local) is None:
                _LOGGER.warning(
                    "suspended attempt %s of %s was continued from outside; it runs again",
                    local.attempt_id,
                    local.owned.job_key,
                    extra=self._event("attempt_resumed_externally", local.owned, attempt_id=local.attempt_id),
                )
                continue
            if new or changed:
                # Only processes the scan just found are identified: a recorded pid is kept by its own ticks.
                local.stopped = live + identify(new)
                self._write_suspension(local, local.stopped)
            new_awake = awake(new)
            signal_pids([*continued, *new], signal.SIGSTOP)
            if continued:
                _LOGGER.warning(
                    "suspended attempt %s of %s was continued from outside without room to run; stopped again",
                    local.attempt_id,
                    local.owned.job_key,
                    extra=self._event("attempt_suspended_again", local.owned, attempt_id=local.attempt_id),
                )
            elif new_awake:
                _LOGGER.warning(
                    "a new process of suspended attempt %s of %s was stopped (pids %s)",
                    local.attempt_id,
                    local.owned.job_key,
                    ", ".join(map(str, new_awake)),
                    extra=self._event("attempt_suspended_new_process", local.owned, attempt_id=local.attempt_id),
                )

    def _release_suspensions(self) -> None:
        """Resume every suspended attempt that can be reserved again: the scheduling algorithm keeps failing."""

        for local in list(self._running.values()):
            if not local.suspended or local.process.poll() is not None or self._resume_attempt(local) is not None:
                continue
            _LOGGER.warning(
                "scheduling algorithm %s failed %d passes in a row: resumed suspended attempt %s of %s",
                self.scheduling_name,
                self._scheduling_interface.failures,
                local.attempt_id,
                local.owned.job_key,
                extra=self._event("suspension_released", local.owned, attempt_id=local.attempt_id),
            )

    def _claim_and_return(self, ref: _kernel.JobRef) -> bool:
        """Claim an unowned job, reconcile it (applying its requests) and release it unless that already did."""

        try:
            owned = _kernel.claim(self.workspace, self.owner, ref)
            if owned is None:
                return False
            owned.append_log("claimed", **{"from": ref.state, "to": _kernel.OWNED})
            reconciled = self._reconcile_guarded(owned)
            if reconciled is not None:
                self._release(owned, reconciled[1], Release(owned.from_state, owned.from_priority))
        except _kernel.OwnerLost:
            raise
        except (WorkflowError, OSError) as exc:
            self._report_anomaly(f"claim:{ref.job_key}", f"cannot serve {ref.job_key}: {exc}", {"event": "claim_error"})
        return True

    def _joins_pass(self) -> bool:
        """Evaluate one bounded window of waiting parents; claim and release each one whose join is decided."""

        refs = list(
            _kernel.list_jobs(
                self.workspace,
                "waiting",
                prefixes=self.placement_prefixes,
                limit=self.discovery_budget,
                start=self._join_cursor,
            )
        )
        self._join_cursor = refs[-1].cursor if len(refs) == self.discovery_budget else None
        changed = False
        for ref in refs:
            if not self._owns(ref.path):
                continue
            try:
                decision = _joins.evaluate(
                    self.workspace,
                    ref,
                    cache=self._cache,
                    unresolved_since=self._unresolved,
                    grace=self.join_grace_seconds,
                    now=time.time(),
                )
            except (FormatError, OSError) as exc:
                self._report_anomaly(f"join:{ref.job_key}", f"cannot evaluate the join of {ref.job_key}: {exc}", {})
                continue
            if decision is not None:
                changed |= self._decide_join(ref, decision)
        return changed

    def _decide_join(self, ref: _kernel.JobRef, decision: _joins.JoinDecision) -> bool:
        """Claim a waiting parent and release it as its decided join says."""

        try:
            owned = _kernel.claim(self.workspace, self.owner, ref)
            if owned is None:
                return False
            owned.append_log("claimed", **{"from": ref.state, "to": _kernel.OWNED})
            reconciled = self._reconcile_guarded(owned)
            if reconciled is None:
                return True
            job, doc = reconciled
            # The claim's view, from fresh listings: a decision made from the pass's cached listings is a hint.
            current = None
            if doc.join is not None:
                current = _joins.evaluate(
                    self.workspace,
                    owned.ref,
                    cache=_kernel.ListingCache(),
                    unresolved_since=self._unresolved,
                    grace=self.join_grace_seconds,
                    now=time.time(),
                )
            if current is None:
                self._release(owned, doc, Release(owned.from_state, owned.from_priority))
                return True
            decision = current
            decided, target = decide_join(job, doc, decision)
            decided = decided.with_history("join_decided", detail=decision.kind)
            self._release(owned, decided, Release(target, owned.from_priority))
        except _kernel.OwnerLost:
            raise
        except (WorkflowError, OSError) as exc:
            self._report_anomaly(f"join:{ref.job_key}", f"cannot apply the join of {ref.job_key}: {exc}", {})
        return True

    # -- claiming and launching ---------------------------------------------------------------------------------------

    def _workflow(self, workflow_id: str) -> tuple[_store.Installed | None, str | None]:
        """Return the installed workflow and ``None``, or ``None`` and why its closure is not runnable here."""

        if workflow_id not in self._workflows:
            installed: _store.Installed | None = None
            try:
                report = _store.closure(self.workspace, workflow_id, check_builds=True)
                problems = [
                    *(f"{item} is not installed" for item in report.missing),
                    *(f"{item} is not built for this platform" for item in report.unbuilt),
                ]
                if not problems:
                    installed = _store.lookup(self.workspace, workflow_id)
            except (RunnerResolutionError, ValueError) as exc:
                problems = [str(exc)]
            problem = None if installed is not None else f"workflow {workflow_id}: {'; '.join(problems)}"
            self._workflows[workflow_id] = (installed, problem)
        return self._workflows[workflow_id]

    def _available_resources(self) -> dict[str, int]:
        """Return manager capacity after reservations of local attempts."""

        available = _manager_scheduling.available_resources(self.resources, self._running.values())
        if self._inventory is not None:
            available.update({name: value for name, value in self._inventory.free().items() if name in available})
        return available

    def _release_placement(self, placement: Placement | None) -> None:
        if placement is not None and self._inventory is not None:
            release(self._inventory, placement)

    def _claim_and_launch(self, ref: _kernel.JobRef) -> bool:
        """Claim one ready job, reconcile it and launch its attempt while it is still eligible (``job debug``).

        Returns whether the claim was won (and so the job changed).
        """

        return self._claim_and_start(ref)[0] != "lost"

    def _claim_and_start(self, ref: _kernel.JobRef, steering: Steering | None = None) -> tuple[StartStatus, str | None]:
        """Claim one ready job, reconcile it and launch its attempt while it is still eligible, saying how it ended
        (and why, when there is a detail).

        With *steering* (an explicit choice, binding or launch options, decided for the job as its
        :class:`~httk.workflow._manager_scheduling.StaleKey` records), an owned job that differs is released
        untouched (``stale``).
        """

        try:
            owned = _kernel.claim(self.workspace, self.owner, ref)
            if owned is None:
                return "lost", None
            owned.append_log("claimed", **{"from": ref.state, "to": _kernel.OWNED})
            reconciled = self._reconcile_guarded(owned)
            if reconciled is None:
                return "consumed", None
            job, doc = reconciled
            assessment = _manager_scheduling.assess(self, job, doc)
            status, launch = self._launch_choice(assessment, job, doc, steering)
            if launch is None:
                _LOGGER.debug("returning %s: no longer eligible here (%s)", owned.job_key, assessment.blocker or status)
                self._release(owned, doc, Release(owned.from_state, owned.from_priority))
                return status, None
            return self._launch(owned, job, doc, launch[1], steering, alternative=launch[0])
        except _kernel.OwnerLost:
            raise
        except (WorkflowError, OSError) as exc:
            if exc is self._scheduling_interface.latched:
                # Latched by the algorithm's hook: the manager's own error, raised again after the pass.
                raise
            self._report_anomaly(
                f"claim:{ref.job_key}", f"cannot claim or launch {ref.job_key}: {exc}", {"event": "claim_error"}
            )
        return "consumed", None

    def _launch_choice(
        self,
        assessment: _manager_scheduling.Assessment,
        job: JobDefinition,
        doc: StateDoc,
        steering: Steering | None,
    ) -> tuple[StartStatus, tuple[int, dict[str, int]] | None]:
        """Return the owned job's concrete choice (the alternative's index and the requirement it launches with,
        time labels included), or why it does not launch: ``ineligible`` (no alternative, or not the chosen one,
        is eligible), ``stale`` or ``no_room``, in that precedence."""

        explicit = None if steering is None else steering.choice
        if explicit is None:
            candidates = assessment.eligible
        else:
            candidates = tuple(item for item in assessment.eligible if item.index == explicit[0])
        if not candidates:
            return "ineligible", None
        if steering is not None:
            key = _manager_scheduling.assessment_key(assessment, job, doc)
            if steering.expected.activation_id is None:
                # The first claim creates the activation: that alone is no change.
                key = key._replace(activation_id=None)
            if key != steering.expected:
                return "stale", None
        available = self._available_resources()
        if explicit is not None:
            # An explicit placement (a binding always comes with a choice) is checked against the inventory by
            # _launch; the counts it does not place are checked here.
            assert steering is not None
            placed = None if steering.placement is not None else self._inventory
            fits = _manager_scheduling.fits_free(available, placed, explicit[1])
            chosen = (candidates[0], dict(explicit[1])) if fits else None
        else:
            chosen = _manager_scheduling.builtin_choice(candidates, available, self._inventory)
        if chosen is None:
            return "no_room", None
        return "started", (chosen[0].index, chosen[1] | dict(chosen[0].times))

    def _claim_and_reprioritize(
        self, ref: _kernel.JobRef, priority: int
    ) -> _kernel.JobRef | Literal["lost", "consumed"]:
        """Claim one ready job, reconcile it and release it to its state under *priority*, for the scheduling
        algorithm (no attempt, no budget). Returns the released job's reference, or why there is none."""

        try:
            owned = _kernel.claim(self.workspace, self.owner, ref)
            if owned is None:
                return "lost"
            owned.append_log("claimed", **{"from": ref.state, "to": _kernel.OWNED})
            reconciled = self._reconcile_guarded(owned)
            if reconciled is None:
                return "consumed"
            moved = {"from": owned.from_priority, "to": priority}
            doc = reconciled[1].with_history("scheduling_priority", **moved, algorithm=self.scheduling_name)
            owned.append_log("scheduling_priority", **moved, detail={"algorithm": self.scheduling_name})
            return self._release(owned, doc, Release(owned.from_state, priority))
        except _kernel.OwnerLost:
            raise
        except (WorkflowError, OSError) as exc:
            self._report_anomaly(
                f"claim:{ref.job_key}", f"cannot reprioritize {ref.job_key}: {exc}", {"event": "claim_error"}
            )
        return "consumed"

    def _launch(
        self,
        owned: OwnedJob,
        job: JobDefinition,
        doc: StateDoc,
        requirement: Mapping[str, int],
        steering: Steering | None = None,
        *,
        alternative: int = 0,
    ) -> tuple[StartStatus, str | None]:
        """Launch the job's next attempt with *requirement*, the concrete choice of the declared *alternative*, or
        return the job when a host condition holds it back (with a detail).

        Steering that no longer applies (its placement no longer matches the requirement, or confinement now
        drops its environment) returns the job untouched (``stale``); an explicit placement whose resources are
        taken returns it as ``no_room``.
        """

        self.owner.check_alive()
        settings = self._effective_settings()
        try:
            checked = self._confinement(settings)
        except _ConfinementBlocked as exc:
            self._report_confinement_blocked(str(exc))
            self._release(owned, doc, Release(owned.from_state, owned.from_priority))
            return "held", None
        if requirement.get("gpu_share", 0) and checked.settings is not None:
            # Confinement was turned on since the tick read it: GPU shares are never confined.
            _manager_scheduling.report_gpu_sharing(self, "confined")
            self._release(owned, doc, Release(owned.from_state, owned.from_priority))
            return "held", "GPU shares are not offered under manager.confine=bwrap"
        explicit = None if steering is None else steering.placement
        status: StartStatus | None = None
        if (
            steering is not None
            and checked.settings is not None
            and confined_environment_problem(steering.environment) is not None
        ):
            # Checked before the claim with the setting then; confinement was turned on since.
            status = "stale"
        elif explicit is not None:
            # An explicit placement was validated against the (fixed) inventory before the claim.
            assert self._inventory is not None
            try:
                status = None if validate_placement(self._inventory, requirement, explicit) is None else "no_room"
            except ValueError:
                status = "stale"
        if status is not None:
            self._release(owned, doc, Release(owned.from_state, owned.from_priority))
            return status, None
        placement = None
        if self._inventory is not None:
            if explicit is not None:
                reserve_exact(self._inventory, explicit)
                placement = explicit
            else:
                placement = assign(self._inventory, requirement)
            if placement is None:
                self._release(owned, doc, Release(owned.from_state, owned.from_priority))
                return "no_room", None
            if (
                steering is not None
                and steering.cpus is not None
                and (local := self._local_share(placement)) is not None
                and local[0].cpu_slots is not None
            ):
                # The cpus option was checked against the placement planned before the claim; this one has slots.
                self._release_placement(placement)
                self._release(owned, doc, Release(owned.from_state, owned.from_priority))
                return "stale", None
        elif requirement.get("gpu_share", 0):
            # Defensive: assess never admits a share without an inventory.
            _LOGGER.warning(
                "not starting %s: a GPU share without a placement",
                owned.job_key,
                extra=self._event("gpu_share_unplaced", owned),
            )
            self._release(owned, doc, Release(owned.from_state, owned.from_priority))
            return "held", "GPU share without a placement"
        try:
            gpu = self._mps_gpu(placement)
            if gpu is not None:
                assert self._mps is not None
                # Its GPU has no MPS daemon yet (one starting or stopping takes no share): start one, and wait
                # unclaimed until it is ready. Nothing is charged.
                failure = None if self._mps.has_daemon(gpu) else self._mps.start(gpu)
                waiting = self._release(owned, doc, Release(owned.from_state, owned.from_priority))
                if failure is not None:
                    return "held", f"GPU {gpu}: {failure}"
                self._mps.held(owned.job_id, waiting.path, requirement)
                return "held", f"starting MPS for GPU {gpu}"
            started = self._start_attempt(
                owned, job, doc, requirement, settings, checked, placement, steering, alternative=alternative
            )
            return started, None
        finally:
            # From before its gate opens an attempt's record owns the placement, released when it is reaped.
            if all(local.placement is not placement for local in self._running.values()):
                self._release_placement(placement)

    def _runner_command(self, installed: _store.Installed) -> tuple[list[str], Path | None]:
        """Return an installed workflow's runner argv and its build artifacts directory (``None`` when unbuilt)."""

        artifacts = None
        if installed.record.get("build") is True:
            # Always the store's declaration: a runner copy is job-writable, and the probe runs in this process.
            spec = read_build_spec(installed.installed_package)
            built = None if spec is None else installed.build_dir(_store.platform_tag(spec))
            artifacts = None if built is None else built / "artifacts"
        runner = installed.record.get("runner")
        runner = runner if isinstance(runner, Mapping) else {}
        command, builtin, entry = runner.get("command"), runner.get("builtin"), runner.get("entry")
        if isinstance(command, list):
            try:
                return list(
                    expand_runner_command([str(item) for item in command], installed.package, artifacts)
                ), artifacts
            except ValueError as exc:
                raise RunnerResolutionError("runner_unavailable", f"workflow {installed.id}: {exc}") from exc
        if isinstance(builtin, str) and builtin in _BUILTIN_RUNNERS:
            # Through this interpreter, never the file's mode: a wheel install drops the executable bit of
            # packaged modules, and the runner belongs to this installation.
            return [sys.executable, str(runner_path(*_BUILTIN_RUNNERS[builtin]))], artifacts
        if isinstance(entry, str):
            return [str(installed.package / entry)], artifacts
        raise RunnerResolutionError("runner_unavailable", f"workflow {installed.id} declares no runner")

    def _start_attempt(
        self,
        owned: OwnedJob,
        job: JobDefinition,
        doc: StateDoc,
        requirement: Mapping[str, int],
        settings: Mapping[str, Any],
        checked: _Confinement,
        placement: Placement | None,
        steering: Steering | None = None,
        *,
        alternative: int = 0,
    ) -> Literal["started", "budget_exhausted", "launch_failed", "vetoed"]:
        """The launch sequence of plan §7.7: phase launching, attempt directory, launch record, gated start, the
        algorithm's ``attempt_starting``, phase running, ``begin_attempt``, open gate. Returns whether the attempt
        runs, or why not."""

        attempt = doc.attempt
        if attempt is None or attempt.get("started_at") is not None:
            doc = doc.next_attempt("claim" if attempt is None else "launch", unclean=False)
        attempt_id = str(_text(doc.attempt, "id"))
        if (exhausted := attempt_budget_failure(job, doc)) is not None:
            budget = doc.with_failure(failure("budget_exhausted", exhausted))
            self._release(owned, budget, Release("failed", owned.from_priority))
            return "budget_exhausted"
        try:
            # The effective workflow: an operator's set_workflow override wins over job.json's.
            workflow_id, _name = _manager_scheduling.effective_workflow(job, doc)
            if job.embedded is not None:
                installed, tree_sha256, source = _embedded_launch(job, doc, owned.path)
            elif (found := self._workflow(workflow_id))[0] is None:
                raise RunnerResolutionError("runner_unavailable", found[1] or f"workflow {workflow_id} is gone")
            else:
                recorded = found[0].record.get("tree_sha256")
                installed, source = found[0], "installed"
                tree_sha256 = recorded if isinstance(recorded, str) else None
            # An unlocked job with its own runner copy launches from it (never a locked one: the payload is the
            # job's to write), pinned by the copy's digest at launch (null when it cannot be digested). Only the
            # runner entry, {package} and the runner root come from the copy: nothing in it is parsed or run here.
            if (
                job.embedded is None
                and doc.unlocked is not None
                and (copy := _store.runner_copy(installed, owned.path)) is not None
            ):
                installed, source = copy, "copy"
                try:
                    tree_sha256 = _store.source_digest(copy.package, declared_by=copy.installed_package)
                except (ValueError, OSError):
                    tree_sha256 = None
            command, artifacts = self._runner_command(installed)
        except RunnerResolutionError as exc:
            self._commit(
                owned, job, doc, failure_intent(job, doc, attempt_id, exc.code, str(exc), priority=owned.from_priority)
            )
            return "launch_failed"
        present = os.path.lexists(owned.path / _store.RUNNER_COPY)
        last = doc.workflow_pin or {}
        if (
            source == "installed"
            and last.get("source") == "installed"
            and last.get("id") == installed.id
            and isinstance(previous := last.get("tree_sha256"), str)
            and previous != tree_sha256
        ):
            _LOGGER.warning(
                "job %s launches workflow %s with digest %s; its last launch ran %s (reinstalled in between): "
                "later steps run the new tree and collect checks the last pin",
                owned.job_key,
                installed.id,
                str(tree_sha256)[:12],
                previous[:12],
            )
        pin = {"id": installed.id, "tree_sha256": tree_sha256, "source": source, "workflow_present": present}
        doc = self._write(owned, doc.updated(workflow_pin=pin).with_phase("launching", attempt_id))
        payload = owned.path
        control = payload / "attempts" / attempt_id
        confinement = checked.settings
        activation = doc.activation
        step = str(_text(activation, "step"))
        stdio_fd = gate_read = gate_write = -1
        process: subprocess.Popen[bytes] | None = None
        local: RunningAttempt | None = None
        launch_dir: Path | None = None
        sandbox: PreparedSandbox | None = None
        try:
            # Anchored below the job directory: a symlink or non-directory the job left at attempts/ or run/
            # is refused (UnsafePath), never followed.
            attempts = _fs.open_dir_under(payload, "attempts", create=True, mode=0o777)
            try:
                os.mkdir(attempt_id, dir_fd=attempts)
            except FileExistsError as exc:
                raise FormatError(f"attempt directory {control} already exists") from exc
            finally:
                os.close(attempts)
            os.close(_fs.open_dir_under(payload, "run", create=True, mode=0o777))
            workdir = payload / "run"
            if confinement is not None:
                check_job_placement(job.placement)
            deadline = self._attempt_deadline(requirement)
            stop_warning = self._attempt_stop_warning(deadline, requirement)
            # The runner launch's record directory exists before the gate (without process.json a probe counts it
            # dead); it also holds the trusted nodefile of the launch prefix.
            launch_dir = self.owner.launch_dir(attempt_id, "0")
            launch_arguments = () if steering is None else steering.launch_arguments
            static_arguments: tuple[str, ...] = ()
            if placement is not None:
                # Read once: the binding's prefix and every confined launch render the same words.
                try:
                    static_arguments = _confine.launch_arguments_setting(settings)
                except ValueError as exc:
                    raise FormatError(str(exc)) from exc
            binding, binding_environment, pin_cpus = (
                (None, {}, None)
                if placement is None
                else self._attempt_binding(
                    placement,
                    control,
                    launch_dir,
                    settings,
                    requirement.get("mem"),
                    static_arguments=static_arguments,
                    launch_arguments=launch_arguments,
                    explicit=steering is not None and steering.placement is not None,
                )
            )
            if steering is not None and steering.cpus is not None:
                # Only for a binding without CPU slot identities here (checked before the claim), so nothing pins.
                pin_cpus = set(steering.cpus)
            launch_context: LaunchContext | None = None
            if confinement is not None and "HTTK_WORKFLOW_LAUNCH" in binding_environment:
                # A rendered prefix would start ranks outside the sandbox: a confined attempt gets the launch
                # client instead, and the manager renders each launch from this in-memory context, never from
                # the job-writable nodefile or binding.json.
                assert placement is not None and self.allocation is not None and checked.launch is not None
                template = settings.get("manager.launch_template")
                launch_context = LaunchContext(
                    placement=placement,
                    template=template if isinstance(template, str) else None,
                    kind=self.allocation.kind,
                    gpus_present=self._gpus_present,
                    cpus_per_proc=self.allocation.cpus_per_proc,
                    mem=requirement.get("mem"),
                    # Already validated by the binding above, which rendered the prefix.
                    mpi=_confine.launch_mpi_setting(settings),
                    confinement=checked.launch,
                    # The binding above refused static words a template has no place for, so they lead.
                    launch_arguments=(*static_arguments, *launch_arguments),
                    pin=None if pin_cpus is None else frozenset(pin_cpus),
                    # The binding's GPU visibility, which launch requests never carry (never an MPS share's here:
                    # shares are not confined).
                    gpu_environment=tuple(
                        sorted(
                            (name, value)
                            for name, value in binding_environment.items()
                            if name in RESERVED_ENVIRONMENT_NAMES
                        )
                    ),
                )
                binding_environment["HTTK_WORKFLOW_LAUNCH"] = _manager_launches.client_prefix()
            context = attempt_context(
                workspace_id=self.workspace.workspace_id,
                job_id=job.id,
                job_key=job.job_key,
                placement=placement_text(job.placement),
                payload=str(payload.resolve()),
                step=step,
                activation_id=_text(activation, "id"),
                activation_ordinal=_number(activation, "ordinal"),
                attempt_id=attempt_id,
                attempt_ordinal=_number(doc.attempt, "ordinal"),
                total_attempts=_number(doc.counters, "attempts_total"),
                is_unclean_restart=bool(doc.attempt and doc.attempt.get("unclean")),
                attempt_reason=_text(doc.attempt, "reason"),
                previous_attempt_id=_text(doc.attempt, "previous_attempt_id"),
                activation_reason=_text(activation, "reason"),
                durable=self.workspace.durable,
                settings=settings,
                resources=requirement,
                resource_alternative=alternative,
                deadline=deadline,
                stop_warning=stop_warning,
                binding=binding,
                workflow={"id": installed.id, "name": installed.name},
            )
            environment = runner_environment(
                base=os.environ.copy(),
                context=context,
                control=control,
                workspace_root=self.workspace.root,
                payload=payload,
                workdir=workdir,
                durable=self.workspace.durable,
                deadline=deadline,
                stop_warning=stop_warning,
                binding_environment=binding_environment,
                code_variables=code_environment(),
                data_dir=payload / "data",
                declared_environment=job.environment.get("declared", {}),
                settings=settings,
            )
            environment["HTTK_WORKFLOW_RUNNER_ROOT"] = str(installed.package)
            if artifacts is not None:
                environment["HTTK_WORKFLOW_RUNNER_ARTIFACTS"] = str(artifacts)
            wrapper: tuple[str, ...] = ()
            if steering is not None:
                # The algorithm's variables (validated: no HTTK_ names, nothing confinement would change).
                environment.update(steering.environment)
                wrapper = steering.wrapper
            command = self._with_prelude(control, installed.name, command)
            stdio_fd = self._open_chronicle(owned)
            started_line = (
                f"=== httk attempt {attempt_id} step {step} ordinal {context['attempt_ordinal']} started {utc_now()}\n"
            )
            write_marker(stdio_fd, started_line, job.job_key)
            owned.append_log(
                "attempt_started",
                attempt_id=attempt_id,
                activation_id=context["activation_id"],
                step=step,
                detail={"command": command, **({"wrapper": list(wrapper)} if wrapper else {})},
            )
            gate_read, gate_write = os.pipe()
            if confinement is not None:
                # The filtered environment is the launcher's env, which Bubblewrap passes through.
                environment = _confine.filtered_attempt_environment(environment)
                sandbox = self._prepare_sandbox(confinement, payload, workdir, environment, checked.block_userns)
            process = start_gated(
                command,
                gate_read=gate_read,
                cwd=workdir,
                environment=environment,
                stdio_fd=stdio_fd,
                confined=confinement is not None,
                sandbox=sandbox,
                runner_fd=None,
                wrapper=wrapper,
            )
            # The launch record is durable before the gate opens (plan §3.6): a probe of a dead owner then finds it.
            _manager_launches.write_process_record(
                self, launch_dir, attempt_id, "0", process.pid, ranks_local_only=True
            )
            # Recorded while starting, so the algorithm's hook sees it among the running attempts (counted once).
            local = RunningAttempt(
                owned,
                job,
                process,
                attempt_id,
                control,
                dict(requirement),
                time.monotonic(),
                requirement.get("maxtime"),
                placement=placement,
                launches=None if confinement is None else AttemptLaunches(f"attempts/{attempt_id}", launch_context),
                doc=doc,
                started_at=time.time(),
                deadline=deadline,
                stop_warning=stop_warning,
                launch=None if binding is None or "launch" not in binding else tuple(binding["launch"]),
                starting=True,
                alternative=alternative,
            )
            self._running[attempt_id] = local
            if (refusal := self._scheduling_interface.attempt_starting(local)) is not None:
                raise _Vetoed(refusal)
            self.owner.check_alive()
            running = doc.with_phase("running", attempt_id)
            if not (job.reselect_resources or self._debugging or "resource_choice" in (doc.activation or {})):
                # The activation's first running attempt pins its choice, durably with the phase (never job debug).
                running = running.with_resource_choice(alternative, requirement)
            doc = self._write(owned, running)
        except BaseException as exc:
            self._running.pop(attempt_id, None)
            if process is not None:
                # The gate stays closed, so the launcher reads end-of-file and exits; reap it.
                os.close(gate_write)
                gate_write = -1
                self._reap_launcher(process)
            if launch_dir is not None:
                self.owner.remove_launch(attempt_id, "0")
            if (
                not isinstance(exc, Exception)
                or isinstance(exc, _kernel.OwnerLost)
                or exc is self._scheduling_interface.latched
            ):
                # Owner loss, a manager-internal error latched by the hook, or an interrupt: no state write.
                if local is not None:
                    self._scheduling_interface.attempt_ended(local, AttemptEnding(False, None, None, False), quiet=True)
                raise
            if isinstance(exc, _Vetoed):
                # Undone as a reconcile undoes an attempt left launching: it never ran, and is launched again
                # under its own id, uncharged.
                assert local is not None and doc.attempt is not None
                self._chronicle(owned, f"=== httk attempt {attempt_id} ended {utc_now()} vetoed\n")
                self._remove_attempt(owned, attempt_id)
                idle = doc.with_phase("idle", None).updated(attempt={**doc.attempt, "started_at": None})
                self._release(owned, self._write(owned, idle), Release(owned.from_state, owned.from_priority))
                self._scheduling_interface.attempt_ended(local, AttemptEnding(False, None, None, False))
                return "vetoed"
            reason = str(exc).replace("\n", "\\n")
            self._chronicle(owned, f"=== httk attempt {attempt_id} ended {utc_now()} launch-failed {reason}\n")
            code = (
                exc.code
                if isinstance(exc, RunnerResolutionError)
                else "protocol_error"
                if isinstance(exc, (FormatError, _fs.UnsafePath))
                else "process_failure"
            )
            _LOGGER.error(
                "cannot launch an attempt for %s: %s",
                owned.job_key,
                exc,
                extra=self._event("launch_error", owned, attempt_id=attempt_id),
            )
            message = f"cannot launch runner: {exc}"
            ending = AttemptEnding(False, None, code, False)
            try:
                self._commit(
                    owned, job, doc, failure_intent(job, doc, attempt_id, code, message, priority=owned.from_priority)
                )
            except BaseException:
                if local is not None:
                    self._scheduling_interface.attempt_ended(local, ending, quiet=True)
                raise
            if local is not None:
                self._scheduling_interface.attempt_ended(local, ending)
            return "launch_failed"
        finally:
            for descriptor in (stdio_fd, gate_read):
                if descriptor >= 0:
                    os.close(descriptor)
            if sandbox is not None:
                sandbox.close()
        # From here on the attempt's processes may run: the job is not quiescent until end_attempt (P5).
        owned.begin_attempt(attempt_id)
        if pin_cpus is not None:
            try:
                os.sched_setaffinity(process.pid, pin_cpus)
            except (AttributeError, OSError) as exc:
                _LOGGER.warning("cannot pin attempt %s to CPUs %s: %s", attempt_id, format_cpulist(pin_cpus), exc)
        try:
            _attempt_process.release_gate(gate_write)
        except OSError as exc:
            # The launcher then reads end-of-file and exits; its reap fails the attempt.
            _LOGGER.warning("cannot open the gate of attempt %s: %s", attempt_id, exc)
        finally:
            os.close(gate_write)
        assert local is not None
        local.doc, local.starting, local.started, local.started_at = doc, False, time.monotonic(), time.time()
        try:
            owned.append_log("launched", attempt_id=attempt_id, activation_id=context["activation_id"], step=step)
        except _kernel.OwnerLost:
            raise
        except (WorkflowError, OSError) as exc:
            # The attempt runs (and its record keeps its reservation) whether or not its run log says so.
            _LOGGER.warning("cannot record the launch of attempt %s of %s: %s", attempt_id, owned.job_key, exc)
        _LOGGER.info(
            "launched attempt %s for %s as pid %d",
            attempt_id,
            owned.job_key,
            process.pid,
            extra=self._event(
                "launch",
                owned,
                attempt_id=attempt_id,
                pid=process.pid,
                step=step,
                **({"confined": True} if confinement is not None else {}),
            ),
        )
        return "started"

    def _with_prelude(self, control: Path, workflow_name: str, command: list[str]) -> list[str]:
        """Wrap *command* in a login shell running the workflow's prelude (under ``set -e``), when it has one.

        The login profiles may reset ``PATH``, so the manager's interpreter directory is put first again
        before the prelude, which keeps the last word.
        """

        prelude = self.workspace.read_workflow_preludes().get(workflow_name, "")
        if not prelude.strip():
            return command
        interpreter = shlex.quote(os.path.dirname(sys.executable))
        script = control / "prelude.sh"
        text = f'set -e\nexport PATH={interpreter}:"$PATH"\n' + prelude + '\nexec "$@"\n'
        _fs.write_file(_fs.loc(script), text.encode("utf-8"), durable=self.workspace.durable)
        return ["bash", "-l", str(script), *command]

    def _open_chronicle(self, owned: OwnedJob) -> int:
        """Open ``logs/stdio.out`` for appending (:meth:`~httk.workflow._kernel.OwnedJob.open_log`: never a
        symlink or FIFO a job planted)."""

        try:
            return owned.open_log("stdio.out")
        except (_fs.UnsafePath, OSError) as exc:
            raise FormatError(f"cannot open the stdio chronicle of {owned.job_key}: {exc}") from exc

    def _chronicle(self, owned: OwnedJob, line: str) -> None:
        """Append one marker to the stdio chronicle; a failure is logged, never raised."""

        try:
            descriptor = self._open_chronicle(owned)
        except (FormatError, OSError) as exc:
            _LOGGER.warning("cannot append the stdio chronicle of %s: %s", owned.job_key, exc)
            return
        try:
            write_marker(descriptor, line, owned.job_key)
        finally:
            os.close(descriptor)

    # -- supervision ------------------------------------------------------------------------------------------------

    def _supervise(self) -> bool:
        """Enforce deadlines, reap ended attempts and commit them (plan §7.7 step 7)."""

        changed = self._enforce_deadlines()
        # Right before the attempts: a launch is stopped in the pass that observes its attempt stop.
        changed |= _manager_launches.supervise(self)
        for local in list(self._running.values()):
            return_code = local.process.poll()
            if return_code is None:
                continue
            if _manager_launches.unreaped(local):
                # The attempt is not over while a launch of it runs: it is handled once every launch is reaped.
                _manager_launches.stop_all(self, local, "the attempt process exited")
                continue
            if _attempt_process.process_group_alive(local.process.pid):
                # A process the runner left in its group may still write the job: the job is quiescent only
                # once the whole group is gone. During a stop (cancel, maxtime, drain) the group may still be
                # finishing it, e.g. a bridge stopping its supervised program: its kill deadline ends it.
                stopping = local.timeout_kill_at is not None or (local.interrupted and self._drain_kill_at is not None)
                if not stopping:
                    self._quiesce_shares([local])
                    self._signal_stopping(local, signal.SIGKILL)
                continue
            try:
                self._finish_attempt(local, return_code)
            except _kernel.OwnerLost:
                raise
            except Exception as exc:
                # The job stays owned with its intent; self-healing resumes the commit on a later tick.
                self._job_failed(local.owned, "commit", exc)
            else:
                self._failures.pop(local.owned.job_key, None)
            changed = True
        return changed

    def _finish_attempt(self, local: RunningAttempt, return_code: int) -> None:
        """End a reaped attempt (``end_attempt``), commit its outcome or its failure, and tell the algorithm how it
        ended.

        The algorithm hears of it after the commit, with the classification the commit used; when an error ends the
        commit first, it hears of it without a classification.
        """

        try:
            classification = self._commit_reaped(local, return_code)
        except BaseException:
            self._scheduling_interface.attempt_ended(
                local, AttemptEnding(True, return_code, None, self._closed), quiet=True
            )
            raise
        self._scheduling_interface.attempt_ended(local, AttemptEnding(True, return_code, classification, self._closed))

    def _commit_reaped(self, local: RunningAttempt, return_code: int) -> str:
        """Commit a reaped attempt's outcome or failure; return its classification for the algorithm."""

        owned, attempt_id, job = local.owned, local.attempt_id, local.job
        self._running.pop(attempt_id, None)
        self._release_placement(self._held_placement(local))
        if local.suspended:
            # Ended while suspended (killed from outside): what is left of its scope runs on, as after any attempt;
            # its record goes with its launch directory.
            self._continue(local)
        _manager_launches.forget(self, local)
        owned.end_attempt(attempt_id)
        try:
            self.owner.remove_launch(attempt_id, "0")
        except OSError as exc:
            # The record describes a reaped process group, which the death proof counts as dead.
            _LOGGER.warning("cannot remove the launch record of attempt %s: %s", attempt_id, exc)
        try:
            doc = owned.read_state()
        except _kernel.OwnerLost:
            raise
        except (WorkflowError, OSError) as exc:
            self._fail_damaged(owned, f"state.json is damaged: {exc}")
            return "protocol_error"
        if doc is None:
            self._fail_damaged(owned, "state.json is gone")
            return "protocol_error"
        outcome: Mapping[str, Any] | None = None
        problem: str | None = None
        try:
            if _published(owned, attempt_id):
                outcome = read_outcome(local.control / "outcome.ready", doc)
        except (FormatError, _fs.UnsafePath) as exc:
            problem = str(exc)
        # job.json is not the attempt's to change (note §3.3): a rewritten one voids whatever it published.
        tampered: str | None = None
        try:
            reread = JobDefinition.from_path(owned.path / "job.json")
            if reread.digest != job.digest and doc.unlocked is not None:
                # An unlocked job's job.json may be edited: the outcome stands, committed with the re-read
                # definition, and the commit's write re-pins it.
                repinned = {"from": doc.job_digest, "to": reread.digest}
                doc = doc.updated(job_digest=reread.digest).with_history("job_digest_repinned", **repinned)
                job = reread
            elif reread.digest != job.digest:
                tampered = "the attempt rewrote job.json"
        except FormatError as exc:
            tampered = f"the attempt left job.json unreadable: {exc}"
        # Nor is workflow/: a runner copy appears only between attempts, placed by an operator.
        tampered = tampered or _created_runner_copy(owned, doc.workflow_pin)
        if tampered is not None:
            outcome = None
        action = "none" if outcome is None else str(outcome["action"])
        self._chronicle(owned, f"=== httk attempt {attempt_id} ended {utc_now()} exit {return_code} outcome {action}\n")
        owned.append_log("attempt_ended", attempt_id=attempt_id, detail={"exit_status": return_code})
        _LOGGER.info(
            "attempt %s of %s exited with status %d",
            attempt_id,
            owned.job_key,
            return_code,
            extra=self._event("attempt_exit", owned, attempt_id=attempt_id, exit_status=return_code),
        )
        if local.cancel is not None:
            # A cancelled attempt commits as cancelled whatever it published; its committed data still applies.
            self._commit(owned, job, doc, cancel_intent(attempt_id, owned.from_priority, local.cancel))
            return "cancelled"
        if outcome is not None:
            self._commit_outcome(owned, job, doc, outcome, local.control / "outcome.ready")
            return "outcome"
        if (cancel := self._pending_cancel(owned)) is not None:
            # Without an outcome, a cancel posted while it ran (not yet served) decides: the job is cancelled.
            self._commit(owned, job, doc, cancel_intent(attempt_id, owned.from_priority, cancel))
            return "cancelled"
        if tampered is not None:
            code, message, unclean = "protocol_error", tampered, False
        elif problem is not None:
            code, message, unclean = "protocol_error", f"published outcome is unusable: {problem}", False
        elif local.timed_out and local.maxtime is not None:
            code, message, unclean = "timeout", f"attempt exceeded its maxtime {format_duration(local.maxtime)}", False
        elif local.preempted is not None:
            code, unclean = "owner_lost", True
            message = f"the scheduling algorithm {self.scheduling_name} stopped the attempt: {local.preempted}"
        elif local.interrupted:
            reason = self._drain_reason or "the manager stopped"
            code, message, unclean = (
                "owner_lost",
                f"the manager stopped the attempt before it finished ({reason})",
                True,
            )
        else:
            code = "protocol_error" if return_code == 0 else "process_failure"
            message, unclean = f"runner exited with status {return_code} without an outcome", False
        _LOGGER.warning(
            "attempt of %s failed with %s: %s",
            owned.job_key,
            code,
            message,
            extra=self._event("attempt_failure", owned, failure_code=code, exit_status=return_code),
        )
        intent = failure_intent(
            job,
            doc,
            attempt_id,
            code,
            message,
            priority=owned.from_priority,
            exit_status=return_code,
            unclean=unclean,
        )
        self._commit(owned, job, doc, intent)
        return code

    def _attempt_deadline(self, requirement: Mapping[str, int]) -> int | None:
        """Return the epoch second an attempt launched now must finish by: its ``maxtime`` or the drain start."""

        candidates: list[int] = []
        if "maxtime" in requirement:
            candidates.append(int(time.time()) + requirement["maxtime"])
        if self.drain_start is not None:
            candidates.append(int(self.drain_start))
        return min(candidates, default=None)

    @staticmethod
    def _attempt_stop_warning(deadline: int | None, requirement: Mapping[str, int]) -> int | None:
        """Return the epoch second an attempt should wind down from: *deadline* minus its ``warntime``, or ``None``."""

        warntime = requirement.get("warntime", 0)
        return None if deadline is None or not warntime else max(0, deadline - warntime)

    def _enforce_deadlines(self) -> bool:
        """Stop every local attempt that has run longer than its ``maxtime``: ``SIGTERM``, then ``SIGKILL``.

        A timed-out attempt is reaped like any other; an outcome it still published is committed, and
        otherwise it fails with ``timeout``.
        """

        if self._draining:
            # The drain is already stopping every attempt on its own clock.
            return False
        changed = False
        now = time.monotonic()
        for local in self._running.values():
            if local.timeout_kill_at is not None and now >= local.timeout_kill_at:
                # Also after the leader exited: the rest of its group may still be stopping.
                local.timeout_kill_at = None
                self._quiesce_shares([local])
                self._signal_stopping(local, signal.SIGKILL)
                continue
            if local.process.poll() is not None:
                continue
            if local.maxtime is None or local.timed_out or local.cancel is not None or local.preempted is not None:
                # A stop cause, once set, is frozen.
                continue
            if now < local.started + local.maxtime:
                continue
            local.timed_out = True
            # Provisional, then counted from the signal (as for a cancel).
            local.timeout_kill_at = self._kill_deadline()
            # Wall-clock: a suspended attempt's maxtime counts the time it spent stopped.
            self._wake_to_stop(local)
            self._signal_stopping(local)
            _manager_launches.stop_all(self, local, "the attempt exceeded its maxtime")
            local.timeout_kill_at = self._kill_deadline()
            _LOGGER.warning(
                "attempt %s of %s exceeded its maxtime %s; terminating it",
                local.attempt_id,
                local.owned.job_key,
                format_duration(local.maxtime),
                extra=self._event("attempt_timeout", local.owned, attempt_id=local.attempt_id),
            )
            changed = True
        return changed

    def _reap_launcher(self, process: subprocess.Popen[bytes], *, grace_seconds: float = 5.0) -> None:
        """Terminate and reap a launcher whose gate never opened."""

        for signal_number in (signal.SIGTERM, signal.SIGKILL):
            if process.poll() is None:
                _attempt_process.terminate_process(process.pid, signal_number)
            try:
                process.wait(timeout=grace_seconds)
                return
            except subprocess.TimeoutExpired:
                continue
        _LOGGER.warning("abandoned launcher pid %d could not be reaped", process.pid)

    # -- binding --------------------------------------------------------------------------------------------------------

    def _mps_gpu(self, placement: Placement | None) -> str | None:
        """Return the GPU of a placement's share whose MPS daemon is not running, else ``None``."""

        if placement is None or (local := self._local_share(placement)) is None or not local[0].gpu_share:
            return None
        # Only a node that shares its GPUs, which has the daemons, places shares.
        assert self._mps is not None and local[0].gpu_ids is not None
        gpu = local[0].gpu_ids[0]
        return None if self._mps.running(gpu) else gpu

    @property
    def _gpus_present(self) -> bool:
        """Whether the allocation physically has GPUs, whatever the worker capacity leaves this manager."""

        # A placement implies an inventory, hence nodes; the worker capacity never exceeds their GPUs.
        nodes = () if self.allocation is None else self.allocation.nodes
        return any(node.gpus or node.gpu_ids for node in nodes)

    def _node_has_gpus(self, host: str) -> bool:
        """Return whether the allocation's node *host* physically has GPUs, whatever the worker capacity leaves."""

        nodes = () if self.allocation is None else self.allocation.nodes
        return any(node.gpus > 0 or bool(node.gpu_ids) for node in nodes if node.host == host)

    def _local_share(self, placement: Placement) -> tuple[NodeShare, Node] | None:
        """Return a placement's only share and its node when that is this manager's host, else ``None``."""

        if len(placement.nodes) != 1 or self._inventory is None:
            return None
        share = placement.nodes[0]
        node = next(free.node for free in self._inventory.nodes if free.node.host == share.host)
        return (share, node) if on_host(node, self.hostname) else None

    def _attempt_binding(
        self,
        placement: Placement,
        control: Path,
        launch_dir: Path,
        settings: Mapping[str, Any],
        mem: int | None,
        *,
        static_arguments: Sequence[str] = (),
        launch_arguments: Sequence[str] = (),
        explicit: bool = False,
    ) -> tuple[dict[str, Any], dict[str, str], set[int] | None]:
        """Write the attempt's nodefile and ``binding.json``; return its context ``binding``, environment and pin CPUs.

        The nodefile goes to the runner launch's directory below this owner (trusted, and its path has no ``~``
        that the job directory's name has), so the shell-quoted launch prefix needs no quoting of its own; the
        job-readable ``binding.json`` stays in the attempt control directory. The ``manager.launch_arguments``
        *static_arguments* and the scheduling algorithm's *launch_arguments* go into the rendered prefix; the CPU
        slots of an *explicit* binding pin the attempt even without ``manager.bind_cpus``.
        """

        durable = self.workspace.durable
        nodefile = launch_dir / "nodefile"
        lines = "".join(f"{host}\n" for host in nodefile_lines(placement)).encode("utf-8")
        _fs.write_file(_fs.loc(nodefile), lines, durable=durable)
        template = settings.get("manager.launch_template")
        if template is not None and not isinstance(template, str):
            raise FormatError("workspace setting manager.launch_template must be a string")
        try:
            mpi = _confine.launch_mpi_setting(settings)
        except ValueError as exc:
            raise FormatError(f"workspace setting manager.launch_mpi: {exc}") from exc
        assert self.allocation is not None
        launch = None
        if not (any(share.gpu_share for share in placement.nodes) and scheduler_for(self.allocation.kind) is not None):
            # A GPU share in a scheduler allocation runs its command directly in the batch step: a step would
            # choose its own GPUs, template or not.
            try:
                launch = render_launch(
                    placement,
                    kind=self.allocation.kind,
                    template=template,
                    nodefile=str(nodefile),
                    gpus_present=self._gpus_present,
                    cpus_per_proc=self.allocation.cpus_per_proc,
                    mem=mem,
                    mpi=mpi,
                    static_arguments=static_arguments,
                    launch_arguments=launch_arguments,
                )
            except ValueError as exc:
                source = "workspace setting manager.launch_template" if template is not None else "scheduler launch"
                raise FormatError(f"{source}: {exc}") from exc
        nodes = describe(placement, self._inventory)
        full: dict[str, Any] = {"nodes": nodes, "nodefile": str(nodefile)}
        if launch is not None:
            full["launch"] = launch
        # The per-slot cpulists, GPU ids and their domains can be large, so the context keeps only the counts.
        _fs.write_file(_fs.loc(control / "binding.json"), json_bytes(full) + b"\n", durable=durable)
        binding = {
            **full,
            "nodes": [
                {
                    key: value
                    for key, value in node.items()
                    if key not in ("cpus", "gpu_ids", "cpu_domains", "gpu_domains")
                }
                for node in nodes
            ],
            "file": str(control / "binding.json"),
        }
        environment = {
            "HTTK_WORKFLOW_NODELIST": ",".join(node["host"] for node in nodes),
            "HTTK_WORKFLOW_NODEFILE": str(nodefile),
        }
        if launch is not None:
            environment["HTTK_WORKFLOW_LAUNCH"] = shlex.join(launch)
        # Device identity holds only for a runner executed here; an srun step chooses its own CPUs and GPUs.
        local = self._local_share(placement)
        pin: set[int] | None = None
        if local is not None:
            share, node = local
            if share.gpu_share and share.gpu_ids and self._mps is not None:
                # An MPS client: its GPU by full UUID, the daemon's directories, and its share of the GPU.
                environment.update(self._mps.client_environment(share.gpu_ids[0], share.gpu_share))
            elif share.gpus and share.gpu_ids and placement.gpu_variable:
                environment[placement.gpu_variable] = ",".join(share.gpu_ids)
            elif (
                not share.gpus
                and not share.gpu_share
                and node.gpu_variable in GPU_HIDING_VARIABLES
                and self._node_has_gpus(node.host)
            ):
                # An attempt given no GPUs must not see those given to others, nor those the worker capacity left
                # out (whose ids the inventory drops); a GPU share is not hidden from its GPU.
                environment[node.gpu_variable] = ""
            if share.cpu_slots and (explicit or bind_cpus_setting(settings)):
                pin = set[int]().union(*(parse_cpulist(slot) for slot in share.cpu_slots))
        return binding, environment, pin

    # -- serving and draining --------------------------------------------------------------------------------------------

    def serve(
        self, *, poll_interval: float = 1.0, drain_timeout: float = 30.0, drain_grace_seconds: float = 10.0
    ) -> None:
        """Run until interrupted, draining running attempts on a stop signal.

        A first ``SIGTERM`` or ``SIGINT`` stops claiming new work, terminates the
        local attempts and keeps ticking so their outcomes are committed. A second
        signal exits at once.

        :param poll_interval: Wait this long between scheduling passes.
        :param drain_timeout: Stop draining after this much time.
        :param drain_grace_seconds: Kill attempts after this much drain grace.
        """

        previous: dict[int, Any] = {}
        self._reset_drain()
        for number in _DRAIN_SIGNALS:
            try:
                previous[number] = signal.signal(number, self._request_drain)
            except ValueError:
                _LOGGER.warning("cannot install a drain handler for signal %d outside the main thread", number)
        try:
            while not self._drain_begin(drain_timeout=drain_timeout, drain_grace_seconds=drain_grace_seconds):
                self.tick()
                if self._drain_after_tick():
                    return
                time.sleep(self._next_sleep(min(poll_interval, 0.25) if self._draining else poll_interval))
        except KeyboardInterrupt:
            _LOGGER.info("interrupted; stopping without a drain", extra=self._event("interrupted"))
        finally:
            for installed, handler in previous.items():
                if handler is not None:
                    signal.signal(installed, handler)
            self._draining = False

    def _reset_drain(self) -> None:
        self._draining = False
        self._drain_signals = 0
        self._drain_reason: str | None = None
        self._drain_deadline: float | None = None
        self._drain_kill_at: float | None = None

    def _request_drain(self, number: int, frame: FrameType | None) -> None:
        self._drain_signals += 1
        self._draining = True

    def _drain_begin(self, *, drain_timeout: float, drain_grace_seconds: float) -> bool:
        """Start a due drain before one tick, returning whether the loop must stop."""

        end_time = self.end_time
        if not self._draining and self.drain_start is not None and time.time() >= self.drain_start:
            self._draining = True
            self._drain_reason = "deadline"
            _LOGGER.info(
                "drain point reached with %s left before the allocation ends; draining",
                format_duration(max(0, int((end_time or time.time()) - time.time()))),
                extra=self._event("drain_deadline", end_time=end_time),
            )
        # A signal during a drain the deadline started is already a second request.
        if self._drain_signals >= (1 if self._drain_reason == "deadline" else 2):
            _LOGGER.warning("stop signal during a drain: killing %d running attempt(s)", len(self._running))
            self._signal_running_attempts(signal.SIGKILL)
            return True
        if self._draining and self._drain_deadline is None:
            self._drain_reason = self._drain_reason or "signal"
            now = time.monotonic()
            self._drain_deadline = now + drain_timeout
            _LOGGER.info(
                "draining: terminating %d running attempt(s) with a %.0fs timeout",
                len(self._running),
                drain_timeout,
                extra=self._event("drain_started", attempts=len(self._running), reason=self._drain_reason),
            )
            self._signal_running_attempts(signal.SIGTERM)
            # The grace counts from the signal, after the MPS detach.
            self._drain_kill_at = time.monotonic() + drain_grace_seconds
        return False

    def _drain_after_tick(self) -> bool:
        """Advance a started drain after one tick, returning whether the loop must stop."""

        if not self._draining or self._drain_deadline is None:
            return False
        now = time.monotonic()
        if not self._running:
            _LOGGER.info("drain complete: no local attempt remains", extra=self._event("drain_complete"))
            return True
        if now >= self._drain_deadline:
            _LOGGER.warning("drain timeout expired with %d attempt(s) unreaped", len(self._running))
            self._signal_running_attempts(signal.SIGKILL)
            return True
        if self._drain_kill_at is not None and now >= self._drain_kill_at:
            _LOGGER.warning("drain grace expired: killing %d running attempt(s)", len(self._running))
            self._signal_running_attempts(signal.SIGKILL)
            self._drain_kill_at = None
        return False

    def _signal_running_attempts(self, signal_number: int) -> int:
        """Signal every local attempt's process group, marking it interrupted, and report how many."""

        signalled = 0
        attempts = list(self._running.values())
        # One MPS quiesce for all of them.
        self._wake_to_stop(*attempts)
        for local in attempts:
            exited = local.process.poll() is not None
            self._signal_stopping(local, signal_number)
            _manager_launches.signal_all(self, local, signal_number, "the manager is stopping")
            if exited:
                continue
            # An attempt a drain stops without an outcome is lost to the manager, not failed by itself.
            local.interrupted = True
            signalled += 1
        return signalled

    def run_until_idle(
        self,
        *,
        timeout: float = 60.0,
        poll_interval: float = 0.02,
        drain_timeout: float = 30.0,
        drain_grace_seconds: float = 10.0,
        idle_grace: float = 0.0,
    ) -> WorkCensus:
        """Run until no local attempt or claimable job remains, and report the census.

        A job this manager cannot progress (another pool, capability or
        workflow, waiting on children or paused) does not keep it awake: it is
        counted in the returned census. A manager serving the exchange also
        stays while it has exchange work it can progress
        (``ExchangeService.pending``), and does
        not return as idle within *idle_grace* of its start, so a bundle still
        being written or adopted elsewhere is not missed. A manager whose ready
        jobs wait for unavailable confinement is held by the grace as well,
        re-probing, and then returns a census naming them under
        ``confinement``. The grace ends with the timeout at the latest. While ready jobs wait for GPU health
        (``manager.gpu_sharing``) that will change by itself, a GPU waiting to retry its MPS daemon or a quarantine
        resolving, it is held until the timeout. A
        ``SIGTERM`` or the allocation's drain start drains the manager as
        :meth:`serve` does and then returns.

        :param timeout: Stop waiting after this many seconds (extended by running attempts when the
            allocation end is known).
        :param poll_interval: Wait this long between scheduling passes.
        :param drain_timeout: Stop draining after this much time.
        :param drain_grace_seconds: Kill attempts after this much drain grace.
        :param idle_grace: Seconds after the start in which a manager serving the exchange, or whose ready jobs wait
            for confinement, does not return as idle.
        :return: The work census of the settled workspace.
        :raises httk.workflow.manager.NotIdleError: If the manager does not become idle before the timeout.
        """

        self._reset_drain()
        previous: Any = None
        try:
            previous = signal.signal(signal.SIGTERM, self._request_drain)
        except ValueError:
            _LOGGER.warning("cannot install a drain handler for signal %d outside the main thread", signal.SIGTERM)
        try:
            deadline = time.monotonic() + timeout
            # A grace longer than the timeout ends with it.
            grace_end = min(time.monotonic() + idle_grace, deadline)
            quiet_passes = 0
            census: WorkCensus | None = None
            while True:
                if self._drain_begin(drain_timeout=drain_timeout, drain_grace_seconds=drain_grace_seconds):
                    return self._work_census()
                if self.end_time is not None and self._running:
                    deadline = time.monotonic() + timeout
                if not self._draining and time.monotonic() >= deadline:
                    if quiet_passes >= 2 and census is not None:
                        return census  # idle, held only by the grace
                    raise NotIdleError(self._work_census())
                changed = self.tick()
                if self._draining:
                    if self._drain_after_tick():
                        return self._work_census()
                    time.sleep(self._next_sleep(min(poll_interval, 0.25)))
                    continue
                if changed or self._running:
                    quiet_passes = 0
                    time.sleep(self._next_sleep(poll_interval))
                    continue
                census = self._work_census()
                quiet_passes = 0 if census.actionable or census.exchange_pending else quiet_passes + 1
                # The grace holds a manager that serves the exchange (a bundle may still be arriving), or whose
                # ready jobs wait for confinement (re-probed every tick); after it, the census says which.
                held = "confinement" in census.ready_blocked or (
                    self._exchange is not None and EXCHANGE_EXTENSION in self.workspace.extensions
                )
                # Ready jobs waiting for GPU health that will change by itself hold it until the timeout; a starting
                # daemon keeps its jobs claimable.
                blocked = census.ready_blocked.get("gpu_sharing", {})
                pending = (
                    self._mps is not None
                    and any(reason in _HEALTH_REASONS for reason in blocked)
                    and self._mps.pending()
                )
                if quiet_passes >= 2 and not pending and (not held or time.monotonic() >= grace_end):
                    return census
                time.sleep(self._next_sleep(poll_interval))
        finally:
            if previous is not None:
                signal.signal(signal.SIGTERM, previous)
            self._draining = False

    def _next_sleep(self, poll_interval: float) -> float:
        """Return the wait before the next pass: *poll_interval*, shortened by the algorithm's wakeup request."""

        wakeup, self._scheduling_interface.wakeup = self._scheduling_interface.wakeup, None
        return poll_interval if wakeup is None else min(poll_interval, wakeup)

    def _work_census(self) -> WorkCensus:
        census = _manager_scheduling.work_census(self)
        interface = self._scheduling_interface
        census = dataclasses.replace(census, scheduling_failing=interface.failures)
        if interface.last_hold is not None and not self._running and census.ready_claimable:
            # Withheld by the algorithm while nothing runs: not this manager's work until it starts them.
            census = dataclasses.replace(
                census,
                ready_claimable=0,
                ready_blocked={**census.ready_blocked, "scheduling": {interface.last_hold: census.ready_claimable}},
                actionable_count=census.actionable_count - census.ready_claimable,
            )
        confined = self._confinement_blocked() is None
        if confined and self._exchange is not None and EXCHANGE_EXTENSION in self.workspace.extensions:
            # Exchange work this manager can progress is its work too; it is served only while attempts may start.
            inbox, returns = self._exchange.pending()
            census = dataclasses.replace(census, exchange_inbox=inbox, exchange_returns=returns)
        if not census.ready_claimable or self._draining or confined:
            return census
        # Held back by a host or operator condition, the ready jobs are not this manager's work until it clears.
        return dataclasses.replace(
            census,
            ready_claimable=0,
            ready_blocked={**census.ready_blocked, "confinement": {"manager.confine": census.ready_claimable}},
            actionable_count=census.actionable_count - census.ready_claimable,
        )

    # -- confinement -----------------------------------------------------------------------------------------------

    def _effective_settings(self) -> dict[str, Any]:
        """Return the settings this manager decides by: the workspace's, with its pinned overrides applied.

        Workspace values are read live, and the enabled extensions are re-read with them; nothing a job
        carries enters this mapping.

        :return: The effective settings.
        """

        return {**self.workspace.read_settings(), **self.setting_overrides}

    @staticmethod
    def _confine_mode(settings: Mapping[str, Any]) -> Literal["none", "bwrap"]:
        raw = settings.get("manager.confine")
        if raw is None or raw == "none":
            return "none"
        if raw == "bwrap":
            return "bwrap"
        raise ValueError(f"setting manager.confine must be none or bwrap: {raw!r}")

    def _confinement(self, settings: Mapping[str, Any], *, at_start: bool = False) -> _Confinement:
        """Check how attempts started now are confined, validating and probing only what changed.

        :param settings: The effective settings.
        :param at_start: Whether this is the manager's start, which refuses a condition instead of reporting it.
        :return: The checked confinement.
        :raises ValueError: At start, if a confinement setting is invalid.
        :raises httk.workflow.errors.ConfinementUnavailableError: At start, if Bubblewrap is unusable or a
            workspace with the exchange extension is not confined.
        :raises _ConfinementBlocked: After start, for any of those conditions.
        """

        try:
            mode = self._confine_mode(settings)
        except ValueError as exc:
            if at_start:
                raise
            raise _ConfinementBlocked(f"invalid confinement setting: {exc}") from exc
        self._attempts_confined = mode == "bwrap"
        if mode == "none":
            if EXCHANGE_EXTENSION in self.workspace.extensions:
                if at_start:
                    raise ConfinementUnavailableError(f"refusing to start: {_ENROLLED_MESSAGE}")
                raise _ConfinementBlocked(_ENROLLED_MESSAGE)
            return _Confinement(None, False, None)
        key = tuple(
            sorted(
                (name, repr(value))
                for name, value in settings.items()
                if name in ("manager.confine", "manager.confine.block_mpi_spawn")
                or name.startswith(_confine.CONFINE_PREFIX)
            )
        )
        if self._confine_checked is None or self._confine_checked[0] != key:
            try:
                validated: _confine.ConfineSettings | str = _confine.confine_settings(settings)
            except ValueError as exc:
                if at_start:
                    raise
                validated = f"invalid confinement setting: {exc}"
            self._confine_checked = (key, validated)
        validated = self._confine_checked[1]
        if isinstance(validated, str):
            raise _ConfinementBlocked(validated)
        try:
            _confine.check_shm_root_overlap(validated, self.workspace.root)
        except ValueError as exc:
            if at_start:
                raise ConfinementUnavailableError(str(exc)) from exc
            raise _ConfinementBlocked(f"invalid confinement setting: {exc}") from exc
        block_userns = self._bwrap_block_userns(validated, at_start=at_start)
        try:
            launch = _manager_launches.launch_confinement(validated, block_userns=block_userns)
        except ValueError as exc:
            if at_start:
                raise
            raise _ConfinementBlocked(f"invalid confinement setting for confined launches: {exc}") from exc
        return _Confinement(validated, block_userns, launch)

    def _bwrap_block_userns(self, confinement: _confine.ConfineSettings, *, at_start: bool = False) -> bool:
        """Probe the attempt sandbox once and return whether attempts block nested user namespaces.

        A failed probe is repeated at most every :data:`CONFINE_REPROBE_SECONDS`.
        """

        key = (confinement.bwrap or Path(), confinement.isolate_network, tuple(BWRAP_USERNS_BLOCK))
        cached = self._bwrap_probes.get(key)
        now = time.monotonic()
        if cached is None or (isinstance(cached[0], str) and now - cached[1] >= CONFINE_REPROBE_SECONDS):
            result: bool | str
            try:
                result = _confine.probe_bwrap(confinement)
            except ConfinementUnavailableError as exc:
                if at_start:
                    raise
                result = str(exc)
            cached = (result, now)
            self._bwrap_probes[key] = cached
            if isinstance(result, bool):
                _LOGGER.info(
                    "attempts are confined with Bubblewrap %s%s",
                    confinement.bwrap,
                    "" if result else " without blocking nested user namespaces",
                )
        if isinstance(cached[0], str):
            raise _ConfinementBlocked(f"Bubblewrap is unusable (manager.confine=bwrap): {cached[0]}")
        return cached[0]

    def _report_confinement_blocked(self, reason: str) -> None:
        self._report_anomaly(
            "confinement",
            f"not claiming work until confinement is available: {reason}",
            self._event("confinement_unavailable", reason=reason),
        )

    def _confinement_blocked(self) -> str | None:
        """Return why attempts cannot be started with the effective confinement now, reporting it, or ``None``."""

        try:
            self._confinement(self._effective_settings())
        except _ConfinementBlocked as exc:
            reason = str(exc)
        except (WorkflowError, OSError) as exc:
            reason = f"cannot read the effective settings: {exc}"
        else:
            if self._reported.pop("confinement", None) is not None:
                _LOGGER.info(
                    "confinement is available again; claiming work", extra=self._event("confinement_available")
                )
            return None
        self._report_confinement_blocked(reason)
        return reason

    def _prepare_sandbox(
        self,
        confinement: _confine.ConfineSettings,
        job_path: Path,
        workdir: Path,
        environment: Mapping[str, str],
        block_userns: bool,
    ) -> PreparedSandbox:
        """Build one attempt's Bubblewrap sandbox from the workspace root and the owned job directory."""

        workspace_fd = os.open(self.workspace.root, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        try:
            job_fd = _fs.open_dir(job_path)
        except BaseException:
            os.close(workspace_fd)
            raise
        try:
            return _confine.prepare_attempt_sandbox(
                confinement,
                workspace_root=self.workspace.root,
                workspace_fd=workspace_fd,
                job_path=job_path,
                job_fd=job_fd,
                workdir=workdir,
                environment=environment,
                block_userns=block_userns,
            )
        except (ValueError, ConfinementUnavailableError) as exc:
            raise FormatError(f"cannot confine the attempt: {exc}") from exc
        finally:
            os.close(workspace_fd)
            os.close(job_fd)

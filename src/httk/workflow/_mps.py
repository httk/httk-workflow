"""GPU sharing through NVIDIA Multi-Process Service (MPS): the manager side.

A manager with ``manager.gpu_sharing=mps`` shares the GPUs of its own node when
``nvidia-cuda-mps-control`` is on its ``PATH`` and the node's CUDA device ids
resolve to distinct full UUIDs (clients are masked by UUID); otherwise it warns
once and shares nothing.

A sharing node runs one MPS control daemon per shared GPU, each owned by a keeper
(``_mps_helper.py keep``, run by path) that :class:`MpsDaemons` starts when a share
first lands on the GPU and reads, never blocking, once per tick. The keeper stops
its daemon when the manager closes its command pipe: on close, fail-stop, idle
stop, or the manager's death. Each daemon start gets a fresh node-local generation
directory ``/tmp/httk-mps-g<index>-*/{pipe,log}``, which its keeper removes after a
clean stop.
"""

import logging
import math
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import weakref
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from . import _manager_scheduling
from ._allocation import Node
from ._attempt_scope import _stat
from ._manager_binding import _Free, on_host

if TYPE_CHECKING:
    from .manager import TaskManager

_LOGGER = logging.getLogger(__name__)
#: The MPS control program, found on the manager's ``PATH``.
MPS_CONTROL = "nvidia-cuda-mps-control"
_HELPER = Path(__file__).with_name("_mps_helper.py")
#: Seconds the UUID probe may take.
_PROBE_SECONDS = 30.0
#: Seconds a GPU stays unavailable for shares after its daemon failed to start (then it is tried again).
_RETRY_SECONDS = 300.0
#: Seconds a running daemon is kept after its GPU last held a share and a share job last waited for this manager.
_IDLE_SECONDS = 60.0
#: Seconds :meth:`MpsDaemons.close` waits for every keeper together before killing the rest. A keeper notices
#: the closed command pipe within 0.2 s, also during a control command, and its shutdown takes at most 14 s
#: (``quit`` 5 s, the daemon's exit 5 s, the kill and the server's end within the rest).
_CLOSE_SECONDS = 15.0
#: Seconds the manager's own ``quit`` for the daemon of a keeper that died may take, with its processes' exit.
_QUIT_SECONDS = 5.0
#: Seconds one :meth:`MpsDaemons.quiesce` may take in all.
_QUIESCE_SECONDS = 10.0
#: Seconds one control command of :meth:`MpsDaemons.quiesce` may take at most.
_QUIESCE_COMMAND_SECONDS = 5.0
_CONTEXT = {"context": "gpu_sharing"}
_NUMA_ID = re.compile(r"-?[0-9]+")

type _Identity = tuple[int, int]


def _tail(text: str) -> str:
    return " / ".join(text.strip().splitlines()[-5:])[-500:]


def _digits(word: str) -> bool:
    # A decimal number in ASCII digits only (str.isdigit alone accepts e.g. superscripts, which int() refuses).
    return word.isascii() and word.isdigit()


def _pids(output: str) -> list[int]:
    # The pids a control command printed, one per word.
    return [int(word) for word in output.split() if _digits(word)]


def _run_control(tool: str, environment: Mapping[str, str], command: str, seconds: float) -> tuple[int, str] | None:
    """Run one MPS control command in a session of its own: its status and output, or ``None`` when it could not
    run or did not end within *seconds* (its process group is then killed, as the keeper does)."""

    try:
        client = subprocess.Popen(
            [tool],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            errors="replace",
            env=environment,
            cwd="/",
            close_fds=True,
            start_new_session=True,
        )
    except OSError:
        return None
    try:
        output, _ = client.communicate(command + "\n", timeout=seconds)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(client.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        client.wait()
        # Not drained: a survivor outside the group may still hold the pipe.
        for stream in (client.stdin, client.stdout):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass
        return None
    return client.returncode, output


def _resolve_gpu_uuids(gpu_ids: Sequence[str]) -> dict[str, tuple[str, int]] | str:
    """Return the full UUID (``GPU-...``) and the host NUMA id (``-1`` when unknown) of each of this host's CUDA
    device ids, or why they cannot be resolved.

    The helper probes the driver with ``CUDA_VISIBLE_DEVICES`` set to the ids and its MPS pipe directory pointed
    into a fresh private directory that is never created, so the probe never attaches to an MPS daemon. A helper
    that outlives :data:`_PROBE_SECONDS` is killed and not waited for (it may sleep uninterruptibly in the driver).
    """

    root: Path | None = None
    try:
        root = Path(tempfile.mkdtemp(prefix="httk-mps-", dir="/tmp"))
        environment = {
            **os.environ,
            "CUDA_VISIBLE_DEVICES": ",".join(gpu_ids),
            "CUDA_MPS_PIPE_DIRECTORY": str(root / "noprobe"),
        }
        helper = subprocess.Popen(
            [sys.executable, "-I", str(_HELPER), "uuids", *gpu_ids],
            env=environment,
            cwd="/",
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="replace",
        )
        try:
            stdout, stderr = helper.communicate(timeout=_PROBE_SECONDS)
        except BaseException as exc:
            helper.kill()
            for stream in (helper.stdout, helper.stderr):
                if stream is not None:
                    stream.close()
            # Not waited for here (it may sleep uninterruptibly in the driver): reaped in the background once it
            # exits.
            threading.Thread(target=helper.wait, daemon=True).start()
            if isinstance(exc, subprocess.TimeoutExpired):
                return f"the CUDA UUID probe took more than {_PROBE_SECONDS:g} s"
            raise
    except OSError as exc:
        return f"the CUDA UUID probe cannot run: {exc}"
    finally:
        if root is not None:
            shutil.rmtree(root, ignore_errors=True)
    rows = [line.split() for line in stdout.splitlines()]
    uuids = {row[0] for row in rows if row}
    if helper.returncode != 0 or len(rows) != len(gpu_ids) or len(uuids) != len(rows):
        return f"the CUDA UUID probe failed (status {helper.returncode}): {_tail(stderr) or 'no reason given'}"
    if not all(len(row) == 2 and row[0].startswith("GPU-") and _NUMA_ID.fullmatch(row[1]) for row in rows):
        return f"the CUDA UUID probe printed no GPU UUIDs with host NUMA ids: {_tail(stdout)}"
    return {gpu: (row[0], int(row[1])) for gpu, row in zip(gpu_ids, rows, strict=True)}


def local_sharing(
    nodes: Sequence[Node], hostname: str, probe: Callable[[], dict[str, tuple[str, int]] | str]
) -> tuple[str, dict[str, str], str] | str:
    """Return the host of the manager's own node, the UUID of each of its GPU ids and the MPS control program, when
    the node can share its GPUs, else why it cannot.

    The node shares when it has GPUs, their CUDA device ids are known, :data:`MPS_CONTROL` is on ``PATH`` and the
    ids resolve to as many distinct UUIDs.

    :param nodes: The allocation's nodes.
    :param hostname: The manager's host name.
    :param probe: Runs (or recalls) :func:`_resolve_gpu_uuids` for the ids of the node on this host; called only
        once everything else allows sharing.
    :return: ``(host, {gpu_id: uuid}, absolute path of the control program)``, or why the node does not share.
    """

    node = next((node for node in nodes if on_host(node, hostname)), None)
    if node is None:
        return "the allocation has no node on this host"
    if not node.gpus:
        return "the node on this host announces no GPUs"
    ids = node.gpu_ids
    if not ids or node.gpu_variable != "CUDA_VISIBLE_DEVICES":
        return "the CUDA device ids (CUDA_VISIBLE_DEVICES) of this host's GPUs are not known"
    tool = shutil.which(MPS_CONTROL)
    if tool is None:
        return f"{MPS_CONTROL} is not on PATH"
    found = probe()
    uuids = {gpu: uuid for gpu, (uuid, _) in found.items()} if isinstance(found, dict) else {}
    if set(uuids) == set(ids) and len(set(uuids.values())) == len(ids):
        return node.host, uuids, os.path.abspath(tool)
    reason = "this host's GPU ids do not resolve to distinct UUIDs"
    return f"{reason}: {found}" if isinstance(found, str) else reason


@dataclass
class _Keeper:
    """One running keeper and its generation.

    :param process: The keeper.
    :param cmd: The write end of its command pipe, ``None`` once closed.
    :param gen: Its generation directory.
    :param buffer: Its unread status.
    :param daemon: The control daemon as ``(pid, start ticks)``, once reported.
    :param ended: Whether it reported its own end (``stopped``, or a start failure nothing follows).
    :param requested: Whether the manager asked it to stop.
    :param failed: Whether it reported a failed start.
    :param shared: Whether a share held its GPU while it ran.
    :param died: The exit status of a daemon that ended on its own, as reported.
    """

    process: subprocess.Popen[bytes]
    cmd: int | None
    gen: Path
    buffer: bytes = b""
    daemon: _Identity | None = None
    ended: bool = False
    requested: bool = False
    failed: bool = False
    shared: bool = False
    died: str | None = None


def _gone(process: _Identity) -> bool:
    # A process (pid, start ticks) is gone when its pid is absent, reused, or a zombie.
    stat = _stat(process[0])
    return stat is None or stat[4] != process[1] or stat[0] in ("Z", "X")


def _identity(pid: int) -> _Identity | None:
    stat = _stat(pid)
    return None if stat is None else (pid, stat[4])


def _kill_group(leader: _Identity) -> bool:
    """SIGKILL the process group of *leader* while it is still that process; return whether it was."""

    if _gone(leader):
        return False
    try:
        os.killpg(leader[0], signal.SIGKILL)
    except OSError:
        return False
    return True


#: Every :class:`MpsDaemons` not yet closed, whose command pipes a forked child closes.
_LIVE: "weakref.WeakSet[MpsDaemons]" = weakref.WeakSet()


def _close_in_child() -> None:
    # A trusted plugin that forks without exec must not keep a daemon alive past the manager.
    for daemons in list(_LIVE):
        daemons._close_commands()


os.register_at_fork(after_in_child=_close_in_child)


class MpsDaemons:
    """The MPS control daemons of the manager's own node, one per shared GPU, each owned by a keeper process.

    The daemon states (``starting``, ``running``, ``stopping``) and the GPU health this class decides are mirrored
    into the node's free part of the inventory, the planner's only view. Health: a GPU whose daemon failed to start,
    or ended before any share ran on it, is ``unavailable`` for shares for :data:`_RETRY_SECONDS` and then tried
    again; a GPU whose server faulted, whose daemon ended under shares, or whose server outlived its daemon is
    ``quarantined`` until it holds no share, has no daemon and its servers are gone. A running daemon stops when
    its GPU has held no share, and no share job this manager could run waited for room, for :data:`_IDLE_SECONDS`,
    and at once when its GPU holds no share and the scheduling algorithm set the GPU's mode to ``whole``.

    :param manager: The manager (its events and running attempts).
    :param free: The free part of the sharing node in the manager's inventory.
    :param uuids: The full UUID of each of the node's GPU ids.
    :param tool: The absolute path of the MPS control program.
    """

    def __init__(self, manager: "TaskManager", free: _Free, uuids: Mapping[str, str], tool: str) -> None:
        self._manager = manager
        self._free = free
        self._uuids = dict(uuids)
        self._tool = tool
        self._order = list(free.node.gpu_ids or ())
        self._keepers: dict[str, _Keeper] = {}
        # The processes whose end resolves a GPU's quarantine: its servers, and the daemon of a keeper that died.
        self._servers: dict[str, set[_Identity]] = {}
        # The generation directories kept for a quarantine, removed when it resolves.
        self._kept: dict[str, Path] = {}
        self._quarantined: set[str] = set()
        # Failed starts in a row, and until when each GPU is unavailable (monotonic).
        self._failures: dict[str, int] = {}
        self._unavailable_until: dict[str, float] = {}
        # When each GPU last held a share, and when a share job last waited for this manager (monotonic).
        self._last_share: dict[str, float] = {}
        self._demand = -math.inf
        # The jobs released to wait for a daemon start, by job id: where they wait in ready, and their requirement.
        self._waiting: dict[str, tuple[Path, Mapping[str, int]]] = {}
        # The GPUs whose clients could not be detached: quarantined, and not tried again until their keeper is reaped.
        self._undetachable: set[str] = set()
        # The clients detached so far, as (GPU, server pid, client (pid, start ticks)), until the client is gone.
        self._detached: set[tuple[str, int, _Identity]] = set()
        self._closed = False
        _LIVE.add(self)

    def running(self, gpu: str) -> bool:
        """Return whether the GPU's daemon is ready for clients."""

        return self._free.daemons.get(gpu) == "running"

    def has_daemon(self, gpu: str) -> bool:
        """Return whether the GPU has a daemon (in any state)."""

        return gpu in self._keepers

    def note_demand(self) -> None:
        """Record that a share job this manager could run waits for room now: its daemons are not idle."""

        self._demand = time.monotonic()

    def held(self, job_id: str, path: Path, requirement: Mapping[str, int]) -> None:
        """Record a share job released to wait for a daemon start: while it stays at *path* waiting for room, the
        daemons are not idle.

        :param job_id: The job.
        :param path: Its directory in ``ready``.
        :param requirement: Its requirement.
        """

        self._waiting[job_id] = (path, requirement)
        self.note_demand()

    def pending(self) -> bool:
        """Return whether GPU health will change by itself: a GPU waits for its retry, or a quarantined GPU without
        shares has its daemon stopping."""

        # As the last poll left the health: a retry that came due since then is pending until a poll applies it.
        health = self._free.gpu_health
        return any(
            health.get(gpu) == "unavailable"
            or (
                health.get(gpu) == "quarantined"
                and gpu not in self._free.share_used
                and self._free.daemons.get(gpu) == "stopping"
            )
            for gpu in self._order
        )

    def client_environment(self, gpu: str, share: int) -> dict[str, str]:
        """Return the environment of an MPS client given *share* percent of the GPU, whose daemon runs.

        :param gpu: The GPU id.
        :param share: The percentage.
        :return: The variables.
        """

        keeper = self._keepers[gpu]
        keeper.shared = True
        self._last_share[gpu] = time.monotonic()
        gen = keeper.gen
        return {
            "CUDA_VISIBLE_DEVICES": self._uuids[gpu],
            "CUDA_MPS_PIPE_DIRECTORY": str(gen / "pipe"),
            "CUDA_MPS_LOG_DIRECTORY": str(gen / "log"),
            "CUDA_MPS_ACTIVE_THREAD_PERCENTAGE": str(share),
        }

    def start(self, gpu: str) -> str | None:
        """Start the keeper of a GPU without a daemon; it reports ``ready`` (or a failure) to :meth:`poll`.

        :param gpu: The GPU id.
        :return: Why the keeper could not be started (the GPU is then unavailable), or ``None``.
        """

        assert gpu not in self._keepers and not self._closed
        gen: Path | None = None
        try:
            gen = Path(tempfile.mkdtemp(prefix=f"httk-mps-g{self._order.index(gpu)}-", dir="/tmp"))
            read, write = os.pipe()
            try:
                with open(gen / "keeper.err", "ab") as errors:
                    process = subprocess.Popen(
                        [sys.executable, "-I", str(_HELPER), "keep", str(read), self._tool, str(gen), self._uuids[gpu]],
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.PIPE,
                        stderr=errors,
                        cwd="/",
                        start_new_session=True,
                        pass_fds=(read,),
                        close_fds=True,
                    )
            except BaseException:
                os.close(write)
                raise
            finally:
                os.close(read)
        except OSError as exc:
            if gen is not None:
                shutil.rmtree(gen, ignore_errors=True)
            reason = f"its MPS keeper cannot start: {exc}"
            self._fail([gpu], reason)
            return reason
        assert process.stdout is not None
        os.set_blocking(process.stdout.fileno(), False)
        self._keepers[gpu] = _Keeper(process, write, gen)
        self._free.daemons[gpu] = "starting"
        _LOGGER.info(
            "starting the MPS daemon of GPU %s (%s) on %s: keeper pid %d, directory %s",
            gpu,
            self._uuids[gpu],
            self._free.node.host,
            process.pid,
            gen,
            extra=self._manager._event(
                "mps_daemon_started",
                host=self._free.node.host,
                gpu_id=gpu,
                uuid=self._uuids[gpu],
                keeper_pid=process.pid,
                directory=str(gen),
                context="gpu_sharing",
            ),
        )
        return None

    def quiesce(self, targets: Mapping[str, Sequence[Collection[int]]]) -> None:
        """Detach the given processes from their GPU's MPS server before the manager signals them.

        Per GPU whose daemon runs (or stops), the processes among them that ``get_client_list`` lists for its
        servers are ended with ``terminate_client``, after which NVIDIA documents a signal to them as safe; a
        client detached before is not terminated again. A command that fails or times out still counts when a new
        listing no longer shows the client. All GPUs share one deadline of :data:`_QUIESCE_SECONDS`. A GPU whose
        clients could not all be detached is quarantined and reported; one whose commands failed is not tried again
        until its keeper ends.

        :param targets: Per GPU id, the processes of each attempt to stop on it.
        """

        deadline = time.monotonic() + _QUIESCE_SECONDS
        self._detached = {entry for entry in self._detached if not _gone(entry[2])}
        for gpu, scopes in targets.items():
            keeper = self._keepers.get(gpu)
            pids: set[int] = set().union(*scopes)
            if keeper is None or self._free.daemons.get(gpu) not in ("running", "stopping") or not pids:
                continue
            if gpu in self._undetachable:
                _LOGGER.debug("not detaching MPS clients of GPU %s: an earlier detach failed", gpu, extra=_CONTEXT)
                continue
            if time.monotonic() >= deadline:
                problem: str | None = "not attempted by the deadline"
            else:
                problem = self._detach(gpu, keeper.gen, pids, deadline)
                if problem is not None:
                    # Its commands failed: not tried again (a GPU merely not reached is, next time).
                    self._undetachable.add(gpu)
            if problem is None:
                continue
            self._quarantined.add(gpu)
            self._manager._report_anomaly(
                f"mps-quiesce-{gpu}",
                f"GPU {gpu} is quarantined: the MPS clients among stopping processes "
                f"{', '.join(map(str, sorted(pids)))} were not all detached ({problem})",
                self._manager._event("mps_quiesce_failed", gpu_id=gpu, pids=sorted(pids), context="gpu_sharing"),
                level=logging.WARNING,
            )
        self._settle(time.monotonic())

    def _detach(self, gpu: str, gen: Path, pids: set[int], deadline: float) -> str | None:
        # terminate_client for every listed client among pids, as far as the deadline allows; the first problem
        # (with how many followed), or None.
        problems: list[str] = []
        servers = self._control(gpu, gen, "get_server_list", deadline)
        if servers is None:
            return "get_server_list failed"
        for server in _pids(servers):
            listing = f"get_client_list {server}"
            listed = self._control(gpu, gen, listing, deadline)
            if listed is None:
                problems.append(f"{listing} failed")
                continue
            for pid in sorted(pids.intersection(_pids(listed))):
                client = _identity(pid)
                if client is None or (gpu, server, client) in self._detached:
                    continue
                command = f"terminate_client {server} {pid}"
                if self._control(gpu, gen, command, deadline) is None:
                    again = self._control(gpu, gen, listing, deadline)
                    if again is None or pid in _pids(again):
                        problems.append(
                            f"{command} failed" + (" by the deadline" if time.monotonic() >= deadline else "")
                        )
                        continue
                self._detached.add((gpu, server, client))
        if not problems:
            return None
        return problems[0] + (f" and {len(problems) - 1} more" if len(problems) > 1 else "")

    def _control(self, gpu: str, gen: Path, command: str, deadline: float) -> str | None:
        # One control command through the generation's pipe directory: its output when it exited 0 in time (by
        # the deadline, and within _QUIESCE_COMMAND_SECONDS), else None.
        seconds = min(_QUIESCE_COMMAND_SECONDS, deadline - time.monotonic())
        done = None if seconds <= 0 else _run_control(self._tool, self._control_environment(gpu, gen), command, seconds)
        return done[1] if done is not None and done[0] == 0 else None

    def _control_environment(self, gpu: str, gen: Path) -> dict[str, str]:
        # The manager's environment pointed at one generation of a GPU's daemon.
        environment = {key: value for key, value in os.environ.items() if not key.startswith("CUDA_MPS_")}
        environment.update(
            CUDA_VISIBLE_DEVICES=self._uuids[gpu],
            CUDA_MPS_PIPE_DIRECTORY=str(gen / "pipe"),
            CUDA_MPS_LOG_DIRECTORY=str(gen / "log"),
        )
        return environment

    def poll(self) -> None:
        """Apply what the keepers reported, reap the ended ones and settle the GPU health; never blocks (but for the
        rare ``quit`` of the daemon of a keeper that died)."""

        if self._closed:
            return
        for gpu, keeper in list(self._keepers.items()):
            self._drain(gpu, keeper)
        now = time.monotonic()
        for gpu in self._free.share_used:
            self._last_share[gpu] = now
        for gpu in sorted(self._quarantined):
            if gpu in self._free.share_used or gpu in self._keepers:
                continue
            if not all(map(_gone, self._servers.get(gpu, set()))):
                continue
            self._quarantined.discard(gpu)
            self._servers.pop(gpu, None)
            if (kept := self._kept.pop(gpu, None)) is not None:
                shutil.rmtree(kept, ignore_errors=True)
            _LOGGER.info("GPU %s is no longer quarantined: its MPS server is gone", gpu, extra=_CONTEXT)
        self._settle(now)

    def stop_idle(self) -> None:
        """Stop the daemons of quarantined or ``whole``-mode GPUs without shares and the idle ones; after the tick's
        claims, so a share that could start in them counts."""

        if self._closed:
            return
        now = time.monotonic()
        for gpu, keeper in self._keepers.items():
            if keeper.cmd is None or gpu in self._free.share_used:
                continue
            if gpu in self._quarantined:
                # Nothing more lands on it: its daemon goes at once, so the quarantine can resolve.
                self._stop(gpu, keeper, "quarantined")
            elif self.running(gpu) and self._free.gpu_mode.get(gpu) == "whole":
                # Kept for whole use by the scheduling algorithm: no share lands on it, whatever waits.
                self._stop(gpu, keeper, "whole-mode")
            elif self.running(gpu) and self._idle(gpu, now):
                self._stop(gpu, keeper, "idle")

    def close(self) -> None:
        """Stop every daemon: close the command pipes, wait for the keepers together, kill the rest and the daemons
        they leave, and remove the generation directories kept for gone servers. Idempotent."""

        if self._closed:
            return
        self._closed = True
        self._close_commands()
        _LIVE.discard(self)
        deadline = time.monotonic() + _CLOSE_SECONDS
        while self._keepers and time.monotonic() < deadline:
            for gpu, keeper in list(self._keepers.items()):
                self._drain(gpu, keeper)
            if self._keepers:
                time.sleep(0.05)
        for gpu, keeper in list(self._keepers.items()):
            try:
                os.killpg(keeper.process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                keeper.process.wait(5.0)
            except subprocess.TimeoutExpired:
                continue
            # Handled here, without a quit: its last status names the daemon, whose group goes too.
            keeper.ended = True
            self._drain(gpu, keeper)
            killed = keeper.daemon is not None and _kill_group(keeper.daemon)
            _LOGGER.warning(
                "killed the MPS keeper of GPU %s (pid %d)%s: it did not stop within %g s",
                gpu,
                keeper.process.pid,
                f" and its daemon (pid {keeper.daemon[0]})" if killed and keeper.daemon is not None else "",
                _CLOSE_SECONDS,
                extra=_CONTEXT,
            )
            if killed:
                # Its server is in the daemon's group: allow it a moment to be gone.
                self._add_server(gpu, None)
                end = time.monotonic() + 1.0
                while not all(map(_gone, self._servers[gpu])) and time.monotonic() < end:
                    time.sleep(0.05)
            self._kept[gpu] = keeper.gen
        for gpu, kept in self._kept.items():
            # The attempts are stopped: a directory kept for a quarantine goes unless its server survives.
            if all(map(_gone, self._servers.get(gpu, set()))):
                shutil.rmtree(kept, ignore_errors=True)

    def fail_stop(self) -> None:
        """Close the command pipes and nothing else: the keepers stop their daemons on their own."""

        self._close_commands()

    def _close_commands(self) -> None:
        for keeper in self._keepers.values():
            if keeper.cmd is not None:
                try:
                    os.close(keeper.cmd)
                except OSError:
                    pass
                keeper.cmd = None
                keeper.requested = True

    def _stop(self, gpu: str, keeper: _Keeper, why: str) -> None:
        _LOGGER.debug("stopping the %s MPS daemon of GPU %s", why, gpu, extra=_CONTEXT)
        assert keeper.cmd is not None
        os.close(keeper.cmd)
        keeper.cmd = None
        keeper.requested = True
        self._free.daemons[gpu] = "stopping"

    def _idle(self, gpu: str, now: float) -> bool:
        # No share on the GPU and no share job waiting for room, both for _IDLE_SECONDS.
        if now - self._last_share.get(gpu, now) < _IDLE_SECONDS or now - self._demand < _IDLE_SECONDS:
            return False
        self._waiting = {job: waiting for job, waiting in self._waiting.items() if waiting[0].exists()}
        if any(
            _manager_scheduling.waits_for_room(self._manager, requirement) for _, requirement in self._waiting.values()
        ):
            # A job released to wait for its daemon is still ready and waits for room (the algorithm may not
            # assess it meanwhile): it starts once it has room. One that fits but is withheld does not count.
            self.note_demand()
            return False
        return True

    def _drain(self, gpu: str, keeper: _Keeper) -> None:
        # Exit first, then the status: what a keeper wrote before it exited is all in the pipe.
        returncode = keeper.process.poll()
        assert keeper.process.stdout is not None
        fd = keeper.process.stdout.fileno()
        while True:
            try:
                data = os.read(fd, 65536)
            except BlockingIOError:
                break
            except OSError:
                data = b""
            if not data:
                break
            keeper.buffer += data
        *lines, keeper.buffer = keeper.buffer.split(b"\n")
        for line in lines:
            self._apply(gpu, keeper, line.decode("utf-8", errors="replace").strip())
        if returncode is not None:
            self._reaped(gpu, keeper, returncode)

    def _add_server(self, gpu: str, server: _Identity | None) -> None:
        # Every server seen stays tracked until it is gone, a replaced (faulted) one included.
        servers = {known for known in self._servers.get(gpu, set()) if not _gone(known)}
        if server is not None:
            servers.add(server)
        self._servers[gpu] = servers

    def _apply(self, gpu: str, keeper: _Keeper, line: str) -> None:
        word, _, rest = line.partition(" ")
        words = rest.split()
        numbers = len(words) == 2 and _digits(words[0]) and _digits(words[1])
        if word == "daemon" and numbers:
            keeper.daemon = (int(words[0]), int(words[1]))
        elif word == "ready" and numbers:
            if self._free.daemons.get(gpu) == "starting":
                self._free.daemons[gpu] = "running"
            self._add_server(gpu, (int(words[0]), int(words[1])))
            self._failures.pop(gpu, None)
            self._unavailable_until.pop(gpu, None)
            self._last_share[gpu] = time.monotonic()
            _LOGGER.debug("the MPS daemon of GPU %s is ready: server pid %s", gpu, words[0], extra=_CONTEXT)
        elif word == "server" and len(words) == 2:
            self._add_server(gpu, _identity(int(words[0])) if _digits(words[0]) else None)
            if words[1] == "FAULT":
                self._quarantine(gpu, f"its MPS server {words[0]} reports FAULT")
        elif word == "died":
            keeper.died = rest
            # Nothing more lands on it; the keeper ends next.
            if gpu in self._free.daemons:
                self._free.daemons[gpu] = "stopping"
            if gpu in self._free.share_used:
                self._quarantine(gpu, f"its MPS daemon died (status {rest}) under {self._shares(gpu)}")
        elif word == "failed":
            # After "failed tool" or "failed setup" the keeper ends without a stopped line.
            keeper.failed = True
            keeper.ended = keeper.ended or rest.startswith(("tool ", "setup "))
            gpus = self._order if rest.startswith("tool ") else [gpu]
            self._fail(gpus, f"its MPS daemon failed to start: {rest}")
        elif word == "stopped":
            keeper.ended = True
            if words[:1] == ["server-alive"] and len(words) == 2 and _digits(words[1]):
                pid = int(words[1])
                known = [server for server in self._servers.get(gpu, set()) if server[0] == pid]
                self._add_server(gpu, known[0] if known else _identity(pid))
                self._kept[gpu] = keeper.gen
                self._quarantine(gpu, f"its MPS server {pid} outlived its daemon")
        else:
            _LOGGER.debug("unexpected status from the MPS keeper of GPU %s: %r", gpu, line, extra=_CONTEXT)

    def _reaped(self, gpu: str, keeper: _Keeper, returncode: int) -> None:
        if keeper.cmd is not None:
            os.close(keeper.cmd)
            keeper.cmd = None
        assert keeper.process.stdout is not None
        keeper.process.stdout.close()
        del self._keepers[gpu]
        self._undetachable.discard(gpu)
        self._free.daemons.pop(gpu, None)
        what = (
            f"its MPS daemon died (status {keeper.died})"
            if keeper.died is not None
            else f"its MPS keeper ended unexpectedly (status {returncode})"
        )
        survivors = False
        if not keeper.ended:
            # Killed or crashed: its daemon may still run.
            try:
                errors = _tail((keeper.gen / "keeper.err").read_text(encoding="utf-8", errors="replace"))
            except OSError:
                errors = ""
            _LOGGER.warning(
                "the MPS keeper of GPU %s exited unexpectedly (status %d)%s%s",
                gpu,
                returncode,
                f"; keeper.err: {errors}" if errors else "",
                "; quitting its daemon" if keeper.daemon is not None else "",
                extra=_CONTEXT,
            )
            survivors = keeper.daemon is not None and self._quit(gpu, keeper)
            if survivors:
                self._quarantine(gpu, "its MPS daemon or server outlived its keeper")
        if not keeper.requested or keeper.died is not None:
            # A daemon that died did so on its own, also if a stop was requested after.
            if gpu in self._free.share_used:
                self._quarantine(gpu, f"{what} under {self._shares(gpu)}")
            elif not keeper.shared and not keeper.failed:
                # A generation no share ever used, ended on its own: a failed start, retried later.
                self._fail([gpu], f"{what} before any share ran on it")
            elif keeper.shared:
                _LOGGER.warning("GPU %s: %s; the next share starts a new one", gpu, what, extra=_CONTEXT)
        if gpu in self._quarantined and keeper.gen.exists():
            self._kept[gpu] = keeper.gen
        elif not keeper.ended:
            shutil.rmtree(keeper.gen, ignore_errors=True)
        _LOGGER.info(
            "the MPS daemon of GPU %s on %s stopped (keeper status %d)",
            gpu,
            self._free.node.host,
            returncode,
            extra=self._manager._event(
                "mps_daemon_stopped",
                host=self._free.node.host,
                gpu_id=gpu,
                keeper_pid=keeper.process.pid,
                returncode=returncode,
                context="gpu_sharing",
            ),
        )

    def _quit(self, gpu: str, keeper: _Keeper) -> bool:
        # One synchronous quit through the generation's pipe directory, then the daemon's process group is killed
        # if the daemon is still there; whether it or a server survives.
        assert keeper.daemon is not None
        self._add_server(gpu, None)
        watched = {*self._servers[gpu], keeper.daemon}
        end = time.monotonic() + _QUIT_SECONDS
        _run_control(self._tool, self._control_environment(gpu, keeper.gen), "quit", _QUIT_SECONDS)
        while not all(map(_gone, watched)) and time.monotonic() < end:
            time.sleep(0.05)
        if _kill_group(keeper.daemon):
            _LOGGER.warning(
                "killed the MPS daemon of GPU %s (pid %d): it did not quit", gpu, keeper.daemon[0], extra=_CONTEXT
            )
            end = time.monotonic() + 1.0
            while not all(map(_gone, watched)) and time.monotonic() < end:
                time.sleep(0.05)
        self._servers[gpu] = {process for process in watched if not _gone(process)}
        return bool(self._servers[gpu])

    def _shares(self, gpu: str) -> str:
        # The running shares of a GPU, by job key, for a warning.
        host = self._free.node.host
        jobs = sorted(
            local.owned.job_key
            for local in self._manager._running.values()
            if local.placement is not None
            and any(
                share.host == host and share.gpu_share and share.gpu_ids == (gpu,) for share in local.placement.nodes
            )
        )
        return (
            f"running shares ({', '.join(jobs) or '-'}), whose GPU work may fail; processes they start afterwards "
            "run without MPS"
        )

    def _quarantine(self, gpu: str, why: str) -> None:
        if gpu not in self._quarantined:
            _LOGGER.warning("GPU %s is quarantined: %s", gpu, why, extra=_CONTEXT)
        self._quarantined.add(gpu)
        self._settle(time.monotonic())

    def _fail(self, gpus: Sequence[str], why: str) -> None:
        now = time.monotonic()
        for gpu in gpus:
            self._failures[gpu] = self._failures.get(gpu, 0) + 1
            self._unavailable_until[gpu] = now + _RETRY_SECONDS
            _LOGGER.warning(
                "GPU %s is unavailable for shares for %g s (failed start %d in a row): %s",
                gpu,
                _RETRY_SECONDS,
                self._failures[gpu],
                why,
                extra=_CONTEXT,
            )
        self._settle(now)

    def _settle(self, now: float) -> None:
        # Mirror the health into the inventory: absent is ok.
        health = self._free.gpu_health
        for gpu in self._order:
            if gpu in self._quarantined:
                health[gpu] = "quarantined"
            elif self._unavailable_until.get(gpu, -math.inf) > now:
                health[gpu] = "unavailable"
            else:
                health.pop(gpu, None)

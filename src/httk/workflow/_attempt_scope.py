"""The execution scope of an attempt on this host: the processes that belong to it, read from Linux ``/proc``.

An attempt's launcher is the leader of its own session and process group. Its
scope is the leader, every process in that group or session, every process
whose parent chain reaches the leader, and every process whose initial
environment carries the attempt's marker (its unique control-directory
variable), which covers programs started in new sessions and reparented
descendants that kept their environment. Only processes of this uid are
considered; entries that vanish or cannot be read are skipped.
"""

import errno
import os
import time
from collections.abc import Iterable
from pathlib import Path

_PROC = Path("/proc")
#: The scans :func:`scope_pids` makes at most, and the rounds :func:`set_affinity` makes at most.
_ROUNDS = 5
#: How long :func:`set_affinity` keeps rescanning for threads it has not seen, in seconds.
_AFFINITY_SECONDS = 0.5


def _stat(pid: int) -> tuple[str, int, int, int, int] | None:
    # (state, ppid, pgrp, session, start ticks); the command name in field 2 may contain spaces and parentheses.
    try:
        data = (_PROC / str(pid) / "stat").read_bytes()
        fields = data[data.rindex(b")") + 2 :].split()
        state, ppid, pgrp, session, started = fields[0], *fields[1:4], fields[19]
        return state.decode("ascii", errors="replace"), int(ppid), int(pgrp), int(session), int(started)
    except (OSError, ValueError, IndexError):
        return None


def _environment_has(pid: int, entry: bytes) -> bool:
    try:
        return entry in (_PROC / str(pid) / "environ").read_bytes().split(b"\0")
    except OSError:
        return False


#: Whether a process's initial environment carries the marker, by ``(pid, start ticks)``: kept across the scans
#: of one call, so each process's environment is read once.
type _Verdicts = dict[tuple[int, int], bool]


def _scan(leader: int, entry: bytes, verdicts: _Verdicts) -> frozenset[int]:
    uid = os.getuid()
    stats: dict[int, tuple[int, int, int, int]] = {}
    for name in os.listdir(_PROC):
        if not name.isdigit():
            continue
        pid = int(name)
        try:
            if os.stat(_PROC / name).st_uid != uid:
                continue
        except OSError:
            continue
        stat = _stat(pid)
        # Zombies and dead tasks are not live; they take no signal or affinity.
        if stat is not None and stat[0] not in ("Z", "X"):
            stats[pid] = stat[1:]
    members: set[int] = set()
    for pid, (ppid, pgrp, session, started) in stats.items():
        if leader in (pid, pgrp, session):
            members.add(pid)
            continue
        seen = {pid}
        while ppid in stats and ppid not in seen:
            if ppid == leader:
                members.add(pid)
                break
            seen.add(ppid)
            ppid = stats[ppid][0]
        else:
            key = (pid, started)
            if key not in verdicts:
                verdicts[key] = _environment_has(pid, entry)
            if verdicts[key]:
                members.add(pid)
    return frozenset(members)


def scope_pids(leader: int, marker: tuple[str, str]) -> tuple[int, ...]:
    """Return the live processes of this uid on this host that belong to an attempt.

    The process table is rescanned until two consecutive scans agree (at most five scans).

    :param leader: The launcher's pid, its session and process group.
    :param marker: ``(name, value)`` of the attempt's unique environment variable.
    :return: The pids, sorted.
    """

    return _scope(leader, marker, {})


def _scope(leader: int, marker: tuple[str, str], verdicts: _Verdicts) -> tuple[int, ...]:
    # ponytail: once the launcher is reaped and its group is empty, a reused leader pid could match an unrelated
    # process until the manager forgets the attempt; pid reuse within that window needs pid_max wraps.
    entry = f"{marker[0]}={marker[1]}".encode()
    scan = _scan(leader, entry, verdicts)
    for _ in range(_ROUNDS - 1):
        again = _scan(leader, entry, verdicts)
        if again == scan:
            break
        scan = again
    return tuple(sorted(scan))


def threads(pid: int) -> tuple[int, ...]:
    """Return the thread ids of one process (empty when it is gone).

    :param pid: The process.
    :return: The thread ids.
    """

    try:
        return tuple(sorted(int(name) for name in os.listdir(_PROC / str(pid) / "task") if name.isdigit()))
    except OSError:
        return ()


def set_affinity(
    leader: int, marker: tuple[str, str], cpus: frozenset[int]
) -> tuple[int, tuple[tuple[int, int], ...], bool]:
    """Set the CPU affinity of every thread of every process of an attempt's scope.

    The scope is rescanned until a round finds no thread it has not seen, for at most five rounds and 0.5 s;
    a thread that vanished meanwhile (``ESRCH``) is not a failure.

    :param leader: The launcher's pid.
    :param marker: The attempt's environment marker (see :func:`scope_pids`).
    :param cpus: The CPUs.
    :return: How many threads were set, ``(tid, errno)`` of those that could not be, and whether the last scan
        found nothing new.
    """

    seen: set[int] = set()
    failed: list[tuple[int, int]] = []
    applied = 0
    deadline = time.monotonic() + _AFFINITY_SECONDS
    verdicts: _Verdicts = {}
    for _ in range(_ROUNDS):
        new = [tid for pid in _scope(leader, marker, verdicts) for tid in threads(pid) if tid not in seen]
        if not new:
            return applied, tuple(failed), True
        for tid in new:
            seen.add(tid)
            try:
                os.sched_setaffinity(tid, cpus)
                applied += 1
            except OSError as exc:
                if exc.errno != errno.ESRCH:
                    failed.append((tid, exc.errno or 0))
        if time.monotonic() > deadline:
            break
    return applied, tuple(failed), False


#: The ``/proc`` states of a process that runs no code: stopped, traced, zombie or dead.
_INERT = frozenset({"T", "t", "Z", "X"})


def signal_pids(pids: Iterable[int], signal_number: int) -> None:
    """Send one signal to each process; one that is gone or cannot be signalled is skipped.

    :param pids: The processes.
    :param signal_number: The signal.
    """

    for pid in pids:
        try:
            os.kill(pid, signal_number)
        except OSError:
            continue


def awake(pids: Iterable[int]) -> tuple[int, ...]:
    """Return the processes that still exist and are not stopped (``/proc`` state other than ``T``/``t``).

    :param pids: The processes.
    :return: Those that run.
    """

    return tuple(pid for pid in pids if (stat := _stat(pid)) is not None and stat[0] not in _INERT)


def stopped(pids: Iterable[int], seconds: float) -> bool:
    """Wait until every process is stopped or gone.

    :param pids: The processes.
    :param seconds: How long to wait at most.
    :return: Whether they all were within *seconds*.
    """

    pending = tuple(pids)
    deadline = time.monotonic() + seconds
    while pending := awake(pending):
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.01)
    return True

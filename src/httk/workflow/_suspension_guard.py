"""The suspension guard: continues the stopped processes of a manager that died while attempts were suspended.

A manager that suspends an attempt (``SIGSTOP`` to its execution scope)
first starts this guard as ``python -m httk.workflow._suspension_guard
<launches directory> <fd>`` in its own session, holding the read end of a
pipe whose write end only the manager holds. The guard blocks reading it. At
end-of-file (the manager closed it, exited, crashed or was killed) it reads
the suspension records ``<launches directory>/<attempt id>.0/suspended`` and
sends ``SIGCONT`` to every recorded process that still runs with its recorded
start ticks, then exits. A stopped process group would otherwise block the
death proof of the manager for ever; the death proof itself stays a read-only
oracle. A record also lists the processes a stop froze to detach their
MPS clients (GPU sharing), which the guard likewise continues on the
manager's death. A manager that closes normally resumes or stops its
suspended attempts itself first, so the guard finds no record.
"""

import json
import os
import signal
import sys
from collections.abc import Iterable, Sequence
from pathlib import Path

from . import _death

#: The name of an attempt's suspension record in its runner launch directory.
RECORD = "suspended"
#: The largest record read; a record lists the pids of one attempt's scope.
_RECORD_BYTES = 1 << 20

type Recorded = tuple[tuple[int, int | None], ...]


def record_path(launches: Path, attempt_id: str) -> Path:
    """Return where the suspension record of an attempt lives.

    :param launches: The owner's ``launches/`` directory.
    :param attempt_id: The attempt.
    :return: The record's path, in the attempt's runner launch directory.
    """

    return launches / f"{attempt_id}.0" / RECORD


def identify(pids: Iterable[int]) -> Recorded:
    """Return the processes with their start ticks, as a record lists them.

    :param pids: The processes.
    :return: ``(pid, start ticks)`` pairs; the ticks are ``None`` when unreadable.
    """

    return tuple((pid, _death.process_identity(pid).start_ticks) for pid in pids)


def record_bytes(attempt_id: str, job_id: str, recorded: Recorded) -> bytes:
    """Return the content of one suspension record.

    :param attempt_id: The attempt.
    :param job_id: Its job.
    :param recorded: The processes stopped.
    :return: The JSON document.
    """

    pids = [[pid, ticks] for pid, ticks in recorded]
    return json.dumps({"attempt_id": attempt_id, "job_id": job_id, "pids": pids}).encode("utf-8") + b"\n"


def matching(recorded: Recorded) -> Recorded:
    """Return the recorded processes that still run with their recorded start ticks.

    A process whose ticks were not readable at suspension, or whose pid now names another process, is dropped.

    :param recorded: The processes.
    :return: Those that are still the recorded processes.
    """

    return tuple(
        (pid, ticks)
        for pid, ticks in recorded
        if ticks is not None and _death.process_identity(pid).start_ticks == ticks
    )


def signal_recorded(recorded: Recorded, signal_number: int = signal.SIGCONT) -> None:
    """Send a signal (``SIGCONT`` by default) to every recorded process that is still itself (see :func:`matching`).

    :param recorded: The processes.
    :param signal_number: The signal.
    """

    for pid, _ticks in matching(recorded):
        try:
            os.kill(pid, signal_number)
        except OSError:
            continue


def _read(path: Path) -> Recorded:
    # Written by the manager into its own launch area; a record that is damaged or half there continues nothing.
    try:
        with path.open("rb") as stream:
            value = json.loads(stream.read(_RECORD_BYTES))
        pairs = value["pids"]
        return tuple(
            (pid, ticks)
            for pid, ticks in pairs
            if type(pid) is int and pid > 0 and (ticks is None or type(ticks) is int)
        )
    except (OSError, ValueError, KeyError, TypeError):
        return ()


def release_all(launches: Path) -> None:
    """Continue the processes of every suspension record below *launches*.

    :param launches: The owner's ``launches/`` directory.
    """

    try:
        names = sorted(os.listdir(launches))
    except OSError:
        return
    for name in names:
        signal_recorded(_read(launches / name / RECORD))


def main(argv: Sequence[str]) -> int:
    """Wait for end-of-file on the manager's pipe, then continue every recorded process.

    :param argv: ``<launches directory> <fd>``.
    :return: The exit status.
    """

    if len(argv) != 2:
        print("usage: python -m httk.workflow._suspension_guard <launches directory> <fd>", file=sys.stderr)
        return 2
    launches, descriptor = Path(argv[0]), int(argv[1])
    while True:
        try:
            if not os.read(descriptor, 1):
                break
        except OSError:
            break
    release_all(launches)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

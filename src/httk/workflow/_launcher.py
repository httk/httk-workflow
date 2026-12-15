"""Internal exec gate used to close the running-to-process crash window.

``_launcher.py GATE_FD -- COMMAND...`` waits for the parent's commit token on the gate, then execs the command.
``_launcher.py --chdir DIRECTORY -- COMMAND...`` enters the attempt's working directory, then execs the command:
the trusted step after a scheduling algorithm's wrapper, which itself runs with a trusted working directory.
"""

import os
import sys


def _exec(command: list[str]) -> int:
    if not command:
        return 125
    try:
        os.execvpe(command[0], command, os.environ)
    except OSError:
        return 127


def main() -> int:
    """Wait for the parent commit token (or enter the working directory), then replace this process with the runner."""

    if len(sys.argv) >= 5 and sys.argv[1] == "--chdir" and sys.argv[3] == "--":
        try:
            os.chdir(sys.argv[2])
        except OSError:
            return 125
        return _exec(sys.argv[4:])
    if len(sys.argv) < 4 or sys.argv[2] != "--":
        return 125
    gate_fd: int | None = None
    try:
        gate_fd = int(sys.argv[1])
        token = os.read(gate_fd, 1)
    except (OSError, ValueError):
        return 125
    finally:
        if gate_fd is not None:
            try:
                os.close(gate_fd)
            except OSError:
                pass
    if token != b"R":
        return 125
    return _exec(sys.argv[3:])


if __name__ == "__main__":
    raise SystemExit(main())

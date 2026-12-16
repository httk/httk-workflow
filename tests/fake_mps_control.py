"""An ``nvidia-cuda-mps-control`` stand-in for MPS plumbing tests on hosts without NVIDIA hardware.

It mimics the legacy control interface the MPS keeper drives, through files in ``$CUDA_MPS_PIPE_DIRECTORY``:

- ``-f`` (the daemon): records its environment as JSON in ``$CUDA_MPS_LOG_DIRECTORY/env.json``, appends to
  ``control.log``, writes its pid to ``nvidia-cuda-mps-control.pid`` and loops. It spawns the server (a sleeping
  ``server`` process of this script, in the daemon's process group) when a client asked for one, and on ``quit``
  kills the server, removes the pid file and exits 0.
- no arguments (a client): reads one command on stdin. ``start_server -uid N`` asks the daemon for a server;
  ``get_server_list`` prints the server pid, if any; ``get_server_status PID`` prints ``INITIALIZING`` on the
  first query and ``ACTIVE`` afterwards; ``quit`` asks the daemon to quit; ``get_client_list PID`` prints the
  live registered clients (below) not yet terminated; ``terminate_client PID CLIENT`` appends the client to
  ``$CUDA_MPS_LOG_DIRECTORY/terminated``, which ends its listing. Both exit 1 for a PID that is not the server.
  Every command exits 0 unless a mode says otherwise.
- a CUDA client of the server registers itself by appending its pid as a line to
  ``$CUDA_MPS_PIPE_DIRECTORY/clients``.

``FAKE_MPS_MODE`` selects a misbehaviour: ``ok`` (default), ``start_fails_once`` (the first ``start_server``
exits 1), ``late_pid_file`` (the pid file appears after 0.5 s), ``die_before_ready`` (the daemon exits 1 after
writing its pid file), ``die_after_ready`` (the daemon exits 7 shortly after the server was reported ACTIVE),
``die_on_flag`` (the daemon exits 9 once the file ``die`` appears in ``$CUDA_MPS_PIPE_DIRECTORY``),
``fault_after_ready`` (status turns ``FAULT`` after ACTIVE was reported), ``start_fails`` (every
``start_server`` exits 1), ``ignore_quit`` (the daemon ignores
``quit``), ``escape`` (the server runs in its own session and survives ``quit``), ``no_pid_file`` (the daemon
never writes its pid file) and ``hang_control`` (every client command but ``quit`` hangs for 60 s).
``FAKE_MPS_TERMINATE`` selects how ``terminate_client`` misbehaves: ``fail`` (it exits 1 and the client stays
listed), ``lost`` (it terminates the client but exits 1), ``hang`` (it hangs for 60 s) or ``slow:<seconds>`` (it
terminates the client after that long). ``FAKE_MPS_FAIL=<command>`` makes that client command exit 1 at once. Every pid the stand-in spawns, and every hanging client, is appended to
``$FAKE_MPS_PIDS``, when set, so a test can kill leftovers.

Use it as the tool through :func:`write_tool`, a small ``#!/bin/sh`` wrapper running it with the test
interpreter.
"""

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

PID_FILE = "nvidia-cuda-mps-control.pid"


def write_tool(path: Path, *, replace: bool = True) -> Path:
    """Write an executable ``nvidia-cuda-mps-control`` wrapper that runs this stand-in.

    :param path: The wrapper to write.
    :param replace: Whether the wrapper replaces itself by the stand-in (``exec``); otherwise it stays its parent, as a wrapper
        script of a site may.
    :return: *path*.
    """

    run = "exec " if replace else ""
    path.write_text(f'#!/bin/sh\n{run}"{sys.executable}" -I "{__file__}" "$@"\n', encoding="utf-8")
    path.chmod(0o755)
    return path


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _record_pid(pid: int) -> None:
    pids = os.environ.get("FAKE_MPS_PIDS")
    if pids:
        with open(pids, "a", encoding="utf-8") as stream:
            stream.write(f"{pid}\n")


def _log(directory: Path, message: str) -> None:
    with open(directory / "control.log", "a", encoding="utf-8") as stream:
        stream.write(message + "\n")


def _daemon(mode: str, pipe: Path, log: Path) -> int:
    _record_pid(os.getpid())
    (log / "env.json").write_text(json.dumps(dict(os.environ)), encoding="utf-8")
    _log(log, f"fake control daemon {os.getpid()} starting in mode {mode}")
    if mode == "late_pid_file":
        time.sleep(0.5)
    if mode != "no_pid_file":
        (pipe / PID_FILE).write_text(str(os.getpid()), encoding="utf-8")
    if mode == "die_before_ready":
        _log(log, "fake control daemon giving up before any server")
        return 1
    server: subprocess.Popen[bytes] | None = None
    active_since: float | None = None
    while True:
        if (pipe / "quit").exists() and mode != "ignore_quit":
            break
        if server is None and (pipe / "start").exists():
            server = subprocess.Popen(
                [sys.executable, "-I", __file__, "server"], start_new_session=mode == "escape", close_fds=True
            )
            _record_pid(server.pid)
            (pipe / "server.tmp").write_text(str(server.pid), encoding="utf-8")
            (pipe / "server.tmp").rename(pipe / "server.pid")
            with open(log / "server.log", "a", encoding="utf-8") as stream:
                stream.write(f"fake server {server.pid} started\n")
        if mode == "die_after_ready" and (pipe / "active").exists():
            active_since = active_since or time.monotonic()
            if time.monotonic() - active_since > 0.3:
                _log(log, "fake control daemon dying after ready")
                return 7
        if mode == "die_on_flag" and (pipe / "die").exists():
            _log(log, "fake control daemon dying on its flag")
            return 9
        time.sleep(0.05)
    if server is not None and mode != "escape":
        server.kill()
        server.wait()
    (pipe / "server.pid").unlink(missing_ok=True)
    (pipe / PID_FILE).unlink(missing_ok=True)
    _log(log, "fake control daemon quit")
    return 0


def _client(mode: str, pipe: Path) -> int:
    words = sys.stdin.readline().split()
    server = pipe / "server.pid"
    if mode == "hang_control" and words != ["quit"]:
        _record_pid(os.getpid())
        time.sleep(60)
    if words[:1] == [os.environ.get("FAKE_MPS_FAIL")]:
        print(f"fake: {words[0]} failed")
        return 1
    if words[:1] == ["start_server"]:
        if mode == "start_fails" or (mode == "start_fails_once" and not (pipe / "failed_once").exists()):
            (pipe / "failed_once").touch()
            print("fake: start_server failed once")
            return 1
        (pipe / "start").touch()
    elif words == ["get_server_list"]:
        if server.exists():
            print(server.read_text(encoding="utf-8"))
    elif words[:1] == ["get_server_status"] and len(words) == 2:
        if not server.exists() or server.read_text(encoding="utf-8") != words[1]:
            print("fake: no such server")
            return 1
        if (pipe / "active").exists():
            print("FAULT" if mode == "fault_after_ready" else "ACTIVE")
        elif (pipe / "queried").exists():
            (pipe / "active").touch()
            print("ACTIVE")
        else:
            (pipe / "queried").touch()
            print("INITIALIZING")
    elif words == ["quit"]:
        (pipe / "quit").touch()
    elif (words[:1] == ["get_client_list"] and len(words) == 2) or (
        words[:1] == ["terminate_client"] and len(words) == 3
    ):
        if not server.exists() or server.read_text(encoding="utf-8") != words[1]:
            print("fake: no such server")
            return 1
        terminated = Path(os.environ["CUDA_MPS_LOG_DIRECTORY"]) / "terminated"
        if words[0] == "terminate_client":
            how = os.environ.get("FAKE_MPS_TERMINATE", "ok")
            if how == "hang":
                _record_pid(os.getpid())
                time.sleep(60)
            elif how.startswith("slow:"):
                time.sleep(float(how.removeprefix("slow:")))
            if how == "fail":
                print("fake: terminate_client failed")
                return 1
            with open(terminated, "a", encoding="utf-8") as stream:
                stream.write(f"{words[2]}\n")
            return 1 if how == "lost" else 0
        ended = set(terminated.read_text(encoding="utf-8").split()) if terminated.exists() else set()
        registered = (pipe / "clients").read_text(encoding="utf-8").split() if (pipe / "clients").exists() else []
        for client in dict.fromkeys(registered):
            if client not in ended and _alive(int(client)):
                print(client)
    else:
        print(f"fake: unknown command {words!r}")
        return 1
    return 0


def main(argv: list[str]) -> int:
    """Run the daemon (``-f``), a client (no arguments) or a fake server (``server``).

    :param argv: The arguments after the script path.
    :return: The exit status.
    """

    if argv == ["server"]:
        signal.pause()
        return 0
    mode = os.environ.get("FAKE_MPS_MODE", "ok")
    pipe = Path(os.environ["CUDA_MPS_PIPE_DIRECTORY"])
    if argv == ["-f"]:
        return _daemon(mode, pipe, Path(os.environ["CUDA_MPS_LOG_DIRECTORY"]))
    if not argv:
        return _client(mode, pipe)
    print(f"fake: unsupported arguments {argv!r}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

"""Stdlib-only NVIDIA MPS helper: a GPU UUID probe and a per-GPU control-daemon keeper.

It is run by path, ``sys.executable -I <this file> MODE ...``, and never imports ``httk``.

``uuids ID [ID ...]``
    The caller sets ``CUDA_VISIBLE_DEVICES`` to the IDs in order and ``CUDA_MPS_PIPE_DIRECTORY`` to a directory
    that never exists, so the probe cannot attach to a daemon. Through ``libcuda.so.1`` it prints, one line per
    visible device in ordinal order, its full UUID ``GPU-xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx``, a space and its
    host NUMA id (``CU_DEVICE_ATTRIBUTE_HOST_NUMA_ID``; ``-1`` when the driver cannot tell), and exits 0.
    Exit 2: usage error or a ``MIG-`` ID (MIG devices are not shared). Exit 1: the library is missing, a driver
    call fails, or CUDA sees a different number of devices than IDs; the reason goes to stderr.

``keep CMD_FD TOOL GEN_DIR UUID``
    Owns one ``TOOL -f`` control daemon (``nvidia-cuda-mps-control``) for the GPU ``UUID``. ``CMD_FD`` is the
    read end of the caller's pipe: when every write end is closed (the caller closed it or died), and on
    SIGTERM, SIGINT or SIGHUP, the keeper shuts the daemon down. The caller creates ``GEN_DIR`` (fresh, 0700);
    the keeper creates ``GEN_DIR/pipe`` (``CUDA_MPS_PIPE_DIRECTORY``) and ``GEN_DIR/log``
    (``CUDA_MPS_LOG_DIRECTORY``; the daemon's own output goes to ``control.out`` there). The daemon gets the
    keeper's environment without any ``CUDA_MPS_*`` variable, plus ``CUDA_VISIBLE_DEVICES=UUID`` and the two
    directories, and leads a process group of its own. Once the daemon answers ``get_server_list``, the keeper
    asks it for a server (again after 5 s while none is listed), waits up to 60 s from the daemon's start for
    the server to be ``ACTIVE``, then checks it every 5 s. A stop request also interrupts a running control
    command.

    Status lines on stdout, one event per line, flushed at once (a gone reader is ignored); start ticks are
    ``/proc/<pid>/stat`` field 22, 0 if unreadable::

        daemon <pid> <start-ticks>             first, once the daemon was started
        ready <server-pid> <start-ticks>       the server is ACTIVE
        server <pid>|- <STATE>|NONE            the listed server or its state changed after ready (e.g. FAULT, a new pid)
        died <returncode>                      the daemon exited on its own after ready; ``stopped`` follows
        failed tool <reason>                   the tool cannot be executed; nothing follows, GEN_DIR is removed
        failed setup <reason>                  the pipe/log directories cannot be created; nothing follows
        failed exited <rc> | control.log: <tail> | server.log: <tail>
        failed deadline <what> | control.log: <tail> | server.log: <tail>
                                               not ready (daemon exited, or 60 s passed); ``stopped`` follows
        stopped clean                          shutdown complete, the last server is gone, GEN_DIR is removed
        stopped server-alive <pid>             shutdown complete but the last server survives; GEN_DIR is kept

    A tail is the last 5 lines of that log, joined by `` / ``. A deadline names what was missing at the end:
    ``no ACTIVE server`` (the server was listed and its state answered), ``no server: start_server keeps exiting
    <rc>`` (no server was listed and the last ``start_server`` exited nonzero), or ``no answer to get_server_list``
    or ``no answer to get_server_status <pid>`` (that command failed or timed out). Every run that started the daemon ends with
    exactly one ``stopped`` line. Shutdown sends ``quit`` (at most 5 s), waits up to 5 s for the daemon to exit,
    SIGKILLs the daemon's process group and allows the last server to be gone, all within 14 s. Exit status: 0
    requested stop (EOF or signal, also before ready), 3 failure or ``died``, 4 tool unusable, 2 usage error
    (stderr only, no status line).
"""

import ctypes
import os
import selectors
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path
from types import FrameType

#: Seconds from the daemon's start until its server must be ``ACTIVE``.
_READY_SECONDS = 60.0
#: Seconds between readiness polls, and the longest a wait goes without checking the stop conditions.
_POLL_SECONDS = 0.2
#: Seconds between server checks after ready.
_MONITOR_SECONDS = 5.0
#: Seconds the shutdown allows for ``quit``, for the daemon to exit, and for the last server to be gone.
_STOP_SECONDS = 5.0
#: Seconds the whole shutdown takes at most (the manager waits a little longer for its keepers).
_SHUTDOWN_SECONDS = 14.0
#: Seconds after a successful ``start_server`` before it is asked again while no server is listed.
_RESTART_SECONDS = 5.0
_STATES = ("ACTIVE", "INITIALIZING", "FAULT")
#: ``CU_DEVICE_ATTRIBUTE_HOST_NUMA_ID``: the host NUMA node closest to a device (131, ``NUMA_ID``, is the node
#: of the device's own memory on e.g. Grace Hopper).
_HOST_NUMA_ID = 134
_USAGE = "usage: _mps_helper.py uuids ID [ID ...] | keep CMD_FD TOOL GEN_DIR UUID"


def format_uuid(raw: bytes) -> str:
    """Format a 16-byte CUDA device UUID the way ``nvidia-smi -L`` and ``CUDA_VISIBLE_DEVICES`` spell it.

    :param raw: the 16 UUID bytes.
    :return: ``GPU-xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`` in lowercase hex.
    :raises ValueError: when *raw* is not 16 bytes long.
    """

    if len(raw) != 16:
        raise ValueError(f"a CUDA UUID has 16 bytes, not {len(raw)}")
    h = raw.hex()
    return f"GPU-{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:]}"


class _CUuuid(ctypes.Structure):
    _fields_ = [("bytes", ctypes.c_ubyte * 16)]


def _check(name: str, result: int) -> None:
    if result != 0:
        raise RuntimeError(f"{name} failed with CUDA error {result}")


def _uuids(ids: list[str]) -> int:
    mig = [device for device in ids if device.startswith("MIG-")]
    if mig:
        print(f"MIG devices cannot be shared through MPS: {', '.join(mig)}", file=sys.stderr)
        return 2
    try:
        lib = ctypes.CDLL("libcuda.so.1")
    except OSError as error:
        print(f"cannot load the CUDA driver library libcuda.so.1: {error}", file=sys.stderr)
        return 1
    try:
        get_uuid_name = "cuDeviceGetUuid_v2" if hasattr(lib, "cuDeviceGetUuid_v2") else "cuDeviceGetUuid"
        init, get_count, get_device, get_uuid = (
            lib.cuInit,
            lib.cuDeviceGetCount,
            lib.cuDeviceGet,
            getattr(lib, get_uuid_name),
        )
        init.argtypes, init.restype = [ctypes.c_uint], ctypes.c_int
        get_count.argtypes, get_count.restype = [ctypes.POINTER(ctypes.c_int)], ctypes.c_int
        get_device.argtypes, get_device.restype = [ctypes.POINTER(ctypes.c_int), ctypes.c_int], ctypes.c_int
        get_uuid.argtypes, get_uuid.restype = [ctypes.POINTER(_CUuuid), ctypes.c_int], ctypes.c_int
        # Optional: a driver without it, or failing the call, gives -1 (an unknown host NUMA id).
        get_attribute = getattr(lib, "cuDeviceGetAttribute", None)
        if get_attribute is not None:
            get_attribute.argtypes = [ctypes.POINTER(ctypes.c_int), ctypes.c_int, ctypes.c_int]
            get_attribute.restype = ctypes.c_int
        _check("cuInit", init(0))
        count = ctypes.c_int()
        _check("cuDeviceGetCount", get_count(ctypes.byref(count)))
        if count.value != len(ids):
            raise RuntimeError(f"CUDA sees {count.value} devices for {len(ids)} ids")
        lines: list[str] = []
        for ordinal in range(count.value):
            device, uuid = ctypes.c_int(), _CUuuid()
            _check("cuDeviceGet", get_device(ctypes.byref(device), ordinal))
            _check(get_uuid_name, get_uuid(ctypes.byref(uuid), device.value))
            numa = ctypes.c_int(-1)
            if get_attribute is None or get_attribute(ctypes.byref(numa), _HOST_NUMA_ID, device.value) != 0:
                numa.value = -1
            lines.append(f"{format_uuid(bytes(uuid.bytes))} {numa.value}")
    except (AttributeError, RuntimeError) as error:
        print(error, file=sys.stderr)
        return 1
    print("\n".join(lines))
    return 0


def _status(line: str) -> None:
    # One unbuffered write per line. The reader (the manager) may be gone (BrokenPipeError) or stdout unusable;
    # neither may keep the keeper from shutting the daemon down.
    data = (line + "\n").encode("utf-8", errors="replace")
    try:
        while data:
            data = data[os.write(1, data) :]
    except OSError:
        pass


def _start_ticks(pid: int) -> tuple[str, int] | None:
    # (state, start ticks) from /proc/<pid>/stat; the command name in field 2 may contain spaces and parentheses.
    try:
        data = (Path("/proc") / str(pid) / "stat").read_bytes()
        fields = data[data.rindex(b")") + 2 :].split()
        return fields[0].decode("ascii", errors="replace"), int(fields[19])
    except (OSError, ValueError, IndexError):
        return None


def _tail(path: Path) -> str:
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return ""
    return " / ".join(lines[-5:])


def _first_pid(output: str) -> int | None:
    for word in output.split():
        if word.isdigit():
            return int(word)
    return None


def _state(output: str) -> str:
    words = output.split()
    return next((word for word in words if word in _STATES), words[-1] if words else "UNKNOWN")


class _Keeper:
    """One control daemon's lifetime: start, readiness, monitoring and shutdown."""

    def __init__(self, cmd_fd: int, tool: str, gen: Path, uuid: str) -> None:
        self.cmd_fd = cmd_fd
        self.tool = tool
        self.gen = gen
        self.environment = {key: value for key, value in os.environ.items() if not key.startswith("CUDA_MPS_")}
        self.environment.update(
            CUDA_VISIBLE_DEVICES=uuid,
            CUDA_MPS_PIPE_DIRECTORY=str(gen / "pipe"),
            CUDA_MPS_LOG_DIRECTORY=str(gen / "log"),
        )
        self.selector = selectors.DefaultSelector()
        self.selector.register(cmd_fd, selectors.EVENT_READ)
        #: EOF on the command pipe or a signal: a requested stop.
        self.stop = False
        self.daemon: subprocess.Popen[bytes] | None = None
        #: The last server seen, as (pid, start ticks).
        self.server: tuple[int, int] | None = None
        #: The control command that failed in the last server check, ``None`` when it was answered.
        self.failing: str | None = "get_server_list"
        self.finished = False

    def _signal(self, signum: int, frame: FrameType | None) -> None:
        self.stop = True

    def control(self, command: str, timeout: float, *, interruptible: bool = True) -> tuple[int, str] | None:
        """Run one control command; ``None`` when it timed out or, *interruptible*, a stop was requested meanwhile
        (the client is killed then). A nonzero or failed run is a result, not an error."""

        try:
            # A group of its own: a stop kills the client with whatever it started, which may hold its stdout.
            client = subprocess.Popen(
                [self.tool],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                errors="replace",
                env=self.environment,
                cwd="/",
                close_fds=True,
                start_new_session=True,
            )
        except OSError as error:
            return -1, str(error)
        end = time.monotonic() + timeout
        given: str | None = command + "\n"
        while True:
            try:
                output, _ = client.communicate(given, timeout=max(0.0, min(_POLL_SECONDS, end - time.monotonic())))
                return client.returncode, output
            except subprocess.TimeoutExpired:
                # A retried communicate must not send the input again.
                given = None
            if time.monotonic() >= end or (interruptible and self._stop_requested()):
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

    def _stop_requested(self) -> bool:
        # Whether a stop was requested (signal, or EOF on the command pipe), without waiting.
        if not self.stop and self.selector.select(0):
            try:
                data = os.read(self.cmd_fd, 4096)
            except OSError:
                data = b""
            if not data:
                self.stop = True
        return self.stop

    def _exit_status(self) -> int | None:
        # The daemon's exit status, or None while it runs. It is not reaped here, so its group id stays
        # reserved for the killpg of the shutdown.
        assert self.daemon is not None
        if self.daemon.returncode is not None:
            return self.daemon.returncode
        try:
            info = os.waitid(os.P_PID, self.daemon.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
        except ChildProcessError:
            return self.daemon.wait()
        if info is None or info.si_pid == 0:
            return None
        return -info.si_status if info.si_code in (os.CLD_KILLED, os.CLD_DUMPED) else info.si_status

    def wait(self, seconds: float) -> bool:
        """Wait up to *seconds*; ``True`` at once when a stop is requested or the daemon exited."""

        end = time.monotonic() + seconds
        while not (self.stop or self._exit_status() is not None):
            left = end - time.monotonic()
            if left <= 0:
                return False
            if self.selector.select(min(left, _POLL_SECONDS)):
                try:
                    data = os.read(self.cmd_fd, 4096)
                except OSError:
                    data = b""
                if not data:
                    self.stop = True
        return True

    def _note_server(self, pid: int) -> None:
        if self.server is None or self.server[0] != pid:
            stat = _start_ticks(pid)
            self.server = (pid, 0 if stat is None else stat[1])

    def _server_state(self) -> tuple[int | None, str] | None:
        # (listed pid or None, its state or NONE); None when the daemon did not answer this round.
        self.failing = "get_server_list"
        listed = self.control(self.failing, 5)
        if listed is None or listed[0] != 0:
            return None
        self.failing = None
        pid = _first_pid(listed[1])
        if pid is None:
            return None, "NONE"
        self._note_server(pid)
        self.failing = f"get_server_status {pid}"
        status = self.control(self.failing, 5)
        if status is None or status[0] != 0:
            return None
        self.failing = None
        return pid, _state(status[1])

    def _ready(self) -> str | None:
        # None once a server is ACTIVE; otherwise why not (the caller checks self.stop first). The daemon is up
        # once get_server_list exits 0; a start_server that exited 0 is given time before it is asked again.
        deadline = time.monotonic() + _READY_SECONDS
        asked = -float("inf")
        # The status of the last start_server while no server was listed, when it was nonzero.
        refused: int | None = None
        while True:
            if self.wait(0):
                return f"exited {self._exit_status()}"
            if time.monotonic() >= deadline:
                what = "no ACTIVE server" if self.failing is None else f"no answer to {self.failing}"
                if self.failing is None and refused is not None:
                    what = f"no server: start_server keeps exiting {refused}"
                return f"deadline {what} after {_READY_SECONDS:g} s"
            current = self._server_state()
            if current is not None and current[0] is not None:
                refused = None
            if current is not None and current[0] is None and time.monotonic() - asked >= _RESTART_SECONDS:
                started = self.control(f"start_server -uid {os.getuid()}", 10)
                if started is not None:
                    refused = started[0] or None
                if started is not None and started[0] == 0:
                    asked = time.monotonic()
            elif current is not None and current[1] == "ACTIVE":
                return None
            self.wait(_POLL_SECONDS)

    def _shutdown(self) -> None:
        # Idempotent: ends the daemon, its process group and (normally) its server, then writes the one stopped
        # line; all within _SHUTDOWN_SECONDS.
        daemon = self.daemon
        if daemon is None or self.finished:
            return
        self.finished = True
        limit = time.monotonic() + _SHUTDOWN_SECONDS
        if self._exit_status() is None:
            self.control("quit", _STOP_SECONDS, interruptible=False)
            end = min(time.monotonic() + _STOP_SECONDS, limit)
            while self._exit_status() is None and time.monotonic() < end:
                time.sleep(_POLL_SECONDS / 4)
        try:
            os.killpg(daemon.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            daemon.wait(max(0.1, min(_STOP_SECONDS, limit - time.monotonic())))
        except subprocess.TimeoutExpired:
            pass
        end = min(time.monotonic() + _STOP_SECONDS, limit)
        while not self._server_gone() and time.monotonic() < end:
            time.sleep(_POLL_SECONDS / 2)
        if self._server_gone():
            _status("stopped clean")
            shutil.rmtree(self.gen, ignore_errors=True)
        else:
            assert self.server is not None
            _status(f"stopped server-alive {self.server[0]}")

    def _server_gone(self) -> bool:
        # The last server is gone when its pid is absent, reused (other start ticks), or a zombie.
        if self.server is None:
            return True
        stat = _start_ticks(self.server[0])
        return stat is None or stat[1] != self.server[1] or stat[0] in ("Z", "X")

    def run(self) -> int:
        """Start, supervise and stop the daemon, reporting on stdout.

        :return: the exit status (module docstring).
        """

        for signum in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            signal.signal(signum, self._signal)
        # An inherited SIG_IGN would let the kernel reap the daemon and its control clients behind our back.
        signal.signal(signal.SIGCHLD, signal.SIG_DFL)
        log = self.gen / "log"
        try:
            (self.gen / "pipe").mkdir(0o700)
            log.mkdir(0o700)
            output = (log / "control.out").open("ab")
        except OSError as error:
            _status(f"failed setup {error}")
            shutil.rmtree(self.gen, ignore_errors=True)
            return 3
        try:
            with output:
                self.daemon = subprocess.Popen(
                    [self.tool, "-f"],
                    env=self.environment,
                    cwd="/",
                    stdin=subprocess.DEVNULL,
                    stdout=output,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                    close_fds=True,
                )
        except OSError as error:
            _status(f"failed tool {error}")
            shutil.rmtree(self.gen, ignore_errors=True)
            return 4
        stat = _start_ticks(self.daemon.pid)
        _status(f"daemon {self.daemon.pid} {0 if stat is None else stat[1]}")
        try:
            failure = self._ready()
            if self.stop:
                return 0
            if failure is not None:
                tails = f"control.log: {_tail(log / 'control.log')} | server.log: {_tail(log / 'server.log')}"
                _status(f"failed {failure} | {tails}")
                return 3
            assert self.server is not None
            _status(f"ready {self.server[0]} {self.server[1]}")
            last: tuple[int | None, str] = (self.server[0], "ACTIVE")
            while not self.wait(_MONITOR_SECONDS):
                current = self._server_state()
                if current is not None and current != last:
                    last = current
                    _status(f"server {'-' if current[0] is None else current[0]} {current[1]}")
            if self.stop:
                return 0
            _status(f"died {self._exit_status()}")
            return 3
        finally:
            self._shutdown()


def main(argv: list[str]) -> int:
    """Run one helper mode (see the module docstring).

    :param argv: the arguments after the script path.
    :return: the exit status.
    """

    if len(argv) >= 2 and argv[0] == "uuids":
        return _uuids(argv[1:])
    if len(argv) == 5 and argv[0] == "keep" and argv[4].startswith("GPU-") and argv[2]:
        try:
            keeper = _Keeper(int(argv[1]), argv[2], Path(argv[3]), argv[4])
        except (ValueError, OSError):
            print(f"keep: CMD_FD {argv[1]!r} is not a readable pipe", file=sys.stderr)
            return 2
        return keeper.run()
    print(_USAGE, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

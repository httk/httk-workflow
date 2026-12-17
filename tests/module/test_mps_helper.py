"""The stdlib MPS helper: the UUID probe in-process and the daemon keeper against a fake control program."""

import ctypes
import json
import os
import select
import signal
import subprocess
import sys
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from conftest import time_limit
from fake_mps_control import write_tool
from httk.workflow import _mps_helper

HELPER = Path(_mps_helper.__file__)
UUID = "GPU-00112233-4455-6677-8899-aabbccddeeff"
FAKE_MARK = "fake_mps_control"


@dataclass
class Keeper:
    """One keeper run as the manager drives it: the command pipe's write end and a line reader on its status."""

    process: subprocess.Popen[bytes]
    write_fd: int | None
    gen: Path
    buffer: bytes = b""
    lines: list[str] = field(default_factory=list)

    def line(self, timeout: float = 15.0) -> str:
        """Return the next status line, failing after *timeout* seconds."""

        assert self.process.stdout is not None
        end = time.monotonic() + timeout
        while b"\n" not in self.buffer:
            left = end - time.monotonic()
            assert left > 0, f"no status line within {timeout} s; so far {self.lines}"
            if select.select([self.process.stdout], [], [], left)[0]:
                chunk = os.read(self.process.stdout.fileno(), 4096)
                assert chunk, f"status pipe closed; so far {self.lines}"
                self.buffer += chunk
        line, self.buffer = self.buffer.split(b"\n", 1)
        self.lines.append(line.decode())
        return self.lines[-1]

    def close(self) -> None:
        """Close the command pipe, as a manager stopping the daemon does."""

        if self.write_fd is not None:
            os.close(self.write_fd)
            self.write_fd = None

    def finish(self, timeout: float = 20.0) -> tuple[int, list[str]]:
        """Wait for the keeper to exit and return its status with every remaining status line."""

        assert self.process.stdout is not None
        returncode = self.process.wait(timeout)
        rest = (self.buffer + self.process.stdout.read()).decode().splitlines()
        self.buffer = b""
        self.lines.extend(rest)
        return returncode, rest


@dataclass
class Bench:
    """A fake control tool, a fresh generation directory and the processes to clean up."""

    tmp_path: Path
    tool: Path
    pids: Path
    keepers: list[Keeper] = field(default_factory=list)

    def start(self, mode: str = "ok", *, tool: Path | None = None, ignore_sigchld: bool = False) -> Keeper:
        gen = self.tmp_path / f"g{len(self.keepers)}"
        gen.mkdir(mode=0o700)
        read_fd, write_fd = os.pipe()
        environment = dict(os.environ)
        environment.update(
            FAKE_MPS_MODE=mode,
            FAKE_MPS_PIDS=str(self.pids),
            CUDA_MPS_ACTIVE_THREAD_PERCENTAGE="25",
            CUDA_MPS_PIPE_DIRECTORY="/nonexistent/stray",
        )
        try:
            process = subprocess.Popen(
                # An ignored SIGCHLD is inherited across exec.
                [*(["sh", "-c", 'trap "" CHLD; exec "$@"', "sh"] if ignore_sigchld else [])]
                + [sys.executable, "-I", str(HELPER), "keep", str(read_fd), str(tool or self.tool), str(gen), UUID],
                pass_fds=(read_fd,),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                env=environment,
                cwd="/",
                start_new_session=True,
            )
        finally:
            os.close(read_fd)
        keeper = Keeper(process, write_fd, gen)
        self.keepers.append(keeper)
        return keeper

    def spawned(self) -> list[int]:
        """Every pid the fake tool spawned (daemons and servers)."""

        return [int(word) for word in self.pids.read_text().split()] if self.pids.exists() else []


def _alive(pid: int) -> bool:
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
        cmdline = Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        return False
    return stat[stat.rindex(")") + 2] not in "ZX" and FAKE_MARK.encode() in cmdline


def _eventually_gone(pids: list[int], seconds: float = 5.0) -> bool:
    end = time.monotonic() + seconds
    while any(_alive(pid) for pid in pids):
        if time.monotonic() > end:
            return False
        time.sleep(0.05)
    return True


@pytest.fixture
def bench(tmp_path: Path) -> Iterator[Bench]:
    rig = Bench(tmp_path, write_tool(tmp_path / "nvidia-cuda-mps-control"), tmp_path / "pids")
    try:
        yield rig
    finally:
        for keeper in rig.keepers:
            keeper.close()
            if keeper.process.poll() is None:
                os.killpg(keeper.process.pid, signal.SIGKILL)
            keeper.process.wait()
            assert keeper.process.stdout is not None
            keeper.process.stdout.close()
        for pid in rig.spawned():
            if _alive(pid):
                os.kill(pid, signal.SIGKILL)


def _daemon(keeper: Keeper) -> int:
    words = keeper.line().split()
    assert words[0] == "daemon" and len(words) == 3 and int(words[2]) > 0, keeper.lines
    return int(words[1])


def _ready(keeper: Keeper) -> int:
    _daemon(keeper)
    words = keeper.line().split()
    assert words[0] == "ready" and len(words) == 3, keeper.lines
    assert int(words[2]) > 0
    return int(words[1])


def test_keeper_ok_round_trip_cleans_everything(bench: Bench) -> None:
    keeper = bench.start()
    server = _ready(keeper)
    pipe, log = keeper.gen / "pipe", keeper.gen / "log"
    assert (pipe.stat().st_mode & 0o777, log.stat().st_mode & 0o777) == (0o700, 0o700)
    environment = json.loads((log / "env.json").read_text())
    assert environment["CUDA_VISIBLE_DEVICES"] == UUID
    assert environment["CUDA_MPS_PIPE_DIRECTORY"] == str(pipe)
    assert environment["CUDA_MPS_LOG_DIRECTORY"] == str(log)
    assert {key for key in environment if key.startswith("CUDA_MPS_")} == {
        "CUDA_MPS_PIPE_DIRECTORY",
        "CUDA_MPS_LOG_DIRECTORY",
    }
    assert server in bench.spawned() and _alive(server)
    keeper.close()
    assert keeper.finish() == (0, ["stopped clean"])
    assert not keeper.gen.exists()
    assert _eventually_gone(bench.spawned())


def test_keeper_retries_a_failed_start_server(bench: Bench) -> None:
    keeper = bench.start("start_fails_once")
    _ready(keeper)
    assert (keeper.gen / "pipe" / "failed_once").exists()
    keeper.close()
    assert keeper.finish() == (0, ["stopped clean"])


@pytest.mark.parametrize("mode", ["late_pid_file", "no_pid_file"])
def test_keeper_needs_no_pid_file(bench: Bench, mode: str) -> None:
    keeper = bench.start(mode)
    _ready(keeper)
    keeper.close()
    assert keeper.finish() == (0, ["stopped clean"])


def test_keeper_reports_a_daemon_dying_before_ready(bench: Bench) -> None:
    keeper = bench.start("die_before_ready")
    returncode, lines = keeper.finish()
    assert returncode == 3
    assert len(lines) == 3 and lines[0].startswith("daemon ") and lines[2] == "stopped clean", lines
    assert lines[1].startswith("failed exited 1 | control.log: fake control daemon")
    assert "giving up before any server | server.log: " in lines[1]
    assert not keeper.gen.exists()


def test_keeper_reports_a_daemon_dying_after_ready(bench: Bench) -> None:
    keeper = bench.start("die_after_ready")
    _ready(keeper)
    assert keeper.finish() == (3, ["died 7", "stopped clean"])
    assert _eventually_gone(bench.spawned())


def test_keeper_resets_an_inherited_ignored_sigchld(bench: Bench) -> None:
    # Ignored, the daemon would be reaped by the kernel and its status lost (reported as 0).
    keeper = bench.start("die_after_ready", ignore_sigchld=True)
    _ready(keeper)
    assert keeper.finish() == (3, ["died 7", "stopped clean"])
    assert _eventually_gone(bench.spawned())


def test_keeper_reports_a_server_fault(bench: Bench) -> None:
    keeper = bench.start("fault_after_ready")
    server = _ready(keeper)
    assert keeper.line(10) == f"server {server} FAULT"
    keeper.close()
    assert keeper.finish() == (0, ["stopped clean"])


def test_keeper_kills_a_daemon_ignoring_quit(bench: Bench) -> None:
    keeper = bench.start("ignore_quit")
    _ready(keeper)
    keeper.close()
    assert keeper.finish() == (0, ["stopped clean"])
    assert not keeper.gen.exists()
    assert _eventually_gone(bench.spawned())


def test_keeper_reports_an_escaped_server(bench: Bench) -> None:
    keeper = bench.start("escape")
    server = _ready(keeper)
    keeper.close()
    assert keeper.finish() == (0, [f"stopped server-alive {server}"])
    assert keeper.gen.is_dir()
    assert _alive(server)
    os.kill(server, signal.SIGKILL)


def test_keeper_stops_when_the_manager_dies(bench: Bench) -> None:
    keeper = bench.start()
    _ready(keeper)
    assert keeper.write_fd is not None
    holder = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"], pass_fds=(keeper.write_fd,))
    try:
        keeper.close()
        assert keeper.process.poll() is None
        time.sleep(0.5)
        assert keeper.process.poll() is None, "the holder keeps the command pipe open"
    finally:
        holder.kill()
        holder.wait()
    assert keeper.finish() == (0, ["stopped clean"])
    assert _eventually_gone(bench.spawned())


def test_keeper_stops_on_sigterm(bench: Bench) -> None:
    keeper = bench.start()
    _ready(keeper)
    keeper.process.send_signal(signal.SIGTERM)
    assert keeper.finish() == (0, ["stopped clean"])
    assert _eventually_gone(bench.spawned())


def test_keeper_stops_before_ready_without_failure(bench: Bench) -> None:
    keeper = bench.start("late_pid_file")
    keeper.close()
    returncode, lines = keeper.finish()
    assert (returncode, lines[-1:]) == (0, ["stopped clean"]) and len(lines) <= 2
    assert _eventually_gone(bench.spawned())


@pytest.mark.parametrize("replace", [True, False])
def test_a_stop_interrupts_a_hanging_control_command(bench: Bench, replace: bool) -> None:
    # A wrapper that does not exec leaves the hanging stand-in holding the client's stdout after the wrapper dies.
    (bench.tmp_path / "wrapped").mkdir()
    tool = write_tool(bench.tmp_path / "wrapped" / "nvidia-cuda-mps-control", replace=replace)
    keeper = bench.start("hang_control", tool=tool)
    daemon = _daemon(keeper)
    # The keeper's get_server_list hangs (its own timeout is 5 s); the stop kills that client's group at once.
    deadline = time.monotonic() + 10
    while len(bench.spawned()) < 2:
        assert time.monotonic() < deadline, "no control command hung"
        time.sleep(0.05)
    keeper.close()
    started = time.monotonic()
    assert keeper.finish() == (0, ["stopped clean"])
    assert time.monotonic() - started < time_limit(4.0, ceiling=5.0)
    assert _eventually_gone(bench.spawned()) and not _alive(daemon)


def test_keeper_reports_an_unusable_tool(bench: Bench) -> None:
    tool = bench.tmp_path / "not-executable"
    tool.write_text("#!/bin/sh\n", encoding="utf-8")
    keeper = bench.start(tool=tool)
    returncode, lines = keeper.finish()
    assert returncode == 4
    assert len(lines) == 1 and lines[0].startswith("failed tool ") and "Permission denied" in lines[0]
    assert not keeper.gen.exists()


def test_keeper_refuses_bad_arguments() -> None:
    def run(*argv: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-I", str(HELPER), *argv], capture_output=True, text=True, check=False, timeout=10
        )

    for argv in (("keep", "99", "tool", "/nonexistent", UUID), ("keep", "0", "tool", "/x", "0"), ("nothing",)):
        result = run(*argv)
        assert (result.returncode, result.stdout) == (2, ""), argv
        assert result.stderr


def test_helper_runs_by_path_with_stdlib_only() -> None:
    environment = {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}
    result = subprocess.run(
        [sys.executable, "-I", str(HELPER), "uuids", "MIG-x"],
        capture_output=True,
        text=True,
        env=environment,
        cwd="/",
        check=False,
        timeout=10,
    )
    assert result.returncode == 2
    assert "MIG-x" in result.stderr


def test_format_uuid() -> None:
    assert _mps_helper.format_uuid(bytes.fromhex("00112233445566778899aabbccddeeff")) == UUID
    with pytest.raises(ValueError):
        _mps_helper.format_uuid(b"\0" * 15)


def _fake_cuda(
    count: int, *, failing: str | None = None, legacy: bool = False, attribute: bool = True
) -> SimpleNamespace:
    """A stand-in for ``ctypes.CDLL("libcuda.so.1")`` whose calls fill the byref arguments; device *n* has the host
    NUMA id ``2 n + 5`` unless ``cuDeviceGetAttribute`` is missing (*attribute*) or failing."""

    def call(name: str, fill: Any = None) -> Any:
        def function(*args: Any) -> int:
            # A failing call may still write its result argument.
            if fill is not None:
                fill(*args)
            return 999 if name == failing else 0

        return function

    def set_count(pointer: Any) -> None:
        pointer._obj.value = count

    def set_device(pointer: Any, ordinal: int) -> None:
        pointer._obj.value = ordinal

    def set_uuid(pointer: Any, device: int) -> None:
        pointer._obj.bytes[:] = list(range(device * 16, device * 16 + 16))

    library = SimpleNamespace(
        cuInit=call("cuInit"),
        cuDeviceGetCount=call("cuDeviceGetCount", set_count),
        cuDeviceGet=call("cuDeviceGet", set_device),
    )

    def set_attribute(pointer: Any, attribute: int, device: int) -> None:
        assert attribute == 134
        pointer._obj.value = 2 * device + 5

    setattr(library, "cuDeviceGetUuid" if legacy else "cuDeviceGetUuid_v2", call("uuid", set_uuid))
    if attribute:
        library.cuDeviceGetAttribute = call("attribute", set_attribute)
    return library


@pytest.mark.parametrize(
    ("library", "numa"),
    [
        (_fake_cuda(2), ("5", "7")),
        (_fake_cuda(2, legacy=True), ("5", "7")),
        (_fake_cuda(2, attribute=False), ("-1", "-1")),
        (_fake_cuda(2, failing="attribute"), ("-1", "-1")),
    ],
)
def test_uuids_prints_one_uuid_and_host_numa_id_per_device(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], library: SimpleNamespace, numa: tuple[str, str]
) -> None:
    monkeypatch.setattr(ctypes, "CDLL", lambda name: library)
    assert _mps_helper.main(["uuids", "0", "1"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        f"GPU-00010203-0405-0607-0809-0a0b0c0d0e0f {numa[0]}",
        f"GPU-10111213-1415-1617-1819-1a1b1c1d1e1f {numa[1]}",
    ]
    if hasattr(library, "cuDeviceGetAttribute"):
        assert library.cuDeviceGetAttribute.argtypes == [ctypes.POINTER(ctypes.c_int), ctypes.c_int, ctypes.c_int]


@pytest.mark.parametrize(
    ("library", "message"),
    [
        (_fake_cuda(1), "CUDA sees 1 devices for 2 ids"),
        (_fake_cuda(2, failing="cuInit"), "cuInit failed with CUDA error 999"),
        (_fake_cuda(2, failing="uuid"), "cuDeviceGetUuid_v2 failed with CUDA error 999"),
    ],
)
def test_uuids_failures(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], library: SimpleNamespace, message: str
) -> None:
    monkeypatch.setattr(ctypes, "CDLL", lambda name: library)
    assert _mps_helper.main(["uuids", "0", "1"]) == 1
    captured = capsys.readouterr()
    assert (captured.out, captured.err.strip()) == ("", message)


def test_uuids_without_the_driver_library(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    def missing(name: str) -> None:
        raise OSError(f"{name}: cannot open shared object file")

    monkeypatch.setattr(ctypes, "CDLL", missing)
    assert _mps_helper.main(["uuids", "0"]) == 1
    assert "cannot load the CUDA driver library libcuda.so.1" in capsys.readouterr().err


def test_uuids_refuses_mig_devices(capsys: pytest.CaptureFixture[str]) -> None:
    assert _mps_helper.main(["uuids", "GPU-1", "MIG-2"]) == 2
    assert "MIG-2" in capsys.readouterr().err

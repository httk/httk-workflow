"""MPS daemons of a GPU-sharing manager, end to end: start, client environment, failures, quarantine and stops.

No GPU is needed: the MPS control program is the stand-in of ``fake_mps_control`` and the UUID resolution is
replaced; the keeper (``_mps_helper.py``) is the real one.
"""

import argparse
import json
import logging
import os
import signal
import subprocess
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any, ClassVar

import pytest
from httk.core.cli import CLIContext
from test_binding import HOST, _Campaign
from test_gpu_sharing_manager import UUIDS, kill_fakes

from conftest import time_limit
from fake_mps_control import write_tool
from httk.workflow import TaskManager, _manager_scheduling, _mps
from httk.workflow._allocation import Allocation, probe_allocation
from httk.workflow._logging import reset_logging
from httk.workflow.scheduling import SchedulingAlgorithm, SchedulingInterface, StartResult
from httk.workflow.scheduling_algorithms import AgingScheduling
from httk.workflow.workflow_cli import command
from httk.workflow.workflow_cli._manager import _gpu_health_blocked, _setting_override
from v3_helpers import find, job_mapping, submit_mapping

_SEEN = """
names = ("CUDA_VISIBLE_DEVICES", "CUDA_MPS_PIPE_DIRECTORY", "CUDA_MPS_LOG_DIRECTORY",
         "CUDA_MPS_ACTIVE_THREAD_PERCENTAGE", "HTTK_WORKFLOW_LAUNCH")
seen = {"env": {name: os.environ.get(name) for name in names}, "binding": context.get("binding")}
seen["file"] = json.loads(Path(seen["binding"]["file"]).read_text())
# Renamed into place: the test reads it as soon as it exists.
Path(os.environ["HTTK_WORKFLOW_WORKDIR"], "seen.tmp").write_text(json.dumps(seen))
os.replace(Path(os.environ["HTTK_WORKFLOW_WORKDIR"], "seen.tmp"), Path(os.environ["HTTK_WORKFLOW_WORKDIR"], "seen.json"))
go = Path(os.environ["HTTK_WORKFLOW_WORKDIR"], "go")
while not go.exists():
    time.sleep(0.02)
publish("succeed")
"""
_MPS_NAMES = ("CUDA_MPS_PIPE_DIRECTORY", "CUDA_MPS_LOG_DIRECTORY", "CUDA_MPS_ACTIVE_THREAD_PERCENTAGE")


class _Shares(_Campaign):
    body = _SEEN


class _Recording(SchedulingAlgorithm):
    """Start every ready job that fits now, like greedy, and keep each start's result."""

    name: ClassVar[str] = "recording"

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self.results: list[StartResult] = []

    def schedule(self, interface: SchedulingInterface) -> None:
        for job in interface.ready_jobs():
            if interface.fits(job):
                self.results.append(interface.start(job))


@pytest.fixture
def pids(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """Announce GPUs 0 and 1, put the stand-in control program on ``PATH`` and resolve the ids to :data:`UUIDS`."""

    directory = tmp_path / "bin"
    directory.mkdir()
    write_tool(directory / _mps.MPS_CONTROL)
    recorded = tmp_path / "fake-mps-pids"
    monkeypatch.setenv("PATH", f"{directory}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("FAKE_MPS_PIDS", str(recorded))
    monkeypatch.setenv("FAKE_MPS_MODE", "ok")
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0,1")
    monkeypatch.setattr(_mps, "_resolve_gpu_uuids", lambda ids: {gpu: (UUIDS[gpu], -1) for gpu in ids})
    yield recorded
    kill_fakes(recorded)


def _manager(
    campaign: _Campaign, kind: str = "host", *, sharing: str | None = "mps", workers: int = 4, **options: Any
) -> TaskManager:
    # This host as the probe sees it with the announced GPUs, with 4 processor slots.
    probed = probe_allocation("host", os.environ)
    assert probed is not None
    allocation = Allocation(kind, None, (replace(probed.nodes[0], procs=4),), {})
    if sharing is not None:
        campaign.workspace.set_setting("manager.gpu_sharing", sharing)
    return TaskManager(
        campaign.workspace,
        resources=allocation.capacity(),
        allocation=allocation,
        maximum_workers=workers,
        heartbeat_interval=0.01,
        **options,
    )


def _until(manager: TaskManager, done: Callable[[], bool], what: str, seconds: float = 12.0) -> None:
    deadline = time.monotonic() + seconds
    while not done():
        assert time.monotonic() < deadline, f"{what} did not happen within {seconds} s"
        manager.tick()
        time.sleep(0.02)


def _daemons(manager: TaskManager) -> _mps.MpsDaemons:
    assert manager._mps is not None
    return manager._mps


def _state(campaign: _Campaign, tag: str) -> dict[str, Any]:
    path = find(campaign.workspace, campaign.jobs[tag]).path / "state.json"
    return json.loads(path.read_text()) if path.exists() else {}


def _alive(pid: int) -> bool:
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return False
    return stat[stat.rindex(")") + 2] not in "ZX"


def _fakes_gone(recorded: Path, seconds: float = 5.0) -> bool:
    spawned = [int(word) for word in recorded.read_text().split()] if recorded.exists() else []
    deadline = time.monotonic() + seconds
    while any(_alive(pid) for pid in spawned):
        if time.monotonic() > deadline:
            return False
        time.sleep(0.05)
    return True


def _gen(seen: dict[str, Any]) -> Path:
    return Path(seen["env"]["CUDA_MPS_PIPE_DIRECTORY"]).parent


def _age(daemons: _mps.MpsDaemons) -> None:
    """Make every share and every waiting share job older than the idle time, as if that much time had passed."""

    for gpu in daemons._last_share:
        daemons._last_share[gpu] -= 2 * _mps._IDLE_SECONDS
    daemons._demand -= 2 * _mps._IDLE_SECONDS


def _events(caplog: pytest.LogCaptureFixture, event: str) -> int:
    return [getattr(record, "event", None) for record in caplog.records].count(event)


def _warnings(caplog: pytest.LogCaptureFixture, text: str) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING and text in record.getMessage()
    ]


def test_two_shares_start_one_daemon_and_run_on_it_together(tmp_path: Path, pids: Path) -> None:
    campaign = _Shares(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    campaign.submit("b", gpu_share=50, procs=1)
    algorithm = _Recording({})
    with _manager(campaign, scheduling=algorithm) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        manager.tick()
        # The first share starts GPU 0's daemon and waits unclaimed; the second waits for that daemon too.
        assert algorithm.results == [StartResult("held", detail="starting MPS for GPU 0")]
        assert not manager._running and free.daemons == {"0": "starting"}
        assert (free.gpu_ids, free.share_used, free.holders) == (["0", "1"], {}, 0)
        for tag in ("a", "b"):
            assert campaign.kind(tag) == "ready"
            assert _state(campaign, tag).get("counters", {}).get("attempts_total", 0) == 0
        seen = [campaign.seen(manager, tag) for tag in ("a", "b")]
        assert free.daemons == {"0": "running"} and free.share_used == {"0": 100} and len(manager._running) == 2
        gen = _gen(seen[0])
        assert (
            gen.parent == Path("/tmp") and gen.name.startswith("httk-mps-g0-") and gen.stat().st_mode & 0o777 == 0o700
        )
        for one in seen:
            assert one["env"] == {
                "CUDA_VISIBLE_DEVICES": UUIDS["0"],
                "CUDA_MPS_PIPE_DIRECTORY": str(gen / "pipe"),
                "CUDA_MPS_LOG_DIRECTORY": str(gen / "log"),
                "CUDA_MPS_ACTIVE_THREAD_PERCENTAGE": "50",
                "HTTK_WORKFLOW_LAUNCH": None,
            }
            (node,) = one["file"]["nodes"]
            assert (node["host"], node["gpus"], node["gpu_share"], node["gpu_ids"]) == (HOST, 0, 50, ["0"])
            assert "gpu_ids" not in one["binding"]["nodes"][0] and one["binding"]["nodes"][0]["gpu_share"] == 50
        # One daemon, which sees only its GPU, by UUID.
        daemon = json.loads((gen / "log" / "env.json").read_text())
        assert daemon["CUDA_VISIBLE_DEVICES"] == UUIDS["0"]
        assert daemon["CUDA_MPS_PIPE_DIRECTORY"] == str(gen / "pipe")
        campaign.finish(manager, "a", "b")
    assert [campaign.kind(tag) for tag in ("a", "b")] == ["succeeded", "succeeded"]
    assert not gen.exists()
    assert _fakes_gone(pids)


def test_whole_gpus_take_the_other_gpu_and_the_idle_daemon_stops_for_them(
    tmp_path: Path, pids: Path, caplog: pytest.LogCaptureFixture
) -> None:
    campaign = _Shares(tmp_path)
    campaign.submit("share", gpu_share=30, procs=1)
    with caplog.at_level(logging.INFO, logger="httk.workflow._mps"), _manager(campaign) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        gen = _gen(campaign.seen(manager, "share"))
        campaign.submit("one", gpus=1, procs=1)
        assert campaign.seen(manager, "one")["env"]["CUDA_VISIBLE_DEVICES"] == "1"
        campaign.finish(manager, "share", "one")
        # Both GPUs are free, but GPU 0 keeps its daemon until it has been idle long enough.
        campaign.submit("two", gpus=2, procs=1)
        manager.tick()
        assert campaign.kind("two") == "ready" and free.daemons == {"0": "running"}
        _age(_daemons(manager))
        seen = campaign.seen(manager, "two")
        assert seen["env"]["CUDA_VISIBLE_DEVICES"] == "0,1"
        assert not any(seen["env"][name] for name in _MPS_NAMES)
        assert free.daemons == {} and not gen.exists()
        campaign.finish(manager, "two")
    events = [getattr(record, "event", None) for record in caplog.records]
    assert events.count("mps_daemon_started") == 1 and events.count("mps_daemon_stopped") == 1
    (stopped,) = [record for record in caplog.records if getattr(record, "event", None) == "mps_daemon_stopped"]
    assert (vars(stopped)["gpu_id"], vars(stopped)["returncode"]) == ("0", 0)


def test_an_overtaken_share_keeps_its_starting_daemon(
    tmp_path: Path, pids: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # One worker: the share, ranked first, starts its daemon and waits; a CPU job takes the worker meanwhile.
    monkeypatch.setattr(_mps, "_IDLE_SECONDS", 0.2)
    campaign = _Shares(tmp_path)
    mapping = job_mapping(
        campaign.installed,
        {},
        tag="share",
        placement="project/share",
        initial_step="only",
        priority=100,
        resources={"gpu_share": 50, "procs": 1},
    )
    campaign.jobs["share"] = submit_mapping(campaign.workspace, mapping).job_id
    for tag in ("cpu1", "cpu2", "cpu3"):
        campaign.submit(tag, procs=1)
    with caplog.at_level(logging.INFO, logger="httk.workflow._mps"), _manager(campaign, workers=1) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        campaign.seen(manager, "cpu1")
        _until(manager, lambda: free.daemons == {"0": "running"}, "the daemon to be ready")
        # Its daemon outlives the idle time while the share waits behind the CPU job.
        end = time.monotonic() + 5 * _mps._IDLE_SECONDS
        while time.monotonic() < end:
            manager.tick()
            time.sleep(0.02)
        assert free.daemons == {"0": "running"} and campaign.kind("share") == "ready"
        campaign.finish(manager, "cpu1")
        assert campaign.seen(manager, "share")["env"]["CUDA_MPS_ACTIVE_THREAD_PERCENTAGE"] == "50"
        campaign.finish(manager, "share")
        for tag in ("cpu2", "cpu3"):
            campaign.seen(manager, tag)
            campaign.finish(manager, tag)
    assert _events(caplog, "mps_daemon_started") == 1


def _warm_and_idle(campaign: _Shares, manager: TaskManager) -> None:
    # One share runs and ends: GPU 0 keeps a running daemon with no share on it.
    campaign.submit("first", gpu_share=50, procs=1)
    campaign.seen(manager, "first")
    campaign.finish(manager, "first")
    assert manager._inventory is not None and manager._inventory.nodes[0].daemons == {"0": "running"}


def test_a_share_withheld_by_the_algorithm_does_not_keep_its_daemon(
    tmp_path: Path, pids: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Aging reserves the GPU for the older whole-GPU job, which cannot start while the daemon exists; the share
    # fits but is withheld, so it is no demand: the daemon idles out and the whole job starts.
    monkeypatch.setattr(_mps, "_IDLE_SECONDS", 0.3)
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    campaign = _Shares(tmp_path)
    with _manager(campaign, scheduling=AgingScheduling({"reserve_after": "0"})) as manager:
        _warm_and_idle(campaign, manager)
        campaign.submit("whole", gpus=1, procs=1)
        campaign.submit("share", gpu_share=50, procs=1)
        seen = campaign.seen(manager, "whole")
        assert seen["env"]["CUDA_VISIBLE_DEVICES"] == "0" and not any(seen["env"][name] for name in _MPS_NAMES)
        assert campaign.kind("share") == "ready"
        campaign.finish(manager, "whole")
        assert campaign.seen(manager, "share")["env"]["CUDA_MPS_ACTIVE_THREAD_PERCENTAGE"] == "50"
        campaign.finish(manager, "share")


def test_a_share_blocked_by_its_mintime_does_not_keep_its_daemon(
    tmp_path: Path, pids: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_mps, "_IDLE_SECONDS", 0.3)
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    campaign = _Shares(tmp_path)
    # The allocation ends in 600 s: a share needing 2 h never starts here.
    with _manager(campaign, end_time=time.time() + 600) as manager:
        _warm_and_idle(campaign, manager)
        campaign.submit("long", gpu_share=50, procs=1, mintime=7200)
        campaign.submit("whole", gpus=1, procs=1)
        seen = campaign.seen(manager, "whole")
        assert seen["env"]["CUDA_VISIBLE_DEVICES"] == "0" and not any(seen["env"][name] for name in _MPS_NAMES)
        assert campaign.kind("long") == "ready"
        assert _manager_scheduling.work_census(manager).ready_blocked == {"time": {"mintime": 1}}
        campaign.finish(manager, "whole")


def test_failed_starts_charge_nothing_and_are_retried_without_end(
    tmp_path: Path, pids: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("FAKE_MPS_MODE", "die_before_ready")
    campaign = _Shares(tmp_path)
    campaign.submit("a", gpu_share=40, procs=1)
    with caplog.at_level(logging.INFO, logger="httk.workflow._mps"), _manager(campaign) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        daemons = _daemons(manager)
        # GPU 0 fails, then GPU 1: every GPU a share could take is unavailable, so the job is blocked.
        _until(manager, lambda: free.gpu_health == {"0": "unavailable", "1": "unavailable"}, "two failed starts")
        _until(manager, lambda: not free.daemons, "the failed keepers to end")
        assert daemons._failures == {"0": 1, "1": 1} and daemons.pending()
        census = _manager_scheduling.work_census(manager)
        assert census.ready_blocked == {"gpu_sharing": {"unavailable": 1}}
        assert campaign.kind("a") == "ready" and not manager._running
        # Held while its GPUs wait for their retry: the census comes at the timeout.
        started, timeout = time.monotonic(), time_limit(1.0)
        census = manager.run_until_idle(timeout=timeout)
        assert time.monotonic() - started >= timeout and _gpu_health_blocked(census) == {"unavailable": 1}
        # Each retry is due after _RETRY_SECONDS (here: made due by hand) and is a fresh start; none is the last.
        for failures in (2, 3, 4):
            for gpu in daemons._unavailable_until:
                daemons._unavailable_until[gpu] = time.monotonic()
            expected = {"0": failures, "1": failures}
            _until(manager, lambda: daemons._failures == expected and not free.daemons, f"failed start {failures}")  # noqa: B023
            assert free.gpu_health == {"0": "unavailable", "1": "unavailable"} and daemons.pending()
    assert campaign.kind("a") == "ready"
    state = _state(campaign, "a")
    assert state.get("counters", {}).get("attempts_total", 0) == 0 and state.get("attempt") is None
    assert _events(caplog, "mps_daemon_started") == 8 and _events(caplog, "mps_daemon_stopped") == 8
    assert len(_warnings(caplog, "failed to start: exited 1 | control.log:")) == 8
    assert _warnings(caplog, "(failed start 4 in a row)")


def test_a_keeper_that_cannot_run_is_a_failed_start_with_its_stderr(
    tmp_path: Path, pids: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(_mps, "_HELPER", tmp_path / "missing_helper.py")
    campaign = _Shares(tmp_path)
    campaign.submit("a", gpu_share=40, procs=1)
    with caplog.at_level(logging.INFO, logger="httk.workflow._mps"), _manager(campaign) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        _until(manager, lambda: free.gpu_health == {"0": "unavailable", "1": "unavailable"}, "two failed starts")
        _until(manager, lambda: not free.daemons, "the keepers to end")
        # Bounded: no new keeper until a retry is due.
        for _ in range(20):
            manager.tick()
        assert _daemons(manager)._failures == {"0": 1, "1": 1} and campaign.kind("a") == "ready"
    assert _events(caplog, "mps_daemon_started") == 2
    unexpected = _warnings(caplog, "exited unexpectedly (status 2); keeper.err: ")
    assert len(unexpected) == 2 and all("missing_helper.py" in message for message in unexpected)
    assert len(_warnings(caplog, "before any share ran on it")) == 2


def test_a_keeper_that_cannot_be_spawned_holds_the_share_with_the_reason(
    tmp_path: Path, pids: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def no_tmp(*arguments: object, **options: object) -> str:
        raise OSError("no /tmp")

    monkeypatch.setattr(_mps.tempfile, "mkdtemp", no_tmp)
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    campaign = _Shares(tmp_path)
    campaign.submit("a", gpu_share=40, procs=1)
    algorithm = _Recording({})
    with _manager(campaign, scheduling=algorithm) as manager:
        manager.tick()
        assert algorithm.results == [StartResult("held", detail="GPU 0: its MPS keeper cannot start: no /tmp")]
        assert manager._inventory is not None and manager._inventory.nodes[0].gpu_health == {"0": "unavailable"}


def test_a_daemon_dying_before_any_share_is_a_failed_start(
    tmp_path: Path, pids: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("FAKE_MPS_MODE", "die_after_ready")
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    campaign = _Shares(tmp_path)
    with caplog.at_level(logging.WARNING, logger="httk.workflow._mps"), _manager(campaign) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        daemons = _daemons(manager)
        assert daemons.start("0") is None
        _until(manager, lambda: free.gpu_health == {"0": "unavailable"}, "the failed start")
        _until(manager, lambda: not free.daemons, "the keeper to end")
        assert daemons._failures == {"0": 1} and not daemons._quarantined
    (warning,) = _warnings(caplog, "is unavailable for shares")
    assert "its MPS daemon died (status 7) before any share ran on it" in warning
    assert _fakes_gone(pids)


def test_a_faulted_server_quarantines_its_gpu_until_it_is_gone(
    tmp_path: Path, pids: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_MPS_MODE", "fault_after_ready")
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    campaign = _Shares(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    with _manager(campaign) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        daemons = _daemons(manager)
        first = _gen(campaign.seen(manager, "a"))
        # The keeper checks its server every 5 s.
        _until(manager, lambda: free.gpu_health.get("0") == "quarantined", "the FAULT report")
        assert not daemons.pending()
        campaign.submit("b", gpu_share=50, procs=1)
        census = _manager_scheduling.work_census(manager)
        assert census.ready_blocked == {"gpu_sharing": {"quarantined": 1}}
        # Once its share ends, its daemon stops at once (no idle time) and, while it stops, the quarantine is
        # pending; with its server gone the GPU is usable again.
        campaign.finish(manager, "a")
        stopping: list[bool] = []

        def resolved() -> bool:
            if free.daemons.get("0") == "stopping":
                stopping.append(daemons.pending())
            return not free.gpu_health

        _until(manager, resolved, "the quarantine to resolve")
        assert stopping and all(stopping)
        assert not first.exists()
        second = _gen(campaign.seen(manager, "b"))
        assert second != first and second.name.startswith("httk-mps-g0-")
        campaign.finish(manager, "b")


def test_a_daemon_dying_under_a_share_quarantines_its_gpu_and_the_share_runs_on(
    tmp_path: Path, pids: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("FAKE_MPS_MODE", "die_on_flag")
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    campaign = _Shares(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    with caplog.at_level(logging.WARNING, logger="httk.workflow._mps"), _manager(campaign) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        # The daemon dies on its own only once the share runs on it.
        gen = _gen(campaign.seen(manager, "a"))
        (gen / "pipe" / "die").touch()
        _until(manager, lambda: free.gpu_health.get("0") == "quarantined", "the quarantine")
        _until(manager, lambda: not free.daemons, "the keeper to end")
        assert len(manager._running) == 1 and campaign.kind("a") == "owned"
        (warning,) = [record for record in caplog.records if "is quarantined" in record.getMessage()]
        assert "died (status 9)" in warning.getMessage() and campaign.jobs["a"] in warning.getMessage()
        campaign.finish(manager, "a")
        _until(manager, lambda: not free.gpu_health, "the quarantine to resolve")
    assert campaign.kind("a") == "succeeded"


def test_a_killed_keeper_has_its_daemon_quit_by_the_manager(
    tmp_path: Path, pids: Path, caplog: pytest.LogCaptureFixture
) -> None:
    campaign = _Shares(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    with caplog.at_level(logging.WARNING, logger="httk.workflow._mps"), _manager(campaign) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        daemons = _daemons(manager)
        gen = _gen(campaign.seen(manager, "a"))
        # Under a share: quarantined, its directory kept until the share ends.
        os.killpg(daemons._keepers["0"].process.pid, signal.SIGKILL)
        _until(manager, lambda: not free.daemons, "the keeper's end to be noticed")
        assert free.gpu_health == {"0": "quarantined"} and gen.exists()
        assert not (gen / "pipe" / "nvidia-cuda-mps-control.pid").exists()
        (warning,) = _warnings(caplog, "is quarantined")
        assert "ended unexpectedly (status -9) under running shares" in warning and campaign.jobs["a"] in warning
        campaign.finish(manager, "a")
        _until(manager, lambda: not free.gpu_health, "the quarantine to resolve")
        assert not gen.exists()
        # Without a share, after one ran: its daemon quits and everything is cleared at once.
        campaign.submit("b", gpu_share=50, procs=1)
        gen = _gen(campaign.seen(manager, "b"))
        campaign.finish(manager, "b")
        os.killpg(daemons._keepers["0"].process.pid, signal.SIGKILL)
        _until(manager, lambda: not free.daemons, "the keeper's end to be noticed")
        assert not free.gpu_health and not gen.exists() and not daemons._failures
    assert len(_warnings(caplog, "exited unexpectedly")) == 2
    assert len(_warnings(caplog, "the next share starts a new one")) == 1
    assert not _warnings(caplog, "killed the MPS daemon")
    assert _fakes_gone(pids)


def test_the_daemon_of_a_killed_keeper_that_ignores_quit_is_killed_by_identity(
    tmp_path: Path, pids: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("FAKE_MPS_MODE", "ignore_quit")
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    monkeypatch.setattr(_mps, "_QUIT_SECONDS", 0.5)
    campaign = _Shares(tmp_path)
    with caplog.at_level(logging.WARNING, logger="httk.workflow._mps"), _manager(campaign) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        daemons = _daemons(manager)
        assert daemons.start("0") is None
        _until(manager, lambda: daemons.running("0"), "the daemon to be ready")
        keeper = daemons._keepers["0"]
        assert keeper.daemon is not None and _alive(keeper.daemon[0])
        os.killpg(keeper.process.pid, signal.SIGKILL)
        _until(manager, lambda: not free.daemons, "the keeper's end to be noticed")
        # Never shared: also a failed start.
        assert free.gpu_health == {"0": "unavailable"} and not daemons._quarantined and not keeper.gen.exists()
    assert _warnings(caplog, f"killed the MPS daemon of GPU 0 (pid {keeper.daemon[0]}): it did not quit")
    assert _fakes_gone(pids)


def test_close_stops_every_daemon_and_leaves_nothing(
    tmp_path: Path, pids: Path, caplog: pytest.LogCaptureFixture
) -> None:
    campaign = _Shares(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    campaign.submit("b", gpu_share=60, procs=1)
    with caplog.at_level(logging.WARNING, logger="httk.workflow._mps"), _manager(campaign) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        gens = {_gen(campaign.seen(manager, tag)) for tag in ("a", "b")}
        assert free.daemons == {"0": "running", "1": "running"} and len(gens) == 2
        daemons = _daemons(manager)
        keepers = [keeper.process for keeper in daemons._keepers.values()]
    # Every keeper stopped on its own: none was killed.
    assert all(keeper.returncode == 0 for keeper in keepers) and not daemons._keepers
    assert not _warnings(caplog, "killed")
    assert not any(gen.exists() for gen in gens)
    assert not manager.manager_directory.exists() or not any(manager.manager_directory.iterdir())
    assert _fakes_gone(pids)
    # Idempotent.
    daemons.close()


def test_close_kills_a_keeper_that_does_not_stop_and_its_daemon(
    tmp_path: Path, pids: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # The keeper's shutdown waits for a daemon that ignores quit far longer than close waits.
    monkeypatch.setenv("FAKE_MPS_MODE", "ignore_quit")
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    monkeypatch.setattr(_mps, "_CLOSE_SECONDS", 0.3)
    campaign = _Shares(tmp_path)
    with caplog.at_level(logging.WARNING, logger="httk.workflow._mps"), _manager(campaign) as manager:
        daemons = _daemons(manager)
        assert daemons.start("0") is None
        _until(manager, lambda: daemons.running("0"), "the daemon to be ready")
        keeper = daemons._keepers["0"]
    assert keeper.process.returncode == -signal.SIGKILL and keeper.daemon is not None
    (warning,) = _warnings(caplog, "killed the MPS keeper")
    assert f"(pid {keeper.process.pid}) and its daemon (pid {keeper.daemon[0]})" in warning
    assert not keeper.gen.exists()
    assert _fakes_gone(pids)


def test_a_fail_stop_closes_the_command_pipes_and_the_keepers_stop(tmp_path: Path, pids: Path) -> None:
    campaign = _Shares(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    with _manager(campaign) as manager:
        campaign.seen(manager, "a")
        daemons = _daemons(manager)
        (keeper,) = daemons._keepers.values()
        manager._fail_stop()
        assert keeper.cmd is None
        # Nothing waited for them: the keeper stops its daemon on its own and leaves no directory.
        assert keeper.process.wait(30.0) == 0
        assert keeper.process.stdout is not None
        assert keeper.process.stdout.read().decode().split("\n")[-2] == "stopped clean"
        keeper.process.stdout.close()
        assert not keeper.gen.exists() and daemons._keepers
    assert _fakes_gone(pids)


@pytest.mark.filterwarnings("ignore:This process .* is multi-threaded:DeprecationWarning")
def test_a_forked_child_does_not_keep_a_daemon_alive(tmp_path: Path, pids: Path) -> None:
    campaign = _Shares(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    child = 0
    try:
        with _manager(campaign) as manager:
            campaign.seen(manager, "a")
            campaign.finish(manager, "a")
            (keeper,) = _daemons(manager)._keepers.values()
            # A child forked without exec (as a trusted plugin may) holds nothing of the command pipe.
            child = os.fork()
            if child == 0:
                try:
                    time.sleep(60)
                finally:
                    os._exit(0)
        assert os.waitpid(child, os.WNOHANG) == (0, 0), "the child is still alive"
        # The keeper saw the end of its command pipe and stopped by itself: not killed by close.
        assert keeper.process.returncode == 0 and not keeper.gen.exists()
    finally:
        if child:
            os.kill(child, signal.SIGKILL)
            os.waitpid(child, 0)
    assert _fakes_gone(pids)


def test_a_share_in_a_scheduler_allocation_gets_no_launch_prefix(tmp_path: Path, pids: Path) -> None:
    campaign = _Shares(tmp_path)
    # manager.launch_arguments has no prefix to extend, nor to refuse without a template word.
    campaign.workspace.set_setting("manager.launch_arguments", "--cpu-bind=cores")
    campaign.submit("share", gpu_share=50, procs=1)
    campaign.submit("cpu", procs=1)
    with _manager(campaign, kind="slurm") as manager:
        share = campaign.seen(manager, "share")
        assert share["env"]["HTTK_WORKFLOW_LAUNCH"] is None and "launch" not in share["binding"]
        assert str(campaign.seen(manager, "cpu")["env"]["HTTK_WORKFLOW_LAUNCH"]).endswith(" --cpu-bind=cores")
        campaign.workspace.set_setting("manager.launch_template", "mpirun -np {procs}")
        campaign.submit("templated", gpu_share=50, procs=1)
        assert campaign.seen(manager, "templated")["env"]["HTTK_WORKFLOW_LAUNCH"] is None
        campaign.finish(manager, "share", "cpu", "templated")
    campaign.workspace.set_setting("manager.launch_arguments", "")
    # A host allocation renders the template for a share as for any attempt.
    campaign.submit("host", gpu_share=50, procs=1)
    with _manager(campaign) as manager:
        seen = campaign.seen(manager, "host")
        assert seen["env"]["HTTK_WORKFLOW_LAUNCH"] == "mpirun -np 1" and seen["env"]["CUDA_MPS_PIPE_DIRECTORY"]
        campaign.finish(manager, "host")


def test_without_the_setting_nothing_of_mps_happens(
    tmp_path: Path, pids: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(*arguments: object) -> None:
        raise AssertionError("nothing of MPS runs without manager.gpu_sharing=mps")

    monkeypatch.setattr(_mps, "_resolve_gpu_uuids", refuse)
    monkeypatch.setattr(_mps.MpsDaemons, "start", refuse)
    campaign = _Shares(tmp_path)
    campaign.submit("share", gpu_share=50, procs=1)
    campaign.submit("whole", gpus=1, procs=1)
    with _manager(campaign, sharing="off") as manager:
        assert manager._mps is None
        seen = campaign.seen(manager, "whole")
        assert seen["env"]["CUDA_VISIBLE_DEVICES"] == "0" and not any(seen["env"][name] for name in _MPS_NAMES)
        campaign.finish(manager, "whole")
        census = manager.run_until_idle(timeout=20.0)
        assert census.ready_blocked == {"gpu_sharing": {"off": 1}} and _gpu_health_blocked(census) == {}
    assert not pids.exists()


def test_the_setting_is_validated_pinnable_and_recognized(tmp_path: Path, pids: Path) -> None:
    campaign = _Shares(tmp_path)
    with pytest.raises(ValueError, match="setting manager.gpu_sharing must be off or mps: 'bad'"):
        _manager(campaign, sharing="bad")
    # A pin wins over the workspace setting, in both directions.
    with _manager(campaign, sharing=None, setting_overrides={"manager.gpu_sharing": "mps"}) as manager:
        assert manager._mps is not None
    with pytest.raises(ValueError, match="manager.gpu_sharing must be off or mps: 'on'"):
        _manager(campaign, setting_overrides={"manager.gpu_sharing": "on"})
    assert _setting_override("manager.gpu_sharing=mps") == "manager.gpu_sharing=mps"
    with pytest.raises(argparse.ArgumentTypeError, match="manager.gpu_sharing must be off or mps"):
        _setting_override("manager.gpu_sharing=bad")


def test_the_uuid_probe_runs_the_helper_in_a_private_directory_and_checks_its_answer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[dict[str, Any]] = []
    answer = (0, f"{UUIDS['0']} 0\n{UUIDS['1']} -1\n", "")

    class Helper:
        def __init__(self, argv: list[str], **options: Any) -> None:
            root = Path(options["env"]["CUDA_MPS_PIPE_DIRECTORY"]).parent
            calls.append({"argv": argv, "root": root, "mode": root.stat().st_mode & 0o777, **options})
            assert not (root / "noprobe").exists()
            self.returncode = answer[0]

        def communicate(self, timeout: float) -> tuple[str, str]:
            calls[-1]["timeout"] = timeout
            return answer[1], answer[2]

    monkeypatch.setattr(_mps.subprocess, "Popen", Helper)
    assert _mps._resolve_gpu_uuids(["0", "1"]) == {"0": (UUIDS["0"], 0), "1": (UUIDS["1"], -1)}
    (call,) = calls
    assert call["argv"][1:] == ["-I", str(Path(_mps.__file__).with_name("_mps_helper.py")), "uuids", "0", "1"]
    assert (call["env"]["CUDA_VISIBLE_DEVICES"], call["cwd"], call["timeout"], call["mode"]) == (
        "0,1",
        "/",
        30.0,
        0o700,
    )
    assert call["root"].name.startswith("httk-mps-") and call["root"].parent == Path("/tmp")
    assert not call["root"].exists()
    # Anything but as many distinct GPU UUIDs with integer host NUMA ids as ids, with status 0, is a reason (with
    # the helper's stderr tail).
    for returncode, stdout, stderr, reason in (
        (1, "", "a\nb\ncannot load the CUDA driver library libcuda.so.1\n", "libcuda.so.1"),
        (0, f"{UUIDS['0']} 0\n", "", "failed (status 0)"),
        (0, f"{UUIDS['0']} 0\n{UUIDS['0']} 1\n", "", "failed (status 0)"),
        (0, f"{UUIDS['0']} 0\n\n{UUIDS['1']} 1\n", "", "failed (status 0)"),
        (0, "MIG-a 0\nMIG-b 0\n", "", "printed no GPU UUIDs"),
        (0, f"{UUIDS['0']}\n{UUIDS['1']}\n", "", "printed no GPU UUIDs"),
        (0, f"{UUIDS['0']} 0\n{UUIDS['1']} x\n", "", "printed no GPU UUIDs"),
        (0, f"{UUIDS['0']} 0\n{UUIDS['1']} 1 2\n", "", "printed no GPU UUIDs"),
    ):
        answer = (returncode, stdout, stderr)
        result = _mps._resolve_gpu_uuids(["0", "1"])
        assert isinstance(result, str) and reason in result, result

    def no_tmp(*arguments: object, **options: object) -> str:
        raise OSError("read-only /tmp")

    # An interrupted probe kills its helper, leaves it to a background reaper and raises.
    killed: list[bool] = []

    class Interrupted(Helper):
        stdout = stderr = None

        def communicate(self, timeout: float) -> tuple[str, str]:
            raise KeyboardInterrupt

        def kill(self) -> None:
            killed.append(True)

        def wait(self) -> int:
            return 0

    monkeypatch.setattr(_mps.subprocess, "Popen", Interrupted)
    with pytest.raises(KeyboardInterrupt):
        _mps._resolve_gpu_uuids(["0"])
    assert killed == [True] and not calls[-1]["root"].exists()

    # An unusable /tmp is a reason too (the node then does not share).
    with monkeypatch.context() as patch:
        patch.setattr(_mps.tempfile, "mkdtemp", no_tmp)
        assert _mps._resolve_gpu_uuids(["0"]) == "the CUDA UUID probe cannot run: read-only /tmp"


def test_a_uuid_probe_past_its_time_is_killed_and_not_waited_for(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A helper that ignores SIGTERM and never ends; waiting for it is refused, as for one the kernel cannot reap.
    pid_file = tmp_path / "pid"
    helper = tmp_path / "helper.py"
    helper.write_text(
        "import os, pathlib, signal, sys, time\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid()))\n"
        "time.sleep(60)\n",
        encoding="utf-8",
    )

    caller = threading.get_ident()

    class NoWait(subprocess.Popen[str]):
        def wait(self, timeout: float | None = None) -> int:
            # Only a background reaper may wait.
            assert threading.get_ident() != caller, "the probe waited for its helper"
            return super().wait(timeout)

    monkeypatch.setattr(_mps, "_HELPER", helper)
    monkeypatch.setattr(_mps, "_PROBE_SECONDS", 1.0)
    monkeypatch.setattr(_mps.subprocess, "Popen", NoWait)
    started = time.monotonic()
    assert _mps._resolve_gpu_uuids(["0"]) == "the CUDA UUID probe took more than 1 s"
    assert time.monotonic() - started < time_limit(3.0, ceiling=10.0)

    def state() -> str:
        # The helper's process state; Z (killed, not yet reaped) or gone once killed, also before it wrote its pid.
        try:
            return Path(f"/proc/{pid_file.read_text()}/stat").read_text().rpartition(")")[2].split()[0]
        except OSError:
            return "gone"

    deadline = time.monotonic() + 5.0
    while state() not in ("Z", "gone"):
        assert time.monotonic() < deadline, "the helper survived the probe's timeout"
        time.sleep(0.02)


def test_the_run_command_stops_with_status_2_for_gpu_health(
    tmp_path: Path, pids: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # Its GPUs stay unavailable: the run waits for their retry until its idle timeout, and then reports them.
    monkeypatch.setenv("FAKE_MPS_MODE", "die_before_ready")
    campaign = _Shares(tmp_path)
    campaign.workspace.set_setting("manager.gpu_sharing", "mps")
    campaign.submit("a", gpu_share=40, procs=1)
    arguments = [
        *("run", "--by-path", "--workspace", str(campaign.workspace.root), "--inline"),
        *("--allocation", "host", "--poll-interval", "0.1", "--idle-timeout", str(time_limit(2.0))),
    ]
    assert command(arguments, CLIContext("httk", tmp_path)) == 2
    error = capsys.readouterr().err
    assert "stopped: 1 ready job(s) of this manager's pools did not start for GPU health (unavailable)" in error
    assert campaign.kind("a") == "ready"
    assert _fakes_gone(pids)


def test_the_manager_log_names_the_shared_gpus_or_why_none_are(tmp_path: Path, pids: Path) -> None:
    campaign = _Shares(tmp_path)
    campaign.workspace.set_setting("manager.gpu_sharing", "mps")
    arguments = [
        *("run", "--by-path", "--workspace", str(campaign.workspace.root), "--inline"),
        *("--poll-interval", "0.1", "--idle-timeout", "0.5"),
    ]
    logs = {}
    try:
        for allocation in ("host", "none"):
            log = tmp_path / f"{allocation}.log"
            assert (
                command([*arguments, "--allocation", allocation, "--log-file", str(log)], CLIContext("httk", tmp_path))
                == 0
            )
            logs[allocation] = log.read_text()
    finally:
        reset_logging()
    assert f"sharing GPUs 0, 1 of {HOST} through NVIDIA MPS ({UUIDS['0']}, {UUIDS['1']})" in logs["host"]
    assert "does not share" not in logs["host"]
    assert "manager.gpu_sharing=mps, but this manager does not share GPUs: it has no allocation" in logs["none"]
    assert "sharing GPUs" not in logs["none"]


def test_an_unusable_tool_makes_every_gpu_unavailable(
    tmp_path: Path, pids: Path, caplog: pytest.LogCaptureFixture
) -> None:
    campaign = _Shares(tmp_path)
    campaign.submit("a", gpu_share=50, procs=1)
    with caplog.at_level(logging.WARNING, logger="httk.workflow._mps"), _manager(campaign) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        # Gone after the manager found it.
        (tmp_path / "bin" / _mps.MPS_CONTROL).unlink()
        _until(manager, lambda: free.gpu_health == {"0": "unavailable", "1": "unavailable"}, "the tool failure")
        _until(manager, lambda: not free.daemons, "the keeper to end")
        assert _daemons(manager)._failures == {"0": 1, "1": 1} and campaign.kind("a") == "ready"
    assert any("failed to start: tool " in record.getMessage() for record in caplog.records)

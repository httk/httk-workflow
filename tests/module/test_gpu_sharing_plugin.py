"""GPU sharing as a scheduling algorithm sees and steers it: per-GPU views and ``set_gpu_mode``.

No GPU is needed: the MPS control program is a stand-in written at run time and the UUID resolution is replaced.
"""

import logging
import time
from pathlib import Path
from typing import ClassVar

import pytest
from test_binding import HOST, _Campaign
from test_gpu_sharing_daemons import (  # noqa: F401  (pids: a fixture)
    _MPS_NAMES,
    _daemons,
    _manager,
    _Shares,
    _until,
    _warm_and_idle,
    pids,
)
from test_gpu_sharing_manager import CUDA, UUIDS, warm
from test_gpu_sharing_manager import _manager as _explicit_manager
from test_scheduling_actions import _pass, _Scripted, _start_first

from conftest import time_limit
from httk.workflow import TaskManager, _mps
from httk.workflow._allocation import Allocation, Node
from httk.workflow._manager_binding import Inventory
from httk.workflow._manager_scheduling import health_blocker
from httk.workflow.scheduling import (
    ControlResult,
    GpuMode,
    GpuModeResult,
    GpuView,
    LiveAttempt,
    NodeBinding,
    ReadyJob,
    ResourceBinding,
    SchedulingAlgorithm,
    SchedulingError,
    SchedulingInterface,
)
from httk.workflow.workflow_cli._manager import _gpu_health_blocked


class _Pinning(SchedulingAlgorithm):
    """Set the GPU modes in :attr:`modes` on the first node, then start every ready job that fits now, like greedy."""

    name: ClassVar[str] = "pinning"

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self.modes: dict[str, GpuMode] = {}

    def schedule(self, interface: SchedulingInterface) -> None:
        host = interface.nodes()[0].host
        for gpu, mode in self.modes.items():
            interface.set_gpu_mode(host, gpu, mode)
        for job in interface.ready_jobs():
            if interface.fits(job):
                interface.start(job)


class _Hooked(_Scripted):
    """A scripted algorithm whose ``attempt_starting`` tries to set a GPU mode and keeps what that raised."""

    name: ClassVar[str] = "hooked"

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self.refused: list[str] = []

    def attempt_starting(self, interface: SchedulingInterface, attempt: LiveAttempt) -> None:
        try:
            interface.set_gpu_mode(HOST, "0", "whole")
        except SchedulingError as exc:
            self.refused.append(str(exc))


def _ticks(manager: TaskManager, count: int = 10) -> None:
    for _ in range(count):
        manager.tick()
        time.sleep(0.02)


def _plain(tmp_path: Path, algorithm: SchedulingAlgorithm) -> TaskManager:
    # A manager that does not share: GPUs 0 and 1 on its own node, and a node without GPUs.
    allocation = Allocation(
        "host",
        None,
        (Node(HOST, 4, None, 2, gpu_ids=("0", "1"), gpu_variable=CUDA, local=True), Node("other-node", 4)),
        {},
    )
    return _explicit_manager(_Campaign(tmp_path).workspace, sharing=None, allocation=allocation, scheduling=algorithm)


def _gpu_nodes(kind: str = "host") -> Allocation:
    # GPUs 0 and 1 on this host and on another node.
    local = Node(HOST, 4, None, 2, gpu_ids=("0", "1"), gpu_variable=CUDA, local=True)
    return Allocation(kind, None, (local, Node("other-node", 4, None, 2, gpu_ids=("0", "1"), gpu_variable=CUDA)), {})


def _whole(interface: SchedulingInterface) -> ReadyJob:
    return next(job for job in interface.ready_jobs() if job.alternatives[0].minimum.get("gpus"))


def test_nodes_list_every_gpu_in_allocation_order_with_its_use(
    tmp_path: Path,
    pids: Path,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "1,0")
    campaign = _Shares(tmp_path)
    campaign.submit("share", gpu_share=30, procs=1)
    algorithm = _Pinning({})
    with _manager(campaign, scheduling=algorithm) as manager:
        interface = manager._scheduling_interface
        (node,) = interface.nodes()
        assert node.shares_gpus and node.gpu_devices == (
            GpuView("1", UUIDS["1"], "auto", "idle", 0, "ok", None),
            GpuView("0", UUIDS["0"], "auto", "idle", 0, "ok", None),
        )
        campaign.seen(manager, "share")
        campaign.submit("one", gpus=1, procs=1)
        # The share took GPU 1, the first in allocation order; the whole GPU goes to the other.
        assert campaign.seen(manager, "one")["env"]["CUDA_VISIBLE_DEVICES"] == "0"
        (node,) = interface.nodes()
        assert node.free_gpu_ids == () and node.gpu_devices == (
            GpuView("1", UUIDS["1"], "auto", "shared", 30, "ok", "running"),
            GpuView("0", UUIDS["0"], "auto", "whole", 0, "ok", None),
        )
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        algorithm.modes = {"0": "whole"}
        manager.tick()
        free.gpu_health["0"] = "unavailable"
        assert interface.nodes()[0].gpu_devices[1] == GpuView("0", UUIDS["0"], "whole", "whole", 0, "unavailable", None)
        campaign.finish(manager, "share", "one")
    plain = tmp_path / "plain"
    plain.mkdir()
    with _plain(plain, _Scripted({})) as manager:
        local, other = manager._scheduling_interface.nodes()
        assert not local.shares_gpus and local.gpu_devices == (
            GpuView("0", None, "auto", "idle", 0, "ok", None),
            GpuView("1", None, "auto", "idle", 0, "ok", None),
        )
        assert not other.shares_gpus and other.gpu_devices == ()


def test_set_gpu_mode_validates_its_arguments_and_is_a_mutating_action(tmp_path: Path) -> None:
    algorithm = _Hooked({})
    campaign = _Campaign(tmp_path)
    campaign.submit("cpu", procs=1)
    with _plain(tmp_path / "plain", algorithm) as manager:
        interface = manager._scheduling_interface
        for host, gpu, mode, text in (
            ("no-such-node", "0", "whole", "no node"),
            (HOST, "7", "whole", "no GPU"),
            ("other-node", "0", "whole", "no GPU"),
            (HOST, "0", "exclusive", "a GPU mode"),
            (HOST, "0", "shared", "does not share"),
        ):

            def step(
                i: SchedulingInterface, host: str = host, gpu: str = gpu, mode: object = mode, text: str = text
            ) -> object:
                with pytest.raises(ValueError, match=text):
                    i.set_gpu_mode(host, gpu, mode)  # type: ignore[arg-type]
                return None

            _pass(manager, algorithm, step)
        assert _pass(manager, algorithm, lambda i: i.set_gpu_mode(HOST, "0", "whole")) == GpuModeResult("changed")
        with pytest.raises(SchedulingError, match="schedule"):
            interface.set_gpu_mode(HOST, "0", "auto")
        assert manager._inventory is not None and manager._inventory.nodes[0].gpu_mode == {"0": "whole"}
    # Refused in an attempt hook, even during a pass.
    with _explicit_manager(campaign.workspace, sharing=None, allocation=_gpu_nodes(), scheduling=algorithm) as manager:
        assert _pass(manager, algorithm, _start_first).status == "started"
        assert len(algorithm.refused) == 1 and "attempt hook" in algorithm.refused[0]
        campaign.finish(manager, "cpu")
    bare = _Campaign(tmp_path / "bare")
    with TaskManager(bare.workspace, heartbeat_interval=0.01, scheduling=algorithm) as manager:

        def without(i: SchedulingInterface) -> object:
            with pytest.raises(ValueError, match="the manager has no node inventory"):
                i.set_gpu_mode(HOST, "0", "whole")
            return None

        _pass(manager, algorithm, without)


def test_mode_changes_report_their_result_and_clear_the_fit_caches(
    tmp_path: Path,
    pids: Path,  # noqa: F811
    caplog: pytest.LogCaptureFixture,
) -> None:
    campaign = _Shares(tmp_path)
    campaign.submit("whole", gpus=1, procs=1)
    algorithm = _Scripted({})

    def step(i: SchedulingInterface) -> list[object]:
        job, host = _whole(i), i.nodes()[0].host
        return [
            i.fits(job),
            i.set_gpu_mode(host, "0", "shared"),
            i.set_gpu_mode(host, "0", "shared"),
            i.fits(job),
            i.set_gpu_mode(host, "1", "shared"),
            i.fits(job),
            i.set_gpu_mode(host, "1", "auto"),
            i.fits(job),
            tuple(gpu.mode for gpu in i.nodes()[0].gpu_devices),
        ]

    with caplog.at_level(logging.INFO, logger="httk.workflow.manager"), _manager(campaign, scheduling=algorithm) as m:
        changed, unchanged = GpuModeResult("changed"), GpuModeResult("unchanged")
        assert _pass(m, algorithm, step) == [
            True,
            changed,
            unchanged,
            True,
            changed,
            False,
            changed,
            True,
            ("shared", "auto"),
        ]
        assert m._inventory is not None and m._inventory.nodes[0].gpu_mode == {"0": "shared"}
        assert campaign.kind("whole") == "ready"
    records = [vars(record) for record in caplog.records if getattr(record, "event", None) == "gpu_mode_changed"]
    assert [(r["host"], r["gpu_id"], r["old"], r["new"], r["algorithm"]) for r in records] == [
        (HOST, "0", "auto", "shared", "scripted"),
        (HOST, "1", "auto", "shared", "scripted"),
        (HOST, "1", "shared", "auto", "scripted"),
    ]


def test_pinned_modes_keep_shares_and_whole_gpus_apart(
    tmp_path: Path,
    pids: Path,  # noqa: F811
) -> None:
    campaign = _Shares(tmp_path)
    algorithm = _Pinning({})
    algorithm.modes = {"0": "shared", "1": "whole"}
    campaign.submit("w1", gpus=1, procs=1)
    campaign.submit("w2", gpus=1, procs=1)
    with _manager(campaign, scheduling=algorithm) as manager:
        # GPU 0 is idle, but kept for shares: the second whole-GPU job waits for GPU 1.
        assert campaign.seen(manager, "w1")["env"]["CUDA_VISIBLE_DEVICES"] == "1"
        campaign.submit("s1", gpu_share=60, procs=1)
        campaign.submit("s2", gpu_share=40, procs=1)
        for tag in ("s1", "s2"):
            seen = campaign.seen(manager, tag)
            assert seen["env"]["CUDA_VISIBLE_DEVICES"] == UUIDS["0"]
        # GPU 0 is full and GPU 1 is kept whole: the share waits, with a processor slot and a worker free.
        campaign.submit("s3", gpu_share=50, procs=1)
        _ticks(manager)
        assert campaign.kind("s3") == "ready" and campaign.kind("w2") == "ready"
        assert manager._inventory is not None and manager._inventory.nodes[0].procs == 1
        campaign.finish(manager, "w1")
        assert campaign.seen(manager, "w2")["env"]["CUDA_VISIBLE_DEVICES"] == "1"
        campaign.finish(manager, "s1", "s2")
        assert campaign.seen(manager, "s3")["env"]["CUDA_VISIBLE_DEVICES"] == UUIDS["0"]
        campaign.finish(manager, "w2", "s3")


def test_a_gpu_set_whole_loses_its_idle_daemon_at_once_although_a_share_waits(
    tmp_path: Path,
    pids: Path,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    campaign = _Shares(tmp_path)
    algorithm = _Pinning({})
    with _manager(campaign, scheduling=algorithm) as manager:
        _warm_and_idle(campaign, manager)
        campaign.submit("share", gpu_share=50, procs=1)
        campaign.submit("whole", gpus=1, procs=1)
        algorithm.modes = {"0": "whole"}
        # The waiting share is demand that keeps an idle daemon for _IDLE_SECONDS; the whole mode does not wait.
        seen = campaign.seen(manager, "whole")
        assert time.monotonic() - _daemons(manager)._demand < _mps._IDLE_SECONDS
        assert seen["env"]["CUDA_VISIBLE_DEVICES"] == "0" and not any(seen["env"][name] for name in _MPS_NAMES)
        assert campaign.kind("share") == "ready"
        campaign.finish(manager, "whole")


def test_a_mode_change_under_running_shares_moves_nothing(
    tmp_path: Path,
    pids: Path,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")
    campaign = _Shares(tmp_path)
    algorithm = _Pinning({})
    campaign.submit("a", gpu_share=50, procs=1)
    with _manager(campaign, scheduling=algorithm) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        campaign.seen(manager, "a")
        algorithm.modes = {"0": "whole"}
        campaign.submit("b", gpu_share=50, procs=1)
        campaign.submit("whole", gpus=1, procs=1)
        _ticks(manager)
        # The share runs on; no new share lands beside it, and the whole job waits for the GPU.
        assert [local.owned.job_id for local in manager._running.values()] == [campaign.jobs["a"]]
        assert free.share_used == {"0": 50} and free.daemons == {"0": "running"}
        assert (campaign.kind("b"), campaign.kind("whole")) == ("ready", "ready")
        campaign.finish(manager, "a")
        seen = campaign.seen(manager, "whole")
        assert seen["env"]["CUDA_VISIBLE_DEVICES"] == "0" and not any(seen["env"][name] for name in _MPS_NAMES)
        assert campaign.kind("b") == "ready" and free.daemons == {}
        campaign.finish(manager, "whole")
    assert campaign.kind("a") == "succeeded"


def test_eligibility_ignores_modes_and_what_ifs_keep_them(
    tmp_path: Path,
    pids: Path,  # noqa: F811
) -> None:
    campaign = _Shares(tmp_path)
    campaign.submit("cpu", procs=1)
    campaign.submit("whole", gpus=1, procs=1)
    algorithm = _Scripted({})
    with _manager(campaign, scheduling=algorithm) as manager:
        started = _pass(
            manager,
            algorithm,
            lambda i: i.start(next(job for job in i.ready_jobs() if not job.alternatives[0].minimum.get("gpus"))),
        )
        assert started.status == "started"
        campaign.seen(manager, "cpu")

        def pin(i: SchedulingInterface) -> list[object]:
            job, host, running = _whole(i), i.nodes()[0].host, i.running()
            before = i.fits(job, released=running)
            for gpu in ("0", "1"):
                i.set_gpu_mode(host, gpu, "shared")
            return [
                before,
                i.fits(job),
                i.fits(job, released=running),
                [blocked.job_key for blocked in i.blocked_jobs()],
            ]

        assert _pass(manager, algorithm, pin) == [True, False, False, []]

        def relisted(i: SchedulingInterface) -> list[object]:
            # Listed again with the modes in force: still eligible, only not fitting now.
            job, host, running = _whole(i), i.nodes()[0].host, i.running()
            fitted = [i.fits(job), i.fits(job, released=running)]
            i.set_gpu_mode(host, "1", "auto")
            return [*fitted, i.fits(job), i.fits(job, released=running), i.blocked_jobs()]

        assert _pass(manager, algorithm, relisted) == [False, False, True, True, ()]
        campaign.finish(manager, "cpu")


def test_gpu_health_shows_through_the_modes_that_leave_a_share_one_gpu(
    tmp_path: Path,
    pids: Path,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # GPU 1 is kept whole, so GPU 0's failed MPS start leaves the share nowhere: it is blocked for GPU health.
    monkeypatch.setenv("FAKE_MPS_MODE", "die_before_ready")
    campaign = _Shares(tmp_path)
    campaign.submit("a", gpu_share=40, procs=1)
    algorithm = _Pinning({})
    algorithm.modes = {"0": "shared", "1": "whole"}
    with _manager(campaign, scheduling=algorithm) as manager:
        assert manager._inventory is not None
        (free,) = manager._inventory.nodes
        _until(manager, lambda: free.gpu_health == {"0": "unavailable"} and not free.daemons, "the failed start")
        census = manager._work_census()
        assert census.ready_blocked == {"gpu_sharing": {"unavailable": 1}} and census.ready_claimable == 0
        # What httk run stops with status 2 for.
        census = manager.run_until_idle(timeout=time_limit(1.0))
        assert _gpu_health_blocked(census) == {"unavailable": 1} and campaign.kind("a") == "ready"


def test_the_health_blocker_plans_with_the_modes() -> None:
    allocation = _gpu_nodes()
    inventory = Inventory.from_allocation(allocation, allocation.capacity(), sharing_host=HOST)
    assert inventory is not None
    free = inventory.nodes[0]
    share = {"gpu_share": 50, "procs": 1}
    free.gpu_health["0"] = "unavailable"
    assert health_blocker(inventory, share) is None
    free.gpu_mode["1"] = "whole"
    assert health_blocker(inventory, share) == "unavailable"
    # Kept whole both: a wait for the algorithm, not for GPU health.
    free.gpu_mode["0"] = "whole"
    assert health_blocker(inventory, share) is None


def test_a_job_waiting_only_for_modes_is_claimable_until_the_algorithm_holds_it(
    tmp_path: Path,
    pids: Path,  # noqa: F811
) -> None:
    campaign = _Shares(tmp_path)
    campaign.submit("whole", gpus=1, procs=1)
    algorithm = _Scripted({})
    with _manager(campaign, scheduling=algorithm) as manager:

        def pin(i: SchedulingInterface) -> bool:
            host = i.nodes()[0].host
            for gpu in ("0", "1"):
                i.set_gpu_mode(host, gpu, "shared")
            return i.fits(_whole(i))

        assert _pass(manager, algorithm, pin) is False
        census = manager._work_census()
        assert (census.ready_claimable, census.ready_blocked) == (1, {})

        def hold(i: SchedulingInterface) -> None:
            i.hold("pinned")

        _pass(manager, algorithm, hold)
        census = manager._work_census()
        assert (census.ready_claimable, census.ready_blocked) == (0, {"scheduling": {"pinned": 1}})


def test_only_the_sharing_node_names_uuids_and_scheduler_steps_are_shown(
    tmp_path: Path,
    pids: Path,  # noqa: F811
) -> None:
    for kind, exclusive in (("host", False), ("slurm", True)):
        workspace = _Campaign(tmp_path / kind).workspace
        with _explicit_manager(workspace, allocation=_gpu_nodes(kind)) as manager:
            local, other = manager._scheduling_interface.nodes()
            assert (local.shares_gpus, local.step_exclusive) == (True, exclusive)
            assert [gpu.uuid for gpu in local.gpu_devices] == [UUIDS["0"], UUIDS["1"]]
            assert (other.shares_gpus, other.step_exclusive) == (False, exclusive)
            assert [(gpu.gpu_id, gpu.uuid) for gpu in other.gpu_devices] == [("0", None), ("1", None)]


def test_an_explicit_share_binding_on_a_whole_mode_gpu_has_no_room(
    tmp_path: Path,
    pids: Path,  # noqa: F811
) -> None:
    campaign = _Shares(tmp_path)
    campaign.submit("share", gpu_share=50, procs=1)
    algorithm = _Scripted({})
    with _explicit_manager(campaign.workspace, allocation=_gpu_nodes(), scheduling=algorithm) as manager:

        def start(i: SchedulingInterface) -> object:
            (job,) = i.ready_jobs()
            i.set_gpu_mode(HOST, "1", "whole")
            share = NodeBinding(HOST, 1, None, 0, ("1",), None, False, 50)
            return i.start(job, binding=ResourceBinding((share,), CUDA))

        result = _pass(manager, algorithm, start)
        assert result.status == "no_room" and "whole use" in str(result.detail)
        assert campaign.kind("share") == "ready" and not manager._running


def test_gpu_use_of_a_whole_node_and_of_a_suspended_share(
    tmp_path: Path,
    pids: Path,  # noqa: F811
) -> None:
    campaign = _Shares(tmp_path)
    campaign.submit("node", nodes=1)
    with _manager(campaign) as manager:
        campaign.seen(manager, "node")
        (node,) = manager._scheduling_interface.nodes()
        assert node.whole and [(gpu.use, gpu.share_used) for gpu in node.gpu_devices] == [("whole", 0), ("whole", 0)]
        campaign.finish(manager, "node")
    campaign.submit("share", gpu_share=50, procs=1)
    algorithm = _Scripted({})
    with _manager(campaign, scheduling=algorithm) as manager:
        assert _pass(manager, algorithm, _start_first).status == "held"
        warm(manager)
        assert _pass(manager, algorithm, _start_first).status == "started"
        campaign.seen(manager, "share")
        assert _pass(manager, algorithm, lambda i: i.suspend(i.running()[0])) == ControlResult("done")
        (node,) = manager._scheduling_interface.nodes()
        # The suspension frees the processors only: the share keeps its GPU.
        assert node.free_procs == 4 and node.gpu_devices == (
            GpuView("0", UUIDS["0"], "auto", "shared", 50, "ok", "running"),
            GpuView("1", UUIDS["1"], "auto", "idle", 0, "ok", None),
        )
        assert _pass(manager, algorithm, lambda i: i.resume(i.running()[0])) == ControlResult("done")
        campaign.finish(manager, "share")

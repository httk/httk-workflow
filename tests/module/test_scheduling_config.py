"""Selecting a manager's scheduling algorithm: settings, pins, ``httk run`` flags, registry and records."""

import argparse
import logging
import re
import sys
import types
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any, ClassVar, cast

import pytest
from httk.core._discover import discover_and_register
from httk.core.cli import CLIContext
from httk.core.register import scheduling as scheduling_registry

import v3_helpers as h
from httk.workflow import TaskManager, Workspace, _kernel, launch_runtime
from httk.workflow._logging import reset_logging
from httk.workflow._scheduling_config import resolve_scheduling
from httk.workflow._setting_catalog import classify_setting
from httk.workflow.scheduling import SchedulingAlgorithm, SchedulingInterface
from httk.workflow.scheduling_algorithms import GreedyScheduling
from httk.workflow.workflow_cli import _campaign, _daemon_remote, _manager, build_parser

_FACTORY_MODULE = "zz_scheduling_factories"
_BROKEN_MODULE = "zz_scheduling_broken"
_REGISTRATION = "httk.registry.scheduling.zz_scheduling_test"
_FACTORIES = '''
from typing import ClassVar

from httk.workflow.scheduling_algorithms import GreedyScheduling


class Tuned(GreedyScheduling):
    name: ClassVar[str] = "zz_tuned"


def raising(options):
    raise RuntimeError("no hardware map")


def not_an_algorithm(options):
    return object()
'''
_REGISTRATIONS = f'''
from httk.core.register import register_scheduling_algorithm

register_scheduling_algorithm(
    "zz_tuned", factory="{_FACTORY_MODULE}:Tuned", options=("depth", "ratio", "strict", "gone")
)
register_scheduling_algorithm("zz_raising", factory="{_FACTORY_MODULE}:raising")
register_scheduling_algorithm("zz_bogus", factory="{_FACTORY_MODULE}:not_an_algorithm")
register_scheduling_algorithm("zz_missing", factory="zz_scheduling_nowhere:Missing")
register_scheduling_algorithm("zz_broken", factory="{_BROKEN_MODULE}:Broken")
register_scheduling_algorithm("zz_misnamed", factory="{_FACTORY_MODULE}:Tuned")
'''


@pytest.fixture(autouse=True)
def _isolated_logging() -> Iterator[None]:
    reset_logging()
    yield
    reset_logging()


@pytest.fixture
def plugins(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Install a registration package and its factories on ``sys.path`` and discover them, in a copied registry."""

    root = tmp_path / "plugins"
    package = root / "httk" / "registry" / "scheduling" / "zz_scheduling_test"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text(_REGISTRATIONS, encoding="utf-8")
    (root / f"{_FACTORY_MODULE}.py").write_text(_FACTORIES, encoding="utf-8")
    (root / f"{_BROKEN_MODULE}.py").write_text("raise NameError('half-installed')\n", encoding="utf-8")
    monkeypatch.setattr(scheduling_registry, "_algorithms", dict(scheduling_registry._algorithms))
    monkeypatch.syspath_prepend(str(root))
    try:
        discover_and_register()
        yield
    finally:
        for name in (_REGISTRATION, _FACTORY_MODULE, _BROKEN_MODULE):
            sys.modules.pop(name, None)


def _workspace(tmp_path: Path) -> Workspace:
    return h.workspace(tmp_path / "workspace")


def _advertised(ws: Workspace) -> object:
    (owner,) = _kernel.list_owners(ws)
    assert owner.record is not None
    return owner.record.get("scheduling")


def _parser(tmp_path: Path) -> argparse.ArgumentParser:
    return build_parser("httk workflow", CLIContext("httk", tmp_path))


def test_greedy_is_the_default_by_setting_and_by_name(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    ws = _workspace(tmp_path)
    with caplog.at_level(logging.INFO, logger="httk.workflow"), TaskManager(ws, heartbeat_interval=0.01) as manager:
        assert isinstance(manager._scheduling, GreedyScheduling)
        assert (manager.scheduling_name, dict(manager.scheduling_options)) == ("greedy", {})
        assert _advertised(ws) == "greedy"
    started = [record for record in caplog.records if getattr(record, "event", None) == "manager_started"]
    assert [getattr(record, "scheduling", None) for record in started] == ["greedy"]
    assert "scheduling=greedy" in started[0].getMessage()
    ws.set_setting("manager.scheduling", "greedy")
    for scheduling in (None, "greedy"):
        with TaskManager(ws, heartbeat_interval=0.01, scheduling=scheduling) as manager:
            assert isinstance(manager._scheduling, GreedyScheduling)
            assert manager._scheduling_interface.manager.scheduling == "greedy"


@pytest.mark.usefixtures("plugins")
def test_a_registered_algorithm_is_selected_by_setting_and_by_pin(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    ws.configure_settings(
        {
            "manager.scheduling": "zz_tuned",
            "manager.scheduling.zz_tuned.depth": 3,
            "manager.scheduling.zz_tuned.ratio": 0.5,
            "manager.scheduling.zz_tuned.gone": None,
            # Another algorithm's options are not this one's business.
            "manager.scheduling.zz_other.whatever": "x",
        }
    )
    with TaskManager(ws, heartbeat_interval=0.01) as manager:
        assert type(manager._scheduling).__name__ == "Tuned"
        assert manager._scheduling.options == {"depth": "3", "ratio": "0.5"}
        view = manager._scheduling_interface.manager
        assert (view.scheduling, dict(view.options)) == ("zz_tuned", {"depth": "3", "ratio": "0.5"})
        assert _advertised(ws) == "zz_tuned"
    ws.set_setting("manager.scheduling", "greedy")
    pins = {"manager.scheduling": "zz_tuned", "manager.scheduling.zz_tuned.depth": "7"}
    with TaskManager(ws, heartbeat_interval=0.01, setting_overrides=pins) as manager:
        assert manager.scheduling_name == "zz_tuned"
        assert manager.scheduling_options == {"depth": "7", "ratio": "0.5"}
    # A name passed in reads its options from the effective settings too.
    with TaskManager(ws, heartbeat_interval=0.01, scheduling="zz_tuned") as manager:
        assert manager.scheduling_options == {"depth": "3", "ratio": "0.5"}


@pytest.mark.usefixtures("plugins")
def test_option_values_are_normalized_to_strings() -> None:
    settings = {
        "manager.scheduling": "zz_tuned",
        "manager.scheduling.zz_tuned.depth": 3,
        "manager.scheduling.zz_tuned.ratio": 2.5,
        "manager.scheduling.zz_tuned.strict": True,
        "manager.scheduling.zz_tuned.gone": None,
    }
    name, options, algorithm = resolve_scheduling(None, settings)
    assert name == "zz_tuned" and algorithm.options == options
    assert dict(options) == {"depth": "3", "ratio": "2.5", "strict": "true"}
    assert dict(resolve_scheduling(None, {**settings, "manager.scheduling.zz_tuned.strict": False})[1])["strict"] == (
        "false"
    )
    with pytest.raises(ValueError, match="must be a string or number"):
        resolve_scheduling(None, {**settings, "manager.scheduling.zz_tuned.depth": [1]})
    with pytest.raises(ValueError, match="must name a scheduling algorithm"):
        resolve_scheduling(None, {"manager.scheduling": 3})


@pytest.mark.usefixtures("plugins")
@pytest.mark.parametrize(
    ("settings", "message", "cause"),
    [
        (
            {"manager.scheduling": "zz_tuned", "manager.scheduling.zz_tuned.nope": "1"},
            "declares no option 'nope'",
            None,
        ),
        ({"manager.scheduling.greedy.x": "1"}, "'greedy' declares no option 'x'", None),
        (
            {"manager.scheduling": "fancy"},
            "unknown scheduling algorithm 'fancy'; known: aging, greedy, zz_bogus",
            KeyError,
        ),
        ({"manager.scheduling": "zz_raising"}, "cannot construct scheduling algorithm 'zz_raising'", RuntimeError),
        ({"manager.scheduling": "zz_bogus"}, "returned object, not a SchedulingAlgorithm", None),
        ({"manager.scheduling": "zz_missing"}, "cannot import scheduling algorithm 'zz_missing'", ImportError),
        ({"manager.scheduling": "zz_broken"}, "cannot import scheduling algorithm 'zz_broken'", NameError),
        ({"manager.scheduling": "zz_misnamed"}, "returned an algorithm named 'zz_tuned'", None),
    ],
)
def test_bad_selections_refuse_the_start_without_an_owner(
    tmp_path: Path, settings: dict[str, object], message: str, cause: type[BaseException] | None
) -> None:
    ws = _workspace(tmp_path)
    ws.configure_settings(settings)
    with pytest.raises(ValueError, match=message) as raised:
        TaskManager(ws, heartbeat_interval=0.01)
    if cause is not None:
        assert isinstance(raised.value.__cause__, cause)
    assert not _kernel.list_owners(ws)


class _Nameless(SchedulingAlgorithm):
    def schedule(self, interface: SchedulingInterface) -> None:
        pass


class _BadName(_Nameless):
    name: ClassVar[str] = "Bad Name/.."


class _NoSuper(GreedyScheduling):
    def __init__(self, options: Mapping[str, str]) -> None:
        pass


@pytest.mark.parametrize(
    ("algorithm", "message"),
    [
        (_Nameless({}), "_Nameless needs a class name matching"),
        (_BadName({}), "'Bad Name/..'"),
        (_NoSuper({}), "'greedy' has no options mapping"),
    ],
)
def test_invalid_instances_refuse_the_start_without_an_owner(
    tmp_path: Path, algorithm: SchedulingAlgorithm, message: str
) -> None:
    ws = _workspace(tmp_path)
    with pytest.raises(ValueError, match=re.escape(message)):
        TaskManager(ws, heartbeat_interval=0.01, scheduling=algorithm)
    assert not _kernel.list_owners(ws)


def test_builtins_resolve_without_the_core_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    # An httk-core without the scheduling tier: the registry API cannot be imported.
    monkeypatch.setitem(sys.modules, "httk.core.register", types.ModuleType("httk.core.register"))
    name, _options, algorithm = resolve_scheduling("greedy", {})
    assert name == "greedy" and isinstance(algorithm, GreedyScheduling)
    with pytest.raises(ValueError, match="installed httk-core is too old"):
        resolve_scheduling("zz_tuned", {})


def test_launcher_pins_beat_cli_pins_beat_workspace_settings(tmp_path: Path) -> None:
    workspace = {"manager.scheduling": "from_workspace", "manager.scheduling.from_cli.depth": "1"}
    cli = ["httk", "run", "--scheduling", "from_cli", "--scheduling-option", "depth=2"]
    pinned = _manager._pinned_settings(_parser(tmp_path).parse_args(cli[1:]))
    assert pinned == {"manager.scheduling": "from_cli", "manager.scheduling.from_cli.depth": "2"}
    assert {**workspace, **pinned}["manager.scheduling"] == "from_cli"
    launcher = {"manager.scheduling": "from_launcher", "manager.scheduling.from_launcher.depth": 3}
    argv = launch_runtime._manager_argv(cli, {**workspace, **launcher}, launcher)
    assert argv[-4:] == [
        "--setting",
        "manager.scheduling=from_launcher",
        "--setting",
        "manager.scheduling.from_launcher.depth=3",
    ]
    pinned = _manager._pinned_settings(_parser(tmp_path).parse_args(argv[1:]))
    assert {**workspace, **pinned}["manager.scheduling"] == "from_launcher"
    assert pinned["manager.scheduling.from_launcher.depth"] == "3"


def test_scheduling_flags_parse_and_forward(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    for argv, message in (
        (["run", "--scheduling-option", "depth=2"], "needs --scheduling NAME before it"),
        (["run", "--scheduling-option", "depth=2", "--scheduling", "greedy"], "needs --scheduling NAME before it"),
        (["run", "--scheduling", "greedy", "--scheduling-option", "Depth=2"], "OPTION matching"),
        (["run", "--scheduling", "greedy", "--scheduling-option", "depth"], "OPTION=VALUE"),
        (["run", "--scheduling", "Greedy"], "NAME must match"),
        (["run", "--scheduling", "x", "--scheduling-option", "a=1", "--scheduling", "y"], "given more than once"),
    ):
        with pytest.raises(SystemExit) as raised:
            _parser(tmp_path).parse_args(argv)
        assert raised.value.code == 2
        assert message in capsys.readouterr().err
    arguments = _parser(tmp_path).parse_args(
        ["run", "--scheduling", "zz", "--scheduling-option", "a=1", "--scheduling-option", "b=x=y"]
    )
    tail = _manager.manager_argv_tail(arguments)
    assert tail == ["--scheduling", "zz", "--scheduling-option", "a=1", "--scheduling-option", "b=x=y"]
    assert _manager._remote_manager_argv(arguments, "ws")[-len(tail) :] == tail
    child = _parser(tmp_path).parse_args(["run", *tail])
    assert _manager._pinned_settings(child) == {
        "manager.scheduling": "zz",
        "manager.scheduling.zz.a": "1",
        "manager.scheduling.zz.b": "x=y",
    }
    help_text = _manager.manager_option_defaults()
    assert help_text["scheduling"] is None and help_text["scheduling_option"] == []
    # The pin form launchers use is accepted too.
    pinned = _parser(tmp_path).parse_args(["run", "--setting", "manager.scheduling.zz.a=1"])
    assert _manager._pinned_settings(pinned) == {"manager.scheduling.zz.a": "1"}


def test_daemon_remote_and_campaign_starts_refuse_the_scheduling_flags(tmp_path: Path) -> None:
    context = CLIContext("httk", tmp_path)
    for flags in (["--scheduling", "greedy"], ["--scheduling", "greedy", "--scheduling-option", "a=1"]):
        arguments = _parser(tmp_path).parse_args(["run", "-w", "cluster:station", *flags])
        with pytest.raises(ValueError, match="takes only --configuration"):
            _daemon_remote.start_manager(cast(Any, None), arguments, context)
        campaign = _parser(tmp_path).parse_args(["run", "--campaign", *flags])
        defaults = {**_manager.manager_option_defaults(), "no_durable": False}
        with pytest.raises(ValueError, match="--scheduling does not apply with --campaign"):
            _campaign.run_campaign(campaign, context, defaults)


@pytest.mark.usefixtures("plugins")
def test_scheduling_settings_are_classified() -> None:
    for layer in ("workspace", "launcher"):
        status = classify_setting("manager.scheduling", "zz_tuned", layer=layer)
        assert (status.state, status.readers) == ("recognized", ("httk-workflow",))
        status = classify_setting("manager.scheduling.greedy.x", "1", layer=layer)
        assert status.state == "unrecognized" and "greedy declares no option 'x'" in status.note
        assert "managers using greedy refuse to start while it is set" in status.note
        for value in ("zz_absent", 3):
            status = classify_setting("manager.scheduling", value, layer=layer)
            assert status.state == "unrecognized"
            assert f"no scheduling algorithm {value!r} is installed; managers refuse to start" in status.note
        status = classify_setting("manager.scheduling.zz_tuned.depth", 3, layer=layer)
        assert (status.state, status.readers) == ("recognized", ("scheduling algorithm zz_tuned",))
        status = classify_setting("manager.scheduling.zz_tuned.nope", 3, layer=layer)
        assert status.state == "unrecognized" and "declares: depth, gone, ratio, strict" in status.note
        status = classify_setting("manager.scheduling.zz_absent.depth", 3, layer=layer)
        assert status.state == "unrecognized" and "no scheduling algorithm 'zz_absent'" in status.note

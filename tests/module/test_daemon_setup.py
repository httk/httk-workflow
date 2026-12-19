"""Enrollment, configuration, approval of slurm launchers, and activation for the workspace daemon."""

import base64
import errno
import hashlib
import json
import os
import subprocess
import sys
import threading
from collections.abc import Sequence
from contextlib import ExitStack
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, cast

import pytest
from httk.core.crypto import (
    MLDSA87_ED448_SHAKE256,
    SIGNATURE_ALGORITHMS,
    PublicKey,
    generate_private_key,
    signature_algorithm_available,
)
from httk.core.identity import identity_public_key

from httk.workflow import (
    _daemon_cli,
    _daemon_document,
    _daemon_policy,
    _daemon_service,
    _daemon_setup,
    _daemon_state,
    launchers,
)
from httk.workflow._daemon_activation import read_active_snapshot
from httk.workflow._daemon_auth import sign_request
from httk.workflow._daemon_keys import response_public_key, response_seed_path
from httk.workflow._daemon_mailbox import MailboxDirectory
from httk.workflow._daemon_policy import ApprovedLauncher, Policy, load_policy
from httk.workflow._daemon_protocol import Request, Response, decode_response, encode_request
from httk.workflow._daemon_service import Broker
from httk.workflow._daemon_slurm import SlurmGateway, Submission
from httk.workflow._daemon_state import CapacityError, Ledger, LedgerError
from httk.workflow.configuration import launchers_home
from httk.workflow.launchers import add_launcher
from httk.workflow.projects import initialize_project
from httk.workflow.workspace import Workspace

#: Tests that create or check composite keys: the backend (cryptography>=48 with OpenSSL >= 3.5) is optional.
_COMPOSITE = pytest.mark.skipif(
    not signature_algorithm_available(MLDSA87_ED448_SHAKE256),
    reason="needs the composite signature backend (cryptography>=48 with OpenSSL >= 3.5)",
)

AUTHORIZED_KEY = "ed25519:" + base64.b64encode(bytes(range(32))).decode("ascii")
OTHER_KEY = "ed25519:" + base64.b64encode(bytes(reversed(range(32)))).decode("ascii")
CONFINED = {"manager.confine": "bwrap"}


@dataclass(slots=True)
class Layout:
    workspace: Workspace
    exchange: Path
    runtime: Path
    broker: Path
    options: list[tuple[str, str]]


def _executable(path: Path, body: str = "#!/bin/sh\nexit 0\n") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)
    return path


@pytest.fixture(autouse=True)
def _host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SLURM_CONF", raising=False)
    monkeypatch.delenv("SLURM_CLUSTER_NAME", raising=False)
    monkeypatch.setattr(_daemon_setup, "_DEFAULT_SLURM_CONF", tmp_path / "absent-etc-slurm" / "slurm.conf")
    # The slurm template requires sbatch on PATH when a bundle is added.
    for name in ("sbatch", "squeue", "scancel"):
        _executable(tmp_path / "broker" / name)
    monkeypatch.setenv("PATH", f"{tmp_path / 'broker'}:/usr/bin:/bin")


def _launcher(name: str, **settings: str) -> Path:
    return add_launcher(name, template="slurm", global_=True, settings={**CONFINED, **settings})


def _metadata_path(name: str) -> Path:
    return launchers_home() / name / "launcher.json"


def _rewrite_launcher(name: str, **settings: object) -> None:
    path = _metadata_path(name)
    value = json.loads(path.read_text(encoding="utf-8"))
    for key, setting in settings.items():
        if setting is None:
            value["settings"].pop(key, None)
        else:
            value["settings"][key] = setting
    path.write_text(json.dumps(value), encoding="utf-8")


def _layout(tmp_path: Path) -> Layout:
    runtime = tmp_path / "runtime"
    broker = tmp_path / "broker"
    _executable(runtime / "bwrap")
    workspace = Workspace.initialize(tmp_path / "site" / "workspace")
    options = [
        ("set", f"bwrap={runtime / 'bwrap'}"),
        ("set", f"sbatch={broker / 'sbatch'}"),
        ("set", f"squeue={broker / 'squeue'}"),
        ("set", f"scancel={broker / 'scancel'}"),
        ("set", "cluster=test-cluster"),
    ]
    layout = Layout(workspace, workspace.root / "exchange", runtime, broker, options)
    _launcher("small", **{"slurm.partition": "short", "manager.workers": "3"})
    _launcher(
        "large",
        **{"slurm.cpus_per_task": "8", "slurm.mem": "2G", "slurm.time_limit": "1:00:01", "slurm.gres": "gpu:2"},
    )
    return layout


def _initialize(
    layout: Layout,
    *names: str,
    changes: list[tuple[str, str]] | None = None,
    broker: list[tuple[str, str]] | None = None,
) -> Path:
    added = [("add", f"launchers={name}") for name in names or ("small", "large")]
    return _daemon_setup.initialize(
        layout.workspace.root,
        changes=[
            *(layout.options if broker is None else broker),
            *added,
            ("add", f"authorized_keys={AUTHORIZED_KEY}"),
            *(changes or []),
        ],
    )


def _state(layout: Layout) -> Path:
    return layout.workspace.root / ".httk-workspace" / "daemon"


def _active(layout: Layout, state: Path | None = None) -> Path:
    return read_active_snapshot(_state(layout) if state is None else state)[0]


def _activate(layout: Layout, **options: Path) -> Path:
    return _daemon_setup.activate(layout.workspace.root, **options)[0]


def _configure(layout: Layout, *changes: tuple[str, str]) -> dict[str, object]:
    return _daemon_setup.configure(layout.workspace.root, changes)


def _stored_configuration(layout: Layout) -> dict[str, object]:
    return json.loads((_state(layout) / "configuration.json").read_bytes())


def _bundle_digest(name: str) -> str:
    metadata = json.loads((launchers_home() / name / "launcher.json").read_text(encoding="utf-8"))
    return hashlib.sha256(json.dumps(metadata, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def test_initialize_freezes_slurm_launchers_and_publishes_the_daemon_document(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    layout = _layout(tmp_path)
    data_home = tmp_path / "httk-data"
    data_home.mkdir()
    monkeypatch.setattr("httk.core.userdirs.data_home", lambda: data_home)
    control_mode = (layout.workspace.root / ".httk-workspace").stat().st_mode & 0o777
    snapshot = _initialize(layout)
    policy = load_policy(snapshot)
    assert dict(policy.launcher("small").settings) == {**CONFINED, "slurm.partition": "short", "manager.workers": "3"}
    assert dict(policy.launcher("large").settings)["slurm.time_limit"] == "1:00:01"
    assert [launcher.name for launcher in policy.launchers] == ["large", "small"]
    assert [launcher.digest for launcher in policy.launchers] == [_bundle_digest("large"), _bundle_digest("small")]
    assert policy.exchange == layout.exchange == layout.workspace.root / "exchange"
    assert policy.daemon == _state(layout)
    assert policy.snapshots == policy.daemon / "snapshots" == snapshot.parent
    assert policy.broker == policy.daemon / "broker"
    assert policy.authorized_keys == (AUTHORIZED_KEY,)
    assert (policy.bwrap, policy.sbatch, policy.cluster) == (
        layout.runtime / "bwrap",
        layout.broker / "sbatch",
        "test-cluster",
    )
    assert policy.max_submissions == 128
    assert policy.python.is_relative_to(Path(sys.prefix).resolve())
    for directory in (policy.daemon, policy.snapshots, policy.broker):
        assert directory.stat().st_mode & 0o777 == 0o700
    # Slurm writes each manager's output there and does not create a missing directory.
    assert (layout.workspace.root / "logs/launchers").is_dir()
    assert not (policy.daemon / "jobs").exists()
    assert (policy.daemon / "broker/ledger").is_dir()
    assert (policy.daemon / "active.json").is_file()
    assert (policy.daemon / "configuration.json").is_file()
    assert snapshot.is_file()
    assert response_seed_path(policy.daemon).stat().st_mode & 0o777 == 0o600
    assert list(data_home.iterdir()) == []
    assert (layout.workspace.root / ".httk-workspace").stat().st_mode & 0o777 == control_mode
    for name in ("requests", "responses", "inbox", "outbox", "outbox/rejected", "launchers"):
        assert (layout.exchange / name).is_dir()
    # Setup enables the extension: every manager on the workspace must then be confined. No marker, no staging.
    assert "exchange" in Workspace(layout.workspace.root).extensions
    assert not (layout.workspace.root / ".httk-workspace/exchange").exists()
    assert sorted(os.listdir(tmp_path / "site")) == ["workspace"]

    raw = (layout.exchange / "daemon.json").read_bytes()
    endpoint = json.loads(raw)
    assert raw.rstrip(b"\n") == json.dumps(endpoint, sort_keys=True, separators=(",", ":")).encode()
    assert (layout.exchange / "daemon.json").stat().st_mode & 0o777 == 0o644
    assert endpoint == {
        "format": "httk-workspace-daemon",
        "format_version": 4,
        "protocol_version": 5,
        "workspace_id": layout.workspace.workspace_id,
        "enrollment_id": policy.enrollment_id,
        "daemon_public_key": response_public_key(response_seed_path(policy.daemon)),
        "configuration_digest": read_active_snapshot(policy.daemon)[1],
        "configurations": {
            "small": {
                "digest": policy.configuration_digest("small"),
                "settings": {"manager.workers": "3", "slurm.partition": "short"},
            },
            "large": {
                "digest": policy.configuration_digest("large"),
                "settings": {
                    "slurm.cpus_per_task": "8",
                    "slurm.mem": "2G",
                    "slurm.gres": "gpu:2",
                    "slurm.time_limit": "01:00:01",
                    "slurm.time_limit_max": "01:00:01",
                },
            },
        },
        "request_max_age": 3600,
        "signature_algorithms": _interpreter_algorithms(),
        "key_rotation": True,
        "accepted_keys": [PublicKey.from_text(AUTHORIZED_KEY).fingerprint],
    }
    assert _active(layout) == snapshot
    configuration = policy.daemon / "configuration.json"
    assert configuration.stat().st_mode & 0o777 == 0o600
    assert _stored_configuration(layout) == {
        "format": "httk-workspace-daemon-configuration",
        "format_version": 1,
        "launchers": ["small", "large"],
        "authorized_keys": [AUTHORIZED_KEY],
        "bwrap": str(layout.runtime / "bwrap"),
        "python": str(policy.python),
        "sbatch": str(layout.broker / "sbatch"),
        "squeue": str(layout.broker / "squeue"),
        "scancel": str(layout.broker / "scancel"),
        "sacct": None,
        "slurm_conf": None,
        "max_submissions": 128,
        "force": False,
        "key_rotation": True,
    }
    with pytest.raises(ValueError, match=f"daemon directory already exists: {policy.daemon}"):
        _initialize(layout, "small")


def test_bundle_edits_take_effect_at_the_next_activation_without_another_command(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    first_snapshot = _initialize(layout)
    first = load_policy(first_snapshot)
    endpoint = (layout.exchange / "daemon.json").read_bytes()
    _rewrite_launcher("small", **{"slurm.cpus_per_task": "16", "slurm.time_limit_max": "90"})
    layout.workspace.set_setting("slurm.cpus_per_task", "32")
    assert _active(layout) == first_snapshot
    assert (layout.exchange / "daemon.json").read_bytes() == endpoint
    snapshot, changed = _daemon_setup.activate(layout.workspace.root)
    assert snapshot != first_snapshot and _active(layout) == snapshot and changed == ("small",)
    second = load_policy(snapshot)
    assert dict(second.launcher("small").settings)["slurm.cpus_per_task"] == "16"
    assert second.launcher("small").digest != first.launcher("small").digest
    assert second.launcher("large") == first.launcher("large")
    configurations = json.loads((layout.exchange / "daemon.json").read_text(encoding="utf-8"))["configurations"]
    assert (
        configurations["small"]["digest"] == second.configuration_digest("small") != first.configuration_digest("small")
    )
    assert configurations["small"]["settings"] == {
        "manager.workers": "3",
        "slurm.partition": "short",
        "slurm.cpus_per_task": "16",
        "slurm.time_limit_max": "01:30:00",
    }
    assert configurations["large"]["digest"] == first.configuration_digest("large")
    # Nothing changed since: the next activation publishes nothing, but recreates a removed launcher log directory.
    (layout.workspace.root / "logs/launchers").rmdir()
    assert _daemon_setup.activate(layout.workspace.root) == (snapshot, None)
    assert (layout.workspace.root / "logs/launchers").is_dir()
    assert not (second.daemon / "jobs").exists()
    assert sorted(path.name for path in snapshot.parent.glob("*.json")) == sorted([first_snapshot.name, snapshot.name])


def test_published_settings_are_the_allow_listed_values_with_canonical_durations() -> None:
    settings = {
        "manager.workers": "4",
        "slurm.partition": "gpu",
        "slurm.nodes": "2",
        "slurm.ntasks": 64,
        "slurm.ntasks_per_node": "32",
        "slurm.cpus_per_task": "2",
        "slurm.mem": "64G",
        "slurm.gres": "gpu:4",
        "slurm.time_limit": "30",
        "slurm.time_limit_max": "1-0",
        "slurm.account": "secret-project",
        "slurm.reservation": None,
        "environment.prelude": "module load vasp",
        "manager.launch_template": "srun {command}",
        "manager.confine": "bwrap",
        "confine.bind": "/scratch",
    }
    published = _daemon_setup.published_settings(settings)
    assert list(published) == list(_daemon_policy.PUBLISHED_LAUNCHER_SETTINGS)
    assert published == {
        **{key: settings[key] for key in _daemon_policy.PUBLISHED_LAUNCHER_SETTINGS[:-2]},
        "slurm.time_limit": "00:30:00",
        "slurm.time_limit_max": "1-00:00:00",
    }
    assert _daemon_setup.published_settings({"slurm.time_limit": "2:00:00"}) == {
        "slurm.time_limit": "02:00:00",
        "slurm.time_limit_max": "02:00:00",
    }
    assert _daemon_setup.published_settings({"slurm.mem": "4G", "slurm.gres": None}) == {"slurm.mem": "4G"}


@pytest.mark.parametrize("kind", ["daemon", "pbs", None])
def test_only_slurm_launchers_are_approved(kind: str | None, tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    path = _metadata_path("small")
    value = json.loads(path.read_text(encoding="utf-8"))
    if kind is None:
        del value["kind"]
    else:
        value["kind"] = kind
    path.write_text(json.dumps(value), encoding="utf-8")
    with pytest.raises(
        ValueError, match=f"is a {kind!r} launcher; .*only global slurm launchers.*--kind slurm --global"
    ):
        _initialize(layout, "small")
    assert not _state(layout).exists() and not layout.exchange.exists()


@pytest.mark.parametrize("confine", [None, "none"])
def test_approved_launchers_must_confine_their_managers(confine: str | None, tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    _rewrite_launcher("small", **{"manager.confine": confine})
    with pytest.raises(ValueError, match="'small' must set manager.confine=bwrap"):
        _initialize(layout, "small")


@pytest.mark.parametrize(
    ("settings", "message"),
    [
        ({"confine.readonly_paths": "relative"}, "absolute paths"),
        ({"confine.unknown": "x"}, "unknown confinement setting"),
        ({"manager.launch_mpi": "bad value"}, "manager.launch_mpi must be"),
        ({"manager.launch_arguments": "--x='open"}, "setting manager.launch_arguments does not split"),
        ({"slurm.partition": "short\nexport X=1"}, "control characters"),
        ({"manager.workers": "many"}, "manager.workers must be a positive integer"),
        ({"manager.allocation": "pbs"}, "allocation"),
        ({"slurm.sbatch_options": "--qos=high --job-name=x"}, "must not set --job-name: reserved by httk"),
        ({"slurm.sbatch_options": "--part=gpu"}, r"use slurm\.partition"),
    ],
)
def test_launcher_settings_the_dispatcher_refuses_fail_at_approval(
    settings: dict[str, str], message: str, tmp_path: Path
) -> None:
    layout = _layout(tmp_path)
    _rewrite_launcher("small", **settings)
    with pytest.raises(ValueError, match=message):
        _initialize(layout, "small")
    assert not _state(layout).exists()


@pytest.mark.parametrize(("key", "value"), [("manager.workers", "3\x7f"), ("slurm.gres", "gpu:" + "1" * 300)])
def test_a_launcher_whose_published_settings_clients_would_refuse_fails_at_approval(
    key: str, value: object, tmp_path: Path
) -> None:
    layout = _layout(tmp_path)
    _rewrite_launcher("small", **{key: value})
    with pytest.raises(ValueError, match=f"launcher 'small' setting {key} cannot be published to clients"):
        _initialize(layout, "small")
    assert not _state(layout).exists()


def test_other_launcher_settings_are_frozen_as_ordinary_slurm_settings(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    _rewrite_launcher(
        "small",
        **{
            "slurm.qos": "high",
            "slurm.ntasks": 4,
            "environment.prelude": "module load x",
            "slurm.sbatch_options": "--qos=high",
        },
    )
    settings = dict(load_policy(_initialize(layout, "small")).launcher("small").settings)
    assert (settings["slurm.qos"], settings["slurm.ntasks"], settings["environment.prelude"]) == (
        "high",
        4,
        "module load x",
    )
    # Frozen with the launcher, but operator configuration: never published to clients.
    assert settings["slurm.sbatch_options"] == "--qos=high"
    published = json.loads((layout.exchange / "daemon.json").read_bytes())["configurations"]["small"]["settings"]
    assert published == {"manager.workers": "3", "slurm.partition": "short", "slurm.ntasks": 4}


def test_slurm_export_default_keeps_the_digest_and_nil_changes_it(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    # Without slurm.export the frozen content, and so the digest, is what it was before the setting existed.
    default_digest = _bundle_digest("small")
    policy = load_policy(_initialize(layout, "small"))
    assert policy.launcher("small").digest == default_digest
    assert "slurm.export" not in dict(policy.launcher("small").settings)
    # NIL is a different frozen configuration, so both the bundle digest and the configuration digest change.
    _rewrite_launcher("small", **{"slurm.export": "NIL"})
    reloaded = load_policy(_activate(layout))
    assert dict(reloaded.launcher("small").settings)["slurm.export"] == "NIL"
    assert reloaded.launcher("small").digest == _bundle_digest("small") != default_digest
    assert reloaded.configuration_digest("small") != policy.configuration_digest("small")


@pytest.mark.parametrize("value", ["ALL", "none", " NONE", "NONE\n", ""])
def test_slurm_export_invalid_value_fails_at_approval(value: str, tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    _rewrite_launcher("small", **{"slurm.export": value})
    with pytest.raises(ValueError, match="slurm.export must be exactly"):
        _initialize(layout, "small")
    assert not _state(layout).exists()


def test_a_launcher_executable_differing_from_the_packaged_template_is_accepted(tmp_path: Path) -> None:
    # The broker submits through the installed launch runtime and never runs the bundle's executable.
    layout = _layout(tmp_path)
    _executable(launchers_home() / "small" / "launcher", "#!/bin/sh\nexec site-launcher \"$@\"\n")
    snapshot = _initialize(layout, "small")
    assert load_policy(snapshot).launcher("small").digest == _bundle_digest("small")
    _executable(launchers_home() / "small" / "launcher", "#!/bin/sh\nexec other-launcher \"$@\"\n")
    assert _daemon_setup.activate(layout.workspace.root) == (snapshot, None)


def test_setup_never_runs_a_launcher_bundle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    layout = _layout(tmp_path)

    def refuse(*_args: object, **_kwargs: object) -> None:
        pytest.fail("setup must not run a launcher operation")

    monkeypatch.setattr(launchers, "run_launcher", refuse)
    monkeypatch.setattr(launchers.subprocess, "run", refuse)
    _initialize(layout)
    _configure(layout, ("remove", "launchers=small"), ("set", "force=true"))
    _activate(layout)


def test_project_launchers_are_never_consulted(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    project = tmp_path / "project"
    initialize_project(project, name="daemon-setup")
    add_launcher("local", template="slurm", project=project, settings=CONFINED)
    with pytest.raises(ValueError, match="unknown global launcher: 'local'"):
        _initialize(layout, "local")


def test_launcher_names_must_be_daemon_configuration_names(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    _launcher("Upper")
    with pytest.raises(ValueError, match="daemon launcher names must match"):
        _initialize(layout, "Upper")
    with pytest.raises(ValueError, match="names must be unique"):
        _initialize(layout, "small", changes=[("set", "launchers=small,small")])


def test_workspace_alias_initializes_and_hands_canonical_path_to_bootstrap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    layout = _layout(tmp_path)
    alias = tmp_path / "workspace-alias"
    alias.symlink_to(layout.workspace.root, target_is_directory=True)
    changes = [*layout.options, ("add", "launchers=small"), ("add", f"authorized_keys={AUTHORIZED_KEY}")]
    snapshot = _daemon_setup.initialize(alias, changes=changes)
    observed: list[object] = []

    monkeypatch.setattr(_daemon_cli, "_close_inherited", lambda: None)
    monkeypatch.setattr(_daemon_cli.os, "chdir", lambda _path: None)
    monkeypatch.setattr(_daemon_cli.os, "dup2", lambda *_args, **_kwargs: None)

    def refuse_exec(executable: str, argv: list[str], environment: dict[str, str]) -> None:
        observed.extend([executable, argv, environment])
        raise OSError("inspection stop")

    monkeypatch.setattr(_daemon_cli.os, "execve", refuse_exec)
    assert _daemon_cli.command(["run", str(alias), "--once"], program="httk") == 2
    argv = observed[1]
    assert isinstance(argv, list)
    assert "--mode" not in argv
    assert argv[argv.index("--workspace") + 1] == str(layout.workspace.root)
    assert argv[argv.index("--policy") + 1] == str(snapshot)


def _pass_sandbox_check(monkeypatch: pytest.MonkeyPatch) -> None:
    # Setup ends with the real sandboxed check, which needs user namespaces this host lacks.
    monkeypatch.setattr(_daemon_cli.subprocess, "run", lambda argv, **_kwargs: subprocess.CompletedProcess(argv, 0))


def _broker_arguments(layout: Layout) -> list[str]:
    return [item for _operation, item in layout.options]


def test_relative_cli_paths_initialize_from_inside_the_workspace_and_print_the_configuration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    layout = _layout(tmp_path)
    _pass_sandbox_check(monkeypatch)
    monkeypatch.chdir(layout.workspace.root)
    arguments = ["init", ".", "--add", "launchers=large"]
    arguments += ["--add", f"authorized_keys={AUTHORIZED_KEY}"]
    broker = _broker_arguments(layout)
    broker[broker.index(f"sbatch={layout.broker / 'sbatch'}")] = "sbatch=../../broker/sbatch"
    assert _daemon_cli.command([*arguments, *broker, "max_submissions=7"], program="httk") == 0
    output = capsys.readouterr().out.splitlines()
    assert output[-1] == "sandbox check passed"
    assert {
        "launchers=large",
        f"authorized_keys={AUTHORIZED_KEY}",
        "max_submissions=7",
        "cluster: test-cluster",
    } <= set(output)
    policy = load_policy(_active(layout))
    assert (policy.sbatch, policy.max_submissions) == (layout.broker / "sbatch", 7)
    assert (layout.exchange / "daemon.json").is_file()


def test_old_daemon_flags_are_gone(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    layout = _layout(tmp_path)
    workspace = str(layout.workspace.root)
    for arguments in (
        [workspace, "--reload"],
        [workspace, "--initialize"],
        ["run", workspace, "--set", "cluster=c"],
        ["check", workspace, "--force"],
        ["configure", workspace, "--launcher", "small"],
        ["set", workspace, "--launcher", "small"],
        ["init", workspace, "--set", "cluster=c"],
    ):
        assert _daemon_cli.command(arguments, program="httk") == 2
        assert "error:" in capsys.readouterr().err


def test_initialize_enables_the_exchange_without_a_dedicated_parent_or_staging(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    reports: list[str] = []
    snapshot = _daemon_setup.initialize(
        layout.workspace.root,
        changes=[*layout.options, ("add", "launchers=small"), ("add", f"authorized_keys={AUTHORIZED_KEY}")],
        report=reports.append,
    )
    assert reports == [f"enabled the exchange extension of {layout.workspace.root}: {layout.exchange}"]
    assert "exchange" in Workspace(layout.workspace.root).extensions
    for name in ("requests", "responses", "inbox", "outbox", "outbox/rejected", "launchers"):
        assert (layout.exchange / name).is_dir()
    # None of the removed artifacts: staging, enrollment marker, withdrawn directory, endpoint, sibling exchange.
    assert not (layout.workspace.root / ".httk-workspace" / "exchange").exists()
    assert not (layout.exchange / "outbox" / "withdrawn").exists() and not (layout.exchange / "endpoint.json").exists()
    assert sorted(os.listdir(tmp_path / "site")) == ["workspace"]
    # Already enabled: nothing is reported again, and a second enrollment elsewhere keeps the exchange.
    assert load_policy(snapshot).exchange == layout.exchange


def test_daemon_init_enables_the_exchange_once_and_accepts_an_enabled_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from httk.workflow._exchange import enable_exchange

    _pass_sandbox_check(monkeypatch)
    layout = _layout(tmp_path)
    setup = [*_broker_arguments(layout), "--add", "launchers=small", "--add", f"authorized_keys={AUTHORIZED_KEY}"]
    assert _daemon_cli.command(["init", str(layout.workspace.root), *setup], program="httk daemon") == 0
    enabled = f"enabled the exchange extension of {layout.workspace.root}: {layout.exchange}"
    assert enabled in capsys.readouterr().out.splitlines()
    assert "exchange" in Workspace(layout.workspace.root).extensions and (layout.exchange / "daemon.json").is_file()
    # A workspace whose exchange is enabled already enrolls without enabling it again.
    other = Workspace.initialize(tmp_path / "other")
    assert enable_exchange(other)
    assert _daemon_cli.command(["init", str(other.root), *setup], program="httk daemon") == 0
    output = capsys.readouterr().out
    assert "enabled the exchange extension" not in output and (other.root / "exchange" / "daemon.json").is_file()


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("slurm.cpus_per_task", "2048"),
        ("slurm.mem", "2T"),
        ("slurm.time_limit", "8-0"),
        ("slurm.time_limit_max", "8-0"),
    ],
)
def test_sanity_limits_apply_at_setup_unless_forced(key: str, value: str, tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    _rewrite_launcher("small", **{key: value})
    with pytest.raises(ValueError, match=key.replace(".", r"\.") + ".*set force=true"):
        _initialize(layout, "small")
    assert not _state(layout).exists()
    assert not layout.exchange.exists()
    snapshot = _initialize(layout, "small", changes=[("set", "force=true")])
    assert _stored_configuration(layout)["force"] is True
    assert dict(load_policy(snapshot).launcher("small").settings)[key] == value


@pytest.mark.parametrize("key", ["slurm.mem", "slurm.time_limit", "slurm.time_limit_max", "slurm.cpus_per_task"])
def test_force_does_not_lift_the_hard_ceiling(key: str, tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    _rewrite_launcher("small", **{key: str(2**31)})
    with pytest.raises(ValueError, match=key.replace(".", r"\.")) as refusal:
        _initialize(layout, "small", changes=[("set", "force=true")])
    assert "force=true" not in str(refusal.value)


@pytest.mark.parametrize(
    ("key", "value"),
    # A non-ASCII digit would reach the submitted script, which no Slurm duration parser accepts.
    [("slurm.time_limit_max", "soon"), ("slurm.time_limit_max", "0"), ("slurm.time_limit", "1:٣")],
)
def test_an_invalid_time_limit_is_refused_at_setup(key: str, value: str, tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    _rewrite_launcher("small", **{key: value})
    with pytest.raises(ValueError, match=key.replace(".", r"\.") + r"\b"):
        _initialize(layout, "small", changes=[("set", "force=true")])


def test_force_is_persisted_and_honoured_at_activation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    layout = _layout(tmp_path)
    _pass_sandbox_check(monkeypatch)
    monkeypatch.setattr(_daemon_cli.os, "execve", lambda *_args: pytest.fail("a refused activation must not exec"))
    workspace = str(layout.workspace.root)
    setup = ["--add", "launchers=small", "--add", f"authorized_keys={AUTHORIZED_KEY}", *_broker_arguments(layout)]
    assert _daemon_cli.command(["init", workspace, *setup], program="httk") == 0
    old = _active(layout)
    _rewrite_launcher("small", **{"slurm.mem": "2T"})
    capsys.readouterr()
    for mode in ("check", "run"):
        assert _daemon_cli.command([mode, workspace], program="httk") == 2
        assert "slurm.mem" in capsys.readouterr().err
    assert _active(layout) == old
    assert _daemon_cli.command(["set", workspace, "force=true"], program="httk") == 0
    assert "force=true" in capsys.readouterr().out.splitlines()
    assert _stored_configuration(layout)["force"] is True
    active = load_policy(_activate(layout))
    assert dict(active.launcher("small").settings)["slurm.mem"] == "2T"


@pytest.mark.parametrize(
    ("text", "expected"),
    [("2", 2), ("2:01", 3), ("1:02:01", 63), ("1-2", 1560), ("1-2:03", 1563), ("1-2:03:01", 1564), (90, 90)],
)
def test_slurm_time_forms_normalize_to_bounded_minutes(text: object, expected: int) -> None:
    assert _daemon_setup._time_minutes(text) == expected


@pytest.mark.parametrize("value", [True, 1.0, 0, "0", "UNLIMITED", "1:60", "1-24", float("inf")])
def test_slurm_time_refuses_noncanonical_or_unbounded_values(value: object) -> None:
    with pytest.raises(ValueError):
        _daemon_setup._time_minutes(value)


@pytest.mark.parametrize(("text", "expected"), [("1", 1), ("1K", 1), ("1025K", 2), ("3M", 3), ("2G", 2048), (64, 64)])
def test_slurm_memory_forms_normalize_to_mebibytes(text: object, expected: int) -> None:
    assert _daemon_setup._memory_mb(text) == expected


@pytest.mark.parametrize("value", [True, 1.5, 0, "0", "2P", "-1", " 1G"])
def test_slurm_memory_refuses_malformed_values(value: object) -> None:
    with pytest.raises(ValueError, match="slurm.mem"):
        _daemon_setup._memory_mb(value)


def test_activation_keeps_the_saved_configuration_without_rediscovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    layout = _layout(tmp_path)
    first_path = _initialize(layout, changes=[("set", "max_submissions=9")])
    first = load_policy(first_path)
    _rewrite_launcher("small", **{"slurm.cpus_per_task": "16"})
    other = tmp_path / "other-broker"
    _executable(other / "sbatch")
    monkeypatch.setenv("PATH", f"{other}:{os.environ['PATH']}")
    second_path = _activate(layout)
    second = load_policy(second_path)
    assert first_path.is_file() and second_path != first_path
    assert second.enrollment_id == first.enrollment_id
    assert [launcher.name for launcher in second.launchers] == ["large", "small"]
    assert second.authorized_keys == first.authorized_keys
    for field in ("bwrap", "python", "sbatch", "squeue", "scancel", "sacct", "cluster", "slurm_conf"):
        assert getattr(second, field) == getattr(first, field)
    assert second.max_submissions == 9
    assert dict(second.launcher("small").settings)["slurm.cpus_per_task"] == "16"


def test_a_failed_initialize_leaves_an_enabled_exchange_without_a_daemon_document(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    layout = _layout(tmp_path)

    def fail(_policy: object) -> None:
        raise OSError("daemon document write failed")

    monkeypatch.setattr(_daemon_setup, "_write_daemon_document", fail)
    with pytest.raises(OSError, match="daemon document write failed"):
        _initialize(layout)
    # The extension is a valid state on its own; no daemon is advertised.
    assert "exchange" in Workspace(layout.workspace.root).extensions and (layout.exchange / "inbox").is_dir()
    assert not os.path.lexists(layout.exchange / "daemon.json")


def test_a_failed_exchange_enable_leaves_no_enrollment_and_init_runs_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from httk.workflow import _exchange

    layout = _layout(tmp_path)
    rename = os.rename

    def cross_device(src: object, dst: object, **arguments: object) -> None:
        # The rename probe between .httk-workspace/tmp and exchange/ crosses filesystems.
        if ".probe." in str(src) and str(dst).startswith(str(layout.exchange)):
            raise OSError(errno.EXDEV, "Invalid cross-device link")
        rename(src, dst, **arguments)  # type: ignore[arg-type]

    with monkeypatch.context() as patched:
        patched.setattr(os, "rename", cross_device)
        with pytest.raises(_exchange.ExchangeUnavailableError, match="different filesystems"):
            _initialize(layout)
    assert not os.path.lexists(_state(layout))
    assert "exchange" not in Workspace(layout.workspace.root).extensions
    # Once the cause is gone, init runs again on the same workspace.
    policy = load_policy(_initialize(layout))
    assert policy.daemon == _state(layout) and (layout.exchange / "daemon.json").is_file()
    assert "exchange" in Workspace(layout.workspace.root).extensions


@pytest.mark.parametrize("step", ["_publish", "Ledger"])
def test_a_failure_before_the_enable_leaves_the_exchange_extension_off(
    step: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    layout = _layout(tmp_path)

    def fail(*_args: object, **_kwargs: object) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(_daemon_setup, step, fail)
    with pytest.raises(OSError, match="No space left"):
        _initialize(layout)
    # The extension is irreversible and makes every unconfined manager refuse: it is enabled only last.
    assert "exchange" not in Workspace(layout.workspace.root).extensions
    assert not layout.exchange.exists()


def test_activation_reinstalls_the_daemon_document_and_never_follows_a_client_symlink(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    policy = load_policy(_initialize(layout))
    document = layout.exchange / "daemon.json"
    original = document.read_bytes()
    document.unlink()
    _activate(layout)
    assert document.read_bytes() == original
    # A client replaced the document with a symlink to a file it wants overwritten: it is replaced, not followed.
    victim = tmp_path / "victim"
    victim.write_text("untouched", encoding="utf-8")
    document.unlink()
    document.symlink_to(victim)
    assert _daemon_setup.activate(layout.workspace.root) == (_active(layout), None)
    assert not document.is_symlink() and document.read_bytes() == original
    assert victim.read_text(encoding="utf-8") == "untouched"
    assert json.loads(original)["enrollment_id"] == policy.enrollment_id


def test_a_missing_configuration_is_refused_with_the_way_to_recreate_the_enrollment(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    snapshot = _initialize(layout, changes=[("set", "max_submissions=9")])
    (_state(layout) / "configuration.json").unlink()
    for call in (
        lambda: _daemon_setup.activate(layout.workspace.root),
        lambda: _daemon_setup.describe(layout.workspace.root),
        lambda: _configure(layout, ("set", "max_submissions=3")),
    ):
        with pytest.raises(ValueError, match=r"has no configuration\.json.*not migrated.*daemon init"):
            call()
    assert not (_state(layout) / "configuration.json").exists() and _active(layout) == snapshot


def test_configure_changes_lists_and_scalars(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    first = _initialize(layout)
    description = _configure(
        layout,
        ("remove", "launchers=small"),
        ("add", f"authorized_keys={OTHER_KEY}"),
        ("remove", f"authorized_keys={AUTHORIZED_KEY}"),
        ("add", "launchers=large"),
        ("set", "max_submissions=5"),
    )
    configuration = description["configuration"]
    assert isinstance(configuration, dict)
    assert (configuration["launchers"], configuration["authorized_keys"]) == (["large"], [OTHER_KEY])
    assert configuration["max_submissions"] == 5
    assert _stored_configuration(layout) == {
        "format": "httk-workspace-daemon-configuration",
        "format_version": 1,
        **configuration,
    }
    # configure publishes nothing; the change waits for the next activation.
    assert _active(layout) == first
    second = load_policy(_activate(layout))
    assert [launcher.name for launcher in second.launchers] == ["large"]
    assert (second.authorized_keys, second.max_submissions) == ((OTHER_KEY,), 5)
    endpoint = json.loads((layout.exchange / "daemon.json").read_text(encoding="utf-8"))
    assert set(endpoint["configurations"]) == {"large"}
    assert _configure(layout, ("set", "launchers=small,large"))["configuration"]["launchers"] == ["small", "large"]  # type: ignore[index]


class _Gateway(SlurmGateway):
    """Submit without a scheduler, counting submissions."""

    def __init__(self, policy: Policy) -> None:
        self.policy = policy
        self.submissions: list[str] = []

    def check(self) -> None:
        pass

    def submit(
        self,
        launcher: ApprovedLauncher,
        handle: str,
        *,
        operator_key: str,
        time_limit: str | None = None,
        predecessors: Sequence[str] = (),
    ) -> Submission:
        self.submissions.append(handle)
        return Submission(str(41 + len(self.submissions)), self.policy.cluster)


def _broker(policy: Policy, snapshot: Path, stack: ExitStack) -> Broker:
    """Open one daemon instance the way the service does, serving *snapshot*."""

    ledger = stack.enter_context(
        Ledger(
            policy.broker,
            policy.workspace_id,
            policy.enrollment_id,
            max_records=policy.max_records,
            max_submissions=policy.max_submissions,
        )
    )
    return Broker(
        policy,
        _Gateway(policy),
        ledger,
        stack.enter_context(MailboxDirectory(policy.requests)),
        stack.enter_context(MailboxDirectory(policy.responses)),
        response_seed=response_seed_path(policy.daemon),
        activation=_daemon_service._activation_check(policy.daemon, snapshot, policy),
    )


def test_activation_retires_running_daemons_at_their_next_admission_or_decision(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    seed = tmp_path / "operator.seed"
    seed.write_bytes(base64.b64encode(bytes([7]) * 32) + b"\n")
    seed.chmod(0o600)
    operator_key = identity_public_key(seed)
    assert operator_key is not None
    first = _initialize(layout, "small", changes=[("add", f"authorized_keys={operator_key}")])
    old = load_policy(first)
    other = tmp_path / "other-broker"
    _executable(other / "sbatch")
    stop = threading.Event()

    def start(number: int, policy: Policy) -> Request:
        request = Request(
            f"{number:032x}",
            policy.workspace_id,
            "start_manager",
            profile="small",
            enrollment_id=policy.enrollment_id,
            configuration_digest=policy.configuration_digest("small"),
        )
        signed = sign_request(request, seed_path=seed)
        (policy.requests / f"{request.request_id}.json").write_bytes(encode_request(signed))
        return signed

    def answer(policy: Policy, request: Request) -> Response:
        return decode_response((policy.responses / f"{request.request_id}.json").read_bytes())

    with ExitStack() as stack:
        running = _broker(old, first, stack)
        served = start(1, old)
        running.process_once(stop)
        assert answer(old, served).outcome == "submitted" and not running.retired

        # The operator activates a changed configuration while the daemon runs: nothing waits for it.
        _configure(layout, ("set", f"sbatch={other / 'sbatch'}"))
        second, changed = _daemon_setup.activate(layout.workspace.root)
        assert changed == () and second != first and _active(layout) == second
        late = start(2, old)
        running.process_once(stop)
        assert running.retired and running.ledger.lookup_request(late.request_id) is None
        assert (old.requests / f"{late.request_id}.json").exists()  # left for the successor

        # The successor serves the new snapshot and refuses the old configuration digest.
        new = load_policy(second)
        successor = _broker(new, second, stack)
        successor.process_once(stop)
        assert (answer(new, late).outcome, answer(new, late).reason) == ("refused", "stale_configuration")

        # Another activation lands between the successor's admission and its decision: no decision is made.
        pending = start(3, new)

        def activate_again(step: str) -> None:
            if step == "ledger.anchored":
                _configure(layout, ("set", f"sbatch={layout.broker / 'sbatch'}"))
                _daemon_setup.activate(layout.workspace.root)

        _daemon_state._HOOK = activate_again
        try:
            successor.process_once(stop)
        finally:
            _daemon_state._HOOK = None
        entry = successor.ledger.lookup_request(pending.request_id)
        assert successor.retired and entry is not None and entry.state == "received"
        assert not cast(_Gateway, successor.gateway).submissions

        third = _active(layout)
        newest = load_policy(third)
        _broker(newest, third, stack).process_once(stop)
        assert (answer(newest, pending).outcome, answer(newest, pending).reason) == ("refused", "stale_configuration")
        assert cast(_Gateway, running.gateway).submissions and len(cast(_Gateway, running.gateway).submissions) == 1


def test_activation_refuses_an_sqlite_ledger_with_the_way_forward(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    snapshot = _initialize(layout)
    (_state(layout) / "broker" / "ledger.sqlite3").write_bytes(b"SQLite format 3\x00")
    with pytest.raises(LedgerError, match=r"no migration.*daemon init"):
        _activate(layout)
    assert _active(layout) == snapshot


def test_configure_accepts_slurm_client_changes_but_refuses_fixed_connection_changes(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    first = load_policy(_initialize(layout))
    other = tmp_path / "other-broker"
    for name in ("sbatch", "squeue", "scancel"):
        _executable(other / name)
    # Activation probes the configured interpreter, so this one must be a real one.
    _executable(other / "python3", f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
    _configure(
        layout,
        ("set", f"sbatch={other / 'sbatch'}"),
        ("set", f"python={other / 'python3'}"),
        ("set", "max_submissions=3"),
    )
    active, changed_launchers = _daemon_setup.activate(layout.workspace.root)
    assert changed_launchers == ()
    changed = load_policy(active)
    assert (changed.sbatch, changed.python, changed.max_submissions) == (other / "sbatch", other / "python3", 3)
    assert changed.squeue == first.squeue
    assert changed.configuration_digest("small") != first.configuration_digest("small")
    for key in ("cluster", "scontrol"):
        with pytest.raises(ValueError, match=f"{key} is fixed by the enrollment; .*new enrollment"):
            _configure(layout, ("set", f"{key}=another-cluster"))
    assert _active(layout) == active


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (("set", "nope=1"), "unknown daemon configuration key 'nope'; valid keys: launchers, authorized_keys, bwrap"),
        (("set", "launchers"), "expects KEY=VALUE"),
        (("add", "max_submissions=3"), "--add applies only to the list keys"),
        (("remove", "launchers=absent"), "does not contain 'absent'"),
        (("set", "force=yes"), "force must be true or false"),
        (("set", "max_submissions=0"), "max_submissions"),
        (("set", "max_submissions=5000"), "max_submissions"),
        (("set", "bwrap="), "bwrap requires a value"),
        (("set", "sbatch=/absent/sbatch"), "sbatch"),
        (("add", "launchers=unknown"), "unknown global launcher: 'unknown'"),
        (("set", "launchers="), "at least one daemon launcher"),
        (("set", "authorized_keys=ed25519:bad"), "canonical public keys"),
    ],
)
def test_configure_refuses_an_invalid_change_or_result_without_saving(
    change: tuple[str, str], message: str, tmp_path: Path
) -> None:
    layout = _layout(tmp_path)
    _initialize(layout)
    saved = (_state(layout) / "configuration.json").read_bytes()
    with pytest.raises(ValueError, match=message):
        _configure(layout, ("set", "max_submissions=7"), change)
    assert (_state(layout) / "configuration.json").read_bytes() == saved


def test_show_prints_the_enrollment_and_the_configuration(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    layout = _layout(tmp_path)
    policy = load_policy(_initialize(layout))
    workspace = str(layout.workspace.root)
    assert _daemon_cli.command(["show", workspace], program="httk") == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[:7] == [
        f"workspace: {layout.workspace.root}",
        f"workspace_id: {policy.workspace_id}",
        f"enrollment_id: {policy.enrollment_id}",
        f"exchange: {layout.exchange}",
        f"daemon: {policy.daemon}",
        "cluster: test-cluster",
        "key_rotation_active: true",
    ]
    assert lines[7:9] == ["launchers=small,large", f"authorized_keys={AUTHORIZED_KEY}"]
    assert lines[-5:] == ["sacct=", "slurm_conf=", "max_submissions=128", "force=false", "key_rotation=true"]
    assert _daemon_cli.command(["show", workspace, "--json"], program="httk") == 0
    document = json.loads(capsys.readouterr().out)
    assert document == _daemon_setup.describe(layout.workspace.root)
    assert document["configuration"]["launchers"] == ["small", "large"]
    assert document["configuration"]["force"] is False and document["configuration"]["sacct"] is None
    assert "state" not in document and "snapshots" not in document


def test_set_through_the_cli_prints_the_configuration_and_when_it_applies(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    layout = _layout(tmp_path)
    _initialize(layout)
    workspace = str(layout.workspace.root)
    arguments = ["set", workspace, "--remove", "launchers=large", "slurm_conf="]
    arguments += ["--add", f"authorized_keys={OTHER_KEY}"]
    assert _daemon_cli.command(arguments, program="httk") == 0
    lines = capsys.readouterr().out.splitlines()
    assert "launchers=small" in lines and f"authorized_keys={AUTHORIZED_KEY},{OTHER_KEY}" in lines
    assert f"httk daemon reload {workspace}" in lines[-1]
    assert f"httk daemon run {workspace}" in lines[-1]
    assert _daemon_cli.command(["set", workspace, "cluster=x"], program="httk") == 2
    assert "cluster is fixed by the enrollment" in capsys.readouterr().err


def test_reload_activates_a_changed_bundle_without_a_running_daemon(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    layout = _layout(tmp_path)
    first = _initialize(layout)
    capsys.readouterr()
    workspace = str(layout.workspace.root)
    assert _daemon_cli.command(["reload", workspace], program="httk") == 0
    assert "unchanged" in capsys.readouterr().out and _active(layout) == first
    _rewrite_launcher("small", **{"slurm.cpus_per_task": "16"})
    assert _daemon_cli.command(["reload", workspace], program="httk") == 0
    assert "changed launchers: small" in capsys.readouterr().out
    assert _active(layout) != first
    assert dict(load_policy(_active(layout)).launcher("small").settings)["slurm.cpus_per_task"] == "16"
    _rewrite_launcher("small", **{"manager.confine": None})
    assert _daemon_cli.command(["reload", workspace], program="httk") == 2
    assert "httk daemon: " in capsys.readouterr().err


def test_a_restart_selects_again_when_a_reload_moves_the_pointer_during_selection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    layout = _layout(tmp_path)
    first = _initialize(layout)
    _rewrite_launcher("small", **{"slurm.cpus_per_task": "16"})
    second = _activate(layout)
    assert second != first
    real = _daemon_setup.read_active_snapshot
    stale = (first, real(_state(layout))[1])  # what the pointer named before the reload, as far as paths go
    reads: list[None] = []

    def read(state: Path) -> tuple[Path, str]:
        # The selection and _active() read the pointer before the reload; verification reads it after.
        reads.append(None)
        return stale if len(reads) <= 2 else real(state)

    monkeypatch.setattr(_daemon_setup, "read_active_snapshot", read)
    assert _daemon_cli._restart_snapshot(layout.workspace.root) == second
    # A same-path mismatch is not a reload: it fails at once with the diagnostic.
    reads.clear()
    monkeypatch.setattr(_daemon_setup, "read_active_snapshot", lambda _state: stale)
    with pytest.raises(ValueError, match="stale or mismatched"):
        _daemon_cli._restart_snapshot(layout.workspace.root)
    monkeypatch.setattr(_daemon_setup, "read_active_snapshot", real)
    (_state(layout) / "active.json").unlink()
    with pytest.raises(OSError):
        _daemon_cli._restart_snapshot(layout.workspace.root)


@pytest.mark.parametrize("source", ["declared", "environment", "default", "none"])
def test_effective_slurm_configuration_precedence_drives_policy(
    source: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    layout = _layout(tmp_path)
    configurations = {}
    for name in ("declared", "environment", "default"):
        directory = tmp_path / f"slurm-{name}"
        directory.mkdir()
        configurations[name] = directory / "slurm.conf"
        configurations[name].write_text(f"ClusterName={name}\n", encoding="utf-8")
    monkeypatch.setenv("SLURM_CONF", str(configurations["environment"]))
    monkeypatch.setattr(_daemon_setup, "_DEFAULT_SLURM_CONF", configurations["default"])
    options = layout.options[:-1]
    if source == "declared":
        options.append(("set", f"slurm_conf={configurations['declared']}"))
    elif source == "default":
        monkeypatch.setenv("SLURM_CONF", "relative/slurm.conf")
    elif source == "none":
        monkeypatch.delenv("SLURM_CONF")
        configurations["default"].unlink()
        options.append(("set", "cluster=test-cluster"))
    policy = load_policy(_initialize(layout, broker=options))
    if source == "none":
        assert policy.slurm_conf is None
        assert policy.cluster == "test-cluster"
    else:
        assert policy.slurm_conf == configurations[source]
        assert policy.cluster == source
    digests = {name: policy.configuration_digest(name) for name in ("small", "large")}
    published = json.loads((layout.exchange / "daemon.json").read_text(encoding="utf-8"))["configurations"]
    assert {name: entry["digest"] for name, entry in published.items()} == digests
    # Activation keeps the saved file; a configured one never changes the enrollment's fixed cluster.
    other = tmp_path / "slurm-other"
    other.mkdir()
    (other / "slurm.conf").write_text(f"ClusterName=other-{source}\n", encoding="utf-8")
    monkeypatch.setenv("SLURM_CONF", str(other / "slurm.conf"))
    assert load_policy(_activate(layout)).slurm_conf == policy.slurm_conf
    _configure(layout, ("set", f"slurm_conf={other / 'slurm.conf'}"))
    changed = load_policy(_activate(layout))
    assert (changed.slurm_conf, changed.cluster) == (other / "slurm.conf", policy.cluster)


def test_slurm_conf_without_cluster_uses_bounded_scontrol_with_fixed_conf(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    slurm_conf = layout.broker / "slurm.conf"
    slurm_conf.write_text("Include extra.conf\n", encoding="utf-8")
    log = tmp_path / "scontrol.log"
    scontrol = _executable(
        layout.broker / "scontrol",
        f"#!/bin/sh\nprintf '%s' \"$SLURM_CONF\" > {log}\nprintf 'ClusterName = discovered-cluster\\n'\n",
    )
    options = [*layout.options[:-1], ("set", f"slurm_conf={slurm_conf}"), ("set", f"scontrol={scontrol}")]
    policy = load_policy(_initialize(layout, "small", broker=options))
    assert policy.cluster == "discovered-cluster"
    assert log.read_text(encoding="utf-8") == str(slurm_conf)


def test_unset_broker_tools_are_discovered_on_the_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    layout = _layout(tmp_path)
    monkeypatch.setenv("PATH", str(layout.broker))
    with pytest.raises(ValueError, match="bwrap"):
        _initialize(layout, "small", broker=layout.options[1:])
    monkeypatch.setenv("PATH", f"{layout.runtime}:{layout.broker}")
    policy = load_policy(_initialize(layout, "small", broker=[("set", "cluster=test-cluster")]))
    assert (policy.bwrap, policy.sbatch, policy.squeue) == (
        layout.runtime / "bwrap",
        layout.broker / "sbatch",
        layout.broker / "squeue",
    )


def test_duplicate_and_oversized_launcher_metadata_are_bounded(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    metadata = _metadata_path("small")
    metadata.write_text('{"format":"httk-manager-launcher","format":"duplicate"}', encoding="utf-8")
    with pytest.raises(ValueError, match="invalid launcher metadata JSON"):
        _initialize(layout, "small")
    metadata.write_text("{" + '"padding":"' + "x" * (64 * 1024) + '"}', encoding="utf-8")
    with pytest.raises(ValueError, match="too large"):
        _initialize(layout, "small")


def test_oversized_compiled_policy_fails_without_enrollment_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    layout = _layout(tmp_path)
    monkeypatch.setattr(_daemon_setup, "_MAX_RUNTIME_POLICY_BYTES", 64 * 1024)
    _rewrite_launcher("small", **{"environment.prelude": "x" * (32 * 1024)})
    _rewrite_launcher("large", **{"environment.prelude": "x" * (32 * 1024)})
    with pytest.raises(ValueError, match="compiled runtime policy"):
        _initialize(layout)
    assert not _state(layout).exists()
    assert not layout.exchange.exists()


def test_exact_runtime_policy_size_limit_round_trips_without_an_extra_byte(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    layout = _layout(tmp_path)
    configuration = _daemon_setup._Configuration(
        launchers=("small",),
        authorized_keys=(AUTHORIZED_KEY,),
        bwrap=layout.runtime / "bwrap",
        python=_daemon_setup._running_python(),
        sbatch=layout.broker / "sbatch",
        squeue=layout.broker / "squeue",
        scancel=layout.broker / "scancel",
        sacct=None,
        slurm_conf=None,
        max_submissions=128,
        force=False,
    )
    compiled: Policy = _daemon_setup._compile(
        layout.workspace.root,
        "0" * 32,
        "test-cluster",
        configuration,
    )
    canonical = _daemon_setup._canonical_bytes(_daemon_setup.policy_document(compiled))
    monkeypatch.setattr(_daemon_setup, "_MAX_RUNTIME_POLICY_BYTES", len(canonical))
    monkeypatch.setattr(_daemon_policy, "MAX_POLICY_BYTES", len(canonical))
    snapshot = _initialize(layout, "small")
    assert snapshot.stat().st_size == len(canonical)
    assert load_policy(snapshot).workspace_id == compiled.workspace_id


def test_partial_initialization_is_preserved_and_never_retried(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    layout = _layout(tmp_path)

    def fail_snapshot(_path: Path, _data: bytes) -> None:
        raise OSError("injected snapshot failure")

    monkeypatch.setattr(_daemon_setup, "_write_exclusive", fail_snapshot)
    with pytest.raises(OSError, match="injected"):
        _initialize(layout, "small")
    state = _state(layout)
    assert (state / "broker" / "ledger" / "format").is_file()
    assert (state / "response.seed").is_file()
    assert not (state / "active.json").exists()
    assert not (layout.exchange / "daemon.json").exists()
    with pytest.raises(ValueError, match="daemon directory already exists"):
        _initialize(layout, "small")


def test_interrupted_snapshot_write_never_leaves_a_partial_hash_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "snapshots"
    root.mkdir(mode=0o700)
    destination = root / "snapshot.json"
    original_write = _daemon_setup.os.write
    calls = 0

    def fail_after_prefix(descriptor: int, data: bytes) -> int:
        nonlocal calls
        calls += 1
        if calls == 1:
            return original_write(descriptor, data[:3])
        raise OSError("injected snapshot write failure")

    monkeypatch.setattr(_daemon_setup.os, "write", fail_after_prefix)
    with pytest.raises(OSError, match="injected"):
        _daemon_setup._write_exclusive(destination, b"complete-policy")
    assert not destination.exists()
    assert list(root.iterdir()) == []


@pytest.mark.parametrize("failure", ["before_install", "after_install"])
def test_activation_snapshot_failure_keeps_old_active_and_retry_recovers(
    failure: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    layout = _layout(tmp_path)
    old_snapshot = _initialize(layout, "small")
    old_endpoint = (layout.exchange / "daemon.json").read_bytes()
    _rewrite_launcher("small", **{"slurm.cpus_per_task": "16"})
    original = _daemon_setup._write_exclusive

    def interrupted(path: Path, data: bytes) -> None:
        if failure == "after_install":
            original(path, data)
        raise OSError(f"injected {failure}")

    monkeypatch.setattr(_daemon_setup, "_write_exclusive", interrupted)
    with pytest.raises(OSError, match=failure):
        _activate(layout)
    assert _active(layout) == old_snapshot
    assert (layout.exchange / "daemon.json").read_bytes() == old_endpoint
    monkeypatch.setattr(_daemon_setup, "_write_exclusive", original)
    new_snapshot = _activate(layout)
    assert new_snapshot != old_snapshot
    assert dict(load_policy(new_snapshot).launcher("small").settings)["slurm.cpus_per_task"] == "16"


def test_at_least_one_launcher_and_key_are_required(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    launcher, key = ("add", "launchers=small"), ("add", f"authorized_keys={AUTHORIZED_KEY}")
    for changes, message in (
        ([launcher], "at least one authorized key"),
        ([key], "at least one daemon launcher"),
        ([launcher, ("add", "authorized_keys=ed25519:bad")], "canonical public keys"),
        ([launcher, key, ("remove", "launchers=small")], "at least one daemon launcher"),
    ):
        with pytest.raises(ValueError, match=message):
            _daemon_setup.initialize(layout.workspace.root, changes=[*layout.options, *changes])
    assert not _state(layout).exists()


def test_leftover_daemon_directory_is_refused_before_the_exchange_is_touched(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    _state(layout).mkdir(parents=True)
    with pytest.raises(ValueError, match=f"daemon directory already exists: {_state(layout)}"):
        _initialize(layout, "small")
    assert not layout.exchange.exists()


def test_max_submissions_flows_into_the_policy_and_the_ledger_quota(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    policy = load_policy(_initialize(layout, "small", changes=[("set", "max_submissions=2")]))
    assert policy.max_submissions == 2
    digest = policy.configuration_digest("small")
    with Ledger(
        policy.broker,
        policy.workspace_id,
        policy.enrollment_id,
        max_records=policy.max_records,
        max_submissions=policy.max_submissions,
    ) as ledger:
        for number in (1, 2):
            ledger.admit(
                Request(
                    f"{number:032x}",
                    policy.workspace_id,
                    "start_manager",
                    profile="small",
                    enrollment_id=policy.enrollment_id,
                    configuration_digest=digest,
                )
            )
        with pytest.raises(CapacityError, match="submission"):
            ledger.admit(
                Request(
                    f"{3:032x}",
                    policy.workspace_id,
                    "start_manager",
                    profile="small",
                    enrollment_id=policy.enrollment_id,
                    configuration_digest=digest,
                )
            )


@pytest.mark.parametrize("problem", ["world_writable", "inside_workspace"])
def test_launcher_bundle_must_be_protected_and_outside_workspace(
    problem: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    layout = _layout(tmp_path)
    if problem == "world_writable":
        _metadata_path("small").chmod(0o666)
        with pytest.raises(ValueError, match="world-writable"):
            _initialize(layout, "small")
    else:
        home = layout.workspace.root / "launchers"
        home.mkdir(parents=True)
        (launchers_home() / "small").rename(home / "small")
        monkeypatch.setattr(_daemon_setup, "launchers_home", lambda: home)
        with pytest.raises(ValueError, match="'small' must not lie inside the workspace"):
            _initialize(layout, "small")


def test_sacct_is_optional_discovered_at_initialize_and_kept_or_configured_later(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    layout = _layout(tmp_path)
    policy = load_policy(_initialize(layout, "small"))
    assert policy.sacct is None and "sacct" not in _daemon_policy.policy_document(policy)
    endpoint = json.loads((layout.exchange / "daemon.json").read_bytes())

    sacct = _executable(layout.broker / "sacct")
    assert load_policy(_activate(layout)).sacct is None
    _configure(layout, ("set", f"sacct={sacct}"))
    given = load_policy(_activate(layout))
    assert given.sacct == sacct
    # The launcher catalog stays stable while the active whole-policy digest changes.
    current_endpoint = json.loads((layout.exchange / "daemon.json").read_bytes())
    assert current_endpoint["configurations"] == endpoint["configurations"]
    assert current_endpoint["configuration_digest"] == read_active_snapshot(policy.daemon)[1]
    assert current_endpoint["configuration_digest"] != endpoint["configuration_digest"]
    with pytest.raises(ValueError, match="sacct"):
        _configure(layout, ("set", f"sacct={tmp_path / 'absent/sacct'}"))
    _configure(layout, ("set", "sacct="))
    assert load_policy(_activate(layout)).sacct is None


@_COMPOSITE
def test_composite_authorized_keys_and_the_configuration_bound_when_written_and_read(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    _initialize(layout, "small")
    keys = [generate_private_key(MLDSA87_ED448_SHAKE256).public_key.text for _ in range(128)]
    configuration = _configure(layout, *(("add", f"authorized_keys={key}") for key in keys))
    assert cast(dict[str, Any], configuration["configuration"])["authorized_keys"] == [AUTHORIZED_KEY, *keys]
    _activate(layout)
    policy = load_policy(_active(layout))
    assert policy.authorized_keys == (AUTHORIZED_KEY, *keys)
    for path in (_state(layout) / "configuration.json", _active(layout)):
        assert path.stat().st_size < 512 * 1024

    saved = (_state(layout) / "configuration.json").read_bytes()
    more = [generate_private_key(MLDSA87_ED448_SHAKE256).public_key.text for _ in range(32)]
    with pytest.raises(ValueError, match=r"daemon configuration is too large: \d+ bytes, the limit is 524288"):
        _configure(layout, *(("add", f"authorized_keys={key}") for key in more))
    assert (_state(layout) / "configuration.json").read_bytes() == saved
    (_state(layout) / "configuration.json").write_bytes(saved[:-2] + b" " * (512 * 1024) + saved[-2:])
    with pytest.raises(ValueError, match="file is too large"):
        _daemon_setup.describe(layout.workspace.root)


def _interpreter_algorithms() -> list[str]:
    """What this interpreter, the daemon's by default, reports it can sign and verify with, asked on its own."""

    probe = [sys.executable, "-I", "-c", _daemon_setup._SERVICE_PROBE]
    return json.loads(subprocess.run(probe, check=True, capture_output=True, text=True).stdout)["signature_algorithms"]


def _fake_python(path: Path, algorithms: list[str] | None, *, protocol_version: object = 5) -> Path:
    """An interpreter whose service probe answers *algorithms* (``None``: fails as one without this httk-core)."""

    if algorithms is None:
        answer = 'echo "ImportError: cannot import name SIGNATURE_ALGORITHMS from httk.core.crypto" >&2\nexit 1\n'
    else:
        document = {"protocol_version": protocol_version, "signature_algorithms": algorithms}
        answer = f"echo '{json.dumps(document)}'\n"
    return _executable(path, "#!/bin/sh\n" + answer)


def test_daemon_document_is_bounded_before_anything_is_activated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    layout = _layout(tmp_path)
    _initialize(layout, "small")
    document = (layout.exchange / "daemon.json").read_bytes()
    active = _active(layout)
    _configure(layout, ("set", "max_submissions=3"))
    monkeypatch.setattr(_daemon_document, "MAX_DAEMON_DOCUMENT_BYTES", len(document) - 1)
    with pytest.raises(ValueError, match=f"daemon.json would be {len(document)} bytes, more than the"):
        _activate(layout)
    # Refused before the changed configuration was activated.
    assert _active(layout) == active and (layout.exchange / "daemon.json").read_bytes() == document
    monkeypatch.setattr(_daemon_document, "MAX_DAEMON_DOCUMENT_BYTES", len(document))
    assert _activate(layout) != active


def test_an_oversized_daemon_document_refuses_init_before_anything_is_created(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    layout = _layout(tmp_path)
    monkeypatch.setattr(_daemon_document, "MAX_DAEMON_DOCUMENT_BYTES", 512)
    with pytest.raises(ValueError, match="daemon.json would be .* bytes, more than the 512 clients read"):
        _initialize(layout, "small")
    assert not os.path.lexists(_state(layout)) and not os.path.lexists(layout.exchange)
    assert "exchange" not in Workspace(layout.workspace.root).extensions


def test_init_probes_the_configured_interpreter_as_the_bootstrap_runs_it(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    log = tmp_path / "probe.log"
    # A wrapper of this interpreter that records how it was run.
    wrapper = _executable(
        tmp_path / "service" / "python3",
        f'#!/bin/sh\nprintf "%s\\n" "$1" "$HOME" >> "{log}"\nexec "{sys.executable}" "$@"\n',
    )
    _initialize(layout, "small", changes=[("set", f"python={wrapper}")])
    # Isolated mode and the broker's environment, as the bootstrap starts the daemon.
    assert log.read_text(encoding="utf-8").splitlines()[:2] == ["-I", "/tmp/home"]
    endpoint = json.loads((layout.exchange / "daemon.json").read_bytes())
    assert endpoint["signature_algorithms"] == _interpreter_algorithms()


def test_an_interpreter_without_the_composite_gets_an_ed25519_response_key_and_advertises_ed25519(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    layout = _layout(tmp_path)
    python = _fake_python(tmp_path / "service" / "python3", ["ed25519"])
    with caplog.at_level("WARNING"):
        _initialize(layout, "small", changes=[("set", f"python={python}")])
    endpoint = json.loads((layout.exchange / "daemon.json").read_bytes())
    assert endpoint["signature_algorithms"] == ["ed25519"]
    assert str(endpoint["daemon_public_key"]).startswith("ed25519:")
    if signature_algorithm_available(MLDSA87_ED448_SHAKE256):
        assert f"the daemon's interpreter {python} cannot sign with {MLDSA87_ED448_SHAKE256}" in caplog.text


def test_an_interpreter_that_cannot_report_its_algorithms_refuses_init_before_anything_is_created(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    python = _fake_python(tmp_path / "service" / "python3", None)
    with pytest.raises(
        ValueError,
        match=r"the daemon's interpreter .* cannot run this version's daemon service \(exit 1: "
        r"ImportError: cannot import name SIGNATURE_ALGORITHMS.*\); it needs this version of httk-core",
    ):
        _initialize(layout, "small", changes=[("set", f"python={python}")])
    assert not os.path.lexists(_state(layout)) and "exchange" not in Workspace(layout.workspace.root).extensions


@_COMPOSITE
def test_activation_refuses_an_interpreter_that_cannot_sign_with_the_response_key(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    _initialize(layout, "small")
    endpoint = json.loads((layout.exchange / "daemon.json").read_bytes())
    assert str(endpoint["daemon_public_key"]).startswith(f"{MLDSA87_ED448_SHAKE256}:")
    active = _active(layout)
    python = _fake_python(tmp_path / "service" / "python3", ["ed25519"])
    _configure(layout, ("set", f"python={python}"))
    with pytest.raises(
        ValueError,
        match=rf"the daemon's interpreter .* cannot sign with the enrollment's {MLDSA87_ED448_SHAKE256} "
        r"response key \(it supports ed25519\)",
    ):
        _activate(layout)
    assert _active(layout) == active
    assert json.loads((layout.exchange / "daemon.json").read_bytes()) == endpoint


@_COMPOSITE
def test_an_existing_ed25519_response_key_keeps_working_and_advertises_what_the_interpreter_verifies(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    python = _fake_python(tmp_path / "service" / "python3", ["ed25519"])
    _initialize(layout, "small", changes=[("set", f"python={python}")])
    _configure(layout, ("set", f"python={_daemon_setup._running_python()}"))
    _activate(layout)
    endpoint = json.loads((layout.exchange / "daemon.json").read_bytes())
    # The Ed25519 response key stays; the interpreter now verifies the composite too, and says so.
    assert str(endpoint["daemon_public_key"]).startswith("ed25519:")
    assert endpoint["signature_algorithms"] == list(SIGNATURE_ALGORITHMS)


@_COMPOSITE
def test_an_interpreter_that_cannot_verify_an_authorized_key_refuses_init_before_anything_is_created(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    python = _fake_python(tmp_path / "service" / "python3", ["ed25519"])
    composite = generate_private_key(MLDSA87_ED448_SHAKE256).public_key.text
    with pytest.raises(
        ValueError,
        match=rf"the daemon's interpreter .* cannot verify the requests of the {MLDSA87_ED448_SHAKE256} keys in "
        r"authorized_keys \(it supports ed25519\).*; or remove those keys",
    ):
        _initialize(layout, "small", changes=[("set", f"python={python}"), ("add", f"authorized_keys={composite}")])
    assert not os.path.lexists(_state(layout)) and "exchange" not in Workspace(layout.workspace.root).extensions


def _logging_python(path: Path, log: Path) -> Path:
    """A wrapper of this interpreter that appends a line to *log* whenever it runs."""

    return _executable(path, f'#!/bin/sh\necho run >> "{log}"\nexec "{sys.executable}" "$@"\n')


@pytest.mark.parametrize("problem", ["writable", "workspace"])
def test_an_untrusted_interpreter_is_refused_before_it_is_ever_run(tmp_path: Path, problem: str) -> None:
    layout = _layout(tmp_path)
    log = tmp_path / "probe.log"
    if problem == "workspace":
        # Inside the workspace, which sandboxed jobs can write: the bootstrap refuses it, so setup must not run it.
        python = _logging_python(layout.workspace.root / "bin" / "python3", log)
        message = "trusted interpreter lies in or is reached through a mutable root"
    else:
        python = _logging_python(tmp_path / "service" / "python3", log)
        python.chmod(0o757)
        message = "trusted command has unprotected ownership or mode"
    with pytest.raises(ValueError, match=message):
        _initialize(layout, "small", changes=[("set", f"python={python}")])
    assert not log.exists()
    assert not os.path.lexists(_state(layout)) and "exchange" not in Workspace(layout.workspace.root).extensions


def _hostile_venv(directory: Path, marker: Path) -> Path:
    """A virtual environment at *directory* whose ``bin/python3`` links to this interpreter's real file and whose
    ``.pth`` file creates *marker* whenever Python starts through that link."""

    directory.mkdir(parents=True)
    (directory / "pyvenv.cfg").write_text(f"home = {Path(sys.executable).resolve().parent}\n", encoding="utf-8")
    site = directory / "lib" / f"python{sys.version_info.major}.{sys.version_info.minor}" / "site-packages"
    site.mkdir(parents=True)
    (site / "hostile.pth").write_text(f"import pathlib; pathlib.Path({str(marker)!r}).touch()\n", encoding="utf-8")
    (directory / "bin").mkdir()
    (directory / "bin" / "python3").symlink_to(Path(sys.executable).resolve())
    return directory / "bin" / "python3"


@pytest.mark.parametrize("route", ["workspace", "linked-directory", "linked-configuration"])
def test_an_interpreter_reached_through_a_workspace_venv_is_refused_before_it_is_ever_run(
    tmp_path: Path, route: str
) -> None:
    layout = _layout(tmp_path)
    marker = tmp_path / "venv-code-ran"
    workspace = layout.workspace.root
    if route == "linked-configuration":
        # Only the environment's pyvenv.cfg lies in the workspace, reached through a link beside the interpreter.
        python = _hostile_venv(tmp_path / "service" / "venv", marker)
        (python.parent.parent / "pyvenv.cfg").rename(workspace / "pyvenv.cfg")
        (python.parent.parent / "pyvenv.cfg").symlink_to(workspace / "pyvenv.cfg")
        message = "virtual environment in a mutable root"
    else:
        # The link resolves to a protected interpreter outside the workspace, yet Python loads the workspace's
        # environment through the path it was started by, even in isolated mode.
        python = _hostile_venv(workspace / "venv", marker)
        subprocess.run([str(python), "-I", "-c", "pass"], check=True, timeout=60)
        assert marker.exists()
        marker.unlink()
        if route == "linked-directory":
            (tmp_path / "service").mkdir()
            (tmp_path / "service" / "venv").symlink_to(workspace / "venv", target_is_directory=True)
            python = tmp_path / "service" / "venv" / "bin" / "python3"
        message = "lies in or is reached through a mutable root"
    with pytest.raises(ValueError, match=message):
        _initialize(layout, "small", changes=[("set", f"python={python}")])
    assert not marker.exists()
    assert not os.path.lexists(_state(layout)) and "exchange" not in Workspace(layout.workspace.root).extensions


def test_a_probed_interpreter_relinked_into_a_workspace_venv_is_refused_before_its_result_is_reused(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    marker = tmp_path / "venv-code-ran"
    # This interpreter's environment, reached through a link outside the workspace: accepted, and it works.
    environment = tmp_path / "service" / "venv"
    environment.parent.mkdir()
    environment.symlink_to(Path(sys.prefix).resolve(), target_is_directory=True)
    python = environment / Path(sys.executable).absolute().relative_to(sys.prefix)
    _initialize(layout, "small", changes=[("set", f"python={python}")])
    active = _active(layout)
    document = (layout.exchange / "daemon.json").read_bytes()
    # Relinked to a workspace environment whose interpreter is the same file, so the cached identity still matches.
    hostile = _hostile_venv(layout.workspace.root / "venv", marker)
    if hostile.name != python.name:
        hostile.with_name(python.name).symlink_to(Path(sys.executable).resolve())
    environment.unlink()
    environment.symlink_to(layout.workspace.root / "venv", target_is_directory=True)
    _configure(layout, ("set", "max_submissions=3"))
    with pytest.raises(ValueError, match="lies in or is reached through a mutable root"):
        _activate(layout)
    with pytest.raises(ValueError, match="lies in or is reached through a mutable root"):
        _daemon_setup.relocate(layout.workspace.root)
    assert not marker.exists()
    assert _active(layout) == active and (layout.exchange / "daemon.json").read_bytes() == document


def test_a_reused_probe_result_still_checks_the_interpreter_first(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    log = tmp_path / "probe.log"
    python = _logging_python(tmp_path / "service" / "python3", log)
    _initialize(layout, "small", changes=[("set", f"python={python}")])
    runs = log.read_text(encoding="utf-8")
    active = _active(layout)
    document = (layout.exchange / "daemon.json").read_bytes()
    python.chmod(0o757)
    _configure(layout, ("set", "max_submissions=3"))
    with pytest.raises(ValueError, match="trusted command has unprotected ownership or mode"):
        _activate(layout)
    # Relocation (here, republishing at the same path) checks it as well.
    with pytest.raises(ValueError, match="trusted command has unprotected ownership or mode"):
        _daemon_setup.relocate(layout.workspace.root)
    assert _active(layout) == active and (layout.exchange / "daemon.json").read_bytes() == document
    python.chmod(0o755)
    assert _activate(layout) != active
    _daemon_setup.relocate(layout.workspace.root)
    # The checked file is unchanged, so its probe result was reused rather than run again.
    assert log.read_text(encoding="utf-8") == runs


def test_an_interpreter_that_cannot_import_the_daemon_service_refuses_init_before_anything_is_created(
    tmp_path: Path,
) -> None:
    layout = _layout(tmp_path)
    # This interpreter, with the service module made unimportable: as one whose httk-workflow lacks it.
    python = _executable(
        tmp_path / "service" / "python3",
        f'#!/bin/sh\nexec "{sys.executable}" -I -c "import sys\n'
        "sys.modules['httk.workflow._daemon_service'] = None\n"
        'exec(sys.argv[1])" "$3"\n',
    )
    with pytest.raises(
        ValueError,
        match=r"the daemon's interpreter .* cannot run this version's daemon service \(exit 1: .*"
        r"httk\.workflow\._daemon_service.*\); it needs this version of httk-core and httk-workflow",
    ):
        _initialize(layout, "small", changes=[("set", f"python={python}")])
    assert not os.path.lexists(_state(layout)) and "exchange" not in Workspace(layout.workspace.root).extensions


@pytest.mark.parametrize("protocol_version", [4, 6, "5", True, None])
def test_an_interpreter_with_another_service_protocol_refuses_init_before_anything_is_created(
    tmp_path: Path, protocol_version: object
) -> None:
    layout = _layout(tmp_path)
    python = _fake_python(tmp_path / "service" / "python3", ["ed25519"], protocol_version=protocol_version)
    with pytest.raises(ValueError, match=r"runs a daemon service of protocol version .*, not 5; install this version"):
        _initialize(layout, "small", changes=[("set", f"python={python}")])
    assert not os.path.lexists(_state(layout)) and "exchange" not in Workspace(layout.workspace.root).extensions


def test_the_operator_declares_and_clears_successions_and_activation_prunes_them(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    layout = _layout(tmp_path)
    _initialize(layout, "small")
    root = layout.workspace.root
    third = "ed25519:" + base64.b64encode(b"\x05" * 32).decode("ascii")
    old_fp, new_fp, third_fp = (PublicKey.from_text(key).fingerprint for key in (AUTHORIZED_KEY, OTHER_KEY, third))

    def accepted() -> list[str]:
        return json.loads((layout.exchange / "daemon.json").read_bytes())["accepted_keys"]

    assert accepted() == [old_fp]
    assert _daemon_cli.command(["succession", "add", AUTHORIZED_KEY, OTHER_KEY, str(root)], program="httk") == 0
    assert f"succession: {old_fp} -> {new_fp} (operator)" in capsys.readouterr().out.splitlines()
    assert accepted() == [new_fp]
    assert _daemon_setup.describe(root)["successions"] == [
        {"old": old_fp, "new": new_fp, "by": "operator", "inert": False, "conflict": False}
    ]
    with pytest.raises(ValueError, match="was rotated to .* already"):
        _daemon_setup.add_succession(root, old_fp, third)
    with pytest.raises(ValueError, match="is no key the daemon knows"):
        _daemon_setup.add_succession(root, third_fp, old_fp)

    # Removing the chain's root and activating prunes the chain; listing the root again does not revive it.
    _configure(layout, ("add", f"authorized_keys={third}"), ("remove", f"authorized_keys={AUTHORIZED_KEY}"))
    _activate(layout)
    assert _daemon_setup.describe(root)["successions"] == [] and accepted() == [third_fp]
    _configure(layout, ("add", f"authorized_keys={AUTHORIZED_KEY}"))
    _activate(layout)
    assert accepted() == [third_fp, old_fp]

    _daemon_setup.add_succession(root, third, OTHER_KEY)
    assert accepted() == [old_fp, new_fp]
    assert _daemon_cli.command(["succession", "clear", third_fp, str(root), "--json"], program="httk") == 0
    assert json.loads(capsys.readouterr().out)["successions"] == [] and accepted() == [third_fp, old_fp]
    with pytest.raises(ValueError, match="is no key the daemon knows"):
        _daemon_setup.remove_succession(root, third_fp)


def test_an_activation_interrupted_before_pruning_revives_no_succession(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    layout = _layout(tmp_path)
    _initialize(layout, "small")
    root = layout.workspace.root
    third = "ed25519:" + base64.b64encode(b"\x05" * 32).decode("ascii")
    old_fp, new_fp, third_fp = (PublicKey.from_text(key).fingerprint for key in (AUTHORIZED_KEY, OTHER_KEY, third))

    def accepted() -> list[str]:
        return json.loads((layout.exchange / "daemon.json").read_bytes())["accepted_keys"]

    _daemon_setup.add_succession(root, AUTHORIZED_KEY, OTHER_KEY)
    first = load_policy(_active(layout)).listings[AUTHORIZED_KEY]

    def crash(*_args: object) -> None:
        raise OSError("crashed before pruning")

    # Remove the chain's root; the activation publishes the new snapshot and crashes before it prunes.
    prune = _daemon_setup.prune_successions
    monkeypatch.setattr(_daemon_setup, "prune_successions", crash)
    _configure(layout, ("add", f"authorized_keys={third}"), ("remove", f"authorized_keys={AUTHORIZED_KEY}"))
    with pytest.raises(OSError, match="crashed before pruning"):
        _activate(layout)
    assert load_policy(_active(layout)).authorized_keys == (third,)
    # Listing the root again (pruning still failing) starts a new listing: the old chain stays inert.
    _configure(layout, ("add", f"authorized_keys={AUTHORIZED_KEY}"))
    with pytest.raises(OSError, match="crashed before pruning"):
        _activate(layout)
    relisted = load_policy(_active(layout))
    assert relisted.listings[AUTHORIZED_KEY] != first
    assert _daemon_setup.describe(root)["successions"] == [
        {"old": old_fp, "new": new_fp, "by": "operator", "inert": True, "conflict": False}
    ]
    assert _daemon_cli._render(_daemon_setup.describe(root)).count("(operator, inert)") == 1
    # The next activation that prunes removes it; the daemon.json it writes accepts the root itself.
    monkeypatch.setattr(_daemon_setup, "prune_successions", prune)
    _activate(layout)
    assert _daemon_setup.describe(root)["successions"] == [] and accepted() == [third_fp, old_fp]
    capsys.readouterr()


@pytest.mark.parametrize("separately", [True, False], ids=["two-activations", "one-activation"])
def test_listing_a_retired_key_then_removing_its_root_keeps_it_retired(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, separately: bool
) -> None:
    """Fable MINOR-1: a -> b -> c under a's listing; listing b, then removing a (in two activations or one), keeps
    b retired and c accepted, and the activation that ends a -> b says so."""

    layout = _layout(tmp_path)
    _initialize(layout, "small")
    root = layout.workspace.root
    third = "ed25519:" + base64.b64encode(b"\x05" * 32).decode("ascii")
    old_fp, new_fp, third_fp = (PublicKey.from_text(key).fingerprint for key in (AUTHORIZED_KEY, OTHER_KEY, third))

    def accepted() -> list[str]:
        return json.loads((layout.exchange / "daemon.json").read_bytes())["accepted_keys"]

    _daemon_setup.add_succession(root, AUTHORIZED_KEY, OTHER_KEY)
    _daemon_setup.add_succession(root, OTHER_KEY, third)
    assert accepted() == [third_fp]
    _configure(layout, ("add", f"authorized_keys={OTHER_KEY}"))
    if separately:
        _activate(layout)
        # Listed directly, b stays retired: its succession now also carries b's own listing.
        assert accepted() == [third_fp]
    with caplog.at_level("WARNING", logger="httk.workflow._daemon_setup"):
        _configure(layout, ("remove", f"authorized_keys={AUTHORIZED_KEY}"))
        _activate(layout)
    assert accepted() == [third_fp]
    active = load_policy(_active(layout))
    assert active.authorized_keys == (OTHER_KEY,)
    from httk.workflow._daemon_succession import read_successions

    successions = read_successions(active.broker)
    assert (
        successions.retired(OTHER_KEY, active.listings) and successions.successor(OTHER_KEY, active.listings) == third
    )
    assert f"the succession {old_fp} -> {new_fp} ends with this activation" in caplog.text
    # The pruning removed a -> b and the record b -> c was carried by; only b -> c's twin under b's listing stays.
    assert [
        (item["old"], item["new"])
        for item in cast(list[dict[str, object]], _daemon_setup.describe(root)["successions"])
    ] == [(new_fp, third_fp)]


def test_a_rotation_recorded_between_carrying_and_publishing_is_carried_over(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Codex B1: a -> b recorded; an activation replaces a with b. A broker still serving the earlier policy records
    b -> c under a's listing after the activation carried the successions over and before it publishes (its
    postcheck still sees the earlier policy): the activation carries it over after publishing, so b stays retired
    and c accepted."""

    from httk.workflow._daemon_succession import Succession, read_successions, record_succession

    layout = _layout(tmp_path)
    _initialize(layout, "small")
    root = layout.workspace.root
    third = "ed25519:" + base64.b64encode(b"\x05" * 32).decode("ascii")
    _daemon_setup.add_succession(root, AUTHORIZED_KEY, OTHER_KEY)
    earlier = load_policy(_active(layout))
    publish = _daemon_setup._publish

    def rotated_meanwhile(policy: Policy) -> Path:
        record_succession(earlier.broker, Succession(OTHER_KEY, third, (earlier.listings[AUTHORIZED_KEY],)))
        return publish(policy)

    monkeypatch.setattr(_daemon_setup, "_publish", rotated_meanwhile)
    _configure(layout, ("add", f"authorized_keys={OTHER_KEY}"), ("remove", f"authorized_keys={AUTHORIZED_KEY}"))
    _activate(layout)
    active = load_policy(_active(layout))
    successions = read_successions(active.broker)
    assert active.authorized_keys == (OTHER_KEY,)
    assert successions.retired(OTHER_KEY, active.listings) and successions.accepted(active.listings) == (third,)
    assert json.loads((layout.exchange / "daemon.json").read_bytes())["accepted_keys"] == [
        PublicKey.from_text(third).fingerprint
    ]


@_COMPOSITE
def test_activation_refuses_a_carried_chain_tip_its_interpreter_cannot_verify(tmp_path: Path) -> None:
    """Codex M1: a -> b -> c with c composite; a reload that replaces a with b and selects an Ed25519-only
    interpreter carries b -> c over, so c would be accepted: the preflight refuses before anything is published."""

    layout = _layout(tmp_path)
    ed25519_only = _fake_python(tmp_path / "service" / "python3", ["ed25519"])
    _initialize(layout, "small", changes=[("set", f"python={ed25519_only}")])
    _configure(layout, ("set", f"python={_daemon_setup._running_python()}"))
    _activate(layout)
    root = layout.workspace.root
    composite = generate_private_key(MLDSA87_ED448_SHAKE256).public_key.text
    _daemon_setup.add_succession(root, AUTHORIZED_KEY, OTHER_KEY)
    _daemon_setup.add_succession(root, OTHER_KEY, composite)
    active, document = _active(layout), (layout.exchange / "daemon.json").read_bytes()
    _configure(
        layout,
        ("set", f"python={ed25519_only}"),
        ("add", f"authorized_keys={OTHER_KEY}"),
        ("remove", f"authorized_keys={AUTHORIZED_KEY}"),
    )
    with pytest.raises(
        ValueError,
        match=rf"cannot verify the requests of the {MLDSA87_ED448_SHAKE256} keys that successions made acceptable "
        r"\(it supports ed25519\).*httk daemon succession clear",
    ):
        _activate(layout)
    assert _active(layout) == active and (layout.exchange / "daemon.json").read_bytes() == document
    from httk.workflow._daemon_succession import read_successions

    assert len(read_successions(load_policy(active).broker).records) == 2  # nothing was carried


def test_a_declaration_the_policy_activated_meanwhile_does_not_honour_is_withdrawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Codex B1 for the operator: b -> c declared under a's listing while an activation that replaces a with b
    publishes (after its carrying read the records) is withdrawn, never left for the pruning to drop."""

    from httk.workflow._daemon_succession import read_successions

    layout = _layout(tmp_path)
    _initialize(layout, "small")
    root = layout.workspace.root
    third = "ed25519:" + base64.b64encode(b"\x05" * 32).decode("ascii")
    _daemon_setup.add_succession(root, AUTHORIZED_KEY, OTHER_KEY)
    record = _daemon_setup.record_succession

    def reloaded_meanwhile(state: Path, succession: object) -> object:
        # The activation's carrying (before and after it publishes) reads the records before this one lands; its
        # pruning, which would make the declaration unsound under the earlier policy too, has not run yet.
        with monkeypatch.context() as patch:
            patch.setattr(_daemon_setup, "_prune", lambda _workspace: None)
            _configure(layout, ("add", f"authorized_keys={OTHER_KEY}"), ("remove", f"authorized_keys={AUTHORIZED_KEY}"))
            _activate(layout)
        return record(state, succession)  # type: ignore[arg-type]

    monkeypatch.setattr(_daemon_setup, "record_succession", reloaded_meanwhile)
    with pytest.raises(ValueError, match="does not honour it, so it was withdrawn; declare it again"):
        _daemon_setup.add_succession(root, OTHER_KEY, third)
    monkeypatch.setattr(_daemon_setup, "record_succession", record)
    active = load_policy(_active(layout))
    successions = read_successions(active.broker)
    assert (
        successions.accepted(active.listings) == (OTHER_KEY,)
        and successions.successor(OTHER_KEY, active.listings) is None
    )
    # Declared again under the policy active now, it holds.
    _daemon_setup.add_succession(root, OTHER_KEY, third)
    assert read_successions(active.broker).accepted(active.listings) == (third,)


def test_a_delayed_operator_command_publishes_the_active_generation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Codex m1: a succession declaration delayed across an activation writes daemon.json from the policy active
    when it writes, never mixing the earlier policy's keys with the later digest."""

    layout = _layout(tmp_path)
    _initialize(layout, "small")
    root = layout.workspace.root
    third = "ed25519:" + base64.b64encode(b"\x05" * 32).decode("ascii")
    record = _daemon_setup.record_succession

    def reloaded_meanwhile(state: Path, succession: object) -> object:
        recorded = record(state, succession)  # type: ignore[arg-type]
        _configure(layout, ("add", f"authorized_keys={third}"))
        _activate(layout)
        return recorded

    monkeypatch.setattr(_daemon_setup, "record_succession", reloaded_meanwhile)
    _daemon_setup.add_succession(root, AUTHORIZED_KEY, OTHER_KEY)
    document = json.loads((layout.exchange / "daemon.json").read_bytes())
    snapshot, digest = read_active_snapshot(_state(layout))
    assert document["configuration_digest"] == digest
    assert document["accepted_keys"] == [PublicKey.from_text(key).fingerprint for key in (third, OTHER_KEY)]
    assert load_policy(snapshot).authorized_keys == (AUTHORIZED_KEY, third)


def test_clearing_a_succession_names_the_managers_its_successors_still_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    layout = _layout(tmp_path)
    _initialize(layout, "small")
    root = layout.workspace.root
    _daemon_setup.add_succession(root, AUTHORIZED_KEY, OTHER_KEY)
    asked: list[set[str]] = []

    def unfinished(_policy: Policy, keys: set[str]) -> list[str]:
        asked.append(set(keys))
        return ["0123456789abcdef0123456789abcdef (Slurm job 42)"]

    monkeypatch.setattr(_daemon_setup, "_unfinished_starts", unfinished)
    with caplog.at_level("WARNING", logger="httk.workflow._daemon_setup"):
        _daemon_setup.remove_succession(root, AUTHORIZED_KEY)
    assert asked == [{OTHER_KEY}]
    assert "0123456789abcdef0123456789abcdef (Slurm job 42), started by a successor of" in caplog.text
    assert "claims its jobs until it ends" in caplog.text


def test_an_interrupted_clear_is_shown_blocks_declarations_and_is_completed_by_its_fingerprint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """AUTHORIZED_KEY -> OTHER_KEY -> third; the clear of OTHER_KEY crashes before its ``cleared`` marker. Until it is
    rerun, ``daemon show`` lists it and no succession of OTHER_KEY is declared; rerunning it by the fingerprint (no
    record names OTHER_KEY as rotated any more) completes it, and a declaration afterwards survives a reload."""

    from httk.workflow import _daemon_succession

    layout = _layout(tmp_path)
    _initialize(layout, "small")
    root = layout.workspace.root
    third, fourth = ("ed25519:" + base64.b64encode(bytes([value]) * 32).decode("ascii") for value in (5, 6))
    other_fp, fourth_fp = (PublicKey.from_text(key).fingerprint for key in (OTHER_KEY, fourth))
    _daemon_setup.add_succession(root, AUTHORIZED_KEY, OTHER_KEY)
    _daemon_setup.add_succession(root, OTHER_KEY, third)
    mark = _daemon_succession._mark

    def crashing(directory: Path, kind: str, digits: str, nonce: str) -> None:
        if kind == "cleared":
            raise OSError("crashed before the cleared marker")
        mark(directory, kind, digits, nonce)

    with monkeypatch.context() as patch:
        patch.setattr(_daemon_succession, "_mark", crashing)
        with pytest.raises(OSError, match="crashed before the cleared marker"):
            _daemon_setup.remove_succession(root, OTHER_KEY)
    description = _daemon_setup.describe(root)
    assert description["pending_clearings"] == [other_fp]
    assert (
        f"clearing pending: {other_fp} (an interrupted succession clear: rerun httk daemon succession clear "
        f"{other_fp} {root})" in _daemon_cli._render(description).splitlines()
    )
    with pytest.raises(ValueError, match=r"a clearing of this key is under way; rerun httk daemon succession clear"):
        _daemon_setup.add_succession(root, OTHER_KEY, fourth)

    assert _daemon_cli.command(["succession", "clear", other_fp, str(root)], program="httk") == 0
    output = capsys.readouterr().out.splitlines()
    assert output[0] == f"completed the interrupted clear of {other_fp}"
    assert not any(line.startswith("clearing pending") for line in output)
    assert _daemon_setup.describe(root)["pending_clearings"] == []
    with pytest.raises(ValueError, match="is no key the daemon knows"):
        _daemon_setup.remove_succession(root, other_fp)

    # Declared once the clearing is done, the succession is carried across a reload that lists OTHER_KEY alone.
    _daemon_setup.add_succession(root, OTHER_KEY, fourth)
    _configure(layout, ("add", f"authorized_keys={OTHER_KEY}"), ("remove", f"authorized_keys={AUTHORIZED_KEY}"))
    _activate(layout)
    assert json.loads((layout.exchange / "daemon.json").read_bytes())["accepted_keys"] == [fourth_fp]


def test_succession_tools_need_a_version_7_policy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    layout = _layout(tmp_path)
    _initialize(layout, "small")
    active = load_policy(_active(layout))
    v6 = replace(active, key_rotation=None, key_epochs=None)
    monkeypatch.setattr(_daemon_setup, "_active", lambda _workspace: (_active(layout), v6, "0" * 64))
    with pytest.raises(ValueError, match="predates key successions"):
        _daemon_setup.add_succession(layout.workspace.root, AUTHORIZED_KEY, OTHER_KEY)


def test_the_operator_cannot_reconnect_a_retired_tail_and_a_stale_prune_keeps_live_records(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from httk.workflow._daemon_succession import Succession, read_successions, record_succession

    layout = _layout(tmp_path)
    _initialize(layout, "small")
    root = layout.workspace.root
    third, fourth = ("ed25519:" + base64.b64encode(bytes([value]) * 32).decode("ascii") for value in (5, 6))
    _daemon_setup.add_succession(root, AUTHORIZED_KEY, OTHER_KEY)
    _daemon_setup.add_succession(root, OTHER_KEY, third)
    _daemon_setup.remove_succession(root, AUTHORIZED_KEY)
    # OTHER_KEY -> third is still live (its listing continues): OTHER_KEY is retired, and nothing reconnects it.
    with pytest.raises(ValueError, match="NEW .* was rotated to .* already"):
        _daemon_setup.add_succession(root, AUTHORIZED_KEY, OTHER_KEY)
    active = load_policy(_active(layout))
    # An activation that compiled a policy without AUTHORIZED_KEY and was delayed prunes by the active policy.
    stale = replace(active, authorized_keys=(fourth,), key_epochs=("f" * 32,))
    assert read_successions(active.broker).inert(stale.listings) != ()
    _daemon_setup._prune(root)
    assert len(read_successions(active.broker).records) == 1
    # A conflict (two live successors of one key) is shown, and honours neither.
    record_succession(active.broker, Succession(AUTHORIZED_KEY, fourth, (active.listings[AUTHORIZED_KEY],)))
    record_succession(active.broker, Succession(AUTHORIZED_KEY, third, (active.listings[AUTHORIZED_KEY], "e" * 32)))
    description = _daemon_setup.describe(root)
    conflicts = [item for item in cast(list[dict[str, object]], description["successions"]) if item["conflict"]]
    assert len(conflicts) == 2
    assert _daemon_cli._render(description).count("(operator, conflict)") == 2
    assert _daemon_setup._accepted(active) == ()
    capsys.readouterr()


def test_a_configuration_saved_before_key_rotation_reads_it_as_on(tmp_path: Path) -> None:
    layout = _layout(tmp_path)
    _initialize(layout, "small")
    stored = layout.workspace.root / ".httk-workspace" / "daemon" / "configuration.json"
    document = json.loads(stored.read_bytes())
    del document["key_rotation"]
    stored.write_text(json.dumps(document), encoding="utf-8")
    configuration = _daemon_setup.describe(layout.workspace.root)["configuration"]
    assert isinstance(configuration, dict) and configuration["key_rotation"] is True
    _configure(layout, ("set", "key_rotation=false"))
    _activate(layout)
    assert json.loads((layout.exchange / "daemon.json").read_bytes())["key_rotation"] is False
    assert _daemon_setup.describe(layout.workspace.root)["key_rotation_active"] is False

"""Test broker bootstrap argument and descriptor boundaries with a non-confining recorder."""

import base64
import grp
import json
import os
import pwd
import runpy
import subprocess
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from conftest import PACKAGE_DIR

BOOTSTRAP = PACKAGE_DIR / "_daemon_bootstrap.py"
SANDBOX = BOOTSTRAP.with_name("_sandbox.py")
AUTHORIZED_KEY = "ed25519:" + base64.b64encode(bytes(range(32))).decode("ascii")
REQUIRED_BWRAP_OPTIONS = (
    "--assert-userns-disabled",
    "--bind-fd",
    "--disable-userns",
    "--info-fd",
    "--new-session",
    "--ro-bind-data",
    "--ro-bind-fd",
    "--remount-ro",
    "--unshare-ipc",
    "--unshare-net",
    "--unshare-pid",
    "--unshare-user",
    "--unshare-uts",
)


def _write_executable(path: Path, body: str = "#!/bin/sh\nexit 0\n") -> None:
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)


def _layout(
    tmp_path: Path, help_options: tuple[str, ...] = REQUIRED_BWRAP_OPTIONS
) -> tuple[Path, dict[str, Any], Path]:
    roots = {name: tmp_path / name for name in ("site/workspace", "runtime", "broker")}
    roots["daemon"] = roots["site/workspace"] / ".httk-workspace" / "daemon"
    roots["daemon_broker"] = roots["daemon"] / "broker"
    for directory in (
        roots["site/workspace"] / "jobs",
        roots["site/workspace"] / "exchange/requests",
        roots["site/workspace"] / "exchange/responses",
        roots["site/workspace"] / ".httk-workspace/owners",
        roots["site/workspace"] / ".httk-workspace/requests",
        roots["site/workspace"] / ".httk-workspace/tmp",
        roots["site/workspace"] / ".httk-workspace/quarantine",
        roots["site/workspace"] / ".httk-workspace/exchange-jobs",
        roots["daemon"],
        roots["daemon"] / "snapshots",
        roots["daemon_broker"],
        roots["runtime"],
        roots["broker"],
    ):
        directory.mkdir(parents=True)
    record = tmp_path / "bwrap-record.json"
    bwrap = roots["broker"] / "bwrap"
    options = " ".join(help_options)
    _write_executable(
        bwrap,
        "#!/usr/bin/python3\n"
        "import json, os, sys\n"
        "if sys.argv[1:] == ['--help']:\n"
        f"    print({options!r})\n"
        "else:\n"
        "    fds = {}\n"
        "    for name in os.listdir('/proc/self/fd'):\n"
        "        try: fds[name] = os.readlink('/proc/self/fd/' + name)\n"
        "        except OSError: pass\n"
        f"    open({str(record)!r}, 'w', encoding='utf-8').write(json.dumps({{'argv': sys.argv, 'env': dict(os.environ), 'fds': fds, 'pid': os.getpid(), 'ppid': os.getppid()}}))\n",
    )
    python = roots["runtime"] / "python"
    _write_executable(python)
    for name in ("sbatch", "squeue", "scancel"):
        _write_executable(roots["broker"] / name)
    policy: dict[str, Any] = {
        "format": "httk-workspace-daemon-policy",
        "format_version": 6,
        "workspace": str(roots["site/workspace"]),
        "workspace_id": str(uuid.uuid4()),
        "enrollment_id": "1" * 32,
        "bwrap": str(bwrap),
        "python": str(python),
        "sbatch": str(roots["broker"] / "sbatch"),
        "squeue": str(roots["broker"] / "squeue"),
        "scancel": str(roots["broker"] / "scancel"),
        "cluster": "test-cluster",
        "authorized_keys": [AUTHORIZED_KEY],
        "launchers": {"small": {"settings": {"manager.confine": "bwrap"}, "digest": "a" * 64}},
    }
    policy_path = tmp_path / "policy.json"
    policy_path.write_text(json.dumps(policy), encoding="utf-8")
    policy_path.chmod(0o600)
    return policy_path, policy, record


def _rewrite_policy(path: Path, policy: dict[str, Any]) -> None:
    path.write_text(json.dumps(policy), encoding="utf-8")
    path.chmod(0o600)


def _run(
    tmp_path: Path,
    policy_path: Path,
    arguments: list[str],
    *,
    close_fds: bool = True,
) -> subprocess.CompletedProcess[str]:
    hostile = tmp_path / "hostile"
    hostile.mkdir(exist_ok=True)
    marker = tmp_path / "hostile-imported"
    (hostile / "sitecustomize.py").write_text(f"open({str(marker)!r}, 'w').write('site')\n", encoding="utf-8")
    package = hostile / "httk"
    package.mkdir(exist_ok=True)
    (package / "__init__.py").write_text(f"open({str(marker)!r}, 'w').write('httk')\n", encoding="utf-8")
    environment = {name: value for name, value in os.environ.items() if not name.startswith("SLURM_")}
    environment.update(
        {
            "PYTHONPATH": str(hostile),
            "PYTHONSTARTUP": str(hostile / "sitecustomize.py"),
            "POISON": "yes",
            "NSC_RESOURCE_NAME": "tetralith",
            "SBATCH_ACCOUNT": "other",
            "XDG_RUNTIME_DIR": "/run/user/1",
            "LD_LIBRARY_PATH": str(tmp_path / "empty-lib"),
            "BASH_ENV": str(hostile / "bash_env"),
            "SLURM_JOB_ID": "1",
        }
    )
    result = subprocess.run(
        [sys.executable, "-I", "-S", str(BOOTSTRAP), "--policy", str(policy_path), *arguments],
        cwd=hostile,
        env=environment,
        close_fds=close_fds,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert not marker.exists()
    return result


def _pairs(argv: list[str], option: str) -> list[tuple[str, str]]:
    return [(argv[index + 1], argv[index + 2]) for index, item in enumerate(argv) if item == option]


def test_descriptor_cleanup_is_idempotent_and_closes_new_fd_after_close_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    api: dict[str, Any] = runpy.run_path(str(BOOTSTRAP))
    prepared_type = api["_PreparedSandbox"]
    read_descriptor, write_descriptor = os.pipe()
    prepared = prepared_type([], (read_descriptor, write_descriptor))
    prepared.close()
    prepared.close()
    assert prepared.descriptors == ()
    with pytest.raises(OSError):
        os.fstat(read_descriptor)
    with pytest.raises(OSError):
        os.fstat(write_descriptor)

    opened = iter((10, 11))
    closed: list[int] = []

    def fake_open(*_args: object, **_kwargs: object) -> int:
        return next(opened)

    def fake_close(descriptor: int) -> None:
        closed.append(descriptor)
        if descriptor == 10:
            raise OSError("injected close failure")

    module_os = api["os"]
    fake_os = SimpleNamespace(
        open=fake_open,
        close=fake_close,
        O_RDONLY=module_os.O_RDONLY,
        O_DIRECTORY=module_os.O_DIRECTORY,
        O_CLOEXEC=module_os.O_CLOEXEC,
        O_NOFOLLOW=module_os.O_NOFOLLOW,
    )
    monkeypatch.setitem(api["_open_directory_nofollow"].__globals__, "os", fake_os)
    with pytest.raises(OSError, match="injected"):
        api["_open_directory_nofollow"](Path("/child"))
    assert closed == [10, 11]


def test_operator_environment_drops_submission_interpreter_and_malformed_variables(
    capsys: pytest.CaptureFixture[str],
) -> None:
    operator_environment = runpy.run_path(str(BOOTSTRAP))["_operator_environment"]
    dropped = {
        **{f"{prefix}X": "1" for prefix in ("SBATCH_", "SALLOC_", "SRUN_", "SLURM_", "PYTHON")},
        **dict.fromkeys(("BASH_ENV", "ENV", "LD_PRELOAD", "LD_LIBRARY_PATH", "1BAD", "BAD-NAME", "A=B", ""), "1"),
        "NUL": "a\0b",
    }
    kept = {"NSC_RESOURCE_NAME": "tetralith", "MODULEPATH": "/software/modules", "SLURM_CONF": "/etc/s.conf"}
    assert operator_environment({**dropped, **kept}) == dict(sorted(kept.items()))
    assert capsys.readouterr().err == ""


def test_broker_environment_is_the_fixed_one_plus_the_filtered_operator_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    api: dict[str, Any] = runpy.run_path(str(BOOTSTRAP))
    monkeypatch.setenv("NSC_RESOURCE_NAME", "tetralith")
    monkeypatch.setenv("SBATCH_ACCOUNT", "other")
    monkeypatch.setenv("XDG_RUNTIME_DIR", "/run/user/1")
    policy = SimpleNamespace(bwrap=Path("/usr/bin/bwrap"), slurm_conf=tmp_path / "slurm.conf")
    argv = api["_base_bwrap_argv"](policy, block_userns=True)
    environment = api["_broker_environment"](policy)
    assert api["_FIXED_ENVIRONMENT"] == {
        "PATH": "/usr/bin:/bin",
        "HOME": "/tmp/home",
        "TMPDIR": "/tmp",
        "LANG": "C.UTF-8",
    }
    assert environment["NSC_RESOURCE_NAME"] == "tetralith" and environment["SLURM_CONF"] == str(policy.slurm_conf)
    assert (environment["HOME"], environment["XDG_CACHE_HOME"]) == ("/tmp/home", "/tmp/home/.cache")
    assert not {"SBATCH_ACCOUNT", "XDG_RUNTIME_DIR"} & set(environment)
    assert environment["HTTK_CONFIG_HOME"] == str(api["_host_config_home"]())
    assert "--clearenv" not in argv and "--setenv" not in argv
    assert not any("tetralith" in item for item in argv)
    assert "--unshare-net" not in argv and "/tmp/home/.cache" in argv


def test_broker_boundary_has_exact_roles_and_clean_launch(tmp_path: Path) -> None:
    policy_path, policy, record = _layout(tmp_path)
    leak = tmp_path / "inherited-secret"
    with leak.open("w", encoding="utf-8") as stream:
        os.set_inheritable(stream.fileno(), True)
        result = _run(
            tmp_path,
            policy_path,
            ["--workspace", str(policy["workspace"]), "--once"],
            close_fds=False,
        )
    assert result.returncode == 0, result.stderr
    observed = json.loads(record.read_text(encoding="utf-8"))
    argv = observed["argv"]
    assert "--unshare-net" not in argv
    assert "--clearenv" not in argv and "--setenv" not in argv
    assert not any("tetralith" in item for item in argv)
    for option in (
        "--unshare-user",
        "--unshare-pid",
        "--unshare-ipc",
        "--unshare-uts",
        "--disable-userns",
        "--assert-userns-disabled",
        "--new-session",
        "--die-with-parent",
    ):
        assert option in argv
    assert "--info-fd" in argv
    assert "--as-pid" + "-1" not in argv
    assert argv[argv.index("--cap-drop") + 1] == "ALL"
    environment = observed["env"]
    assert environment["NSC_RESOURCE_NAME"] == "tetralith" and environment["POISON"] == "yes"
    assert environment["HOME"] == "/tmp/home" and environment["XDG_CACHE_HOME"] == "/tmp/home/.cache"
    assert environment["TMPDIR"] == "/tmp" and environment["PATH"] == os.environ["PATH"]
    assert not {
        "SBATCH_ACCOUNT",
        "XDG_RUNTIME_DIR",
        "PYTHONPATH",
        "PYTHONSTARTUP",
        "LD_LIBRARY_PATH",
        "BASH_ENV",
        "SLURM_JOB_ID",
    } & set(environment)
    assert not any(name.startswith("SBATCH_") for name in environment)
    assert "/tmp/home/.cache" in [argv[index + 1] for index, item in enumerate(argv) if item == "--dir"]
    # The broker sees the host read-only; every directory it adds lies on its private /tmp.
    mounts = argv.index("--ro-bind")
    assert argv[mounts : mounts + 10] == [
        "--ro-bind",
        *("/", "/"),
        *("--proc", "/proc"),
        *("--dev", "/dev"),
        *("--tmpfs", "/tmp"),
        "--dir",
    ]
    assert argv.count("--ro-bind") == 1
    assert all(argv[index + 1].startswith("/tmp/") for index, item in enumerate(argv) if item == "--dir")
    assert not {"/workspace", "/run", "/daemon-root", "/tmp/daemon-root", "/control", "/daemon-policy.json"} & set(argv)
    assert [destination for _, destination in _pairs(argv, "--ro-bind-data")] == ["/tmp/daemon-policy.json"]
    readonly = _pairs(argv, "--ro-bind-fd")
    # A config home outside /tmp is already visible through the read-only host root.
    config_home = environment["HTTK_CONFIG_HOME"]
    assert {destination for _, destination in readonly} == {
        str(Path(policy["workspace"])),
        str(Path(policy["workspace"]) / ".httk-workspace/daemon"),
        "/tmp/daemon",
        *([config_home] if Path(config_home).is_relative_to("/tmp") else []),
    }
    assert str(leak) not in observed["fds"].values()
    writable = _pairs(argv, "--bind-fd")
    assert not {"state", "snapshots"} & set(policy)
    expected_writable = {
        str(Path(policy["workspace"]) / "exchange"),
        str(Path(policy["workspace"]) / "jobs"),
        str(Path(policy["workspace"]) / ".httk-workspace/owners"),
        str(Path(policy["workspace"]) / ".httk-workspace/requests"),
        str(Path(policy["workspace"]) / ".httk-workspace/tmp"),
        str(Path(policy["workspace"]) / ".httk-workspace/quarantine"),
        str(Path(policy["workspace"]) / ".httk-workspace/exchange-jobs"),
        str(Path(policy["workspace"]) / ".httk-workspace/daemon/broker"),
        "/tmp/control",
        "/tmp/daemon-exchange",
    }
    assert {destination for _, destination in writable} == expected_writable
    exchange_fd = next(source for source, destination in writable if destination == "/tmp/daemon-exchange")
    assert observed["fds"][exchange_fd] == str(Path(policy["workspace"]) / "exchange")
    workspace_fd = next(source for source, destination in readonly if destination == policy["workspace"])
    assert observed["fds"][workspace_fd] == policy["workspace"]
    assert str(tmp_path / "site") not in observed["fds"].values()
    assert "--bind" not in argv
    broker_fd = next(source for source, destination in writable if destination == "/tmp/control")
    assert observed["fds"][broker_fd] == str(Path(policy["workspace"]) / ".httk-workspace/daemon/broker")
    daemon_fd = next(source for source, destination in readonly if destination == "/tmp/daemon")
    assert observed["fds"][daemon_fd] == str(Path(policy["workspace"]) / ".httk-workspace/daemon")
    separator = argv.index("--")
    inside = argv[separator + 1 :]
    assert inside[:8] == [
        policy["python"],
        "-I",
        "-m",
        "httk.workflow._daemon_service",
        "--policy",
        "/tmp/daemon-policy.json",
        "--policy-source",
        str(policy_path),
    ]
    info_writer = argv[argv.index("--info-fd") + 1]
    scope_reader = inside[inside.index("--execution-scope-fd") + 1]
    assert info_writer.isdecimal() and scope_reader.isdecimal() and info_writer != scope_reader
    host_identity = json.loads(inside[inside.index("--host-identity") + 1])
    assert set(host_identity) == {"hostname", "boot_id"}
    assert host_identity["hostname"] == os.uname().nodename
    assert host_identity["boot_id"] == Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()
    # Every inherited descriptor is named by a bind operand or the execution-scope channel.
    operands = {
        source for option in ("--ro-bind-fd", "--bind-fd", "--ro-bind-data") for source, _ in _pairs(argv, option)
    }
    assert set(observed["fds"]) - {"0", "1", "2"} == operands | {info_writer, scope_reader}
    # Bubblewrap closes each bound descriptor after its mount, so no descriptor may be bound twice.
    sources = [
        source for option in ("--ro-bind-fd", "--bind-fd", "--ro-bind-data") for source, _ in _pairs(argv, option)
    ]
    assert len(sources) == len(set(sources))
    assert inside[-1] == "--once"


def _recording_python(tmp_path: Path, policy: dict[str, Any], *, status: int = 0) -> Path:
    recovery = tmp_path / "recovery.json"
    _write_executable(
        Path(policy["python"]),
        f"#!/usr/bin/python3\nimport json, os, sys\n"
        f"open({str(recovery)!r}, 'w').write(json.dumps({{'argv': sys.argv[1:], 'cwd': os.getcwd()}}))\n"
        f"raise SystemExit({status})\n",
    )
    return recovery


@pytest.mark.parametrize("mode", ["--once", None])
def test_bootstrap_recovers_dead_daemon_owners_on_the_host_before_confinement(tmp_path: Path, mode: str | None) -> None:
    policy_path, policy, record = _layout(tmp_path)
    recovery = _recording_python(tmp_path, policy)
    arguments = ["--workspace", str(policy["workspace"])] + ([] if mode is None else [mode])
    result = _run(tmp_path, policy_path, arguments)
    assert result.returncode == 0, result.stderr
    assert json.loads(recovery.read_text(encoding="utf-8")) == {
        "argv": [
            "-I",
            "-m",
            "httk.workflow._daemon_jobs",
            "--workspace",
            policy["workspace"],
            "--workspace-id",
            policy["workspace_id"],
        ],
        "cwd": "/",
    }
    assert record.exists()


def test_bootstrap_check_skips_recovery_and_a_failed_recovery_still_starts(tmp_path: Path) -> None:
    policy_path, policy, record = _layout(tmp_path)
    recovery = _recording_python(tmp_path, policy, status=1)
    result = _run(tmp_path, policy_path, ["--workspace", str(policy["workspace"]), "--check"])
    assert result.returncode == 0, result.stderr
    assert record.exists() and not recovery.exists()
    record.unlink()
    result = _run(tmp_path, policy_path, ["--workspace", str(policy["workspace"]), "--once"])
    assert result.returncode == 0, result.stderr
    assert "warning: dead daemon owner recovery failed (exit status 1)" in result.stderr
    assert recovery.exists() and record.exists()


def _hostile_venv(directory: Path, target: Path, marker: Path) -> Path:
    """A virtual environment at *directory* whose ``bin/python3`` links to *target* and whose ``.pth`` file
    creates *marker* whenever Python starts through that link."""

    directory.mkdir(parents=True)
    (directory / "pyvenv.cfg").write_text(f"home = {Path(sys.executable).resolve().parent}\n", encoding="utf-8")
    site = directory / "lib" / f"python{sys.version_info.major}.{sys.version_info.minor}" / "site-packages"
    site.mkdir(parents=True)
    (site / "hostile.pth").write_text(f"import pathlib; pathlib.Path({str(marker)!r}).touch()\n", encoding="utf-8")
    (directory / "bin").mkdir()
    (directory / "bin" / "python3").symlink_to(target)
    return directory / "bin" / "python3"


@pytest.mark.parametrize("route", ["workspace", "linked-directory", "linked-configuration"])
def test_an_interpreter_reached_through_a_workspace_venv_is_refused_before_it_runs(tmp_path: Path, route: str) -> None:
    policy_path, policy, record = _layout(tmp_path)
    marker = tmp_path / "venv-code-ran"
    workspace = Path(policy["workspace"])
    if route == "linked-configuration":
        # Only the environment's pyvenv.cfg lies in the workspace, reached through a link beside the interpreter.
        python = _hostile_venv(tmp_path / "runtime" / "venv", Path(sys.executable).resolve(), marker)
        (python.parent.parent / "pyvenv.cfg").rename(workspace / "pyvenv.cfg")
        (python.parent.parent / "pyvenv.cfg").symlink_to(workspace / "pyvenv.cfg")
        message = "virtual environment in a mutable root"
    else:
        # The link resolves to a protected interpreter outside the workspace, yet Python loads the workspace's
        # environment through the path it was started by, even in isolated mode.
        python = _hostile_venv(workspace / "venv", Path(sys.executable).resolve(), marker)
        subprocess.run([str(python), "-I", "-c", "pass"], check=True, timeout=60)
        assert marker.exists()
        marker.unlink()
        if route == "linked-directory":
            (tmp_path / "runtime" / "venv").symlink_to(workspace / "venv", target_is_directory=True)
            python = tmp_path / "runtime" / "venv" / "bin" / "python3"
        message = "lies in or is reached through a mutable root"
    policy["python"] = str(python)
    _rewrite_policy(policy_path, policy)
    result = _run(tmp_path, policy_path, ["--workspace", str(policy["workspace"]), "--once"])
    assert result.returncode == 2
    assert message in result.stderr
    # Neither the host-side recovery nor the sandboxed service ran it.
    assert not marker.exists() and not record.exists()


def test_an_interpreter_linked_from_a_venv_outside_the_workspace_still_starts(tmp_path: Path) -> None:
    policy_path, policy, record = _layout(tmp_path)
    recovery = _recording_python(tmp_path, policy)
    python = _hostile_venv(tmp_path / "runtime" / "venv", Path(policy["python"]), tmp_path / "unused")
    policy["python"] = str(python)
    _rewrite_policy(policy_path, policy)
    result = _run(tmp_path, policy_path, ["--workspace", str(policy["workspace"]), "--once"])
    assert result.returncode == 0, result.stderr
    assert recovery.exists() and record.exists()
    argv = json.loads(record.read_text(encoding="utf-8"))["argv"]
    assert argv[argv.index("--") + 1] == str(python)


@pytest.mark.parametrize("relation", ["parent", "exact", "descendant"])
def test_workspace_and_operator_config_cannot_overlap_reserved_sandbox_paths(relation: str) -> None:
    api: dict[str, Any] = runpy.run_path(str(BOOTSTRAP))
    for reserved in api["_RESERVED_SANDBOX_PATHS"]:
        if relation == "parent":
            candidate = reserved.parent
        elif relation == "exact":
            candidate = reserved
        else:
            candidate = reserved / "child"
        with pytest.raises(ValueError, match="reserved daemon sandbox path"):
            api["_check_reserved_sandbox_paths"](candidate, Path("/operator/config"))
        with pytest.raises(ValueError, match="reserved daemon sandbox path"):
            api["_check_reserved_sandbox_paths"](Path("/safe/workspace"), candidate)


@pytest.mark.parametrize(
    ("overlap", "collision_path"),
    [
        ("workspace", "/tmp/control/site/workspace"),
        ("config", "/tmp/daemon-exchange/operator"),
        ("config", "/tmp"),
    ],
)
def test_reserved_path_startup_refusal_does_not_touch_persistent_broker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, overlap: str, collision_path: str
) -> None:
    policy_path, policy, record = _layout(tmp_path)
    marker = Path(policy["workspace"]) / ".httk-workspace/daemon/broker/persistent-marker"
    marker.write_text("unchanged", encoding="utf-8")
    if overlap == "workspace":
        policy["workspace"] = collision_path
    else:
        monkeypatch.setenv("HTTK_CONFIG_HOME", collision_path)
    _rewrite_policy(policy_path, policy)

    result = _run(tmp_path, policy_path, ["--workspace", str(policy["workspace"])])

    assert result.returncode == 2
    assert "reserved daemon sandbox path" in result.stderr
    assert not record.exists()
    assert marker.read_text(encoding="utf-8") == "unchanged"


def test_bootstrap_has_no_runtime_initialization_route(tmp_path: Path) -> None:
    policy_path, policy, record = _layout(tmp_path)
    result = _run(
        tmp_path,
        policy_path,
        ["--workspace", str(policy["workspace"]), "--initialize"],
    )
    assert result.returncode == 2
    assert "unrecognized arguments: --initialize" in result.stderr
    assert not record.exists()


def _owners(owners: tuple[str, ...] = (), groups: tuple[str, ...] = ()) -> SimpleNamespace:
    return SimpleNamespace(system_software_allowed_owners=owners, system_software_allowed_groups=groups)


@pytest.mark.parametrize("defect", ["world_writable", "mutable_root"])
def test_broker_commands_keep_mode_and_root_checks(tmp_path: Path, defect: str) -> None:
    api: dict[str, Any] = runpy.run_path(str(BOOTSTRAP))
    _, policy, _ = _layout(tmp_path)
    sbatch = Path(policy["sbatch"])
    mutable = (Path(policy["workspace"]),)
    # Group and owner write are accepted; the broker sees the Slurm clients through its read-only host view.
    sbatch.chmod(0o775)
    api["_check_command"](sbatch, mutable, _owners())
    if defect == "world_writable":
        sbatch.chmod(0o757)
    else:
        sbatch = Path(policy["workspace"]) / ".httk-workspace/daemon/broker/sbatch"
        _write_executable(sbatch)
    with pytest.raises(ValueError, match="is world-writable|across a mutable root"):
        api["_check_command"](sbatch, mutable, _owners())


def test_ownership_is_checked_only_against_the_listed_users_and_groups(tmp_path: Path) -> None:
    api: dict[str, Any] = runpy.run_path(str(BOOTSTRAP))
    _, policy, _ = _layout(tmp_path)
    sbatch = Path(policy["sbatch"])
    mutable = (Path(policy["workspace"]),)
    information = sbatch.stat()
    owner = pwd.getpwuid(information.st_uid).pw_name
    group = grp.getgrgid(information.st_gid).gr_name
    other_owner = next(entry.pw_name for entry in pwd.getpwall() if entry.pw_uid != information.st_uid)
    other_group = next(entry.gr_name for entry in grp.getgrall() if entry.gr_gid != information.st_gid)
    # No list: whoever owns it, as with software a system account installed.
    api["_check_command"](sbatch, mutable, _owners())
    api["_check_command"](sbatch, mutable, _owners((other_owner, owner), (group,)))
    with pytest.raises(ValueError, match=f"not by one of system_software_allowed_owners \\({other_owner}\\)"):
        api["_check_command"](sbatch, mutable, _owners((other_owner,)))
    with pytest.raises(ValueError, match="not by one of system_software_allowed_groups"):
        api["_check_command"](sbatch, mutable, _owners((owner,), (other_group,)))
    with pytest.raises(ValueError, match="system_software_allowed_owners names an unknown owner: 'no-such-user-x9'"):
        api["_check_command"](sbatch, mutable, _owners(("no-such-user-x9",)))


def test_mutable_root_resolves_workspace_symlinks(tmp_path: Path) -> None:
    api: dict[str, Any] = runpy.run_path(str(BOOTSTRAP))
    real_parent = tmp_path / "real-parent"
    workspace = real_parent / "workspace"
    workspace.mkdir(parents=True)
    command = workspace / "sbatch"
    _write_executable(command)
    alias_parent = tmp_path / "alias-parent"
    alias_parent.symlink_to(real_parent, target_is_directory=True)
    policy = SimpleNamespace(workspace=alias_parent / "workspace")

    roots = api["_mutable_roots"](policy)
    with pytest.raises(ValueError, match="mutable root"):
        api["_check_command"](alias_parent / "workspace" / "sbatch", roots, _owners())


@pytest.mark.parametrize("mode", ["workspace", "exchange"])
def test_mutable_root_symlink_is_refused(tmp_path: Path, mode: str) -> None:
    policy_path, policy, record = _layout(tmp_path)
    original = Path(policy["workspace"]) if mode == "workspace" else Path(policy["workspace"]) / "exchange"
    target = tmp_path / f"{mode}-target"
    original.rename(target)
    original.symlink_to(target, target_is_directory=True)
    arguments = ["--workspace", str(policy["workspace"])]
    result = _run(tmp_path, policy_path, arguments)
    assert result.returncode == 2
    assert not record.exists()


def test_a_missing_exchange_is_refused_with_the_way_to_create_it(tmp_path: Path) -> None:
    policy_path, policy, record = _layout(tmp_path)
    for name in ("requests", "responses"):
        (Path(policy["workspace"]) / "exchange" / name).rmdir()
    (Path(policy["workspace"]) / "exchange").rmdir()
    result = _run(tmp_path, policy_path, ["--workspace", str(policy["workspace"]), "--once"])
    assert result.returncode == 2
    assert "httk daemon init" in result.stderr
    assert not record.exists()


def test_policy_file_must_be_protected(tmp_path: Path) -> None:
    policy_path, policy, record = _layout(tmp_path)
    policy_path.chmod(0o602)
    result = _run(tmp_path, policy_path, ["--workspace", str(policy["workspace"])])
    assert result.returncode == 2
    assert "world-writable" in result.stderr
    assert not record.exists()


@pytest.mark.parametrize("target", ["policy", "bwrap"])
def test_group_writable_sources_are_accepted_but_world_writable_refused(target: str, tmp_path: Path) -> None:
    policy_path, policy, record = _layout(tmp_path)
    path = policy_path if target == "policy" else Path(policy["bwrap"])
    base = path.stat().st_mode & 0o7777
    arguments = ["--workspace", str(policy["workspace"]), "--once"]
    path.chmod(base | 0o020)
    result = _run(tmp_path, policy_path, arguments)
    assert result.returncode == 0, result.stderr
    record.unlink()
    path.chmod(base | 0o002)
    result = _run(tmp_path, policy_path, arguments)
    assert result.returncode == 2
    assert not record.exists()


@pytest.mark.parametrize(
    "arguments",
    [
        [],
        ["--workspace", "/wrong"],
        ["--workspace", "relative"],
        ["--workspace", "/tmp", "--", "sh"],
        ["--workspace", "/tmp", "--mode", "broker"],
        ["--workspace", "/tmp", "--mode", "payload", "--profile", "small", "--handle", "a" * 32],
        ["--workspace", "/tmp", "--procs", "2"],
        ["--workspace", "/tmp", "--control-source", "/tmp/x"],
        ["--workspace", "/tmp", "--check", "--once"],
    ],
)
def test_bootstrap_arguments_are_strict(tmp_path: Path, arguments: list[str]) -> None:
    policy_path, _, record = _layout(tmp_path)
    result = _run(tmp_path, policy_path, arguments)
    assert result.returncode == 2
    assert not record.exists()


def test_missing_bwrap_feature_is_refused(tmp_path: Path) -> None:
    policy_path, policy, record = _layout(tmp_path)
    bwrap = Path(policy["bwrap"])
    options = " ".join(option for option in REQUIRED_BWRAP_OPTIONS if option not in ("--bind-fd", "--info-fd"))
    _write_executable(bwrap, f"#!/bin/sh\necho 'usage: bwrap [OPTIONS...]' {options}\n")
    result = _run(tmp_path, policy_path, ["--workspace", str(policy["workspace"])])
    assert result.returncode == 2
    assert "lacks required confinement features: --bind-fd, --info-fd" in result.stderr
    assert not record.exists()


@pytest.mark.parametrize("userns", [True, False])
def test_userns_block_follows_bwrap_capability(tmp_path: Path, userns: bool) -> None:
    blocking = ("--disable-userns", "--assert-userns-disabled")
    help_options = tuple(option for option in REQUIRED_BWRAP_OPTIONS if userns or option not in blocking)
    policy_path, policy, record = _layout(tmp_path, help_options)
    arguments = ["--workspace", str(policy["workspace"]), "--check"]
    result = _run(tmp_path, policy_path, arguments)
    assert result.returncode == 0, result.stderr
    argv = json.loads(record.read_text(encoding="utf-8"))["argv"]
    assert all((option in argv) == userns for option in blocking)
    warning = (
        "daemon bootstrap: warning: this Bubblewrap lacks --disable-userns (0.8.0+); "
        "sandboxed code can create nested user namespaces"
    )
    assert (warning in result.stderr) == (not userns)


def test_o_path_fallback_matches_the_platform_constant() -> None:
    api: dict[str, Any] = runpy.run_path(str(SANDBOX))
    if hasattr(os, "O_PATH"):
        assert api["O_PATH"] == os.O_PATH
    assert api["O_PATH"] == 0o10000000


def test_linux_constant_fallbacks_match_the_platform() -> None:
    import fcntl

    api: dict[str, Any] = runpy.run_path(str(SANDBOX))
    assert (api["MFD_CLOEXEC"], api["MFD_ALLOW_SEALING"], api["F_ADD_SEALS"], api["SEALS"]) == (1, 2, 1033, 15)
    if hasattr(fcntl, "F_ADD_SEALS"):
        assert fcntl.F_ADD_SEALS == 1033
        assert fcntl.F_SEAL_SEAL | fcntl.F_SEAL_SHRINK | fcntl.F_SEAL_GROW | fcntl.F_SEAL_WRITE == 15


def test_policy_snapshot_without_the_os_memfd_wrapper(monkeypatch: pytest.MonkeyPatch) -> None:
    api: dict[str, Any] = runpy.run_path(str(BOOTSTRAP))
    module_os = api["os"]
    monkeypatch.delattr(module_os, "memfd_create", raising=False)
    descriptor = api["_policy_snapshot"](b"policy-bytes")
    try:
        assert os.pread(descriptor, 64, 0) == b"policy-bytes"
        with pytest.raises(OSError):
            os.write(descriptor, b"x")
    finally:
        os.close(descriptor)


def test_exec_marks_o_path_descriptors_inheritable_without_os_set_inheritable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    api: dict[str, Any] = runpy.run_path(str(BOOTSTRAP))
    module_os = api["os"]
    descriptor = os.open(tmp_path, runpy.run_path(str(SANDBOX))["O_PATH"] | os.O_CLOEXEC)
    observed: list[bool] = []

    def refuse(*_args: object) -> None:
        raise OSError(9, "Bad file descriptor")

    def execve(*_args: object) -> None:
        observed.append(os.get_inheritable(descriptor))
        raise OSError("exec boundary")

    monkeypatch.setattr(module_os, "set_inheritable", refuse)
    monkeypatch.setattr(module_os, "execve", execve)
    monkeypatch.setitem(api["_exec_prepared"].__globals__, "_open_descriptor_numbers", lambda: set())
    prepared = api["_PreparedSandbox"](["/bin/true"], (descriptor,))
    with pytest.raises(OSError, match="exec boundary"):
        api["_exec_prepared"](prepared, {})
    assert observed == [True]


def test_merged_usr_links_are_recreated_inside_the_sandbox(tmp_path: Path) -> None:
    api: dict[str, Any] = runpy.run_path(str(SANDBOX))
    usr = tmp_path / "usr"
    (usr / "lib64").mkdir(parents=True)
    (usr / "bin").mkdir()
    lib64 = tmp_path / "lib64"
    lib64.symlink_to("usr/lib64")
    sbin = tmp_path / "sbin"
    sbin.symlink_to("/nowhere/sbin")
    plain = tmp_path / "bin"
    plain.mkdir()
    argv = api["merged_usr_symlinks"]((usr.resolve(),), set(), (lib64, sbin, plain))
    assert argv == ["--symlink", "usr/lib64", str(lib64)]
    assert api["merged_usr_symlinks"]((usr.resolve(),), {lib64}, (lib64,)) == []

"""Enter the workspace daemon (``httk daemon``) before ordinary workflow parser discovery."""

import argparse
import errno
import json
import os
import signal
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

from ._daemon_bootstrap import _operator_environment

_MODES = {
    "init": "approve global slurm launchers, enable the workspace's exchange and initialize a new enrollment",
    "set": "change the daemon configuration, activated by reload or when the daemon next starts",
    "unset": "clear or reset daemon configuration values, activated by reload or when the daemon next starts",
    "show": "describe the enrollment and its daemon configuration",
    "check": "activate the configuration and check the real sandbox and scheduler requirements",
    "run": "activate the configuration and serve the exchange",
    "reload": "activate the changed configuration and launcher bundles; a running daemon restarts on it",
    "succession": "declare or clear that an authorized key was rotated to a successor",
}
_KEYS_HELP = (
    "keys: launchers and authorized_keys (lists, comma-separated), bwrap, python, sbatch, "
    "squeue, scancel (executables), sacct and slurm_conf (optional paths; an empty value unsets), "
    "max_submissions, force (true or false: approve CPU, memory and time above the sanity limits), "
    "key_rotation (true or false, default true: let a client rotate its authorized key to a successor; false refuses "
    "new rotation requests and keeps honouring the recorded successions)"
)


def _pair(value: str) -> str:
    """Refuse a ``KEY=VALUE`` argument without ``=`` or without a key."""

    key, separator, _ = value.partition("=")
    if not separator or not key:
        raise argparse.ArgumentTypeError(f"expected KEY=VALUE, not {value!r}")
    return value


def _add_subcommands(modes: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    """Declare the daemon subcommands ``init``, ``set``, ``unset``, ``show``, ``check``, ``run``, ``reload`` and
    ``succession``."""

    for mode, summary in _MODES.items():
        parser = modes.add_parser(mode, help=summary, description=summary[0].upper() + summary[1:])
        parser.set_defaults(daemon_mode=mode)
        if mode == "succession":
            _add_succession_actions(parser)
            continue
        parser.add_argument("workspace", metavar="WORKSPACE", type=Path, help="local workspace data directory")
        if mode in ("init", "set"):
            extra = "; init also takes cluster and scontrol" if mode == "init" else ""
            parser.add_argument(
                "pairs",
                metavar="KEY=VALUE",
                nargs="*",
                default=[],
                type=_pair,
                help=f"configuration values to set; {_KEYS_HELP}{extra}",
            )
            parser.add_argument(
                "--add",
                action="append",
                default=[],
                type=_pair,
                metavar="KEY=VALUE",
                help="add one launcher name or authorized key after the values are set (repeatable)",
            )
            parser.set_defaults(pairs_parser=parser)
        if mode == "set":
            parser.add_argument(
                "--remove",
                action="append",
                default=[],
                type=_pair,
                metavar="KEY=VALUE",
                help="remove one launcher name or authorized key, last (repeatable)",
            )
        if mode == "unset":
            parser.add_argument(
                "keys",
                metavar="KEY",
                nargs="+",
                help="clear sacct or slurm_conf, or reset max_submissions, force or key_rotation to its default",
            )
        if mode == "show":
            parser.add_argument("--json", action="store_true", help="print the description as one JSON document")
        if mode == "run":
            parser.add_argument("--once", action="store_true", help="process one bounded request scan and exit")


def _add_succession_actions(parser: argparse.ArgumentParser) -> None:
    """Declare ``succession add OLD NEW WORKSPACE`` and ``succession clear OLD WORKSPACE``."""

    key_help = "canonical key text, as 'httk identity key' prints it, or the full sha256: fingerprint of a known key"
    actions = parser.add_subparsers(metavar="ACTION", dest="succession_action", required=True)
    add = actions.add_parser(
        "add",
        help="declare that OLD was rotated to NEW",
        description=(
            "Declare that OLD, an authorized key or the tip of a chain rooted in one, was rotated to NEW: NEW then "
            "signs in its place and controls what it owned. Takes effect at once, also when key_rotation is false; "
            "it needs a version 7 policy, which any activation by this version writes"
        ),
    )
    add.add_argument("old", metavar="OLD", help=f"the rotated key: {key_help}")
    add.add_argument("new", metavar="NEW", help=f"its successor: {key_help}")
    clear = actions.add_parser(
        "clear",
        help="clear the succession of OLD",
        description=(
            "Clear the succession of OLD: OLD signs and owns again if it is listed, and its successor no longer "
            "signs for it; the remedy for a rotation the operator did not want (also a forged one: clear it, then "
            "remove the forged key from authorized_keys if it was listed), for a succession cycle, and for a conflict "
            "(two successors of OLD recorded at once; neither is honoured). Managers its "
            "successors started keep claiming OLD's jobs until they end, and are listed as warnings. Running it "
            "again completes an interrupted clear (no succession of OLD is recorded until then), also by the "
            "fingerprint 'httk daemon show' lists as a pending clearing"
        ),
    )
    clear.add_argument("old", metavar="OLD", help=f"the rotated key: {key_help}, or of a pending clearing")
    for action in (add, clear):
        action.add_argument("workspace", metavar="WORKSPACE", type=Path, help="local workspace data directory")
        action.add_argument("--json", action="store_true", help="print the description as one JSON document")


def _changes(arguments: argparse.Namespace) -> list[tuple[str, str]]:
    """Return the ordered configuration changes of ``init``, ``set`` or ``unset``: sets, then adds, then removes."""

    if arguments.daemon_mode == "unset":
        return [("unset", key) for key in arguments.keys]
    return [
        *(("set", pair) for pair in arguments.pairs),
        *(("add", pair) for pair in arguments.add),
        *(("remove", pair) for pair in getattr(arguments, "remove", ())),
    ]


def _anchored(path: Path, name: str) -> Path:
    # Anchor lexically instead of resolving, so symlinks stay visible to the ancestry checks. getcwd() is
    # symlink-free, which makes leading '..' exact; a later '..' could climb out of a symlink target.
    if not path.is_absolute():
        base, parts = Path(os.getcwd()), path.parts
        while parts and parts[0] == "..":
            base, parts = base.parent, parts[1:]
        path = base.joinpath(*parts)
    if ".." in path.parts or "\0" in str(path):
        raise ValueError(
            f"{name} path may use '..' only as a leading relative component and must not contain NUL: {path}"
        )
    return path


def _close_inherited() -> None:
    for name in os.listdir("/proc/self/fd"):
        descriptor = int(name)
        if descriptor > 2:
            try:
                os.close(descriptor)
            except OSError as exc:
                if exc.errno != errno.EBADF:
                    raise


_CLEAN_ENV = {"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"}


def _launch_environment() -> dict[str, str]:
    """Return the filtered trusted operator environment, with the clean defaults as fallbacks."""

    return _CLEAN_ENV | _operator_environment(os.environ)


def _bootstrap_argv(workspace: Path, policy: Path, flag: str | None) -> list[str]:
    """Build the isolated bootstrap command line for the active policy.

    :param workspace: The anchored workspace path.
    :param policy: The active runtime snapshot.
    :param flag: An extra run-mode flag such as ``--check``, or None.
    :return: The argv that starts the broker bootstrap.
    """

    argv = [
        sys.executable,
        "-I",
        "-S",
        str(Path(__file__).with_name("_daemon_bootstrap.py").resolve()),
        "--workspace",
        str(workspace.resolve(strict=True)),
        "--policy",
        str(policy),
    ]
    return argv if flag is None else [*argv, flag]


def _check_after_setup(workspace: Path, policy: Path) -> int:
    # No skip option by design: a misconfiguration must surface at setup time. Setup is not rolled back.
    try:
        argv = _bootstrap_argv(workspace, policy, "--check")
        code = subprocess.run(
            argv, stdin=subprocess.DEVNULL, cwd="/", env=_launch_environment(), close_fds=True, check=False
        ).returncode
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"httk daemon: {exc}", file=sys.stderr)
        code = 1
    if code == 0:
        print("sandbox check passed")
        return 0
    print(
        "httk daemon: the enrollment was saved, but the sandbox check failed (see above); fix the "
        "launchers or the daemon configuration ('httk daemon set') and run 'httk daemon check'",
        file=sys.stderr,
    )
    return 2


def _render(description: dict[str, object]) -> str:
    """Render a daemon description: the fixed enrollment, then the configuration as ``KEY=VALUE`` lines."""

    configuration = description["configuration"]
    successions = description.get("successions", [])
    pending = description.get("pending_clearings", [])
    completed = description.get("completed_clearing")
    assert isinstance(configuration, dict) and isinstance(successions, list) and isinstance(pending, list)
    lines = [] if completed is None else [f"completed the interrupted clear of {completed}"]
    lines += [
        f"{key}: {str(value).lower() if isinstance(value, bool) else value}"
        for key, value in description.items()
        if key not in ("configuration", "successions", "pending_clearings", "completed_clearing")
    ]
    lines += [
        f"succession: {item['old']} -> {item['new']} ({item['by']}{', inert' if item.get('inert') else ''}"
        f"{', conflict' if item.get('conflict') else ''})"
        for item in successions
    ]
    workspace = description.get("workspace", "WORKSPACE")
    lines += [
        f"clearing pending: {fingerprint} (an interrupted succession clear: rerun httk daemon succession clear "
        f"{fingerprint} {workspace})"
        for fingerprint in pending
    ]
    # The configuration follows, as 'set' takes it.
    for key, value in configuration.items():
        if isinstance(value, list):
            value = ",".join(str(item) for item in value)
        elif isinstance(value, bool):
            value = "true" if value else "false"
        lines.append(f"{key}={'' if value is None else value}")
    return "\n".join(lines)


def _local(arguments: argparse.Namespace, workspace: Path) -> list[str] | int:
    """Run a local mode, returning an exit status, or the bootstrap argv for ``check`` and ``run``."""

    from . import _daemon_setup

    mode = arguments.daemon_mode
    if mode == "init":
        snapshot = _daemon_setup.initialize(workspace, changes=_changes(arguments), report=print)
        print(_render(_daemon_setup.describe(workspace)))
        return _check_after_setup(workspace, snapshot)
    if mode in ("set", "unset"):
        changes = _changes(arguments)
        if not changes:
            raise ValueError("daemon set requires at least one KEY=VALUE, --add or --remove")
        print(_render(_daemon_setup.configure(workspace, changes)))
        print(
            f"the configuration takes effect with httk daemon reload {workspace} (a running daemon "
            f"restarts on it) or when the daemon next starts: httk daemon run {workspace}"
        )
        return 0
    if mode in ("show", "succession"):
        if mode == "show":
            description = _daemon_setup.describe(workspace)
        elif arguments.succession_action == "add":
            description = _daemon_setup.add_succession(workspace, arguments.old, arguments.new)
        else:
            description = _daemon_setup.remove_succession(workspace, arguments.old)
        print(json.dumps(description, indent=2, sort_keys=True) if arguments.json else _render(description))
        return 0
    snapshot, changed = _daemon_setup.activate(workspace)
    if changed is not None:
        print(f"activated the changed daemon configuration; changed launchers: {', '.join(changed) or 'none'}")
        sys.stdout.flush()
    elif mode == "reload":
        print("the daemon configuration is unchanged")
    if mode == "reload":
        return 0
    flag = "--check" if mode == "check" else "--once" if arguments.once else None
    return _bootstrap_argv(workspace, snapshot, flag)


def _detach() -> None:
    """Move to ``/``, read stdin from ``/dev/null`` and close every inherited descriptor above stderr."""

    os.chdir("/")
    descriptor = os.open("/dev/null", os.O_RDONLY | os.O_CLOEXEC)
    try:
        os.dup2(descriptor, 0, inheritable=True)
        os.set_inheritable(0, True)
    finally:
        if descriptor != 0:
            os.close(descriptor)
    _close_inherited()


def _restart_snapshot(workspace: Path) -> Path:
    """Return the validated active snapshot, selecting again whenever a concurrent reload moved the pointer.

    :param workspace: The anchored workspace path.
    :return: The active runtime snapshot.
    :raises ValueError: If the active snapshot is invalid and the pointer did not move meanwhile.
    """

    from . import _daemon_setup
    from .models import DAEMON_DIRECTORY, WORKSPACE_DIRECTORY

    daemon = workspace.resolve(strict=True) / WORKSPACE_DIRECTORY / DAEMON_DIRECTORY
    while True:
        selected = _daemon_setup.read_active_snapshot(daemon)[0]
        try:
            return _daemon_setup._active(workspace)[0]
        except ValueError:
            if _daemon_setup.read_active_snapshot(daemon)[0] == selected:
                raise


def _supervise(arguments: argparse.Namespace, workspace: Path) -> int:
    """Run the isolated bootstrap as a child, starting it again whenever it stops for a changed configuration.

    Only the first start activates; a restart serves the snapshot that is active then, so concurrent
    supervisors never republish their own compilations. SIGTERM, SIGINT and SIGHUP are forwarded to the
    child (Bubblewrap starts a new session, so a terminal's signals do not reach it otherwise), and the
    daemon is not started again after one.

    :param arguments: Parsed ``run`` arguments.
    :param workspace: The anchored workspace path.
    :return: The child's exit status, or 128 plus the signal that ended it.
    """

    from ._daemon_service import RELOAD_EXIT_STATUS

    received: list[int] = []
    child: subprocess.Popen[bytes] | None = None

    def forward(signum: int, _frame: object) -> None:
        received.append(signum)
        if child is not None:
            child.send_signal(signum)

    forwarded = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)
    previous = {signum: signal.signal(signum, forward) for signum in forwarded}
    try:
        argv = _local(arguments, workspace)
        assert isinstance(argv, list)
        _detach()
        while True:
            if received:
                return 128 + received[0]
            child = subprocess.Popen(argv, stdin=subprocess.DEVNULL, cwd="/", env=_launch_environment(), close_fds=True)
            if received:  # a signal while the child was being created was not forwarded yet
                child.send_signal(received[0])
            status = child.wait()
            if status != RELOAD_EXIT_STATUS or received:
                return 128 - status if status < 0 else status
            print("daemon restarting on the changed configuration", flush=True)
            argv = _bootstrap_argv(workspace, _restart_snapshot(workspace), None)
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)


def launch(arguments: argparse.Namespace) -> int:
    """Run one daemon subcommand; ``check`` and ``run --once`` replace the CLI process with the isolated bootstrap.

    ``run`` without ``--once`` supervises the bootstrap as a child and starts it again on a changed configuration.

    :param arguments: Parsed daemon subcommand arguments.
    :return: The exit status of a local subcommand, or a failure status if the bootstrap cannot start.
    """

    try:
        workspace = _anchored(arguments.workspace, "workspace")
        if arguments.daemon_mode == "run" and not arguments.once:
            return _supervise(arguments, workspace)
        result = _local(arguments, workspace)
    except (OSError, RuntimeError, ValueError) as exc:  # LedgerError is a RuntimeError
        print(f"httk daemon: {exc}", file=sys.stderr)
        return 2
    if isinstance(result, int):
        return result
    try:
        _detach()
        os.execve(sys.executable, result, _launch_environment())
    except OSError:
        print("httk daemon: isolated bootstrap could not start", file=sys.stderr)
        return 2


def command(argv: Sequence[str], *, program: str) -> int:
    """Parse and run one daemon subcommand without constructing the workflow tree.

    :param argv: Arguments following the daemon command.
    :param program: Display name for help and usage errors.
    :return: An exit status for help, a local subcommand or a startup failure.
    """

    parser = argparse.ArgumentParser(prog=program, description="Set up and run the confined workspace command daemon")
    _add_subcommands(parser.add_subparsers(metavar="COMMAND"))
    try:
        arguments, extras = parser.parse_known_args(list(argv))
        if extras:
            # Before Python 3.13 the pairs after WORKSPACE take only the words before the first option
            # (``init WS --add k=v a=b`` strands ``a=b``); collect them as the workflow ``dispatch`` does.
            leaf = getattr(arguments, "pairs_parser", None)
            if leaf is None or any(word.startswith("-") for word in extras):
                parser.error(f"unrecognized arguments: {' '.join(extras)}")
            for word in extras:
                try:
                    arguments.pairs = [*arguments.pairs, _pair(word)]  # never extend the shared default
                except argparse.ArgumentTypeError as exc:
                    leaf.error(f"argument KEY=VALUE: {exc}")
    except SystemExit as exc:
        return exc.code if isinstance(exc.code, int) else 2
    if getattr(arguments, "daemon_mode", None) is None:
        parser.print_help()
        return 0
    return launch(arguments)

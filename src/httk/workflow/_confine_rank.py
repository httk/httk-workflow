"""Rank helper of a confined launch: the trusted program the launch template starts on every rank.

Run as ``python -I -m httk.workflow._confine_rank --launch-dir T`` with ``T`` the owner's launch
directory ``<workspace>/.httk-workspace/owners/<owner_id>/launches/<attempt_id>.<request_id>``. The helper
reads ``T/launch.json`` as trusted input without following a symlink below ``.httk-workspace`` and with a
size bound.

The helper opens the workspace and the job directory, the owner's ``jobs/owned/<owner_id>/`` entry of the
launch's job key. It first removes every per-launch shared-memory directory on this node that no launch
record names any more (:func:`httk.workflow._kernel.sweep_unrecorded_shm`), then creates or joins its own
``<confine.shm_root>/httk-<token>`` (the manager's random launch token; the manager removes it on its own
node once the launch is reaped, and later rank helpers' sweeps on other nodes). The ranks of the launch on
this node share one set of namespaces held by a keeper sandbox (:mod:`httk.workflow._confine_keeper`): the
first helper starts a supervisor, which starts it with the rank mounts (only the job directory writable, ``httk-<token>/shm`` at
``/dev/shm``, the PMIx directory of the step when it lies below ``confine.pmix_roots``, and the approved
devices) and host networking, and every helper enters it and runs the inner exec
(:mod:`httk.workflow._confine_exec`) there. The rank runs in its own process group, which every process it
starts keeps; SIGTERM, SIGINT, SIGHUP and SIGCONT delivered to the helper are forwarded to that whole group,
and the rank is killed when the helper dies. Under ``srun --mpi=pmi2`` Slurm's ``PMI_FD`` socket never
enters the sandbox while the launch's ``manager.confine.block_mpi_spawn`` setting is in effect: the rank gets
one end of a socket pair as its ``PMI_FD``, and a :mod:`~httk.workflow._pmi_proxy` thread relays PMI-1 to
Slurm and refuses ``MPI_Comm_spawn``. The helper exits with the rank's status, ``128+N`` for signal ``N``,
and with 2 when it refuses; the supervisor owns the keeper until every rank of the launch on this node is gone.
"""

import argparse
import errno
import os
import signal
import socket
import stat
import subprocess
import sys
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from types import FrameType

from . import _confine_keeper, _kernel, _pmi_proxy
from ._confine import trusted_overlays
from ._launch_protocol import (
    MAX_ENVIRONMENT_ENTRIES,
    MAX_ENVIRONMENT_VALUE_BYTES,
    MAX_TRUSTED_BYTES,
    RESERVED_ENVIRONMENT_NAMES,
    TrustedLaunch,
    decode_trusted,
    is_environment_name,
    read_bounded,
    trusted_name,
)
from ._sandbox import (
    BWRAP_USERNS_BLOCK,
    O_PATH,
    PreparedSandbox,
    device_and_proc_mounts,
    make_inheritable,
    merged_usr_symlinks,
    open_directory_nofollow,
    workspace_view,
)
from .errors import FormatError, WorkflowError
from .models import (
    JOBS_DIRECTORY,
    check_job_placement,
    normalize_placement,
    parse_job_key,
)

#: The trusted launch description inside the launch directory.
LAUNCH_FILE = "launch.json"
_WORKSPACE_DIRECTORY = ".httk-workspace"
# The rank's process-manager variables, the Slurm step identity the old daemon rank sandbox passed on, and the
# GPU visibility variables the launcher set for this task (requests never carry them).
_RANK_EXACT_ENVIRONMENT = (
    frozenset({"SLURM_PROCID", "SLURM_LOCALID", "SLURM_NODEID", "SLURM_NTASKS", "SLURM_JOB_ID", "SLURMD_NODENAME"})
    | RESERVED_ENVIRONMENT_NAMES
)
_RANK_ENVIRONMENT_PREFIXES = ("PMI_", "PMIX_", "OMPI_", "OPAL_")
_SANDBOX_ENVIRONMENT = _confine_keeper._SANDBOX_ENVIRONMENT
_FORWARDED_SIGNALS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP, signal.SIGCONT)
_ANCHOR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC
_DIRECTORY_FLAGS = _ANCHOR_FLAGS | os.O_NOFOLLOW
_GROUP_POLL_SECONDS = 0.05
_RELAY_JOIN_SECONDS = 1.0
# Destinations the sandbox owns: a PMIx directory must not be bound over or into them.
_RESERVED_DESTINATIONS = (Path("/proc"), Path("/dev"), Path("/tmp/home"))


def _close(descriptor: int) -> None:
    try:
        os.close(descriptor)
    except OSError:
        pass


def _overlap(left: Path, right: Path) -> bool:
    return left == right or left.is_relative_to(right) or right.is_relative_to(left)


def _walk(anchor: int, parts: Sequence[str]) -> int:
    """Return a new descriptor for *parts* below *anchor*, opening every component without following it."""

    descriptor = os.dup(anchor)
    try:
        for part in parts:
            child = os.open(part, _DIRECTORY_FLAGS, dir_fd=descriptor)
            os.close(descriptor)
            descriptor = child
    except BaseException:
        os.close(descriptor)
        raise
    return descriptor


def read_launch(launch_dir: Path) -> tuple[TrustedLaunch, Path, int]:
    """Read the trusted launch description and open its workspace.

    The workspace above ``.httk-workspace`` is operator layout and followed; the launch directory below it is
    opened without following any symlink. The description must name this launch directory's request and
    a workspace root that is the same directory.

    :param launch_dir: The absolute launch directory
        ``<workspace>/.httk-workspace/owners/<id>/launches/<attempt_id>.<request_id>``.
    :return: The description, the workspace's real path and a descriptor of the workspace, owned by the caller.
    :raises ValueError: If the path, the description or the workspace does not match.
    :raises OSError: If a path cannot be opened or read.
    """

    parts = launch_dir.parts
    if (
        not launch_dir.is_absolute()
        or ".." in parts
        or len(parts) < 6
        or parts[-5] != _WORKSPACE_DIRECTORY
        or parts[-4] != "owners"
        or parts[-2] != "launches"
    ):
        raise ValueError(
            f"--launch-dir must be <workspace>/{_WORKSPACE_DIRECTORY}/owners/<id>/launches/<attempt_id>.<request_id>"
        )
    workspace_fd = os.open(Path(*parts[:-5]), _ANCHOR_FLAGS)
    try:
        launch_fd = _walk(workspace_fd, parts[-5:])
        try:
            launch = decode_trusted(read_bounded(launch_fd, LAUNCH_FILE, MAX_TRUSTED_BYTES))
        finally:
            os.close(launch_fd)
        if trusted_name(launch.attempt_id, launch.request_id) != parts[-1]:
            raise ValueError("the trusted launch names another attempt or request than its directory")
        workspace = Path(os.path.realpath(launch.workspace_root))
        if not os.path.samestat(os.fstat(workspace_fd), os.stat(workspace)):
            raise ValueError(f"the trusted launch's workspace {launch.workspace_root} is not {Path(*parts[:-5])}")
    except BaseException:
        os.close(workspace_fd)
        raise
    return launch, workspace, workspace_fd


def open_job(launch: TrustedLaunch, workspace: Path, owner_id: str) -> tuple[Path, int]:
    """Open the launch's job directory: the entry of its job key in ``jobs/owned/<owner_id>/``, never followed.

    :param launch: The trusted launch description.
    :param workspace: The workspace's real path.
    :param owner_id: The owner whose launch directory named this launch.
    :return: The job directory's real path and a descriptor of it, owned by the caller.
    :raises ValueError: If the placement or job key is invalid, or the owner does not hold exactly one entry
        of the job key.
    :raises OSError: If the job directory cannot be opened.
    """

    try:
        check_job_placement(normalize_placement(launch.placement))
        parse_job_key(launch.job_key)
    except FormatError as exc:
        raise ValueError(str(exc)) from exc
    owned = workspace / JOBS_DIRECTORY / _kernel.OWNED / owner_id
    workspace_fd = os.open(workspace, _ANCHOR_FLAGS)
    try:
        owned_fd = _walk(workspace_fd, (JOBS_DIRECTORY, _kernel.OWNED, owner_id))
    finally:
        os.close(workspace_fd)
    try:
        names = [name for name in os.listdir(owned_fd) if _job_key(name) == launch.job_key]
        if len(names) != 1:
            raise ValueError(f"owner {owner_id} holds {len(names)} entries of job {launch.job_key}, not one")
        descriptor = os.open(names[0], _DIRECTORY_FLAGS, dir_fd=owned_fd)
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            raise ValueError(f"the job directory of {launch.job_key} is a symlink or not a directory") from exc
        raise
    finally:
        os.close(owned_fd)
    return Path(os.path.realpath(owned / names[0])), descriptor


def _job_key(name: str) -> str | None:
    try:
        return _kernel.parse_job_name(name).job_key
    except FormatError:
        return None


@dataclass(slots=True)
class SharedMemory:
    """A joined per-launch node directory.

    :param root_fd: A descriptor of ``confine.shm_root``.
    :param name: The directory's name, ``httk-<token>``.
    :param fd: A descriptor of the directory.
    :param shm_fd: A descriptor of its ``shm/``, the ranks' ``/dev/shm``.
    :param ns_fd: A descriptor of its ``ns/``, where the helpers coordinate the namespace keeper.
    """

    root_fd: int
    name: str
    fd: int
    shm_fd: int
    ns_fd: int


def _filesystem_type(descriptor: int) -> str:
    """Return the filesystem type of the mount holding an open descriptor, read from ``/proc``."""

    with open(f"/proc/self/fdinfo/{descriptor}", encoding="utf-8") as handle:
        mount_ids = [line.split()[1] for line in handle if line.startswith("mnt_id:")]
    if len(mount_ids) != 1:
        raise OSError("no mnt_id in fdinfo")
    with open("/proc/self/mountinfo", encoding="utf-8") as handle:
        for line in handle:
            # Fields: id parent major:minor root mount-point options [optional...] - type source super-options.
            fields = line.split()
            if fields[0] == mount_ids[0]:
                return fields[fields.index("-") + 1]
    raise OSError(f"mount {mount_ids[0]} is not in mountinfo")


def _check_shm_root(descriptor: int, path: Path) -> None:
    try:
        observed = _filesystem_type(descriptor)
    except (OSError, ValueError, IndexError) as exc:
        raise ValueError(f"confine.shm_root {path} must be a tmpfs; its filesystem type cannot be read: {exc}") from exc
    if observed != "tmpfs":
        raise ValueError(f"confine.shm_root {path} must be a tmpfs, not {observed}")
    information = os.fstat(descriptor)
    mode = stat.S_IMODE(information.st_mode)
    if not stat.S_ISDIR(information.st_mode) or information.st_uid not in (0, os.geteuid()):
        raise ValueError(f"confine.shm_root {path} must be a directory owned by root or this user")
    if mode & 0o002 and not (information.st_uid == 0 and mode & stat.S_ISVTX):
        raise ValueError(f"confine.shm_root {path} is world-writable without being a sticky root directory")


def _private_directory(parent_fd: int, name: str, path: Path) -> int:
    """Create or open a directory of this user with mode 0700 below *parent_fd*, never following a symlink."""

    created = True
    try:
        os.mkdir(name, 0o700, dir_fd=parent_fd)
    except FileExistsError:
        created = False
    try:
        descriptor = os.open(name, _DIRECTORY_FLAGS, dir_fd=parent_fd)
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            raise ValueError(f"shared-memory directory {path} is not a real directory") from exc
        raise
    try:
        if created:
            os.fchmod(descriptor, 0o700)
        information = os.fstat(descriptor)
        if information.st_uid != os.geteuid() or stat.S_IMODE(information.st_mode) != 0o700:
            raise ValueError(f"shared-memory directory {path} must be owned by this user with mode 0700")
    except BaseException:
        _close(descriptor)
        raise
    return descriptor


def join_shared_memory(shm_root: Path, token: str) -> SharedMemory:
    """Create or join the per-launch node directory with its ``shm/`` and ``ns/``.

    Every existing directory must be a real directory owned by this user with mode 0700. No rank removes
    them: the manager does on its node once the launch is reaped, and :func:`sweep_shared_memory` on other
    nodes.

    :param shm_root: The node-local parent, ``confine.shm_root``.
    :param token: The launch token of the trusted launch description.
    :return: The joined directory; release its descriptors with :func:`leave_shared_memory`.
    :raises ValueError: If the root or a directory is unsafe.
    :raises OSError: If a directory cannot be created or opened.
    """

    name = f"httk-{token}"
    root_fd = open_directory_nofollow(shm_root)
    descriptors: list[int] = []
    try:
        _check_shm_root(root_fd, shm_root)
        descriptors.append(_private_directory(root_fd, name, shm_root / name))
        for child in ("shm", "ns"):
            descriptors.append(_private_directory(descriptors[0], child, shm_root / name / child))
        return SharedMemory(root_fd, name, *descriptors)
    except BaseException:
        for descriptor in (*descriptors, root_fd):
            _close(descriptor)
        raise


def leave_shared_memory(shared: SharedMemory) -> None:
    """Close a joined node directory's descriptors; the directory stays for the other ranks.

    :param shared: The joined directory.
    """

    for descriptor in (shared.ns_fd, shared.shm_fd, shared.fd, shared.root_fd):
        _close(descriptor)


def sweep_shared_memory(workspace: Path, shm_root: Path) -> None:
    """Remove the shared-memory directories on this node whose launch record is gone (best effort).

    :param workspace: The workspace's real path.
    :param shm_root: The node-local parent, ``confine.shm_root``.
    """

    # Imported here: the workspace module is heavy, and only a starting rank needs it.
    from .workspace import Workspace

    try:
        _kernel.sweep_unrecorded_shm(Workspace(workspace, durable=False), shm_root)
    except (OSError, WorkflowError) as exc:
        print(f"httk-workflow rank: cannot sweep {shm_root}: {exc}", file=sys.stderr, flush=True)


def rank_environment(environ: Mapping[str, str], launch: TrustedLaunch) -> dict[str, str]:
    """Return the environment of a rank sandbox.

    It holds the rank's ``PMI_*``, ``PMIX_*``, ``OMPI_*`` and ``OPAL_*`` variables, its Slurm step
    identity (``SLURM_PROCID``, ``SLURM_LOCALID``, ``SLURM_NODEID``, ``SLURM_NTASKS``, ``SLURM_JOB_ID``,
    ``SLURMD_NODENAME``) and the GPU visibility variables its launcher set
    (``CUDA_VISIBLE_DEVICES``, ``ROCR_VISIBLE_DEVICES``, ``HIP_VISIBLE_DEVICES``, ``ZE_AFFINITY_MASK``,
    ``GPU_DEVICE_ORDINAL``; a variable the helper lacks stays unset),
    then ``confine.environment``, then the sandbox's ``HOME`` and ``TMPDIR``.

    :param environ: The helper's environment, as the launcher set it.
    :param launch: The trusted launch description.
    :return: The rank sandbox environment.
    :raises ValueError: If a captured variable has an invalid name or an oversized value, or too many are set.
    """

    captured: dict[str, str] = {}
    for name, value in environ.items():
        if name not in _RANK_EXACT_ENVIRONMENT and not name.startswith(_RANK_ENVIRONMENT_PREFIXES):
            continue
        if not is_environment_name(name):
            raise ValueError(f"invalid rank environment name {name!r}")
        if "\0" in value or len(value.encode("utf-8", errors="surrogateescape")) > MAX_ENVIRONMENT_VALUE_BYTES:
            raise ValueError(
                f"rank environment value of {name} is invalid or exceeds {MAX_ENVIRONMENT_VALUE_BYTES} bytes"
            )
        captured[name] = value
    if len(captured) > MAX_ENVIRONMENT_ENTRIES:
        raise ValueError(
            f"the rank environment has more than {MAX_ENVIRONMENT_ENTRIES} process-manager, Slurm and GPU variables"
        )
    return captured | dict(launch.confine.environment) | _SANDBOX_ENVIRONMENT


def _resolve(path: Path, what: str) -> Path:
    try:
        return path.resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        raise ValueError(f"{what} is unavailable: {path}") from exc


def open_pmix_directory(
    environment: Mapping[str, str], launch: TrustedLaunch, *, workspace: Path, job: Path
) -> tuple[Path, int] | None:
    """Open the step's PMIx directory named by ``PMIX_SERVER_TMPDIR``, when set.

    It must resolve strictly below one of ``confine.pmix_roots``, must not overlap the workspace, the job
    directory, the shared-memory root, a read-only path or a sandbox-owned destination, and must be a
    directory of this user that is not world-writable, reached without following a symlink.

    :param environment: The rank environment.
    :param launch: The trusted launch description.
    :param workspace: The workspace's real path.
    :param job: The job directory's real path.
    :return: The declared path and a descriptor of it owned by the caller, or ``None`` without a PMIx directory.
    :raises ValueError: If the directory is not approved or unsafe.
    :raises OSError: If it cannot be opened.
    """

    raw = environment.get("PMIX_SERVER_TMPDIR")
    if raw is None:
        return None
    path = Path(raw)
    if not raw or "\0" in raw or not path.is_absolute() or ".." in path.parts:
        raise ValueError("PMIX_SERVER_TMPDIR must be an absolute path without '..' or NUL")
    resolved = _resolve(path, "PMIX_SERVER_TMPDIR")
    roots = tuple(_resolve(root, "confine.pmix_roots entry") for root in launch.confine.pmix_roots)
    if not any(resolved != root and resolved.is_relative_to(root) for root in roots):
        raise ValueError(
            f"PMIX_SERVER_TMPDIR {path} is not below an approved PMIx root; add its parent to confine.pmix_roots"
        )
    if path in (Path("/"), Path("/tmp")) or any(_overlap(path, item) for item in _RESERVED_DESTINATIONS):
        raise ValueError(f"PMIX_SERVER_TMPDIR {path} overlaps a sandbox-owned path")
    forbidden = [workspace, job, launch.confine.shm_root]
    for item in launch.confine.readonly_paths:
        forbidden += [item, _resolve(item, "confine.readonly_paths entry")]
    if any(_overlap(candidate, item) for candidate in (path, resolved) for item in forbidden):
        raise ValueError(
            f"PMIX_SERVER_TMPDIR {path} overlaps the workspace, the job, confine.shm_root or confine.readonly_paths"
        )
    descriptor = open_directory_nofollow(path)
    try:
        information = os.fstat(descriptor)
        if information.st_uid != os.geteuid() or stat.S_IMODE(information.st_mode) & 0o002:
            raise ValueError(f"PMIX_SERVER_TMPDIR {path} must be owned by this user and not world-writable")
    except BaseException:
        os.close(descriptor)
        raise
    return path, descriptor


def blocks_mpi_spawn(launch: TrustedLaunch, environ: Mapping[str, str]) -> bool:
    """Return whether the rank's PMI goes through the spawn-refusing relay.

    :param launch: The trusted launch description, whose ``confine.block_mpi_spawn`` is ``on``, ``off`` or
        ``auto`` (``on`` exactly when ``PMI_FD`` is set).
    :param environ: The helper's environment, as the launcher set it.
    :return: Whether to relay ``PMI_FD`` and drop ``PMI_PORT``.
    """

    mode = launch.confine.block_mpi_spawn
    return mode == "on" or (mode == "auto" and bool(environ.get("PMI_FD")))


def slurm_pmi_fd(environ: Mapping[str, str]) -> int | None:
    """Return the descriptor number of Slurm's ``PMI_FD``, to pass it to the rank unrelayed.

    :param environ: The helper's environment, as the launcher set it.
    :return: The descriptor number, or ``None`` when ``PMI_FD`` is unset or empty.
    :raises ValueError: If ``PMI_FD`` is not the decimal number of an open descriptor.
    """

    raw = environ.get("PMI_FD", "")
    if not raw:
        return None
    if not (len(raw) <= 9 and raw.isascii() and raw.isdigit()):
        raise ValueError(f"PMI_FD {raw!r} is not a descriptor number")
    try:
        os.fstat(int(raw))
    except OSError:
        raise ValueError(f"PMI_FD {raw!r} is not an open descriptor") from None
    return int(raw)


def open_pmi_relay(environ: Mapping[str, str]) -> tuple[int, int, int] | None:
    """Return ``(server, relay_end, rank_end)`` for the rank's ``PMI_FD``, or ``None`` without one.

    ``server`` is Slurm's socket named by ``PMI_FD``, made close-on-exec so that no child inherits it;
    ``relay_end`` and ``rank_end`` are the two close-on-exec ends of a new Unix stream socket pair, the
    first for :func:`httk.workflow._pmi_proxy.relay` and the second for the sandbox. The caller owns all three.

    :param environ: The helper's environment, as the launcher set it.
    :return: The three descriptors, or ``None`` when ``PMI_FD`` is unset or empty.
    :raises ValueError: If ``PMI_FD`` is not the decimal number of an open socket.
    :raises OSError: If the socket pair cannot be created.
    """

    raw = environ.get("PMI_FD", "")
    if not raw:
        return None
    mode = 0
    if len(raw) <= 9 and raw.isascii() and raw.isdigit():
        try:
            mode = os.fstat(int(raw)).st_mode
        except OSError:
            pass
    if not stat.S_ISSOCK(mode):
        raise ValueError(f"PMI_FD {raw!r} is not an open socket")
    server = int(raw)
    os.set_inheritable(server, False)
    relay_end, rank_end = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    return server, relay_end.detach(), rank_end.detach()


def _pmix_parent_dirs(path: Path) -> list[str]:
    parents: list[Path] = []
    parent = path.parent
    while parent not in (Path("/"), Path("/tmp")):
        parents.append(parent)
        parent = parent.parent
    return [option for destination in reversed(parents) for option in ("--dir", str(destination))]


def inner_command(launch: TrustedLaunch, job: Path) -> list[str]:
    """Return the inner exec command run inside the rank sandbox.

    :param launch: The trusted launch description.
    :param job: The job directory's real path, at which the sandbox binds it.
    :return: The command.
    """

    return [
        str(launch.python),
        "-I",
        "-m",
        "httk.workflow._confine_exec",
        "--request",
        str(job / launch.request),
        "--request-id",
        launch.request_id,
        "--attempt-id",
        launch.attempt_id,
    ]


def prepare_rank_environment(
    launch: TrustedLaunch, environ: Mapping[str, str], pmi_fd: int | None = None
) -> dict[str, str]:
    """Return the environment a rank starts with: :func:`rank_environment` with its PMI plumbing.

    :param launch: The trusted launch description.
    :param environ: The helper's environment, as the launcher set it.
    :param pmi_fd: The rank's PMI descriptor. When :func:`blocks_mpi_spawn` holds, it is the sandbox end from
        :func:`open_pmi_relay`, which replaces ``PMI_FD``, and ``PMI_PORT`` is dropped; otherwise it is Slurm's
        own ``PMI_FD``.
    :return: The environment.
    :raises ValueError: If the environment is not acceptable.
    """

    environment = rank_environment(environ, launch)
    if blocks_mpi_spawn(launch, environ):
        environment.pop("PMI_PORT", None)
        if pmi_fd is not None:
            environment["PMI_FD"] = str(pmi_fd)
    return environment


def prepare_keeper_sandbox(
    launch: TrustedLaunch,
    *,
    workspace: Path,
    workspace_fd: int,
    job: Path,
    job_fd: int,
    shm_fd: int,
    environment: Mapping[str, str],
) -> PreparedSandbox:
    """Build the Bubblewrap argument vector and descriptor set of the launch's keeper sandbox on this node.

    The ranks of the launch on this node run in this sandbox's namespaces with its mounts
    (:mod:`httk.workflow._confine_keeper`). It unshares the user, PID, IPC and UTS namespaces but keeps the
    host network, dies with its helper (``--die-with-parent``) and drops all capabilities. It binds the
    read-only paths, ``jobs/`` and ``workflows/`` read-only at their real paths, ``.httk-workspace/format.json``
    as a read-only content copy, and the job directory writable at its real path, with the job's trusted
    entries read-only over it as in the attempt sandbox. The workspace root is an empty tmpfs that receives only those three view binds and the job bind; it is remounted read-only after all
    mounts. This also protects workspaces below ``/tmp``, where the parent directories are created in the
    writable ``/tmp`` mount. The rest of ``.httk-workspace/`` and ``exchange/`` are absent. The sandbox root is
    also remounted read-only last. A read-only path may not contain or lie inside the workspace; list a
    narrower directory such as a software tree. It also binds a private ``/proc`` and ``/dev`` with the
    launch's ``shm/`` directory at ``/dev/shm``, the PMIx directory at its own path and the approved devices
    with device access,
    and runs :data:`httk.workflow._confine_keeper.KEEPER_PROGRAM`.

    :param launch: The trusted launch description.
    :param workspace: The workspace's real path.
    :param workspace_fd: A descriptor of the workspace; duplicated, not consumed.
    :param job: The job directory's real path.
    :param job_fd: A descriptor of the job directory; duplicated, not consumed.
    :param shm_fd: A descriptor of the per-launch ``shm/`` directory; duplicated, not consumed.
    :param environment: The rank environment, whose ``PMIX_SERVER_TMPDIR`` names the PMIx directory.
    :return: The complete argument vector with the inheritable descriptors to pass with ``pass_fds``, which
        the caller closes after the spawn.
    :raises ValueError: If a path is not acceptable.
    :raises OSError: If a path cannot be opened.
    """

    confine = launch.confine
    descriptors: list[int] = []
    argv = [str(confine.bwrap), "--unshare-user", "--unshare-pid", "--unshare-ipc", "--unshare-uts"]
    if confine.block_userns:
        argv += BWRAP_USERNS_BLOCK
    # The supervisor holds the keeper's lifecycle after the leading helper exits.
    argv += ["--die-with-parent", "--cap-drop", "ALL"]
    argv += ["--tmpfs", "/tmp", "--dir", "/tmp/home"]
    try:
        shm_root = _resolve(confine.shm_root, "confine.shm_root")
        workspace_real = _resolve(workspace, "workspace")
        if _overlap(shm_root, workspace_real):
            raise ValueError(f"setting confine.shm_root {confine.shm_root} must not overlap workspace {workspace_real}")
        resolved: list[Path] = []
        for path in confine.readonly_paths:
            real = _resolve(path, "confine.readonly_paths entry")
            if _overlap(shm_root, real):
                raise ValueError(
                    f"setting confine.shm_root {confine.shm_root} must not overlap confine.readonly_paths entry {path}"
                )
            if any(item.is_relative_to(workspace) or workspace.is_relative_to(item) for item in (path, real)):
                raise ValueError(
                    f"confine.readonly_paths entry {path} contains or lies inside the workspace {workspace}; "
                    "list a narrower directory"
                )
            descriptors.append(os.open(real, O_PATH | os.O_CLOEXEC))
            argv += ["--ro-bind-fd", str(descriptors[-1]), str(path)]
            resolved.append(real)
        argv += merged_usr_symlinks(tuple(resolved), set(confine.readonly_paths))
        workspace_options, workspace_descriptors = workspace_view(workspace_fd, workspace)
        argv += workspace_options
        descriptors.extend(workspace_descriptors)
        descriptors.append(os.dup(job_fd))
        argv += ["--bind-fd", str(descriptors[-1]), str(job)]
        # The job's trusted entries stay read-only for its ranks exactly as for its attempt.
        argv += trusted_overlays(job_fd, job, descriptors)
        argv += ["--dev", "/dev"]
        descriptors.append(os.dup(shm_fd))
        argv += ["--bind-fd", str(descriptors[-1]), "/dev/shm"]
        pmix = open_pmix_directory(environment, launch, workspace=workspace, job=job)
        if pmix is not None:
            pmix_path, pmix_fd = pmix
            descriptors.append(pmix_fd)
            argv += _pmix_parent_dirs(pmix_path)
            argv += ["--bind-fd", str(pmix_fd), str(pmix_path)]
        argv += device_and_proc_mounts(confine.devices, descriptors)
        argv += ["--remount-ro", str(workspace), "--remount-ro", "/"]
        argv += ["--chdir", "/", "--", str(launch.python), "-I", "-S", "-c", _confine_keeper.KEEPER_PROGRAM]
        make_inheritable(descriptors)
        return PreparedSandbox(argv, tuple(descriptors))
    except BaseException:
        PreparedSandbox([], tuple(descriptors)).close()
        raise


def _group_alive(group: int) -> bool:
    try:
        os.killpg(group, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _log_pmi(line: str) -> None:
    print(f"httk-workflow rank: PMI {line}", file=sys.stderr, flush=True)


def _run(
    command: Sequence[str],
    *,
    environment: Mapping[str, str],
    pass_fds: tuple[int, ...] = (),
    pmi: tuple[int, int] | None = None,
) -> int:
    """Start the rank in its own process group, forward signals to the group, and return its status.

    *command* is the rank's entry into its keeper's namespaces (:meth:`~httk.workflow._confine_keeper.Membership.command`);
    *pass_fds* are its only inherited descriptors besides its standard streams, and are consumed. With *pmi*,
    ``(server, relay_end)`` from :func:`open_pmi_relay`, a daemon thread relays PMI-1 between them once the
    rank runs and the helper has closed its copy of the rank end; *pmi* is consumed. If the thread cannot
    start, the rank's process group is killed and the launch is refused with status 2.

    A launcher such as ``mpirun`` signals only its direct children (the helpers), so the helper signals the
    whole group: every process the rank starts keeps it unless it starts a new session, and processes that do
    end with the keeper. The helper returns only after the group is gone, so the shared-memory directory is
    never removed under a live rank.
    """

    group: int | None = None
    pending: list[int] = []
    forwarding = True

    def forward(signum: int, _frame: FrameType | None) -> None:
        if group is None:
            pending.append(signum)
            return
        if not forwarding:
            return
        try:
            os.killpg(group, signum)
        except OSError:
            pass

    for signum in _FORWARDED_SIGNALS:
        signal.signal(signum, forward)
    try:
        process = subprocess.Popen(list(command), env=dict(environment), pass_fds=pass_fds, process_group=0)
    except BaseException:
        for descriptor in pmi or ():
            _close(descriptor)
        raise
    finally:
        for descriptor in pass_fds:
            _close(descriptor)
    group = process.pid
    try:
        relay: threading.Thread | None = None
        refused = False
        if pmi is not None:
            relay = threading.Thread(
                target=_pmi_proxy.relay, args=pmi, kwargs={"log": _log_pmi}, daemon=True, name="pmi-relay"
            )
            try:
                relay.start()
            except Exception as exc:  # the rank must never run without its relay
                relay = None
                refused = True
                try:
                    os.killpg(group, signal.SIGKILL)
                except OSError:
                    pass
                for descriptor in pmi:
                    _close(descriptor)
                print(f"httk-workflow rank: refused: cannot start the PMI relay: {exc}", file=sys.stderr, flush=True)
        for received in pending:
            forward(received, None)
        status = process.wait()
        while _group_alive(group):
            time.sleep(_GROUP_POLL_SECONDS)
        forwarding = False
        if relay is not None:
            relay.join(_RELAY_JOIN_SECONDS)  # the rank end is gone; a daemon thread still blocked dies with the helper
        if refused:
            return 2
        return 128 - status if status < 0 else status
    finally:
        forwarding = False


def main(argv: Sequence[str] | None = None) -> int:
    """Run one rank of a confined launch in its node's keeper namespaces.

    :param argv: The helper arguments, or the process arguments when omitted.
    :return: The rank's exit status, ``128+N`` for signal ``N``, or 2 when the launch is refused.
    """

    parser = argparse.ArgumentParser(prog="python -I -m httk.workflow._confine_rank", description=__doc__)
    parser.add_argument("--launch-dir", required=True, type=Path)
    arguments = parser.parse_args(argv)
    descriptors: list[int] = []
    relay_descriptors: list[int] = []  # (server, relay_end) until handed to _run
    pmi_fd: int | None = None  # the rank's PMI descriptor until handed to _run
    shared: SharedMemory | None = None
    membership: _confine_keeper.Membership | None = None
    try:
        try:
            launch, workspace, workspace_fd = read_launch(arguments.launch_dir)
            descriptors.append(workspace_fd)
            job, job_fd = open_job(launch, workspace, arguments.launch_dir.parts[-3])
            descriptors.append(job_fd)
            sweep_shared_memory(workspace, launch.confine.shm_root)
            shared = join_shared_memory(launch.confine.shm_root, launch.token)
            if blocks_mpi_spawn(launch, os.environ):
                pmi = open_pmi_relay(os.environ)
                if pmi is not None:
                    relay_descriptors += pmi[:2]
                    pmi_fd = pmi[2]
            else:
                pmi_fd = slurm_pmi_fd(os.environ)
            environment = prepare_rank_environment(launch, os.environ, pmi_fd)
            node = shared

            def prepare() -> PreparedSandbox:
                return prepare_keeper_sandbox(
                    launch,
                    workspace=workspace,
                    workspace_fd=workspace_fd,
                    job=job,
                    job_fd=job_fd,
                    shm_fd=node.shm_fd,
                    environment=environment,
                )

            membership = _confine_keeper.join(
                shared.ns_fd, prepare=prepare, pmix=environment.get("PMIX_SERVER_TMPDIR"), python=launch.python
            )
            for descriptor in descriptors:
                _close(descriptor)
            descriptors.clear()
            leave_shared_memory(shared)
            shared = None
        except (OSError, ValueError) as exc:
            print(f"httk-workflow rank: refused: {exc}", file=sys.stderr, flush=True)
            return 2
        relay_pair = (relay_descriptors[0], relay_descriptors[1]) if relay_descriptors else None
        relay_descriptors.clear()
        rank_fds = () if pmi_fd is None else (pmi_fd,)
        pmi_fd = None
        command = membership.command(inner_command(launch, job), python=launch.python, cwd=job, pass_fds=rank_fds)
        try:
            return _run(
                command, environment=environment, pass_fds=(*rank_fds, *membership.take_descriptors()), pmi=relay_pair
            )
        except OSError as exc:
            print(f"httk-workflow rank: cannot start the rank: {exc}", file=sys.stderr, flush=True)
            return 2
    finally:
        for descriptor in [*descriptors, *relay_descriptors, *(() if pmi_fd is None else (pmi_fd,))]:
            _close(descriptor)
        if shared is not None:
            leave_shared_memory(shared)
        if membership is not None:
            membership.leave()


if __name__ == "__main__":
    raise SystemExit(main())

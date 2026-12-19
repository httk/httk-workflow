"""Trusted local enrollment and publication for the workspace daemon."""

import contextlib
import hashlib
import json
import logging
import os
import re
import secrets
import selectors
import shutil
import stat
import subprocess
import sys
import time
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path

# Names a released httk-core lacks are imported inside this guard, so an older httk-core is named with its remedy
# rather than surfacing as a bare ImportError.
try:
    from httk.core.crypto import (
        ED25519,
        SIGNATURE_ALGORITHMS,
        PrivateKey,
        SignatureAlgorithmUnavailable,
        default_signature_algorithm,
        generate_private_key,
    )
except ImportError as _missing:
    raise ImportError("httk-core is too old for this httk-workflow; upgrade httk-core") from _missing

from . import _fs
from ._confine import confine_settings
from ._daemon_activation import activation_document, read_active_snapshot, verify_active_snapshot
from ._daemon_bootstrap import _broker_environment, _check_interpreter
from ._daemon_cli import _anchored
from ._daemon_document import DAEMON_DOCUMENT as _DAEMON_DOCUMENT
from ._daemon_document import accepted_keys, daemon_document, published_settings
from ._daemon_keys import canonical_public_key, initialize_response_seed, response_public_key
from ._daemon_policy import (
    _LAUNCHER_NAME,
    MAX_PUBLISHED_TEXT,
    ApprovedLauncher,
    Policy,
    _object_without_duplicates,
    _open_directory,
    _open_nofollow,
    _parse_float,
    _reject_constant,
    load_policy,
    policy_document,
    valid_published_value,
)
from ._daemon_policy import MAX_POLICY_BYTES as _MAX_RUNTIME_POLICY_BYTES
from ._daemon_policy import (
    _authorized_keys as _runtime_authorized_keys,
)
from ._daemon_slurm import submission
from ._daemon_state import Ledger
from ._daemon_succession import (
    Succession,
    Successions,
    clear_succession,
    clearing_markers,
    clearing_refusal,
    heal_successions,
    key_fingerprint,
    pending_clearings,
    prune_successions,
    read_successions,
    record_succession,
)
from ._exchange import ExchangeUnavailableError, enable_exchange, install_document
from .configuration import launchers_home
from .launchers import LAUNCHER_METADATA, _validate_launcher_metadata
from .models import DAEMON_DIRECTORY, EXCHANGE_DIRECTORY, LAUNCHERS_DIRECTORY, WORKSPACE_DIRECTORY
from .workspace import Workspace

_LOGGER = logging.getLogger(__name__)
_DAEMON_PROTOCOL_VERSION = 5
_MAX_WORKSPACE_BYTES = 1024 * 1024
_MAX_LAUNCHER_BYTES = 64 * 1024
_MAX_DISCOVERY_BYTES = 64 * 1024
_CLUSTER_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z")
_DEFAULT_SLURM_CONF = Path("/etc/slurm/slurm.conf")
_DEFAULT_MAX_SUBMISSIONS = 128
_CANONICAL_INTEGER = re.compile(r"[1-9][0-9]*\Z")
_MEMORY = re.compile(r"([1-9][0-9]*)([KMGT]?)\Z")
_CPU_LIMIT = 1024
_MEMORY_LIMIT = 1_048_576
_TIME_LIMIT = 10_080
_HARD_LIMIT = 2**31 - 1
_FORCE_HINT = "; set force=true to approve it"
_CONFIGURATION_FILE = "configuration.json"
_CONFIGURATION_FORMAT = "httk-workspace-daemon-configuration"
_CONFIGURATION_VERSION = 1
#: The largest saved daemon configuration, in bytes: room for well over a hundred composite authorized keys.
_MAX_CONFIGURATION_BYTES = 512 * 1024
_LIST_KEYS = ("launchers", "authorized_keys")
_EXECUTABLE_KEYS = ("bwrap", "python", "sbatch", "squeue", "scancel")
_OPTIONAL_KEYS = ("sacct", "slurm_conf")
#: The daemon configuration keys, in their stored and displayed order.
CONFIGURATION_KEYS = (*_LIST_KEYS, *_EXECUTABLE_KEYS, *_OPTIONAL_KEYS, "max_submissions", "force", "key_rotation")
#: The boolean configuration keys and their defaults; a configuration saved before ``key_rotation`` existed reads it
#: as its default, so the next activation writes a version 7 policy with key rotation on.
_BOOLEAN_DEFAULTS = {"force": False, "key_rotation": True}
#: Keys accepted only by ``init``: the cluster is part of the fixed enrollment, scontrol only discovers it.
INITIALIZE_KEYS = ("cluster", "scontrol")


@dataclass(frozen=True, slots=True)
class _Configuration:
    """The operator's daemon configuration, fully resolved; ``CONFIGURATION_KEYS`` names the fields."""

    launchers: tuple[str, ...]
    authorized_keys: tuple[str, ...]
    bwrap: Path
    python: Path
    sbatch: Path
    squeue: Path
    scancel: Path
    sacct: Path | None
    slurm_conf: Path | None
    max_submissions: int
    force: bool
    key_rotation: bool = True


def _read_bounded(path: Path, limit: int, *, protected: bool = False) -> bytes:
    descriptor = _open_nofollow(path)
    try:
        information = os.fstat(descriptor)
        if not stat.S_ISREG(information.st_mode):
            raise ValueError(f"expected a regular file: {path}")
        if protected and information.st_mode & 0o002:
            raise ValueError(f"protected file must not be world-writable: {path}")
        if information.st_size > limit:
            raise ValueError(f"file is too large: {path}")
        data = bytearray()
        while len(data) <= limit:
            chunk = os.read(descriptor, limit + 1 - len(data))
            if not chunk:
                return bytes(data)
            data.extend(chunk)
        raise ValueError(f"file is too large: {path}")
    finally:
        os.close(descriptor)


def _decode_object(data: bytes, *, description: str) -> dict[str, object]:
    try:
        value = json.loads(
            data.decode("utf-8", errors="strict"),
            object_pairs_hook=_object_without_duplicates,
            parse_constant=_reject_constant,
            parse_float=_parse_float,
        )
    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
        raise ValueError(f"invalid {description} JSON") from exc
    if not isinstance(value, dict):
        raise ValueError(f"{description} must be a JSON object")
    return value


def _workspace_id(workspace: Path) -> str:
    path = workspace / ".httk-workspace" / "format.json"
    value = _decode_object(_read_bounded(path, _MAX_WORKSPACE_BYTES), description="workspace format")
    if value.get("format") != "httk-workflow-filesystem" or value.get("format_version") != 3:
        raise ValueError("workspace must use httk-workflow-filesystem format version 3")
    workspace_id = value.get("workspace_id")
    if type(workspace_id) is not str:
        raise ValueError("workspace has no valid workspace_id")
    return workspace_id


def _resolve_executable(value: object, name: str) -> Path:
    found = shutil.which(name if value is None else str(value))
    if found is None:
        raise ValueError(f"required executable is unavailable on the operator PATH: {name}")
    return Path(found).absolute()


def _running_python() -> Path:
    # Rebase onto the resolved prefix, the path that compute nodes share with this host.
    executable = Path(sys.executable).absolute()
    try:
        return Path(sys.prefix).resolve() / executable.relative_to(sys.prefix)
    except ValueError:
        return executable


def _effective_slurm_conf() -> Path | None:
    # The operator environment is trusted at setup; the broker later uses only this fixed file.
    environment = os.environ.get("SLURM_CONF")
    if environment and Path(environment).is_absolute() and os.path.isfile(environment):
        return Path(environment)
    return _DEFAULT_SLURM_CONF if _DEFAULT_SLURM_CONF.is_file() else None


def _positive_integer(value: object, name: str, maximum: int, hint: str = "") -> int:
    if type(value) is int:
        result = value
    elif type(value) is str and _CANONICAL_INTEGER.fullmatch(value) is not None:
        result = int(value)
    else:
        raise ValueError(f"{name} must be a positive integer or canonical decimal string")
    if not 1 <= result <= maximum:
        raise ValueError(f"{name} must be from 1 through {maximum}{hint}")
    return result


def _memory_mb(value: object, *, force: bool = False) -> int:
    if type(value) is int:
        result = value
    elif type(value) is str:
        match = _MEMORY.fullmatch(value)
        if match is None:
            raise ValueError("slurm.mem must be a positive integer with an optional K, M, G, or T suffix")
        amount, suffix = int(match.group(1)), match.group(2)
        if suffix == "K":
            result = (amount + 1023) // 1024
        elif suffix == "M" or not suffix:
            result = amount
        elif suffix == "G":
            result = amount * 1024
        else:
            result = amount * 1024 * 1024
    else:
        raise ValueError("slurm.mem must be a positive integer with an optional K, M, G, or T suffix")
    if not 1 <= result <= (_HARD_LIMIT if force else _MEMORY_LIMIT):
        if result >= 1:
            if force:
                raise ValueError(f"slurm.mem exceeds the {_HARD_LIMIT} MiB ceiling")
            raise ValueError(f"slurm.mem exceeds the {_MEMORY_LIMIT} MiB sanity limit{_FORCE_HINT}")
        raise ValueError("slurm.mem must normalize to at least 1 MiB")
    return result


def _time_minutes(value: object, *, force: bool = False, key: str = "slurm.time_limit") -> int:
    if type(value) is int:
        result = value
    elif type(value) is str and _CANONICAL_INTEGER.fullmatch(value) is not None:
        result = int(value)
    elif type(value) is str:
        days = 0
        clock = value
        if "-" in value:
            pieces = value.split("-")
            if len(pieces) != 2 or _CANONICAL_INTEGER.fullmatch(pieces[0]) is None:
                raise ValueError(f"invalid {key}")
            days, clock = int(pieces[0]), pieces[1]
        fields = clock.split(":")
        if len(fields) not in (1, 2, 3) or any(not field.isascii() or not field.isdigit() for field in fields):
            raise ValueError(f"invalid {key}")
        numbers = [int(field) for field in fields]
        if days:
            if len(numbers) == 1:
                hours, minutes, seconds = numbers[0], 0, 0
            elif len(numbers) == 2:
                hours, minutes, seconds = numbers[0], numbers[1], 0
            else:
                hours, minutes, seconds = numbers
            if hours > 23 or minutes > 59 or seconds > 59:
                raise ValueError(f"invalid {key}")
            total_seconds = ((days * 24 + hours) * 60 + minutes) * 60 + seconds
        elif len(numbers) == 2:
            minutes, seconds = numbers
            if seconds > 59:
                raise ValueError(f"invalid {key}")
            total_seconds = minutes * 60 + seconds
        elif len(numbers) == 3:
            hours, minutes, seconds = numbers
            if minutes > 59 or seconds > 59:
                raise ValueError(f"invalid {key}")
            total_seconds = (hours * 60 + minutes) * 60 + seconds
        else:
            raise ValueError(f"invalid {key}")
        result = (total_seconds + 59) // 60
    else:
        raise ValueError(f"invalid {key}")
    if not 1 <= result <= (_HARD_LIMIT if force else _TIME_LIMIT):
        if result >= 1:
            if force:
                raise ValueError(f"{key} exceeds the {_HARD_LIMIT} minute ceiling")
            raise ValueError(f"{key} exceeds the {_TIME_LIMIT} minute sanity limit{_FORCE_HINT}")
        raise ValueError(f"{key} must normalize to at least 1 minute")
    return result


def _check_resources(settings: Mapping[str, object], *, force: bool) -> None:
    cpus = settings.get("slurm.cpus_per_task")
    if cpus is not None:
        _positive_integer(
            cpus, "slurm.cpus_per_task", _HARD_LIMIT if force else _CPU_LIMIT, "" if force else _FORCE_HINT
        )
    memory = settings.get("slurm.mem")
    if memory is not None:
        _memory_mb(memory, force=force)
    for key in ("slurm.time_limit", "slurm.time_limit_max"):
        time_limit = settings.get(key)
        if time_limit is not None:
            _time_minutes(time_limit, force=force, key=key)


def _approved_launcher(name: str, workspace: Path, *, force: bool) -> ApprovedLauncher:
    """Read one global ``slurm`` launcher bundle and freeze its approved settings; never execute it."""

    if type(name) is not str or _LAUNCHER_NAME.fullmatch(name) is None:
        raise ValueError(f"daemon launcher names must match {_LAUNCHER_NAME.pattern}: {name!r}")
    try:
        bundle = (launchers_home() / name).resolve(strict=True)
    except FileNotFoundError:
        raise ValueError(f"unknown global launcher: {name!r}") from None
    if bundle.is_relative_to(workspace.resolve()):
        raise ValueError(f"daemon launcher {name!r} must not lie inside the workspace")
    metadata = _decode_object(
        _read_bounded(bundle / LAUNCHER_METADATA, _MAX_LAUNCHER_BYTES, protected=True), description="launcher metadata"
    )
    kind = metadata.get("kind")
    if kind != "slurm":
        raise ValueError(
            f"launcher {name!r} is a {kind!r} launcher; the workspace daemon approves only global slurm launchers "
            "('httk launcher add NAME --kind slurm --global')"
        )
    settings = _validate_launcher_metadata(bundle, metadata, check_binaries=False).get("settings", {})
    assert isinstance(settings, Mapping)
    if settings.get("manager.confine") != "bwrap":
        raise ValueError(f"launcher {name!r} must set manager.confine=bwrap: the daemon starts only confined managers")
    confine_settings(settings)
    _check_resources(settings, force=force)
    for key, value in published_settings(settings).items():
        if not valid_published_value(value):
            raise ValueError(
                f"launcher {name!r} setting {key} cannot be published to clients: use at most "
                f"{MAX_PUBLISHED_TEXT} characters without control characters"
            )
    # The broker submits through the installed launch runtime and never runs the bundle's executable.
    return ApprovedLauncher(
        name, tuple(sorted(settings.items())), hashlib.sha256(_canonical_bytes(metadata)).hexdigest()
    )


def _cluster_from_text(data: bytes, source: str, *, required: bool = True) -> str | None:
    try:
        text = data.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise ValueError(f"{source} is not valid UTF-8") from exc
    names: list[str] = []
    for line in text.splitlines():
        content = line.split("#", 1)[0].strip()
        if not content:
            continue
        match = re.fullmatch(r"ClusterName\s*=\s*([^\s]+)", content)
        if match is not None:
            names.append(match.group(1))
        elif content.startswith("ClusterName"):
            raise ValueError(f"malformed ClusterName declaration in {source}")
    if not names and not required:
        return None
    if len(names) != 1 or _CLUSTER_NAME.fullmatch(names[0]) is None:
        raise ValueError(f"could not determine one valid ClusterName from {source}")
    return names[0]


def _run_scontrol(path: Path, *, slurm_conf: Path | None = None) -> bytes:
    environment = dict(os.environ)
    if slurm_conf is not None:
        environment["SLURM_CONF"] = str(slurm_conf)
    process = subprocess.Popen(
        [str(path), "show", "config"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        env=environment,
        close_fds=True,
    )
    assert process.stdout is not None
    os.set_blocking(process.stdout.fileno(), False)
    selector = selectors.DefaultSelector()
    selector.register(process.stdout, selectors.EVENT_READ)
    deadline = time.monotonic() + 10.0
    output = bytearray()
    try:
        while selector.get_map():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                process.kill()
                raise ValueError("scontrol show config timed out")
            for key, _events in selector.select(remaining):
                chunk = os.read(key.fd, 4096)
                if not chunk:
                    selector.unregister(key.fileobj)
                    continue
                output.extend(chunk)
                if len(output) > _MAX_DISCOVERY_BYTES:
                    process.kill()
                    raise ValueError("scontrol show config output is too large")
        code = process.wait(timeout=max(0.1, deadline - time.monotonic()))
    except BaseException:
        if process.poll() is None:
            process.kill()
        process.wait()
        raise
    finally:
        selector.close()
        process.stdout.close()
    if code != 0:
        raise ValueError(f"scontrol show config failed with status {code}")
    return bytes(output)


def _cluster(cluster: str | None, slurm_conf: Path | None, scontrol: Path | None) -> str:
    if cluster is not None:
        return cluster
    environment = os.environ.get("SLURM_CLUSTER_NAME")
    if environment:
        if _CLUSTER_NAME.fullmatch(environment) is None:
            raise ValueError("SLURM_CLUSTER_NAME is invalid")
        return environment
    if slurm_conf is not None:
        configured = _cluster_from_text(
            _read_bounded(slurm_conf, _MAX_DISCOVERY_BYTES, protected=True), str(slurm_conf), required=False
        )
        if configured is not None:
            return configured
    discovered = _cluster_from_text(
        _run_scontrol(_resolve_executable(scontrol, "scontrol"), slurm_conf=slurm_conf), "scontrol show config"
    )
    assert discovered is not None
    return discovered


def _setting(key: str, value: str) -> object:
    """Return the stored form of one set value; executables resolve and relative paths anchor to the cwd."""

    if key in _LIST_KEYS:
        return value.split(",") if value else []
    if key in _OPTIONAL_KEYS and not value:
        return None
    if not value:
        raise ValueError(f"daemon configuration {key} requires a value")
    if key == "max_submissions":
        return _positive_integer(value, key, _HARD_LIMIT)
    if key in _BOOLEAN_DEFAULTS:
        if value not in ("true", "false"):
            raise ValueError(f"daemon configuration {key} must be true or false: {value!r}")
        return value == "true"
    if key == "cluster":
        return value
    path = _anchored(Path(value), key)
    return str(path if key in ("slurm_conf", "scontrol") else _resolve_executable(path, key))


def _apply(document: dict[str, object], changes: Sequence[tuple[str, str]], keys: tuple[str, ...]) -> None:
    """Apply ordered ``set``, ``add``, ``remove`` or ``unset`` configuration changes."""

    for operation, item in changes:
        key, separator, value = item.partition("=")
        if operation == "unset" and separator:
            raise ValueError(f"unset expects KEY, not KEY=VALUE: {item!r}")
        if operation != "unset" and not separator:
            raise ValueError(f"{operation} expects KEY=VALUE: {item!r}")
        if key not in keys:
            if key in INITIALIZE_KEYS:
                raise ValueError(f"{key} is fixed by the enrollment; changing it requires a new enrollment")
            raise ValueError(f"unknown daemon configuration key {key!r}; valid keys: {', '.join(keys)}")
        if operation == "unset":
            defaults = {"sacct": None, "slurm_conf": None, "max_submissions": _DEFAULT_MAX_SUBMISSIONS}
            defaults.update(_BOOLEAN_DEFAULTS)
            if key not in defaults:
                raise ValueError(f"daemon configuration {key} is required; set it to replace it")
            document[key] = defaults[key]
            continue
        if operation == "set":
            document[key] = _setting(key, value)
            continue
        if key not in _LIST_KEYS:
            raise ValueError(f"--{operation} applies only to the list keys {' and '.join(_LIST_KEYS)}: {key}")
        current = document[key]
        assert isinstance(current, list)
        if operation == "add" and value not in current:
            current.append(value)
        elif operation == "remove":
            if value not in current:
                raise ValueError(f"daemon configuration {key} does not contain {value!r}")
            current.remove(value)


def _discover(document: dict[str, object]) -> None:
    """Fill the configuration values ``init`` was not given from the operator environment."""

    for key in _EXECUTABLE_KEYS:
        if key not in document:
            document[key] = str(_running_python() if key == "python" else _resolve_executable(None, key))
    if "sacct" not in document:
        # Reporting only: no sacct on PATH is not an error, but a given sacct must exist.
        document["sacct"] = None if shutil.which("sacct") is None else str(_resolve_executable(None, "sacct"))
    if "slurm_conf" not in document:
        slurm_conf = _effective_slurm_conf()
        document["slurm_conf"] = None if slurm_conf is None else str(slurm_conf)
    document.setdefault("max_submissions", _DEFAULT_MAX_SUBMISSIONS)
    for key, default in _BOOLEAN_DEFAULTS.items():
        document.setdefault(key, default)


def _configuration_document(configuration: _Configuration) -> dict[str, object]:
    document: dict[str, object] = {"format": _CONFIGURATION_FORMAT, "format_version": _CONFIGURATION_VERSION}
    for key in CONFIGURATION_KEYS:
        value = getattr(configuration, key)
        document[key] = list(value) if isinstance(value, tuple) else str(value) if isinstance(value, Path) else value
    return document


def _stored_path(document: Mapping[str, object], key: str) -> Path:
    value = document[key]
    if type(value) is not str or "\0" in value or not os.path.isabs(value):
        raise ValueError(f"daemon configuration {key} must be an absolute path")
    return Path(value)


def _stored_list(document: Mapping[str, object], key: str) -> tuple[str, ...]:
    value = document[key]
    if type(value) is not list or any(type(item) is not str for item in value):
        raise ValueError(f"daemon configuration {key} must be a list of strings")
    return tuple(value)


def _configuration(document: Mapping[str, object]) -> _Configuration:
    """Validate one configuration document, as stored or as ``init`` and ``configure`` assembled it.

    A stored configuration without ``key_rotation``, saved before it existed, reads it as its default, ``true``.
    """

    if "key_rotation" not in document:
        document = {**document, "key_rotation": _BOOLEAN_DEFAULTS["key_rotation"]}
    if set(document) != {"format", "format_version", *CONFIGURATION_KEYS}:
        raise ValueError("daemon configuration fields are missing or unknown")
    # Bounded when assembled as well as when read, so init and configure refuse what could never be read back.
    size = len(_canonical_bytes(document)) + 1
    if size > _MAX_CONFIGURATION_BYTES:
        raise ValueError(f"daemon configuration is too large: {size} bytes, the limit is {_MAX_CONFIGURATION_BYTES}")
    if document["format"] != _CONFIGURATION_FORMAT or document["format_version"] != _CONFIGURATION_VERSION:
        raise ValueError("unsupported daemon configuration format or version")
    max_submissions, force, key_rotation = document["max_submissions"], document["force"], document["key_rotation"]
    if type(max_submissions) is not int or type(force) is not bool or type(key_rotation) is not bool:
        raise ValueError("daemon configuration max_submissions must be an integer, and force and key_rotation booleans")
    return _Configuration(
        launchers=_stored_list(document, "launchers"),
        authorized_keys=_stored_list(document, "authorized_keys"),
        bwrap=_stored_path(document, "bwrap"),
        python=_stored_path(document, "python"),
        sbatch=_stored_path(document, "sbatch"),
        squeue=_stored_path(document, "squeue"),
        scancel=_stored_path(document, "scancel"),
        sacct=None if document["sacct"] is None else _stored_path(document, "sacct"),
        slurm_conf=None if document["slurm_conf"] is None else _stored_path(document, "slurm_conf"),
        max_submissions=max_submissions,
        force=force,
        key_rotation=key_rotation,
    )


def _key_epochs(keys: Sequence[str], previous: Policy | None) -> tuple[str, ...]:
    """Return the listing epoch of each key: the one *previous* lists it with, or a fresh one for a key it does not
    list (also every key of a version 6 *previous*), so listing a key again after its removal starts a new epoch."""

    listed = {} if previous is None or previous.key_epochs is None else dict(previous.listings)
    return tuple(listed.get(key) or secrets.token_hex(16) for key in keys)


def _compile(
    workspace: Path,
    enrollment_id: str,
    cluster: str,
    configuration: _Configuration,
    previous: Policy | None = None,
) -> Policy:
    """Compile a configuration into a version 7 policy; the listing epochs of keys *previous* lists carry over."""

    launchers = configuration.launchers
    if not launchers:
        raise ValueError("at least one daemon launcher is required")
    if not configuration.authorized_keys:
        raise ValueError("at least one authorized key is required")
    if len(set(launchers)) != len(launchers):
        raise ValueError("daemon launcher names must be unique")
    # In name order, the order of the canonical snapshot document.
    approved = tuple(_approved_launcher(name, workspace, force=configuration.force) for name in sorted(launchers))
    authorized_keys = _runtime_authorized_keys(configuration.authorized_keys)
    policy = Policy(
        workspace=workspace,
        workspace_id=_workspace_id(workspace),
        enrollment_id=enrollment_id,
        launchers=approved,
        authorized_keys=authorized_keys,
        bwrap=configuration.bwrap,
        python=configuration.python,
        sbatch=configuration.sbatch,
        squeue=configuration.squeue,
        scancel=configuration.scancel,
        sacct=configuration.sacct,
        cluster=cluster,
        slurm_conf=configuration.slurm_conf,
        max_submissions=configuration.max_submissions,
        key_rotation=configuration.key_rotation,
        key_epochs=_key_epochs(authorized_keys, previous),
    )
    for launcher in approved:
        # Build each submission once now, so a setting the packaged dispatcher refuses fails at approval.
        submission(policy, launcher, "0" * 32, operator_key="")  # the key only names the pool
    return policy


def _mkdir_exclusive(path: Path, *, exist_ok: bool = False) -> None:
    if not path.is_absolute() or ".." in path.parts or "\0" in str(path):
        raise ValueError("directory path must be absolute without '..' or NUL")
    descriptor = os.open(path.anchor or "/", os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW)
    administrator_uid = os.fstat(descriptor).st_uid
    try:
        for index, component in enumerate(path.parts[1:], 1):
            final = index == len(path.parts) - 1
            try:
                os.mkdir(component, 0o700, dir_fd=descriptor)
                created = True
            except FileExistsError:
                if final and not exist_ok:
                    raise
                created = False
            next_descriptor = os.open(
                component,
                os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW,
                dir_fd=descriptor,
            )
            information = os.fstat(next_descriptor)
            if created or final and information.st_uid == os.geteuid():
                os.fchmod(next_descriptor, 0o700)
                information = os.fstat(next_descriptor)
            mode = stat.S_IMODE(information.st_mode)
            sticky_administrator = information.st_uid == administrator_uid and bool(mode & stat.S_ISVTX)
            if mode & 0o002 and not sticky_administrator:
                raise ValueError(f"directory ancestry must not be world-writable: {path}")
            if information.st_uid not in (administrator_uid, os.geteuid()):
                raise ValueError(f"directory ancestry has foreign ownership: {path}")
            if final and (information.st_uid != os.geteuid() or stat.S_IMODE(information.st_mode) != 0o700):
                raise ValueError(f"private directory must be owned by the daemon user with mode 0700: {path}")
            previous, descriptor = descriptor, next_descriptor
            os.close(previous)
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _validate_private_directory(path: Path) -> None:
    descriptor = _open_directory(path)
    try:
        information = os.fstat(descriptor)
        if information.st_uid != os.geteuid() or stat.S_IMODE(information.st_mode) != 0o700:
            raise ValueError(f"private directory must be owned by the daemon user with mode 0700: {path}")
    finally:
        os.close(descriptor)


def _canonical_bytes(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")


def _runtime_policy_bytes(policy: Policy) -> bytes:
    data = _canonical_bytes(policy_document(policy))
    if len(data) > _MAX_RUNTIME_POLICY_BYTES:
        raise ValueError(
            f"compiled runtime policy exceeds the daemon policy size limit: {len(data)} bytes, the limit is "
            f"{_MAX_RUNTIME_POLICY_BYTES}"
        )
    return data


def _write_protected(path: Path, data: bytes) -> None:
    """Replace one protected file atomically (mode 0600), anchored at its directory opened without symlinks."""

    directory = _open_directory(path.parent)
    try:
        _fs.write_file(_fs.anchored(directory, path.name), data, durable=True, mode=0o600)
    finally:
        os.close(directory)


def _write_exclusive(path: Path, data: bytes) -> None:
    """Install an immutable content-addressed snapshot; every writer of the name writes the same bytes.

    :param path: The snapshot, named by its digest.
    :param data: Its canonical content.
    :raises ValueError: If an existing snapshot disagrees with its digest.
    """

    try:
        existing: bytes | None = _read_bounded(path, _MAX_RUNTIME_POLICY_BYTES, protected=True)
    except FileNotFoundError:
        existing = None
    if existing is None:
        _write_protected(path, data)
    elif existing != data:
        raise ValueError("existing immutable daemon snapshot disagrees with its digest")


def _write_atomic(path: Path, data: bytes) -> None:
    _write_protected(path, data + b"\n")


def _publish(policy: Policy) -> Path:
    canonical = _runtime_policy_bytes(policy)
    digest = hashlib.sha256(canonical).hexdigest()
    snapshot = policy.snapshots / f"{digest}.json"
    _write_exclusive(snapshot, canonical)
    active = activation_document(snapshot, policy)
    _write_atomic(policy.daemon / "active.json", _canonical_bytes(active))
    return snapshot


#: Run by the daemon's interpreter: it imports the service entry the bootstrap starts and the capabilities the
#: service checks at startup, then reports its protocol version and the signature algorithms its
#: ``httk.core.crypto`` can sign and verify with. An installation without them fails here, before activation.
_SERVICE_PROBE = (
    "import json\n"
    "from httk.core.crypto import SIGNATURE_ALGORITHMS, signature_algorithm_available\n"
    "import httk.workflow._daemon_service\n"
    "from httk.workflow._daemon_keys import require_request_verification, require_response_signing\n"
    "from httk.workflow._daemon_protocol import _FORMAT_VERSION\n"
    "print(json.dumps({'protocol_version': _FORMAT_VERSION, "
    "'signature_algorithms': [name for name in SIGNATURE_ALGORITHMS if signature_algorithm_available(name)]}))\n"
)
_PROBE_TIMEOUT = 120
#: Probe results of this process, by interpreter file, path and environment: setup runs once per command.
_PROBED: dict[tuple[object, ...], tuple[str, ...]] = {}
#: Stands in for the active configuration digest when a prospective ``daemon.json`` is sized: it has this length.
_DIGEST_PLACEHOLDER = "0" * 64
#: How often daemon.json is written again when an activation published another policy meanwhile.
_DOCUMENT_ATTEMPTS = 5


def _trusted_python(policy: Policy) -> tuple[int, int, int, int]:
    """Apply the bootstrap's interpreter checks to ``policy.python`` before setup runs it.

    :param policy: The compiled policy.
    :return: The identity of the interpreter file (device, inode, size, modification time), so a probe result is
        reused only for the same file.
    :raises ValueError: If the interpreter is missing, not an executable regular file, writable by others or owned
        by another user than this one or root, or lies in, is reached through or resolves into the workspace, or
        has a virtual environment there.
    """

    try:
        _check_interpreter(policy)
        information = policy.python.stat()
    except OSError as exc:
        raise ValueError(f"cannot check the daemon's interpreter {policy.python}: {exc.strerror or exc}") from exc
    return information.st_dev, information.st_ino, information.st_size, information.st_mtime_ns


def _service_algorithms(policy: Policy) -> tuple[str, ...]:
    """Return the signature algorithms the daemon's interpreter can sign and verify with, in this version's order.

    The interpreter is first checked as the bootstrap checks it (:func:`_trusted_python`), on every call, and then
    probed as the bootstrap runs the daemon: ``policy.python`` in isolated mode, with the broker's environment. It
    may differ from the one running setup: it must import the daemon service this version starts and speak its
    protocol, and only what it can verify is advertised.

    :param policy: The compiled policy.
    :return: The algorithms, Ed25519 always among them.
    :raises ValueError: If the interpreter is untrusted, or cannot run the probe, such as one without this version
        of httk-core and httk-workflow.
    """

    identity = _trusted_python(policy)
    environment = _broker_environment(policy)
    cached = (str(policy.python), identity, tuple(sorted(environment.items())))
    if cached in _PROBED:
        return _PROBED[cached]
    problem = ""
    try:
        # Popen, not run: the probe must not depend on what else replaced subprocess.run in this process.
        with subprocess.Popen(
            [str(policy.python), "-I", "-c", _SERVICE_PROBE],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd="/",
            env=environment,
            close_fds=True,
        ) as process:
            try:
                stdout, stderr = process.communicate(timeout=_PROBE_TIMEOUT)
            except subprocess.TimeoutExpired:
                process.kill()
                stdout, stderr = process.communicate()
                problem = f"it did not answer within {_PROBE_TIMEOUT} s"
            returncode = process.returncode
    except OSError as exc:
        raise ValueError(f"cannot run the daemon's interpreter {policy.python}: {exc.strerror or exc}") from exc
    answer: dict[str, object] = {}
    if not problem and returncode == 0:
        with contextlib.suppress(ValueError):
            loaded = json.loads(stdout)
            if isinstance(loaded, dict):
                answer = loaded
    names = answer.get("signature_algorithms")
    if not isinstance(names, list) or not all(type(name) is str for name in names) or ED25519 not in names:
        if not problem:
            lines = stderr.decode("utf-8", "replace").strip().splitlines()
            problem = f"exit {returncode}" + (f": {lines[-1][:MAX_PUBLISHED_TEXT]}" if lines else "")
        raise ValueError(
            f"the daemon's interpreter {policy.python} cannot run this version's daemon service ({problem}); it "
            "needs this version of httk-core and httk-workflow installed, or set python= to one that has them"
        )
    protocol = answer.get("protocol_version")
    if type(protocol) is not int or protocol != _DAEMON_PROTOCOL_VERSION:
        raise ValueError(
            f"the daemon's interpreter {policy.python} runs a daemon service of protocol version "
            f"{str(protocol)[:MAX_PUBLISHED_TEXT]}, not {_DAEMON_PROTOCOL_VERSION}; install this version of "
            "httk-workflow there, or set python= to an interpreter that has it"
        )
    _PROBED[cached] = tuple(name for name in SIGNATURE_ALGORITHMS if name in names)
    return _PROBED[cached]


def _response_public_key(policy: Policy) -> str:
    """Return the canonical public key of the enrollment's response seed, as a :class:`ValueError` when it cannot."""

    try:
        return response_public_key(policy.response_seed)
    except SignatureAlgorithmUnavailable as exc:
        raise ValueError(f"cannot derive the daemon's response public key here: {exc}") from exc


def _successions(policy: Policy) -> Successions:
    """Return the enrollment's recorded key successions; none before its state directory exists, and none for a
    version 6 policy, which honours none."""

    if policy.key_epochs is None or not os.path.lexists(policy.broker):
        return Successions()
    return read_successions(policy.broker)


def _daemon_document(
    policy: Policy,
    *,
    public_key: str,
    configuration_digest: str,
    algorithms: Sequence[str],
    accepted_keys: Sequence[str] | None = None,
) -> bytes:
    """Return the bytes of ``exchange/daemon.json`` (:func:`httk.workflow._daemon_document.daemon_document`).

    :param policy: The compiled policy.
    :param public_key: The canonical response public key.
    :param configuration_digest: The active configuration digest.
    :param algorithms: What the daemon's interpreter can sign and verify with (:func:`_service_algorithms`).
    :param accepted_keys: The canonical accepted keys, or ``None`` for the keys *policy* accepts with the recorded
        successions (:func:`httk.workflow._daemon_document.accepted_keys`).
    :return: The canonical document and its newline.
    :raises ValueError: If the daemon could not sign with its response key or verify the requests of an authorized
        key, or the document is larger than clients read.
    """

    return daemon_document(
        policy,
        public_key=public_key,
        configuration_digest=configuration_digest,
        algorithms=algorithms,
        accepted_keys=_accepted(policy) if accepted_keys is None else accepted_keys,
    )


def _accepted(policy: Policy) -> tuple[str, ...]:
    return accepted_keys(policy, _successions(policy))


def _preflight(policy: Policy, *, public_key: str | None = None, accepted_keys: Sequence[str] | None = None) -> None:
    """Check, before anything is activated, that *policy* can be served: probe the daemon's interpreter, check that
    it verifies the listed keys and the tips of their chains, and size the ``daemon.json`` it would publish.

    :param policy: The compiled policy about to be activated.
    :param public_key: The response public key, when the seed does not exist yet.
    :param accepted_keys: The keys *policy* will accept, when the successions carried over to it differ from the
        recorded ones (:func:`_carried_accepted_keys`); ``None`` for those the recorded successions make acceptable.
    :raises ValueError: As :func:`_service_algorithms` and :func:`_daemon_document`.
    """

    _daemon_document(
        policy,
        public_key=_response_public_key(policy) if public_key is None else public_key,
        configuration_digest=_DIGEST_PLACEHOLDER,
        algorithms=_service_algorithms(policy),
        accepted_keys=accepted_keys,
    )


def _new_response_key(policy: Policy, algorithms: Sequence[str]) -> PrivateKey:
    """Generate a new enrollment's response key: the default algorithm when the daemon's interpreter can sign with
    it, otherwise Ed25519, with a WARNING naming the remedy."""

    preferred = default_signature_algorithm()
    if preferred in algorithms:
        return generate_private_key()
    _LOGGER.warning(
        "the daemon's interpreter %s cannot sign with %s, so this enrollment's response key is Ed25519; install "
        "cryptography>=48 with OpenSSL >= 3.5 for it, as in the PyPI wheels, and enroll again for a post-quantum key",
        policy.python,
        preferred,
        extra={"context": "signature_algorithm_fallback"},
    )
    return generate_private_key(ED25519)


def _write_daemon_document(workspace: Path) -> None:
    """Install ``exchange/daemon.json``: the unsigned menu a client reads, never a trust anchor.

    The document is built from the policy active when it is written, read again here together with its digest,
    never from a policy the caller compiled or read earlier: a command delayed while an activation published
    another policy never combines one generation's keys and configuration with another's digest. After the
    install the active pointer is read again, and the document rebuilt when an activation published another
    policy meanwhile, so the last document installed is that of the active policy (an activation installs its own
    after it publishes).

    The exchange is opened from a workspace-root descriptor without following symlinks, and the document
    is installed by an exclusive temporary and a rename, so whatever the client left at the name is
    replaced rather than followed. It advertises what the daemon's interpreter can verify
    (:func:`_service_algorithms`, which the preflight already probed) and the keys it accepts now.

    :param workspace: Workspace data root.
    :raises ValueError: If the active policy is invalid, the document cannot be built or installed, or the active
        policy kept changing.
    """

    for _attempt in range(_DOCUMENT_ATTEMPTS):
        _snapshot, policy, digest = _active(workspace)
        data = _daemon_document(
            policy,
            public_key=_response_public_key(policy),
            configuration_digest=digest,
            algorithms=_service_algorithms(policy),
        )
        try:
            install_document(policy.workspace, _DAEMON_DOCUMENT, data)
        except (OSError, ExchangeUnavailableError) as exc:
            raise ValueError(
                f"cannot publish {policy.exchange / _DAEMON_DOCUMENT}: {exc}; the workspace's exchange must be "
                "a real directory ('httk daemon init' creates it)"
            ) from exc
        if read_active_snapshot(policy.daemon)[1] == digest:
            return
    raise ValueError(
        f"the active daemon policy of {workspace} kept changing while daemon.json was written; once activations "
        f"settle, run 'httk daemon reload {workspace}'"
    )


def _save_configuration(daemon: Path, configuration: _Configuration) -> None:
    _write_atomic(daemon / _CONFIGURATION_FILE, _canonical_bytes(_configuration_document(configuration)))


def _load_configuration(policy: Policy) -> _Configuration:
    try:
        data = _read_bounded(policy.daemon / _CONFIGURATION_FILE, _MAX_CONFIGURATION_BYTES, protected=True)
    except FileNotFoundError:
        raise ValueError(
            f"the daemon directory {policy.daemon} has no {_CONFIGURATION_FILE}; this enrollment predates the saved "
            "configuration and is not migrated. Remove its daemon directory and run "
            "'httk daemon init' again"
        ) from None
    return _configuration(_decode_object(data, description="daemon configuration"))


def _description(policy: Policy, configuration: _Configuration) -> dict[str, object]:
    document = _configuration_document(configuration)
    del document["format"], document["format_version"]
    successions = _successions(policy)
    conflicts = successions.conflicts(policy.listings) if policy.key_epochs is not None else {}
    return {
        "workspace": str(policy.workspace),
        "workspace_id": policy.workspace_id,
        "enrollment_id": policy.enrollment_id,
        "exchange": str(policy.exchange),
        "daemon": str(policy.daemon),
        "cluster": policy.cluster,
        # Of the active policy: a version 6 policy keeps rotation off until the next activation.
        "key_rotation_active": policy.rotation_enabled,
        # Inert ones too, until an activation prunes them: every listing they were recorded under ended. A
        # conflict (two live successors of one key) honours neither, until the operator clears them.
        "successions": [
            {
                "old": key_fingerprint(record.old_key),
                "new": key_fingerprint(record.new_key),
                "by": "operator" if record.rotation is None else "rotation",
                "inert": not record.live(policy.listings),
                "conflict": record.old_key in conflicts and record.live(policy.listings),
            }
            for record in sorted(
                successions.records.values(), key=lambda item: (key_fingerprint(item.old_key), item.epochs)
            )
        ],
        # The keys whose 'succession clear' is under way or was interrupted: rerunning it completes it, and no
        # succession of them is recorded meanwhile.
        "pending_clearings": list(pending_clearings(policy.broker)),
        "configuration": document,
    }


def initialize(
    workspace: Path,
    *,
    changes: Sequence[tuple[str, str]] = (),
    report: Callable[[str], None] | None = None,
) -> Path:
    """Compile and publish a fresh enrollment from approved global ``slurm`` launchers.

    The exchange is the workspace's own ``exchange`` directory. The workspace's exchange extension is enabled
    when it is absent (and *report* told so), last, after the enrollment is published and before
    ``exchange/daemon.json`` is written: from then on every manager of the workspace must confine its attempts.
    An earlier failure leaves the extension untouched; a failed enable removes the daemon directory this call
    created, so init can run again.

    Configuration values that *changes* does not set are discovered: executables on ``PATH``, the running
    interpreter, the effective Slurm configuration and its cluster, 128 submissions, and ``force=false``.

    Before anything is created, the configured interpreter is probed for the signature algorithms it can sign and
    verify with, as the bootstrap runs it: the response key uses the default algorithm when it can sign with it
    (Ed25519 otherwise, with a WARNING), ``daemon.json`` advertises what it can verify, and the prospective
    ``daemon.json`` is sized against what clients read.

    :param workspace: Workspace data root.
    :param changes: ``(operation, "KEY=VALUE")`` pairs with operation ``set`` or ``add``, applied in order to
        ``CONFIGURATION_KEYS`` and ``INITIALIZE_KEYS``; at least one launcher and one key must result.
    :param report: Called with one line when this call enables the workspace's exchange extension.
    :return: Path of the published runtime snapshot.
    :raises ValueError: If a launcher, key, configuration value or the layout is refused.
    :raises httk.workflow.errors.WorkflowError: If the exchange extension cannot be enabled.
    """

    workspace = workspace.resolve(strict=True)
    daemon = workspace / WORKSPACE_DIRECTORY / DAEMON_DIRECTORY
    if os.path.lexists(daemon):
        raise ValueError(
            f"daemon directory already exists: {daemon}; remove the earlier enrollment's directory and run init again"
        )
    document: dict[str, object] = {
        "format": _CONFIGURATION_FORMAT,
        "format_version": _CONFIGURATION_VERSION,
        "launchers": [],
        "authorized_keys": [],
    }
    _apply(document, changes, (*CONFIGURATION_KEYS, *INITIALIZE_KEYS))
    cluster, scontrol = document.pop("cluster", None), document.pop("scontrol", None)
    assert (cluster is None or isinstance(cluster, str)) and (scontrol is None or isinstance(scontrol, str))
    _discover(document)
    configuration = _configuration(document)
    cluster = _cluster(cluster, configuration.slurm_conf, None if scontrol is None else Path(scontrol))
    policy = _compile(workspace, secrets.token_hex(16), cluster, configuration)
    _runtime_policy_bytes(policy)
    response_key = _new_response_key(policy, _service_algorithms(policy))
    _preflight(policy, public_key=response_key.public_key.text)
    for directory in (policy.daemon, policy.snapshots, policy.broker):
        _mkdir_exclusive(directory)
    _fs.make_dirs(policy.workspace / LAUNCHERS_DIRECTORY, durable=True)
    _save_configuration(policy.daemon, configuration)
    initialize_response_seed(policy.daemon, key=response_key)
    with Ledger(
        policy.broker,
        policy.workspace_id,
        policy.enrollment_id,
        initialize=True,
        max_records=policy.max_records,
        max_submissions=policy.max_submissions,
    ):
        snapshot = _publish(policy)
        # From here on every manager of the workspace must be confined, so the irreversible extension is enabled
        # last; the exchange must exist before the daemon document can be installed in it. A failed enable removes
        # the daemon directory this call created, so init can run again once the cause is fixed.
        try:
            enabled = enable_exchange(Workspace(workspace))
        except BaseException:
            with contextlib.suppress(OSError):  # the enable's own error is the one to report
                _fs.discard(_fs.loc(policy.daemon), trash_dir=policy.daemon.parent, durable=True)
            raise
        if enabled and report is not None:
            report(f"enabled the exchange extension of {workspace}: {workspace / EXCHANGE_DIRECTORY}")
        _write_daemon_document(policy.workspace)
        return snapshot


def _active(workspace: Path) -> tuple[Path, Policy, str]:
    workspace = workspace.resolve(strict=True)
    daemon = workspace / WORKSPACE_DIRECTORY / DAEMON_DIRECTORY
    _validate_private_directory(daemon)
    snapshot, digest = read_active_snapshot(daemon)
    policy = load_policy(snapshot)
    verify_active_snapshot(daemon, snapshot, policy)
    if policy.workspace != workspace:
        raise ValueError("active daemon enrollment belongs to a different workspace")
    return snapshot, policy, digest


def _recompile(active: Policy, configuration: _Configuration) -> Policy:
    """Compile *configuration* against the current launcher bundles and the fixed enrollment connection; the keys
    *active* lists keep their listing epochs."""

    policy = _compile(active.workspace, active.enrollment_id, active.cluster, configuration, active)
    if policy.workspace_id != active.workspace_id:
        raise ValueError("the workspace identity changed since the enrollment; a new enrollment is required")
    _runtime_policy_bytes(policy)
    return policy


def describe(workspace: Path) -> dict[str, object]:
    """Describe the fixed enrollment connection and the saved daemon configuration.

    :param workspace: Workspace data root.
    :return: JSON-compatible description with the configuration under ``configuration``.
    """

    _snapshot, active, _digest = _active(workspace)
    return _description(active, _load_configuration(active))


def configure(
    workspace: Path,
    changes: Sequence[tuple[str, str]],
) -> dict[str, object]:
    """Change the saved daemon configuration after compiling the result as activation would.

    Nothing is published: ``reload`` or the next daemon start activates the configuration.

    :param workspace: Workspace data root.
    :param changes: ``(operation, "KEY=VALUE")`` pairs with operation ``set``, ``add`` or ``remove``,
        or ``("unset", "KEY")`` to clear an optional value or restore a default, applied in order.
    :return: The resulting description, as ``describe`` returns it.
    :raises ValueError: If a change or the resulting configuration is refused; nothing is then saved.
    """

    _snapshot, active, _digest = _active(workspace)
    document = _configuration_document(_load_configuration(active))
    _apply(document, changes, CONFIGURATION_KEYS)
    configuration = _configuration(document)
    _recompile(active, configuration)
    _save_configuration(active.daemon, configuration)
    return _description(active, configuration)


def activate(workspace: Path) -> tuple[Path, tuple[str, ...] | None]:
    """Compile the saved configuration from the current launcher bundles and activate it when it changed.

    The launcher log directory ``logs/launchers/``, where Slurm writes each manager's output, is created when
    missing and ``exchange/daemon.json`` is reinstalled every time, since the client may have replaced it. A
    changed compilation is published as a new active snapshot even while daemon instances run: the ledger holds
    no lock, and every running instance re-reads the active snapshot at each poll and before each admission and
    decision and stops once it changed (never between deciding a submission and submitting it); ``daemon run``
    then starts it again on the change.

    Before anything is published, the configured interpreter is probed and the prospective ``daemon.json`` sized,
    as by ``init``; an existing response key of any algorithm is kept, and refused when that interpreter cannot
    sign with it. A configuration saved before ``key_rotation`` existed compiles to a version 7 policy with key
    rotation on, so an enrollment of a version 6 policy turns rotation on here. A key listed by the active policy
    keeps its listing epoch, and a newly listed key gets a fresh one, so a key removed from ``authorized_keys`` and
    added again later never revives its old successions, whose every listing ended. Before a changed policy is
    published, every succession honoured now is healed to carry the epoch of each key the new policy lists that is
    its old key or whose chain reaches it (:func:`_carry_successions`), and again right after, for a rotation an
    instance still serving the earlier policy recorded in between: listing a retired key keeps it retired, and
    removing a listing never orphans a chain another listing reaches; a succession no listed key reaches any more
    is logged as a WARNING. The preflight checks the keys the new policy will accept with the successions carried
    over, so an interpreter that cannot verify a carried chain's tip is refused before anything is published. Every activation then heals the records under the policy active now and prunes the
    succession records none of whose listings continues in the policy active when the pruning reads it
    (:func:`httk.workflow._daemon_succession.prune_successions`): housekeeping, since they are inert already, also
    those of an interrupted activation or an older daemon instance; a stale activation prunes nothing a later one
    honours.

    :param workspace: Workspace data root.
    :return: The active runtime snapshot, and the names of the launchers whose approval changed, or
        ``None`` when the active snapshot already matched.
    :raises ValueError: If the configuration is refused, or the active snapshot changed during activation.
    :raises httk.workflow._daemon_state.LedgerError: If the enrollment's ledger is missing, corrupt, or the
        SQLite ledger of an earlier version.
    """

    old_snapshot, old, old_digest = _active(workspace)
    new = _recompile(old, _load_configuration(old))
    _preflight(new, accepted_keys=_carried_accepted_keys(old, new))
    _validate_private_directory(old.snapshots)
    _fs.make_dirs(new.workspace / LAUNCHERS_DIRECTORY, durable=True)
    # Opening the ledger refuses an earlier version's SQLite ledger and an identity mismatch; it takes no lock.
    with Ledger(
        old.broker,
        old.workspace_id,
        old.enrollment_id,
        max_records=old.max_records,
        max_submissions=old.max_submissions,
    ):
        pass
    if _runtime_policy_bytes(new) == _runtime_policy_bytes(old):
        _prune(new.workspace)
        _write_daemon_document(new.workspace)
        return old_snapshot, None
    if read_active_snapshot(old.daemon) != (old_snapshot, old_digest):
        raise ValueError("the active daemon snapshot changed while activation was compiling; activate again")
    verify_active_snapshot(old.daemon, old_snapshot, old)
    _carry_successions(old, new)
    # What the carried successions make acceptable, read again: a rotation recorded since the preflight counts too.
    _preflight(new)
    snapshot = _publish(new)
    # A broker still serving *old* may have recorded a rotation between the carrying above and the publication: it
    # is carried over now (a broker that records one after the publication sees the change and withdraws it).
    _carry_successions(old, new, published=True)
    _prune(new.workspace)
    _write_daemon_document(new.workspace)
    return snapshot, tuple(sorted({launcher.name for launcher in set(old.launchers) ^ set(new.launchers)}))


def _carried_accepted_keys(old: Policy, new: Policy) -> tuple[str, ...] | None:
    """Return the keys *new* will accept once the successions *old* honours are carried over to it
    (:func:`_carry_successions`), or ``None`` when nothing is carried (a version 6 policy, or no state yet)."""

    if old.key_epochs is None or new.key_epochs is None or not os.path.lexists(old.broker):
        return None
    successions = read_successions(old.broker)
    carried = Successions.of(*successions.records.values(), *successions.augmentations(old.listings, new.listings))
    return accepted_keys(new, carried)


def _carry_successions(old: Policy, new: Policy, *, published: bool = False) -> None:
    """Heal the successions *old* honours so that *new*'s listings keep them live: before *new* is published, and
    again right after.

    Each succession honoured now also carries the epoch of every key *new* lists that is its old key, or whose
    chain (as *old* honours it) reaches it (:func:`httk.workflow._daemon_succession.heal_successions`): listing a
    retired key keeps it retired, and removing the listing a chain was recorded under keeps every link that another
    listing reaches. Run again once *new* is published, it carries over what a broker still serving *old* recorded
    in between; a broker that records after the publication sees the policy change and withdraws its record. A
    succession that no key of *new* reaches is no longer honoured once *new* is active: its old key's successor is
    accepted only if listed. Each is logged as a WARNING after the publication, so an operator who removed the last
    listing of a chain by mistake can list it again; a version 6 *old* honours no succession.

    :param old: The policy active before the activation.
    :param new: The policy activated.
    :param published: Whether *new* is published already.
    :raises ValueError: If the records are invalid or cannot be healed: before the publication nothing is
        activated then; after it, the activation reports the failure.
    """

    if old.key_epochs is None or new.key_epochs is None or not os.path.lexists(old.broker):
        return
    try:
        heal_successions(old.broker, old.listings, new.listings)
    except OSError as exc:
        stage = "after publishing the new policy, " if published else ""
        raise ValueError(f"{stage}cannot carry the daemon's key successions over to the new policy: {exc}") from exc
    if not published:
        return
    after = read_successions(old.broker)
    for old_key, record in sorted(after.honoured(old.listings).items(), key=lambda item: key_fingerprint(item[0])):
        if not after.retired(old_key, new.listings):
            _LOGGER.warning(
                "the succession %s -> %s ends with this activation: no key the new authorized_keys lists reaches %s, "
                "so %s is accepted only if listed; list a key of its chain again to keep it",
                key_fingerprint(old_key),
                key_fingerprint(record.new_key),
                key_fingerprint(old_key),
                key_fingerprint(record.new_key),
                extra={"context": "daemon_succession_inert"},
            )


def _prune(workspace: Path) -> None:
    """Heal the succession records under the listings of the policy active now
    (:func:`httk.workflow._daemon_succession.heal_successions`), then prune the records no listing of the policy
    active now honours, reading that policy only after the records
    (:func:`httk.workflow._daemon_succession.prune_successions`); a version 6 policy does neither (it predates
    successions)."""

    active = _active(workspace)[1]
    broker = active.broker
    if not os.path.lexists(broker):
        return
    if active.key_epochs is not None:
        heal_successions(broker, active.listings)

    def active_listings() -> Mapping[str, str] | None:
        active = _active(workspace)[1]
        return None if active.key_epochs is None else active.listings

    prune_successions(broker, active_listings)


def _known_key(text: str, keys: Sequence[str], name: str) -> str:
    """Return the key *text* names: canonical key text, or the full ``sha256:`` fingerprint of one of *keys*."""

    if not text.startswith("sha256:"):
        return canonical_public_key(text, name).text
    matches = [key for key in keys if key_fingerprint(key) == text]
    if not matches:
        raise ValueError(
            f"{name} {text} is no key the daemon knows (authorized_keys and successions); give the key text "
            "itself, as 'httk identity key' prints it"
        )
    return matches[0]


def add_succession(workspace: Path, old: str, new: str) -> dict[str, object]:
    """Declare that *old* was rotated to *new*: the operator's form of a client's ``rotate_key``.

    The preconditions are the daemon's: the policy is version 7; the old key is listed or the tip of a chain rooted
    in a listed key, and has no live succession yet; the new key has none either; no clearing of the old key is under
    way (:func:`httk.workflow._daemon_succession.clearing_refusal`); every chain through the new succession stays
    sound (within its bound, ending in an accepted key, without a cycle or a conflict); and the daemon's interpreter
    can verify the new key's algorithm. The record is published once, under the listing epochs of every listed key
    whose chain reaches the old key, and ``daemon.json`` again. A record that a concurrent rotation made unsound,
    that a clearing of the old key started meanwhile, or that the policy an activation published meanwhile does not
    honour, is withdrawn again and refused; a sound one is healed with the others, as a broker heals after a rotation
    (:func:`httk.workflow._daemon_succession.heal_successions`). ``key_rotation=false`` does not stop the operator.

    :param workspace: Workspace data root.
    :param old: The old key: canonical key text, or the full ``sha256:`` fingerprint of a key the daemon knows.
    :param new: The new key, likewise.
    :return: The resulting description, as ``describe`` returns it.
    :raises ValueError: If a key is unknown or a precondition fails.
    """

    _snapshot, active, digest = _active(workspace)
    if active.key_epochs is None:
        raise ValueError(
            "the active daemon policy predates key successions (version 6): activate it with this version first "
            f"(httk daemon reload {workspace})"
        )
    listings = active.listings
    successions = _successions(active)
    known = [
        *active.authorized_keys,
        *(record.old_key for record in successions.records.values()),
        *(record.new_key for record in successions.records.values()),
    ]
    old_key, new_key = _known_key(old, known, "OLD"), _known_key(new, known, "NEW")
    if old_key == new_key:
        raise ValueError("OLD and NEW are the same key")
    for key, role in ((old_key, "OLD"), (new_key, "NEW")):
        if successions.retired(key, listings):
            successor = successions.successor(key, listings)
            rotated = "to another key" if successor is None else f"to {key_fingerprint(successor)}"
            raise ValueError(
                f"{role} {key_fingerprint(key)} was rotated {rotated} already; clear that first: httk daemon "
                "succession clear OLD WORKSPACE"
            )
    if not successions.authorized(old_key, listings):
        raise ValueError(
            f"OLD {key_fingerprint(old_key)} is neither in authorized_keys nor the tip of a chain rooted there"
        )
    algorithm = new_key.partition(":")[0]
    if algorithm not in _service_algorithms(active):
        raise ValueError(f"the daemon's interpreter {active.python} cannot verify the requests of a {algorithm} key")
    # Read before the check: a clearing of OLD that starts while this one is recorded withdraws it below.
    clearings = clearing_markers(active.broker, old_key)
    if (refusal := clearing_refusal(active.broker, old_key)) is not None:
        raise ValueError(f"the succession is refused: {refusal}")
    succession = Succession(old_key, new_key, successions.epochs(old_key, listings))
    if (defect := successions.with_record(succession).defect(old_key, new_key, listings)) is not None:
        raise ValueError(f"the succession is refused ({defect[0]}): {defect[1]}")
    won, recorded = record_succession(active.broker, succession)
    if recorded.new_key != new_key:
        raise ValueError(
            f"OLD was rotated to {key_fingerprint(recorded.new_key)} meanwhile; clear that first to change it"
        )
    if (defect := _successions(active).defect(old_key, new_key, listings)) is not None:
        if won:
            clear_succession(active.broker, old_key, succession)
        raise ValueError(f"a concurrent rotation made this succession unsound ({defect[1]}); it was withdrawn")
    if (refusal := clearing_refusal(active.broker, old_key, clearings)) is not None:
        if won:
            clear_succession(active.broker, old_key, succession)
        raise ValueError(f"{refusal}; the succession was withdrawn")
    # An activation that published another policy meanwhile may have carried the records over before this one was
    # recorded: unless the policy active now honours it soundly as it is, it is withdrawn, to be declared again.
    _current_snapshot, current, current_digest = _active(workspace)
    if current_digest != digest:
        if current.key_epochs is None or _successions(current).defect(old_key, new_key, current.listings) is not None:
            if won:
                clear_succession(active.broker, old_key, succession)
            raise ValueError(
                "the daemon configuration was activated again while the succession was declared, and the new "
                "configuration does not honour it, so it was withdrawn; declare it again"
            )
        active, listings = current, current.listings
    try:
        heal_successions(active.broker, listings)
    except (OSError, ValueError) as exc:  # recorded all the same: the next activation heals before it publishes
        _LOGGER.warning("the key successions could not be healed after the declaration: %s", exc)
    _write_daemon_document(active.workspace)
    return _description(active, _load_configuration(active))


def remove_succession(workspace: Path, old: str) -> dict[str, object]:
    """Clear the successions of *old* (its honoured one, conflicting ones, and inert ones), so it signs and owns
    again as a listed key (a key with a live succession stays retired even while it is listed), and republish
    ``daemon.json``.

    Managers already started by the keys that succeeded *old* keep claiming its jobs until they end: their pools
    were fixed at submission. Each one still queued or running is logged as a WARNING, to cancel it (``httk
    manager cancel``) when the clearing should take effect now; a manager started afterwards no longer claims them.

    A clearing interrupted before it was done is completed by running it again, also when no record names *old* any
    more: then by its key text, or by the fingerprint a pending clearing names (``pending_clearings`` of the
    description). The description then names it as ``completed_clearing``.

    :param workspace: Workspace data root.
    :param old: The old key: canonical key text, or the full ``sha256:`` fingerprint of a rotated key or of a key
        whose clearing is pending.
    :return: The resulting description, as ``describe`` returns it, with ``completed_clearing`` when this call
        completed an interrupted clearing.
    :raises ValueError: If the key has no succession and no pending clearing.
    """

    _snapshot, active, _digest = _active(workspace)
    if not os.path.lexists(active.broker):
        raise ValueError(f"the daemon of {workspace} keeps no succession")
    successions = read_successions(active.broker)
    pending = pending_clearings(active.broker)
    rotated = [record.old_key for record in successions.records.values()]
    old_key: str | None
    if old in pending and all(key_fingerprint(key) != old for key in rotated):
        old_key, fingerprint = None, old  # an interrupted clearing removed every record of the key
    else:
        old_key = _known_key(old, rotated, "OLD")
        fingerprint = key_fingerprint(old_key)
    heirs: set[str] = set()
    if old_key is not None:
        heirs = {key for key in successions.known(active.listings) if successions.owns(key, old_key, active.listings)}
        heirs.discard(old_key)
    removed = clear_succession(active.broker, fingerprint if old_key is None else old_key)
    if not removed and fingerprint not in pending:
        raise ValueError(f"OLD {fingerprint} has no succession")
    for line in _unfinished_starts(active, heirs):
        _LOGGER.warning(
            "the manager %s, started by a successor of %s, claims its jobs until it ends; cancel it to stop that now "
            "(httk manager cancel REMOTE --handle HANDLE)",
            line,
            fingerprint,
            extra={"context": "daemon_succession_cleared"},
        )
    _write_daemon_document(active.workspace)
    description = _description(active, _load_configuration(active))
    if fingerprint in pending:
        description["completed_clearing"] = fingerprint
    return description


def _moved_active(workspace: Path) -> tuple[Path, Policy]:
    """Return the active snapshot of *workspace*'s enrollment, found by name in its own daemon directory.

    The pointer records the snapshot below the path the workspace had when it was activated, so after a move
    of the whole workspace the same snapshot is looked up by name here and verified against the pointer's digest.
    """

    daemon = workspace / WORKSPACE_DIRECTORY / DAEMON_DIRECTORY
    _validate_private_directory(daemon)
    try:
        recorded, digest = read_active_snapshot(daemon)
    except FileNotFoundError:
        raise ValueError(
            f"the daemon directory {daemon} has no active.json: its enrollment is incomplete; remove that directory "
            "(and run 'httk daemon init' again if the workspace should have a daemon)"
        ) from None
    if recorded.parent.name != "snapshots":
        raise ValueError(f"the active daemon snapshot is not in a snapshots directory: {recorded}")
    snapshot = daemon / "snapshots" / recorded.name
    policy = load_policy(snapshot)
    if activation_document(snapshot, policy)["digest"] != digest:
        raise ValueError("the daemon snapshot does not match its active pointer")
    if policy.workspace_id != _workspace_id(workspace):
        raise ValueError("the daemon enrollment belongs to a different workspace")
    return snapshot, policy


def unfinished_managers(workspace: Path) -> tuple[list[str], list[str]]:
    """List the manager starts of a stopped daemon whose Slurm jobs may still be queued or running.

    A start counts once its job is known and its last stored scheduler observation is not final; a job that
    ended while no daemon observed it counts until a daemon run observes it. A start answered ``uncertain``
    without a job ID (sbatch may have accepted it) is listed apart: nothing ever reconciles it. The enrollment
    may have been activated at another path of the workspace (a move in progress).

    :param workspace: Workspace data root.
    :return: One ``"<handle> (Slurm job <id>)"`` line per unfinished start, and one ``"<handle> (<UTC time>)"``
        line per uncertain start; both empty without an enrollment.
    :raises ValueError: If the enrollment is invalid.
    :raises httk.workflow._daemon_state.LedgerError: If the ledger is missing or corrupt.
    """

    workspace = workspace.resolve(strict=True)
    daemon = workspace / WORKSPACE_DIRECTORY / DAEMON_DIRECTORY
    if not os.path.lexists(daemon):
        return [], []
    _snapshot, policy = _moved_active(workspace)
    return _unfinished(policy, daemon / "broker")


def _unfinished(
    policy: Policy, broker: Path, operator_keys: Collection[str] | None = None
) -> tuple[list[str], list[str]]:
    """List the unfinished and the uncertain manager starts of a ledger (:func:`unfinished_managers`), of every key
    or only of *operator_keys*."""

    from ._daemon_service import _parse_observation

    found: list[str] = []
    uncertain: list[str] = []
    with Ledger(
        broker,
        policy.workspace_id,
        policy.enrollment_id,
        max_records=policy.max_records,
        max_submissions=policy.max_submissions,
    ) as ledger:
        for row in ledger.managers():
            handle, job_id = str(row["handle"]), row["job_id"]
            if operator_keys is not None:
                start = ledger.lookup_manager(handle)
                if start is None or start.request.operator_key not in operator_keys:
                    continue
            if job_id is None:
                entry = ledger.lookup_manager(handle) if row["state"] == "uncertain" else None
                if entry is not None:
                    created = datetime.fromtimestamp(entry.request.created_at, UTC).isoformat(timespec="seconds")
                    uncertain.append(f"{handle} ({created})")
                continue
            observation = _parse_observation(ledger.observation(handle))
            if observation is None or not observation["final"] or observation["job_id"] != job_id:
                found.append(f"{handle} (Slurm job {job_id})")
    return found, uncertain


def _unfinished_starts(policy: Policy, operator_keys: Collection[str]) -> list[str]:
    """Return the manager starts of *operator_keys* that may still be queued or running, uncertain ones included."""

    if not operator_keys:
        return []
    found, uncertain = _unfinished(policy, policy.broker, operator_keys)
    return [*found, *(f"{line}, uncertain" for line in uncertain)]


def relocate(workspace: Path) -> Path | None:
    """Republish the enrollment of a workspace that was moved as a whole to its current path.

    The active snapshot is published again with only its ``workspace`` changed to this path, through the
    ordinary publication (an immutable snapshot, then the active pointer), and ``exchange/daemon.json`` is
    reinstalled; the enrollment, its identities, launchers and keys stay as they were. The configuration
    digests clients sign change with the path, as after a reload. Every step is repeatable, so a relocation an
    interruption cut short completes when it runs again, and an enrollment already at this path only gets its
    ``daemon.json`` reinstalled.

    :param workspace: Workspace data root, at its new path.
    :return: The active runtime snapshot, or ``None`` when the workspace has no daemon enrollment.
    :raises ValueError: If the enrollment is invalid or belongs to another workspace.
    """

    workspace = workspace.resolve(strict=True)
    if not os.path.lexists(workspace / WORKSPACE_DIRECTORY / DAEMON_DIRECTORY):
        return None
    snapshot, policy = _moved_active(workspace)
    moved = policy.workspace != workspace or read_active_snapshot(policy.daemon)[0] != snapshot
    if moved:
        policy = replace(policy, workspace=workspace)
    _preflight(policy)
    if moved:
        _validate_private_directory(policy.snapshots)
        snapshot = _publish(policy)
    _write_daemon_document(policy.workspace)
    return snapshot


__all__ = [
    "CONFIGURATION_KEYS",
    "INITIALIZE_KEYS",
    "activate",
    "add_succession",
    "configure",
    "describe",
    "initialize",
    "published_settings",
    "relocate",
    "remove_succession",
    "unfinished_managers",
]

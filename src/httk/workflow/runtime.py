"""Attempt identity and supervised commands.

The attempt context and :func:`run_command` are protocol-level facilities every
native runner uses; the environment-binding helper below is what the authoring
SDK and the Bash bridge both recover an attempt through.
"""

import json
import os
import signal
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Self

from .errors import FormatError
from .models import validate_resources

__all__ = [
    "AttemptContext",
    "CommandResult",
    "run_command",
]


@dataclass(frozen=True)
class AttemptContext:
    """Describe the immutable identity and restart evidence for one running attempt.

    :param workspace_id: Identify the workspace.
    :param job_id: Identify the job.
    :param job_key: Identify the job payload.
    :param placement: Locate the job placement.
    :param payload: Record the absolute job payload path.
    :param step: Identify the runner step.
    :param activation_id: Identify the activation.
    :param attempt_id: Identify the attempt.
    :param activation_ordinal: Record the activation sequence position.
    :param attempt_ordinal: Record the attempt sequence position.
    :param total_attempts: Record the planned attempt count.
    :param is_restart: Mark whether this attempt is a restart.
    :param is_unclean_restart: Mark whether the restart followed an unclean exit.
    :param attempt_reason: Explain why this attempt was selected.
    :param previous_attempt_id: Identify the preceding attempt when present.
    :param activation_reason: Explain why the activation was selected.
    :param durable: Record whether storage-crash durability was enabled.
    :param settings: Record workspace application settings at claim time.
    :param resources: Record the resources assigned to the attempt.
    :param workflow_id: Identify the installed workflow the manager launched: the job's effective workflow
        (an operator's ``set_workflow`` override, else ``job.json``'s), which spawned children and calls follow.
    :param workflow_name: Give that installation's short name.
    :param raw: Preserve the complete decoded context.
    :param deadline: Record the epoch second at which the manager stops the
        attempt, or ``None`` when it has no time limit.
    :param stop_warning: Record the epoch second from which the attempt should
        wind down, or ``None`` when it has no deadline or no ``warntime``.
    :param binding: Record the nodes, slots, nodefile and launch prefix the
        attempt was given, or ``None`` when its manager has no node inventory.
    :param resource_alternative: Record the index of the declared resource alternative *resources* is the choice
        of: 0 for a single requirement, and when an older manager wrote the context without it.
    """

    workspace_id: str
    job_id: str
    job_key: str
    placement: str
    payload: str
    step: str
    activation_id: str
    attempt_id: str
    activation_ordinal: int | None
    attempt_ordinal: int | None
    total_attempts: int | None
    is_restart: bool
    is_unclean_restart: bool
    attempt_reason: str | None
    previous_attempt_id: str | None
    activation_reason: str | None
    #: Whether the workspace this attempt runs in claims storage-crash
    #: durability. A runner threads it into every artifact it publishes so an
    #: outcome, a transaction, or a spawned child is synchronized before it is
    #: renamed authoritative. The member is required.
    durable: bool
    #: The workspace's application settings at claim time, a flat dotted map. It
    #: is the workspace layer of the job-parameters → environment → workspace →
    #: default resolution a runner reads through
    #: :meth:`~httk.workflow.sdk.Attempt.setting`. The member is required.
    settings: Mapping[str, object]
    resources: Mapping[str, int]
    workflow_id: str
    workflow_name: str
    raw: Mapping[str, Any]
    #: The epoch second at which the manager stops this attempt: the earlier of
    #: its start plus its ``maxtime`` and the manager's drain start, or ``None``
    #: when it has neither. The member is required.
    deadline: int | None = None
    #: The epoch second from which this attempt should wind down: its deadline
    #: minus its resolved ``warntime``, at least 0, or ``None`` when it has no
    #: deadline or no ``warntime``. It may already be past at launch. The
    #: member is optional on read.
    stop_warning: int | None = None
    #: The ``nodes`` (host, procs, gpus and, when placed, mem), ``nodefile``,
    #: ``file`` (the full ``binding.json`` with per-node ``cpus`` and
    #: ``gpu_ids`` and, on a node placed by locality, ``cpu_domains`` and
    #: ``gpu_domains``) and, when one applies, ``launch`` prefix this attempt
    #: was given by a manager with a node inventory; ``None`` otherwise.
    binding: Mapping[str, Any] | None = None
    resource_alternative: int = 0

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> Self:
        """Validate a manager-written attempt context mapping.

        :param value: Decoded attempt context.
        :return: The validated attempt context.
        :raises ValueError: If the context format or required values are invalid.
        """

        if not isinstance(value, Mapping):
            raise ValueError("attempt context must be a JSON object")
        if value.get("format") != "httk-workflow-attempt-context" or value.get("format_version") != 3:
            raise ValueError("attempt context must use httk-workflow-attempt-context version 3")
        required = (
            "workspace_id",
            "job_id",
            "job_key",
            "placement",
            "payload",
            "step",
            "activation_id",
            "attempt_id",
        )
        if any(not isinstance(value.get(name), str) or not (value[name] or name == "placement") for name in required):
            raise ValueError("attempt context is missing a required string identity")
        try:
            resources = validate_resources(value.get("resources", {}), "attempt resources")
        except FormatError as exc:
            raise ValueError(str(exc)) from exc
        if not isinstance(value.get("durable"), bool):
            raise ValueError("attempt durable must be a boolean")
        if "deadline" not in value:
            raise ValueError("attempt context is missing deadline")
        settings_raw = value.get("settings")
        if not isinstance(settings_raw, Mapping):
            raise ValueError("attempt settings must be an object")
        workflow = value.get("workflow")
        if (
            not isinstance(workflow, Mapping)
            or set(workflow) != {"id", "name"}
            or not all(isinstance(workflow[name], str) and workflow[name] for name in ("id", "name"))
        ):
            raise ValueError("attempt workflow must be an object {id, name} of nonempty strings")
        payload = value.get("payload")
        if not isinstance(payload, str) or not os.path.isabs(payload):
            raise ValueError("attempt payload must be an absolute path")

        binding = value.get("binding")
        if binding is not None and (
            not isinstance(binding, Mapping)
            or not isinstance(binding.get("nodes"), list)
            or not isinstance(binding.get("nodefile"), str)
        ):
            raise ValueError("attempt binding must be an object with a nodes list and a nodefile path")

        def optional_integer(name: str) -> int | None:
            raw = value.get(name)
            if raw is None:
                return None
            if not isinstance(raw, int) or isinstance(raw, bool) or raw < 0:
                raise ValueError(f"attempt {name} must be a nonnegative integer or null")
            return raw

        def optional_string(name: str) -> str | None:
            raw = value.get(name)
            if raw is None:
                return None
            if not isinstance(raw, str):
                raise ValueError(f"attempt {name} must be a string or null")
            return raw

        return cls(
            workspace_id=value["workspace_id"],
            job_id=value["job_id"],
            job_key=value["job_key"],
            placement=value["placement"],
            payload=payload,
            step=value["step"],
            activation_id=value["activation_id"],
            attempt_id=value["attempt_id"],
            activation_ordinal=optional_integer("activation_ordinal"),
            attempt_ordinal=optional_integer("attempt_ordinal"),
            total_attempts=optional_integer("total_attempts"),
            is_restart=bool(value.get("is_restart", False)),
            is_unclean_restart=bool(value.get("is_unclean_restart", False)),
            attempt_reason=optional_string("attempt_reason"),
            previous_attempt_id=optional_string("previous_attempt_id"),
            activation_reason=optional_string("activation_reason"),
            durable=value["durable"],
            settings=dict(settings_raw),
            resources=resources,
            workflow_id=workflow["id"],
            workflow_name=workflow["name"],
            raw=value,
            deadline=optional_integer("deadline"),
            stop_warning=optional_integer("stop_warning"),
            binding=binding,
            resource_alternative=optional_integer("resource_alternative") or 0,
        )


@dataclass(frozen=True)
class _AttemptEnvironment:
    """The attempt one process was launched for, read from the environment."""

    context: AttemptContext
    control: Path
    payload: Path
    workdir: Path
    workspace: Path
    data: Path
    step: str


def _read_environment(environment: Mapping[str, str] | None = None) -> _AttemptEnvironment:
    """Bind one process to the attempt its manager launched it for.

    Binding is a pure read: nothing on disk changes, so a caller that only wants
    to inspect the attempt is free to do it. Recovering an interrupted attempt is
    a separate, deliberate step.
    """

    values = os.environ if environment is None else environment

    def required(name: str) -> str:
        value = values.get(name)
        if not value:
            raise ValueError(f"missing workflow runtime variable: {name}")
        return value

    try:
        context_value = json.loads(required("HTTK_WORKFLOW_CONTEXT"))
    except (json.JSONDecodeError, TypeError) as exc:
        raise ValueError(f"workflow context is not valid JSON: {exc}") from exc
    context = AttemptContext.from_mapping(context_value)
    step = values.get("HTTK_WORKFLOW_STEP") or context.step
    if step != context.step:
        raise ValueError(
            f"HTTK_WORKFLOW_STEP is {step!r} but the attempt context names step {context.step!r}",
        )
    return _AttemptEnvironment(
        context=context,
        control=Path(required("HTTK_WORKFLOW_CONTROL_DIR")).resolve(),
        payload=Path(required("HTTK_WORKFLOW_JOB_DIR")).resolve(),
        workdir=Path(required("HTTK_WORKFLOW_WORKDIR")).resolve(),
        workspace=Path(required("HTTK_WORKFLOW_WORKSPACE_DIR")).resolve(),
        data=Path(required("HTTK_WORKFLOW_DATA_DIR")).resolve(),
        step=step,
    )


@dataclass(frozen=True)
class CommandResult:
    """Report the result of an argv-only supervised child process.

    :param argv: Preserve the command arguments that were run.
    :param returncode: Record the child process return code.
    :param stdout: Capture standard output.
    :param stderr: Capture standard error.
    :param timed_out: Mark whether the command exceeded its timeout.
    """

    argv: tuple[str, ...]
    returncode: int
    stdout: bytes
    stderr: bytes
    timed_out: bool


def run_command(
    argv: Sequence[str],
    *,
    timeout: float | None = None,
    cwd: str | os.PathLike[str] | None = None,
    environment: Mapping[str, str] | None = None,
    termination_grace: float = 10.0,
) -> CommandResult:
    """Run an argv array and terminate its process group on timeout.

    :param argv: Supply the nonempty command argument sequence.
    :param timeout: Stop the command after this many seconds when supplied.
    :param cwd: Set the child working directory.
    :param environment: Set the child environment.
    :param termination_grace: Wait this long after termination before killing.
    :return: The supervised command result.
    :raises ValueError: If the command or timeout settings are invalid.
    """

    command = tuple(argv)
    if not command or not all(isinstance(item, str) and item for item in command):
        raise ValueError("command must be a nonempty sequence of nonempty strings")
    if timeout is not None and timeout <= 0:
        raise ValueError("timeout must be positive")
    if termination_grace < 0:
        raise ValueError("termination_grace cannot be negative")
    process = subprocess.Popen(
        command,
        cwd=cwd,
        env=None if environment is None else dict(environment),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    timed_out = False
    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        timed_out = True
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            stdout, stderr = process.communicate(timeout=termination_grace)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            stdout, stderr = process.communicate()
    return CommandResult(command, process.returncode, stdout, stderr, timed_out)

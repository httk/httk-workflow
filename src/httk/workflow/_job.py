"""The immutable ``job.json`` of a job (format ``httk-workflow-job``, version 3): :class:`JobDefinition`.

Version 3 carries no runner, workdir, data, ``requires`` or fixed calls: the
installed workflow supplies them, except for a job that embeds its own workflow in ``workflow/``, whose optional
``embedded`` member freezes them at creation (workflow id ``embedded:<name>@<sha12>``). The optional ``calls`` member
binds the
workflow's call slots, and the optional ``persist_outputs`` member names the
outputs a job called through a slot records for its caller. ``placement`` is authoritative and immutable.
The job digest is the SHA-256 of the stored bytes, exactly as submitted.
"""

import dataclasses
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Self

from httk.core.git_sources import parse_git_uri
from httk.core.requirements import parse_requirements

from httk.workflow import _fs
from httk.workflow._resource_model import Declared, validate_requirement
from httk.workflow._state import Frozen, _freeze, _thaw
from httk.workflow._util import json_bytes, require_int, require_mapping, require_string
from httk.workflow.errors import FormatError
from httk.workflow.models import (
    EMBEDDED_WORKFLOW_PREFIX,
    RetryPolicy,
    _reserved_payload_member,
    canonical_uuid,
    check_job_placement,
    is_workflow_id,
    job_digest,
    make_job_key,
    parse_job_key,
    parse_placement_text,
    placement_text,
    runner_command_reference,
    validate_call_bindings,
    validate_calls,
    validate_declarations,
    validate_declared,
    validate_environment,
    validate_label,
    validate_parameters,
    validate_persist_outputs,
    validate_runner_command,
    validate_step,
)

__all__ = ["JOB_FORMAT", "JOB_FORMAT_VERSION", "MAX_JOB_BYTES", "JobDefinition"]

JOB_FORMAT = "httk-workflow-job"
JOB_FORMAT_VERSION = 3
#: The largest accepted ``job.json``, in bytes (the legacy bound).
MAX_JOB_BYTES = 1 << 20

_MEMBERS = frozenset(
    {
        "format",
        "format_version",
        "id",
        "tag",
        "name",
        "placement",
        "workflow",
        "initial_step",
        "priority",
        "claim",
        "retry_policy",
        "resources",
        "step_resources",
        "parameters",
        "declarations",
        "declared",
        "environment",
        "parent",
        "seal_succeeded",
        "staged_files",
        "calls",
        "persist_outputs",
        "embedded",
        "reselect_resources",
    }
)
_OPTIONAL_MEMBERS = frozenset({"staged_files", "calls", "persist_outputs", "embedded", "reselect_resources"})
_EMBEDDED_MEMBERS = frozenset(
    {"tree_sha256", "runner", "steps", "initial_step", "calls", "slots", "requires", "source"}
)
_RETRY_MEMBERS = frozenset(
    {"maximum_attempts_per_activation", "maximum_total_attempts", "maximum_activations", "retry_on"}
)
_STAGED_MEMBERS = frozenset({"path", "size", "sha256", "original"})
_ORIGINAL_MEMBERS = frozenset({"name", "size", "sha256", "path"})
_SHA256 = re.compile(r"[0-9a-f]{64}")
_PARENT_MEMBERS = frozenset({"workspace_id", "job_id", "job_key", "placement", "activation_id", "spawn_id"})


def _exact(
    value: object, name: str, members: frozenset[str], *, optional: frozenset[str] = frozenset()
) -> Mapping[str, object]:
    mapping = require_mapping(value, name)
    if not (members - optional) <= set(mapping) <= members:
        raise FormatError(f"{name} members differ: {sorted(set(mapping) ^ members)}")
    return mapping


def _frozen(value: object) -> Mapping[str, Frozen]:
    frozen = _freeze(value)
    assert isinstance(frozen, Mapping)
    return frozen


def _step_requirements(value: object) -> dict[str, Declared]:
    # Each step's declared requirement, validated once here (models.py may not import _resource_model: a cycle).
    return {
        validate_step(step, "step_resources step"): validate_requirement(requirement, f"step_resources.{step}")
        for step, requirement in require_mapping(value, "step_resources").items()
    }


def _placement(value: object, name: str) -> PurePosixPath:
    placement = parse_placement_text(value, name)
    # Listings tell job directories from placement directories by "~", so a placement may not use it.
    if placement_text(placement) != value or "~" in placement_text(placement):
        raise FormatError(f"{name} is not canonical: {value!r}")
    return placement


def _staged_files(value: object) -> tuple[Mapping[str, Frozen], ...]:
    if not isinstance(value, list) or not value:
        raise FormatError("staged_files must be a non-empty array")
    paths = []
    for entry in value:
        staged = _exact(entry, "staged_files[]", _STAGED_MEMBERS, optional=frozenset({"size", "sha256", "original"}))
        if ("size" in staged) != ("sha256" in staged):
            raise FormatError("staged_files[] carries size and sha256 together or neither")
        text = require_string(staged["path"], "staged_files[].path")
        if "original" in staged:
            _original(staged["original"], text)
        parts = text.split("/")
        if not _normalized(text) or len(parts) < 2 or _reserved_payload_member(parts[0]):
            raise FormatError(f"staged_files names a path that is not a normalized payload path: {text!r}")
        if "size" in staged:
            require_int(staged["size"], "staged_files[].size", minimum=0)
            sha256 = staged["sha256"]
            if not isinstance(sha256, str) or not _SHA256.fullmatch(sha256):
                raise FormatError(f"staged_files[].sha256 of {text!r} is not 64 lowercase hex digits")
        paths.append(text)
    if paths != sorted(set(paths)):
        raise FormatError("staged_files must be sorted by path and without duplicates")
    return tuple(_frozen(entry) for entry in value)


def _normalized(path: str) -> bool:
    """Report whether *path* is a normalized relative POSIX path: not absolute, no empty, ``.`` or ``..`` part."""

    return not path.startswith("/") and not any(part in {"", ".", ".."} for part in path.split("/"))


def _original(value: object, staged: str) -> None:
    """Validate the ``original`` of the staged file *staged*: ``{name, size, sha256}`` and an optional relative path."""

    original = _exact(value, "staged_files[].original", _ORIGINAL_MEMBERS, optional=frozenset({"path"}))
    name = require_string(original["name"], "staged_files[].original.name")
    if name in {".", ".."} or "/" in name or "\x00" in name:
        raise FormatError(f"staged_files[].original.name of {staged!r} is not a file name: {name!r}")
    require_int(original["size"], "staged_files[].original.size", minimum=0)
    sha256 = original["sha256"]
    if not isinstance(sha256, str) or not _SHA256.fullmatch(sha256):
        raise FormatError(f"staged_files[].original.sha256 of {staged!r} is not 64 lowercase hex digits")
    if "path" in original:
        path = require_string(original["path"], "staged_files[].original.path")
        if not _normalized(path) or "\x00" in path:
            raise FormatError(f"staged_files[].original.path of {staged!r} is not a normalized relative path: {path!r}")


def _parent(value: object) -> Mapping[str, Frozen] | None:
    if value is None:
        return None
    parent = _exact(value, "parent", _PARENT_MEMBERS)
    for member in ("workspace_id", "job_id", "activation_id", "spawn_id"):
        canonical_uuid(parent[member], f"parent.{member}")
    job_key = require_string(parent["job_key"], "parent.job_key")
    if parse_job_key(job_key)[1] != parent["job_id"]:
        raise FormatError("parent.job_key does not carry the parent.job_id")
    _placement(parent["placement"], "parent.placement")
    return _frozen(parent)


def _embedded(value: object, workflow_id: str, workflow_name: str, initial_step: str) -> Mapping[str, Frozen]:
    """Validate the ``embedded`` member against the job's workflow id, short name and initial step."""

    embedded = _exact(value, "embedded", _EMBEDDED_MEMBERS)
    tree_sha256 = embedded["tree_sha256"]
    if not isinstance(tree_sha256, str) or not _SHA256.fullmatch(tree_sha256):
        raise FormatError("embedded.tree_sha256 is not 64 lowercase hex digits")
    if workflow_id != f"{EMBEDDED_WORKFLOW_PREFIX}{workflow_name}@{tree_sha256[:12]}":
        raise FormatError(
            f"workflow.id must be embedded:<workflow.name>@<embedded.tree_sha256[:12]>, not {workflow_id}"
        )
    runner = require_mapping(embedded["runner"], "embedded.runner")
    if set(runner) == {"entry"}:
        entry = require_string(runner["entry"], "embedded.runner.entry")
        if entry in {".", ".."} or "/" in entry or "\x00" in entry:
            raise FormatError(f"embedded.runner.entry must name one package member: {entry!r}")
    elif set(runner) == {"command"}:
        for element in validate_runner_command(runner["command"], "embedded.runner.command"):
            reference = runner_command_reference(element, "embedded.runner.command")
            if reference is not None and reference.name == "artifacts":
                raise FormatError(
                    "embedded.runner.command may not use {artifacts}: an embedded workflow is never built"
                )
    else:
        raise FormatError('embedded.runner must be exactly {"entry": NAME} or {"command": [...]}')
    steps = embedded["steps"]
    if not isinstance(steps, list) or not steps:
        raise FormatError("embedded.steps must be a nonempty array")
    names = {validate_step(step, "embedded.steps[]") for step in steps}
    for name, step in (("embedded.initial_step", embedded["initial_step"]), ("initial_step", initial_step)):
        if validate_step(step, name) not in names:
            raise FormatError(f"{name} {step!r} is not in embedded.steps")
    for alias, callee in validate_calls(embedded["calls"], "embedded.calls").items():
        if not is_workflow_id(callee) or callee.startswith(EMBEDDED_WORKFLOW_PREFIX):
            raise FormatError(f"embedded.calls.{alias} must be an installed workflow id, not {callee!r}")
    for alias, default in require_mapping(embedded["slots"], "embedded.slots").items():
        validate_label(alias, "embedded.slots alias")
        if default is not None and (
            not isinstance(default, str) or not default or any(character.isspace() for character in default)
        ):
            raise FormatError(f"embedded.slots.{alias} must be a workflow reference without whitespace, or null")
    try:
        parse_requirements(embedded["requires"], "embedded.requires")
    except ValueError as exc:
        raise FormatError(str(exc)) from exc
    source = embedded["source"]
    if source is not None:
        try:
            pinned = isinstance(source, str) and source.startswith("git+") and parse_git_uri(source).pinned
        except ValueError as exc:
            raise FormatError(f"embedded.source: {exc}") from exc
        if not pinned:
            raise FormatError(f"embedded.source must be a git URI pinned to a commit, or null: {source!r}")
    return _frozen(embedded)


@dataclass(frozen=True)
class JobDefinition:
    """The immutable declaration of one job, as stored in ``job.json`` version 3.

    :param id: The job UUID.
    :param tag: The job tag, or ``None``.
    :param name: The display name.
    :param placement: The authoritative placement below each state directory.
    :param workflow_id: The installed workflow's id.
    :param workflow_name: The workflow's name.
    :param initial_step: The step of the first activation.
    :param priority: The submitted priority, ``0``-``999``.
    :param claim_pool: The claim pool.
    :param required_capabilities: The manager capabilities a claimant must have.
    :param retry_policy: The attempt budgets.
    :param resources: The resource requirement as stored: one mapping, or a list of alternatives in preference order
        (see :attr:`declared_resources`).
    :param step_resources: Per-step resource requirements as stored, each in the form of *resources*.
    :param parameters: Opaque job parameters.
    :param declarations: Workflow declarations, keyed by name.
    :param declared: Declared parameter and input metadata, keyed by section.
    :param environment: The declared and overridden workflow environment.
    :param parent: ``{workspace_id, job_id, job_key, placement, activation_id, spawn_id}`` of the spawning job.
    :param seal_succeeded: Whether a succeeded job is sealed; ``None`` uses the workspace setting ``seal.succeeded``.
    :param staged_files: The files staged into the payload (``--file``/``--files`` and declared-input
        destinations), sorted by path: each ``{path, size, sha256}``, or only ``{path}`` from a
        runner-prepared payload; the member is absent when there are none. The destination of a declared
        ``structures`` input given as a file also carries ``original``: ``{name, size, sha256}`` of that file as
        given, and ``path``, relative to the ``source_root`` the job was created with, only when one was named.
    :param calls: The call slot bindings, alias to ``{workflow, parameters}``; ``None`` (the member absent) when
        the workflow has no call slots.
    :param persist_outputs: The call slot output names to the output roles this job records for its caller, or
        ``None`` (the member absent).
    :param embedded: The trusted settings of the workflow the job embeds in its ``workflow/``, frozen at creation:
        ``{tree_sha256, runner, steps, initial_step, calls, slots, requires, source}``; ``None`` (the member absent)
        for a job of an installed workflow. Present exactly when ``workflow_id`` starts with ``embedded:``.
    :param reselect_resources: Whether each attempt chooses its resources afresh; ``False`` (the member present as
        ``false``) keeps the first running attempt's choice for the rest of its activation.
    :param stored_digest: The SHA-256 of the stored bytes this definition was read from, if any.
    :param declared_resources: The validated alternatives of *resources*.
    :param declared_step_resources: The validated alternatives of each step's requirement.
    """

    id: str
    tag: str | None
    name: str
    placement: PurePosixPath
    workflow_id: str
    workflow_name: str
    initial_step: str
    priority: int
    claim_pool: str
    required_capabilities: frozenset[str]
    retry_policy: RetryPolicy
    resources: Frozen
    step_resources: Mapping[str, Frozen]
    parameters: Mapping[str, Frozen]
    declarations: Mapping[str, Frozen]
    declared: Mapping[str, Frozen]
    environment: Mapping[str, Frozen]
    parent: Mapping[str, Frozen] | None
    seal_succeeded: bool | None
    staged_files: tuple[Mapping[str, Frozen], ...] = ()
    calls: Mapping[str, Frozen] | None = None
    persist_outputs: Mapping[str, Frozen] | None = None
    embedded: Mapping[str, Frozen] | None = None
    reselect_resources: bool = True
    stored_digest: str | None = field(default=None, compare=False, repr=False)
    # Derived from resources and step_resources by from_mapping, the only constructor.
    declared_resources: Declared = field(default=(), compare=False, repr=False)
    declared_step_resources: Mapping[str, Declared] = field(default_factory=dict, compare=False, repr=False)

    @property
    def job_key(self) -> str:
        """The job key, ``[<tag>--]<uuid>``."""

        return make_job_key(self.id, self.tag)

    @property
    def digest(self) -> str:
        """The SHA-256 job digest of the stored bytes, or of :meth:`encode` for an unstored definition."""

        return self.stored_digest if self.stored_digest is not None else job_digest(self.encode())

    @classmethod
    def from_mapping(cls, value: Mapping[str, object]) -> Self:
        """Validate a decoded ``job.json`` strictly: every member present, nothing unknown.

        :param value: The decoded document.
        :return: The definition.
        :raises httk.workflow.errors.FormatError: If the document is malformed.
        """

        doc = _exact(value, "job.json", _MEMBERS, optional=_OPTIONAL_MEMBERS)
        if doc["format"] != JOB_FORMAT or doc["format_version"] != JOB_FORMAT_VERSION:
            raise FormatError("job.json is not httk-workflow-job version 3")
        workflow = _exact(doc["workflow"], "workflow", frozenset({"id", "name"}))
        claim = _exact(doc["claim"], "claim", frozenset({"pool", "required_capabilities"}))
        capabilities = claim["required_capabilities"]
        if not isinstance(capabilities, Sequence) or isinstance(capabilities, (str, bytes)):
            raise FormatError("claim.required_capabilities must be an array")
        retry = _exact(doc["retry_policy"], "retry_policy", _RETRY_MEMBERS, optional=_RETRY_MEMBERS)
        seal_succeeded = doc["seal_succeeded"]
        if seal_succeeded is not None and not isinstance(seal_succeeded, bool):
            raise FormatError("seal_succeeded must be a boolean or null")
        placement = _placement(doc["placement"], "placement")
        check_job_placement(placement)
        tag = doc["tag"]
        workflow_id = require_string(workflow["id"], "workflow.id")
        workflow_name = require_string(workflow["name"], "workflow.name")
        initial_step = validate_step(doc["initial_step"], "initial_step")
        if ("embedded" in doc) != workflow_id.startswith(EMBEDDED_WORKFLOW_PREFIX):
            raise FormatError("job.json has an embedded member exactly when workflow.id starts with embedded:")
        if "reselect_resources" in doc and doc["reselect_resources"] is not False:
            raise FormatError("reselect_resources must be false when present (true is the default: omit it)")
        declared = validate_requirement(doc["resources"], "resources")
        step_requirements = _step_requirements(doc["step_resources"])
        return cls(
            id=canonical_uuid(doc["id"], "id"),
            tag=None if tag is None else validate_label(tag, "tag"),
            name=require_string(doc["name"], "name"),
            placement=placement,
            workflow_id=workflow_id,
            workflow_name=workflow_name,
            initial_step=initial_step,
            priority=require_int(doc["priority"], "priority", maximum=999),
            claim_pool=validate_label(claim["pool"], "claim.pool"),
            required_capabilities=frozenset(validate_label(item, "capability") for item in capabilities),
            retry_policy=RetryPolicy.from_mapping(retry),
            resources=_freeze(doc["resources"]),
            step_resources=_frozen(doc["step_resources"]),
            parameters=_frozen(validate_parameters(doc["parameters"])),
            declarations=_frozen(validate_declarations(doc["declarations"])),
            declared=_frozen(validate_declared(doc["declared"])),
            environment=_frozen(validate_environment(doc["environment"])),
            parent=_parent(doc["parent"]),
            seal_succeeded=seal_succeeded,
            staged_files=_staged_files(doc["staged_files"]) if "staged_files" in doc else (),
            calls=_frozen(validate_call_bindings(doc["calls"])) if "calls" in doc else None,
            persist_outputs=(
                _frozen(validate_persist_outputs(doc["persist_outputs"])) if "persist_outputs" in doc else None
            ),
            embedded=(
                _embedded(doc["embedded"], workflow_id, workflow_name, initial_step) if "embedded" in doc else None
            ),
            reselect_resources="reselect_resources" not in doc,
            declared_resources=declared,
            declared_step_resources=step_requirements,
        )

    @classmethod
    def from_bytes(cls, data: bytes) -> Self:
        """Parse stored ``job.json`` bytes, pinning the job digest to them.

        :param data: The stored bytes.
        :return: The definition.
        :raises httk.workflow.errors.FormatError: If the bytes are not a valid document or too large.
        """

        if len(data) > MAX_JOB_BYTES:
            raise FormatError(f"job.json is larger than {MAX_JOB_BYTES} bytes")
        try:
            value = json.loads(data.decode("utf-8"))
        except (ValueError, RecursionError) as exc:
            # ValueError covers undecodable bytes, malformed JSON and over-long integers; deep nesting recurses.
            raise FormatError(f"job.json is not JSON: {exc}") from exc
        if not isinstance(value, Mapping):
            raise FormatError("job.json must be an object")
        return dataclasses.replace(cls.from_mapping(value), stored_digest=job_digest(data))

    @classmethod
    def from_path(cls, path: Path) -> Self:
        """Read one stored ``job.json``: bounded, regular file only, no symlink, never blocking.

        :param path: The file.
        :return: The definition, its digest pinned to the bytes read.
        :raises httk.workflow.errors.FormatError: If the file is missing, unsafe, unreadable or invalid.
        """

        try:
            data = _fs.read_bounded(_fs.loc(path), MAX_JOB_BYTES, nonblock=True)
        except (_fs.UnsafePath, OSError) as exc:
            raise FormatError(f"cannot read {path}: {exc}") from exc
        if data is None:
            raise FormatError(f"{path} does not exist")
        return cls.from_bytes(data)

    def as_mapping(self) -> dict[str, object]:
        """Return the JSON-ready document, with ``format`` and ``format_version``.

        :return: A fresh mutable mapping.
        """

        policy = self.retry_policy
        limits = {
            "maximum_attempts_per_activation": policy.maximum_attempts_per_activation,
            "maximum_total_attempts": policy.maximum_total_attempts,
            "maximum_activations": policy.maximum_activations,
        }
        return {
            "format": JOB_FORMAT,
            "format_version": JOB_FORMAT_VERSION,
            "id": self.id,
            "tag": self.tag,
            "name": self.name,
            "placement": placement_text(self.placement),
            "workflow": {"id": self.workflow_id, "name": self.workflow_name},
            "initial_step": self.initial_step,
            "priority": self.priority,
            "claim": {"pool": self.claim_pool, "required_capabilities": sorted(self.required_capabilities)},
            "retry_policy": {
                **{name: limit for name, limit in limits.items() if limit is not None},
                "retry_on": sorted(policy.retry_on),
            },
            "resources": _thaw(self.resources),
            "step_resources": _thaw(self.step_resources),
            "parameters": _thaw(self.parameters),
            "declarations": _thaw(self.declarations),
            "declared": _thaw(self.declared),
            "environment": _thaw(self.environment),
            "parent": _thaw(self.parent),
            "seal_succeeded": self.seal_succeeded,
            **({"staged_files": [_thaw(entry) for entry in self.staged_files]} if self.staged_files else {}),
            **({"calls": _thaw(self.calls)} if self.calls is not None else {}),
            **({"persist_outputs": _thaw(self.persist_outputs)} if self.persist_outputs is not None else {}),
            **({"embedded": _thaw(self.embedded)} if self.embedded is not None else {}),
            **({} if self.reselect_resources else {"reselect_resources": False}),
        }

    def encode(self) -> bytes:
        """Encode the document as ``job.json`` is written: compact sorted UTF-8 JSON and a newline.

        :return: The bytes.
        :raises httk.workflow.errors.FormatError: If the encoding exceeds :data:`~httk.workflow._job.MAX_JOB_BYTES`.
        """

        data = json_bytes(self.as_mapping()) + b"\n"
        if len(data) > MAX_JOB_BYTES:
            raise FormatError(f"job.json would be larger than {MAX_JOB_BYTES} bytes")
        return data

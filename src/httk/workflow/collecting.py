"""The results-collect contract: everything a data layer needs about one job.

Collecting is the read-only counterpart of running work. A manager decides what
happens next; a job_records reports what already happened, once, per job that
stopped, in a shape a data layer can store without knowing anything about
job directories, owners, or run logs.

That shape — :class:`~httk.workflow.collecting.JobRecord` — is the layering boundary of *httk₂*.
*httk-workflow* has no database dependency and never will: it produces records,
and something else consumes them. A consumer therefore reads results like this,
and nothing in this module knows what ``store`` or ``load_vasp`` are:

.. code-block:: python

    for record in job_records(workspace):
        store.save(load_vasp(record))

Every member of a record is derived from exactly the authoritative state of the
job directory — its immutable ``job.json``, the owner-written ``state.json`` and
the owner run log ``logs/runlog.jsonl`` — so a record never says anything the
workspace does not. Two properties follow from that and are the reason this
module exists at all:

* **The executed code is pinned.** A record carries the immutable job digest and
  the installed workflow the job ran (its id and the SHA-256 of its installed
  package tree), so a stored result names the software that produced it.
* **Damage is reported, never guessed.** A job whose run log or state is damaged
  is still collected, with whatever remains readable and ``gaps`` set, because a
  result that exists must not become invisible just because part of its history
  did not survive.

A record identifies its job by workspace id and job id, never by path: a job's
directory moves with every state change, so ``payload_path`` is only where the
job was when it was read.

:func:`job_records` is lazily evaluated over one listing of the requested states. By
design it iterates jobs without materializing the workspace, and building one
record reads only that job's own directory.
"""

from __future__ import annotations

import functools
import importlib
import io
import json
import logging
import os
import signal
import subprocess
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import MISSING, dataclass, field, fields, is_dataclass, replace
from itertools import islice
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, Literal, cast

from httk.core.datastream.compression import known_compressions, split_compression_suffix
from httk.core.digests import sha256_file, tree_digest
from httk.core.storage import content_id

from . import _fs, _kernel, _store, compat
from ._embedded import embedded_digest
from ._job import JobDefinition
from ._kernel import JobRef
from ._manager_scheduling import current_step
from ._state import TERMINAL_STATES, UNOWNED_STATES, StateDoc, _thaw
from ._util import content_sha256_or_none, require_mapping, require_string
from .errors import FormatError, WorkflowError
from .hookapi import COLLECT_STREAM_FORMAT, COLLECT_STREAM_VERSION, Collected
from .introspection import JobSelectorResolver, iter_jobs, job_events, read_job, read_state
from .introspection._reading import JSON_LIMIT, read_job_file
from .models import (
    EMBEDDED_WORKFLOW_PREFIX,
    JOB_STATE_DIRECTORY,
    Failure,
    canonical_uuid,
    is_workflow_id,
    normalize_placement,
    parse_placement_text,
    placement_text,
    validate_declaration_name,
    validate_failure,
    validate_label,
)
from .workspace import Workspace

_LOGGER = logging.getLogger(__name__)


class _Missing:
    """The sentinel telling a missing parameter default from a default of ``None``."""


_MISSING = _Missing()

__all__ = [
    "COLLECTABLE_STATES",
    "COLLECT_FORMAT",
    "COLLECT_FORMAT_VERSION",
    "DEFAULT_COLLECT_STATES",
    "CollectedJob",
    "JobRecord",
    "StructureInput",
    "children_of",
    "collect",
    "collect_states",
    "declarations_of",
    "existing_file",
    "job_records",
    "record_of",
    "timeline",
]

COLLECT_FORMAT = "httk-workflow-collect"
COLLECT_FORMAT_VERSION = 3
#: The states job_records may read: a job that stopped. The terminal states are
#: final, and ``paused`` is included because a paused job published a real outcome
#: and produced real results before an operator was asked to look at it.
COLLECTABLE_STATES = tuple(state for state in UNOWNED_STATES if state in TERMINAL_STATES or state == "paused")
#: The default selection: the jobs that finished the way they were meant to.
DEFAULT_COLLECT_STATES = ("succeeded",)
#: Why an unlocked job (debug mode) is not collected without ``force``.
_UNLOCKED_REASON = "job is unlocked (debug mode); pass --force to collect it"
_FILE_URL_PREFIX = "file://"
DEFAULT_COLLECT_TIMEOUT: float | None = 3600.0
#: Maximum UTF-8 response-line size retained from an executable collector.
MAX_COLLECT_RESPONSE_LINE_BYTES = 1024 * 1024
#: Maximum stderr line retained from an executable collector.
MAX_COLLECT_STDERR_LINE_BYTES = 64 * 1024
#: Maximum total stderr retained from an executable collector.
MAX_COLLECT_STDERR_BYTES = 1024 * 1024
#: Default size bound of :meth:`JobRecord.read_file` and of a staged input the framework loads.
READ_FILE_LIMIT = 64 << 20


class _CollectEnvironmentError(RuntimeError):
    """Report an operator-side collect dependency failure."""


if TYPE_CHECKING:
    import httk.core
    from httk.core.project.sealing import LayeredSeal, Seal

    from .scaffold import WorkflowProvider
    from .seals import Release, _Anchors


def _core():
    """Load optional core provenance types only when the collect layer is used."""

    return importlib.import_module("httk.core")


@dataclass(frozen=True)
class CollectedJob:
    """Represent one job after collecting and provenance assembly.

    Edge ids of not-yet-stored outputs are content ids; ``--into`` rewrites
    them to the store-minted ids.

    :param workflow_id: Identify the workflow that produced the job.
    :param outputs: Map declared output roles to collector results.
    :param unfulfilled: Name declared output roles that carry no output. After a
        collector ran this is the roles it omitted; a degraded job (see
        ``missing_collector``) lists every declared output role, because none of
        them was produced.
    :param run: Carry the framework-assembled run provenance.
    :param products: Carry the framework-assembled product links.
    :param record: Preserve the mechanical job readout behind the collection.
    :param missing_collector: Explain why collecting was unavailable,
        or leave it unset when collection completed.
    :param products_unlinked: Name the declared ``product_of`` links skipped
        because the observed provenance held no matching input or output edge.
    :param collector_exit_status: Report a nonzero executable-collector exit
        status observed after complete responses, or leave it unset.
    :param identity_stable: Report whether the job's identity survives moving
        its files: ``True`` for a recognized calculation (its identity is derived
        from content), ``False`` for a v1 task harvested without a manifest,
        and unset for live collection.
    :param run_only: Report that the job's workflow has nothing to collect (no
        collector and no declared outputs): the collection is complete and its
        only product is the job's run.
    :param child_runs: Name the child jobs this job spawned, as ``(label,
        run source id)`` pairs read from its spawn records, so a store can link
        this job's run to theirs.
    :param inputs: Map declared input roles to the entries the job consumed:
        those a recognized-calculation collector read from its directory, or,
        for a workspace job, those its collect hook handed over plus every
        file staged into it that the framework recorded: a declared input under
        its role, a ``--file``/``--files`` file under its payload-relative path,
        each a ``FileRecord`` or, for a structure *httk₂* reads, a
        ``StructureInput`` whose alternative the run's edge names.
    :param relocations: Name the files moved out of the job to another job
        (its valid release records) as ``(old URL, new URL, sha256)``, so a store
        holding the file at its old location re-points it; the new URL is
        ``None`` until the receiving job has succeeded.
    :param references: Map the labels of the literature references the job's
        workflow package declares (``[workflow.references.<LABEL>]``) to their
        ``ReferenceRecord``; a store links them from the job's outputs and run.
        A degraded job carries none.
    """

    workflow_id: str
    outputs: Mapping[str, object]
    unfulfilled: tuple[str, ...]
    run: httk.core.Run
    products: tuple[httk.core.ProductLink, ...]
    record: JobRecord
    missing_collector: str | None = None
    products_unlinked: tuple[str, ...] = ()
    collector_exit_status: int | None = None
    identity_stable: bool | None = None
    run_only: bool = False
    child_runs: tuple[tuple[str, str], ...] = ()
    inputs: Mapping[str, object] = field(default_factory=dict)
    relocations: tuple[tuple[str, str | None, str], ...] = ()
    references: Mapping[str, httk.core.ReferenceRecord] = field(default_factory=dict)


@dataclass(frozen=True)
class StructureInput:
    """Pair a staged structure input's reading with the alternative recording its file.

    :param main: The structure as *httk₂* reads it (numbers as written).
    :param alternative: The ``UnitcellStructureRecord`` of that same reading,
        with the staged file as ``source_file``.
    :param kind: The alternative kind, ``file_`` and the first 16 hex digits of
        the staged file record's content id.
    :param imported: The ``UnitcellStructureImportRecord`` of the original file the
        job was given for this input (``staged_files[].original`` of its ``job.json``),
        or ``None`` when the job records none.
    """

    main: object
    alternative: Any
    kind: str
    imported: Any = None

    @property
    def type(self) -> str:
        """Name the entry type both readings are stored as."""
        return "structures"


# ---------------------------------------------------------------------------
# The run-log timeline
# ---------------------------------------------------------------------------


def _text(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def timeline(events: Sequence[Mapping[str, Any]], doc: StateDoc | None = None) -> dict[str, object]:
    """Return the activation and attempt timeline of one job, oldest first.

    The events are the owner run log ``logs/runlog.jsonl`` (see
    :func:`~httk.workflow.introspection.job_events`), so this is a pure
    regrouping of recorded history: every ``attempt_started`` opens an attempt,
    and a change of its ``activation_id`` opens an activation. ``attempt_ended``
    closes the attempt; ``outcome`` and ``failed`` record how it ended. Ordinals
    count in log order; the current activation's ``reason`` comes from
    *doc*, and so does the full failure of its last attempt. An unreadable run-log
    line sets ``gaps`` and is skipped, which keeps a job with a damaged history
    collectable instead of silent.

    :param events: The owner run-log events of one job.
    :param doc: The job's ``state.json``, when readable.
    :return: The oldest-first activation and attempt timeline with its damage flag.
    """

    activations: list[dict[str, object]] = []
    attempts: dict[str, dict[str, object]] = {}
    current: dict[str, object] | None = None
    claimed_at: str | None = None
    gaps = False
    for event in events:
        if event.get("error") is not None:
            gaps = True
            continue
        kind, at, attempt_id = event.get("event"), _text(event.get("at")), _text(event.get("attempt_id"))
        if kind == "claimed":
            claimed_at = at
        elif kind == "attempt_started" and attempt_id is not None:
            activation_id = _text(event.get("activation_id"))
            if current is None or current["activation_id"] != activation_id:
                current = {
                    "activation_id": activation_id,
                    "activation_ordinal": len(activations) + 1,
                    "step": _text(event.get("step")),
                    "reason": None,
                    "attempts": [],
                }
                activations.append(current)
            listed = cast(list[dict[str, object]], current["attempts"])
            attempt: dict[str, object] = {
                "attempt_id": attempt_id,
                "ordinal": len(listed) + 1,
                "owner_id": _text(event.get("owner_id")),
                "claimed_at": claimed_at,
                "started_at": at,
                "finished_at": None,
                "outcome_action": None,
                "failure": None,
            }
            listed.append(attempt)
            attempts[attempt_id] = attempt
        elif attempt_id in attempts:
            attempt = attempts[attempt_id]
            detail = event.get("detail")
            if kind == "attempt_ended" and attempt["finished_at"] is None:
                attempt["finished_at"] = at
            elif kind == "outcome" and isinstance(detail, str):
                attempt["outcome_action"] = detail
            elif kind == "failed" and attempt["failure"] is None and isinstance(detail, str):
                attempt["failure"] = {"code": detail}
    if doc is not None and doc.activation is not None:
        for activation in activations:
            if activation["activation_id"] == doc.activation.get("id"):
                activation["reason"] = doc.activation.get("reason")
        last = attempts.get(str(None if doc.attempt is None else doc.attempt.get("id")))
        if last is not None and last["failure"] is not None and doc.failure is not None:
            last["failure"] = _thaw(doc.failure)
    return {"activations": activations, "gaps": gaps}


# ---------------------------------------------------------------------------
# The children of a campaign parent
# ---------------------------------------------------------------------------


def children_of(doc: StateDoc | None) -> dict[str, dict[str, object]]:
    """Return the labeled children one job published, keyed by spawn label.

    A campaign therefore collects as a tree: every record names the children it
    spawned, and each of those is a job a consumer collects in its own right. The
    children are ``state.json``'s published ``children``; ``kind`` is the state a
    join last observed the child in, or ``None``. A label names one child, unless
    its child no longer existed and a later spawn created it anew; the label then
    names the most recent child.

    :param doc: The job's ``state.json``, when readable.
    :return: Child records keyed by their spawn labels.
    """

    if doc is None:
        return {}
    observed = {item.get("job_id"): _text(item.get("state")) for item in doc.observations}
    return {
        str(child["label"]): {
            "job_id": child.get("job_id"),
            "job_key": child.get("job_key"),
            "kind": observed.get(child.get("job_id")),
        }
        for child in doc.children
        if _text(child.get("label")) is not None
    }


# ---------------------------------------------------------------------------
# The record
# ---------------------------------------------------------------------------


def _job_mapping(job: JobDefinition, doc: StateDoc | None) -> dict[str, object]:
    """Return the validated job definition as one JSON-safe mapping.

    This is the definition as the protocol validated it, not the stored bytes:
    those are what ``digest`` pins, and a consumer that needs them reads
    ``job.json`` at ``payload_path``. ``workflow`` is the declared installed
    workflow's id and ``workflow_name`` its short name; ``workflow_override``,
    present only after an operator's ``set_workflow``, is the ``{id, name}``
    from ``state.json`` the job ran instead; ``unlocked``, present only for a
    job in debug mode, is ``state.json``'s ``unlocked`` marker; ``embedded``, present
    only for a job that embeds its workflow, is ``job.json``'s ``embedded`` member.
    """

    policy = job.retry_policy
    result: dict[str, object] = {
        "id": job.id,
        "tag": job.tag,
        "job_key": job.job_key,
        "name": job.name,
        "workflow": job.workflow_id,
        "workflow_name": job.workflow_name,
        "digest": job.digest,
        "initial_step": job.initial_step,
        "priority": job.priority,
        "claim": {"pool": job.claim_pool, "required_capabilities": sorted(job.required_capabilities)},
        "retry_policy": {
            "maximum_attempts_per_activation": policy.maximum_attempts_per_activation,
            "maximum_total_attempts": policy.maximum_total_attempts,
            "maximum_activations": policy.maximum_activations,
            "retry_on": sorted(policy.retry_on),
        },
        "resources": _thaw(job.resources),
        "parameters": _thaw(job.parameters),
        "parent": _thaw(job.parent),
        "declared": _thaw(job.declared),
    }
    if job.environment:
        result["environment"] = _thaw(job.environment)
    if doc is not None and doc.workflow_override is not None:
        result["workflow_override"] = _thaw(doc.workflow_override)
    if doc is not None and doc.unlocked is not None:
        result["unlocked"] = _thaw(doc.unlocked)
    if job.staged_files:
        result["staged_files"] = [_thaw(entry) for entry in job.staged_files]
    if job.calls is not None:
        result["calls"] = _thaw(job.calls)
    if job.persist_outputs is not None:
        result["persist_outputs"] = _thaw(job.persist_outputs)
    if job.embedded is not None:
        result["embedded"] = _thaw(job.embedded)
    return result


def _producing_workflow(record: JobRecord) -> tuple[str, str | None]:
    """Return the ``(id, name)`` of the installed workflow that produced *record*'s outputs.

    That is the id the job's last launch pinned (``runner_provenance``) when it differs from an id-shaped declared
    ``workflow``: only a ``set_workflow`` makes them differ (the override's id, or an earlier one's when the job
    was switched again, or back, after its last attempt). Otherwise it is the declared workflow; a declared short
    name may pin a name-resolved installation, which is the same workflow. The name is ``None`` when the record
    does not know it.
    """

    declared, name = record.job.get("workflow"), record.job.get("workflow_name")
    declared, name = (declared if isinstance(declared, str) else ""), (name if isinstance(name, str) else None)
    pinned = (record.runner_provenance or {}).get("id")
    if not isinstance(pinned, str) or pinned == declared or not is_workflow_id(declared):
        return declared, name
    override = record.job.get("workflow_override")
    if isinstance(override, Mapping) and override.get("id") == pinned:
        return pinned, str(override.get("name"))
    return pinned, None


def _optional_posix(value: object) -> PurePosixPath | None:
    return PurePosixPath(value) if isinstance(value, str) and value else None


def _failure_of(recorded: Mapping[str, object] | None) -> tuple[Failure | None, bool]:
    """Return the unified failure ``state.json`` records, reporting damage."""

    if recorded is None:
        return None, False
    raw = cast(dict[str, Any], _thaw(recorded))
    try:
        return validate_failure(raw), False
    except FormatError as exc:
        # Evidence of a malformed record is still evidence, so the record keeps
        # what was written and says that its history is not intact.
        return Failure("protocol_error", f"the recorded failure object is unusable: {exc}", details=dict(raw)), True


def existing_file(path: Path) -> Path | None:
    """Find a file or its compressed copy.

    *path* itself is returned when it is a file. Otherwise its compressed
    variant, *path* plus a registered compression suffix (``OUTCAR.gz`` for
    ``OUTCAR``), is returned, trying the suffixes in the codec registry's order.
    The name is matched exactly; only the compression suffix is case-insensitive.

    :param path: The uncompressed file path to look for.
    :return: The existing file, or ``None`` when neither it nor a compressed copy exists.
    """

    if path.is_file():
        return path
    try:
        names = [entry.name for entry in os.scandir(path.parent) if entry.name.startswith(path.name)]
    except OSError:
        return None
    order = known_compressions()
    found: tuple[int, Path] | None = None
    for name in names:
        inner, codec = split_compression_suffix(name)
        candidate = path.parent / name
        if codec is None or inner != path.name or not candidate.is_file():
            continue
        key = codec.name.lower()
        rank = order.index(key) if key in order else len(order)
        if found is None or rank < found[0]:
            found = (rank, candidate)
    return None if found is None else found[1]


@dataclass(frozen=True)
class JobRecord:
    """Everything a data layer needs about one job that stopped.

    Paths appear twice on purpose. The members ``payload_path``,
    ``workdir_path``, and ``data_path`` are workspace relative, which is what a
    stored record must hold so it survives moving the workspace; the properties
    :attr:`payload`, :attr:`workdir`, and :attr:`data` resolve them against the
    workspace this record was collected from, which is what code reading result
    files wants. A job directory moves with every state change, so these paths
    say where the job was when it was read; the job's identity is
    ``workspace_id`` and ``job_id``, never a path.

    :param workspace_root: Identify the absolute workspace root.
    :param workspace_id: Identify the workspace.
    :param job_id: Identify the job.
    :param job_key: Preserve the complete job key.
    :param job: Preserve the validated immutable job definition.
    :param runner_provenance: Preserve the installed workflow the job ran
        (``{"id", "tree_sha256"}``), when known.
    :param state: Record the state in which the job stopped.
    :param failure: Record the terminal failure, when one exists.
    :param placement: Locate the job within the workspace hierarchy.
    :param payload_path: Locate the workspace-relative job directory as it was read.
    :param workdir_path: Locate the workspace-relative workdir, when known.
    :param data_path: Locate the job's committed data, when it has any.
    :param provenance: Preserve the run-log timeline and damage flag.
    :param runner_steps: Preserve the runner steps, when recorded.
    :param children: Preserve labeled child references.
    :param declarations: Preserve declared and observed workflow documents.
    :param runner_description: Preserve the reserved runner description, when
        available.
    """

    #: The absolute root of the workspace this record was collected from.
    workspace_root: Path
    workspace_id: str
    job_id: str
    job_key: str
    #: The validated job definition, including its immutable digest and the
    #: complete identity of the runner that executed it.
    job: Mapping[str, object]
    #: The installed workflow the job ran (``{"id", "tree_sha256"}``), or ``None``.
    runner_provenance: Mapping[str, object] | None
    #: The state this job stopped in.
    state: str
    failure: Failure | None
    placement: PurePosixPath
    payload_path: PurePosixPath
    workdir_path: PurePosixPath | None
    data_path: PurePosixPath | None
    #: The activation and attempt timeline derived from the run log, oldest
    #: first, plus the ``gaps`` flag of :func:`timeline`.
    provenance: Mapping[str, object]
    #: The step set this job's runner declared, when one was ever recorded.
    runner_steps: tuple[str, ...] | None
    #: The labeled children this job spawned, keyed by spawn label.
    children: Mapping[str, Mapping[str, object]]
    #: The workflow declarations of this job, carried verbatim and keyed by name.
    #: Every name either source knows maps to ``{"declared": ..., "observed":
    #: ...}``: what ``job.json`` declared before the job ran, and what the job
    #: itself observed at run time, each ``None`` when that source has nothing.
    #: The two are reported side by side and never merged — only a consumer that
    #: understands the vocabulary may reconcile them.
    declarations: Mapping[str, Mapping[str, Mapping[str, object] | None]]
    #: Reserved: the machine-readable self-description a runner prints for
    #: ``--describe`` attaches here in a later phase. Always ``None`` today.
    runner_description: Mapping[str, object] | None = None
    #: The ``data`` trees of transactions a running job has staged but its manager has not applied yet, newest
    #: first; they overlay the committed data (see :meth:`result_file`). Empty for a stopped job.
    _pending_data: tuple[Path, ...] = field(default=(), repr=False, compare=False)

    @property
    def payload(self) -> Path:
        """The absolute payload directory of this job."""

        return self.workspace_root.joinpath(*self.payload_path.parts)

    @property
    def workdir(self) -> Path | None:
        """The absolute workdir of this job's last attempt, when one is known."""

        return None if self.workdir_path is None else self.workspace_root.joinpath(*self.workdir_path.parts)

    @property
    def data(self) -> Path | None:
        """The absolute data directory, for a job that committed data."""

        return None if self.data_path is None else self.workspace_root.joinpath(*self.data_path.parts)

    @property
    def gaps(self) -> bool:
        """Whether part of this job's recorded history could not be read."""

        return bool(self.provenance.get("gaps", False))

    def parameter(self, name: str, default: object = _MISSING) -> object:
        """Return one member of the job's ``parameters`` object.

        The collect-side counterpart of :meth:`httk.workflow.sdk.Attempt.parameter`:
        without a *default*, a missing parameter is a :exc:`KeyError`.

        :param name: The parameter name to look up.
        :param default: The value to return when the parameter is absent.
        :return: The parameter value or the supplied default.
        :raises KeyError: If the parameter is absent and no default was supplied.
        """

        parameters = self.job.get("parameters")
        if not isinstance(parameters, Mapping):
            parameters = {}
        if name in parameters:
            return parameters[name]
        if isinstance(default, _Missing):
            available = ", ".join(sorted(parameters)) or "none"
            raise KeyError(f"job parameter {name!r} is not defined; defined parameters: {available}")
        return default

    def result_file(self, name: str, *, data_prefix: str = "", published: str | None = None) -> Path:
        """Locate one result file of this job.

        A job with committed data is read from that data, at ``published``
        (default ``name``) below ``data_prefix``, and never falls back to
        unpublished workdir files; any other job is read from its workdir, at
        ``name``. A running job's record (the one its outputs are persisted
        from) reads the data its pending transactions stage first, newest first,
        as if they were committed.
        When the exact file is absent, a compressed copy (``name`` plus a
        registered compression suffix, tried in registry order) is returned.

        :param name: The file's path relative to the workdir.
        :param data_prefix: The directory below the job's data the runner published under.
        :param published: The file's path below ``data_prefix``, when the runner
            published it under another name than it has in the workdir.
        :return: The absolute path of the existing file.
        :raises ValueError: If the job has no such file.
        """

        identity = f"{self.workspace_id}:{self.job_id}"
        target = PurePosixPath(data_prefix, published or name)
        for pending in self._pending_data:
            if (found := existing_file(pending / target)) is not None:
                return found
        data = self.data
        if data is not None or self._pending_data:
            path = (data or self.payload / "data") / target
            found = None if data is None else existing_file(path)
            if found is None:
                raise ValueError(f"{identity}: expected published data file {path}")
            return found
        workdir = self.workdir
        if workdir is None:
            raise ValueError(f"{identity}: expected workdir file {name!r}, but the job has no workdir")
        path = workdir / name
        found = existing_file(path)
        if found is None:
            raise ValueError(f"{identity}: expected workdir file {path}")
        return found

    def read_file(self, relative: str, *, limit: int = READ_FILE_LIMIT) -> bytes:
        """Read one file below this job's payload the way job-writable content must be read.

        No symlink below the payload is followed, a FIFO or other special file
        is refused without blocking, and the size is bounded, so a collect hook
        can read files the job wrote without trusting them.

        :param relative: The file's POSIX path relative to the payload, such as
            ``data/jobflow/jobflow-outputs.json``.
        :param limit: The largest accepted size in bytes.
        :return: The file's content.
        :raises ValueError: If the file is absent, is or passes through a
            symlink, is not a regular file, or is larger than *limit*.
        """

        identity = f"{self.workspace_id}:{self.job_id}"
        try:
            if PurePosixPath(relative).parts[:1] == ("data",):
                # A pending transaction tree mirrors the payload root, so it is read exactly like it.
                for pending in self._pending_data:
                    if (staged := read_job_file(pending.parent, relative, limit)) is not None:
                        return staged
            data = read_job_file(self.payload, relative, limit)
        except (WorkflowError, OSError, ValueError) as exc:
            raise ValueError(f"{identity}: cannot read {relative}: {exc}") from exc
        if data is None:
            raise ValueError(f"{identity}: the job has no file {relative}")
        return data

    def as_mapping(self) -> dict[str, object]:
        """Return the JSON representation of this record."""

        return {
            "format": COLLECT_FORMAT,
            "format_version": COLLECT_FORMAT_VERSION,
            "workspace": str(self.workspace_root),
            "workspace_id": self.workspace_id,
            "job_id": self.job_id,
            "job_key": self.job_key,
            "job": dict(self.job),
            "runner_provenance": None if self.runner_provenance is None else dict(self.runner_provenance),
            "state": self.state,
            "failure": None if self.failure is None else self.failure.as_mapping(),
            "placement": placement_text(self.placement),
            "payload_path": self.payload_path.as_posix(),
            "workdir_path": None if self.workdir_path is None else self.workdir_path.as_posix(),
            "data_path": None if self.data_path is None else self.data_path.as_posix(),
            "provenance": dict(self.provenance),
            "runner_steps": None if self.runner_steps is None else list(self.runner_steps),
            "runner_description": None if self.runner_description is None else dict(self.runner_description),
            "children": {label: dict(child) for label, child in self.children.items()},
            "declarations": {
                name: {
                    "declared": None if entry.get("declared") is None else dict(entry["declared"] or {}),
                    "observed": None if entry.get("observed") is None else dict(entry["observed"] or {}),
                }
                for name, entry in self.declarations.items()
            },
        }

    @classmethod
    def from_mapping(cls, value: Mapping[str, object]) -> JobRecord:
        """Rebuild one record from a serialized record mapping.

        :param value: Supply the mapping produced by :meth:`as_mapping`.
        :return: The reconstructed job record.
        :raises httk.workflow.errors.FormatError: If the mapping has the wrong format or invalid
            record members.
        """

        if value.get("format") != COLLECT_FORMAT or value.get("format_version") != COLLECT_FORMAT_VERSION:
            raise FormatError(f"collect record must use {COLLECT_FORMAT} version {COLLECT_FORMAT_VERSION}")
        failure = value.get("failure")
        provenance = value.get("provenance")
        description = value.get("runner_description")
        provided = value.get("runner_provenance")
        return cls(
            workspace_root=Path(require_string(value.get("workspace"), "workspace")),
            workspace_id=require_string(value.get("workspace_id"), "workspace_id"),
            job_id=canonical_uuid(value.get("job_id"), "job_id"),
            job_key=require_string(value.get("job_key"), "job_key"),
            job=dict(require_mapping(value.get("job"), "job")),
            runner_provenance=None if not isinstance(provided, Mapping) else dict(provided),
            state=require_string(value.get("state"), "state"),
            failure=None if not isinstance(failure, Mapping) else validate_failure(failure),
            placement=parse_placement_text(value.get("placement")),
            payload_path=PurePosixPath(require_string(value.get("payload_path"), "payload_path")),
            workdir_path=_optional_posix(value.get("workdir_path")),
            data_path=_optional_posix(value.get("data_path")),
            provenance={} if provenance is None else dict(require_mapping(provenance, "provenance")),
            runner_steps=_steps(value.get("runner_steps")),
            children=_children(value.get("children")),
            declarations=_declarations(value.get("declarations")),
            runner_description=None if not isinstance(description, Mapping) else dict(description),
        )


def _steps(value: object) -> tuple[str, ...] | None:
    if value is None:
        return None
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes)):
        raise FormatError("runner_steps must be an array")
    return tuple(require_string(item, "runner_steps item") for item in value)


def _recorded_steps(value: object) -> tuple[str, ...] | None:
    """Return the step set ``state.json`` recorded, tolerating a damaged one."""

    if not isinstance(value, Sequence) or isinstance(value, (str, bytes)):
        return None
    return tuple(item for item in value if isinstance(item, str) and item)


def _declarations(value: object) -> dict[str, dict[str, Mapping[str, object] | None]]:
    """Rebuild the declared/observed pairs :meth:`as_mapping` produced."""

    mapping = require_mapping({} if value is None else value, "declarations")
    result: dict[str, dict[str, Mapping[str, object] | None]] = {}
    for name, entry in mapping.items():
        declaration = validate_declaration_name(name, "declaration name")
        item = require_mapping(entry, f"declarations.{declaration}")
        result[declaration] = {
            side: None if item.get(side) is None else dict(require_mapping(item[side], f"declarations.{name}.{side}"))
            for side in ("declared", "observed")
        }
    return result


def declarations_of(
    job: JobDefinition, payload: Path
) -> tuple[dict[str, dict[str, Mapping[str, object] | None]], bool]:
    """Return the declarations of one job and whether any observed one is lost.

    Every name either source knows appears exactly once. ``declared`` is the
    document ``job.json`` carried, and ``observed`` is the runtime-refined one
    the job wrote below ``.httk-job/declarations/``; both are carried verbatim
    and reported side by side, because merging them would require understanding
    a vocabulary this module deliberately does not implement. An observed
    document that cannot be read is reported as ``None`` with the damage flag
    set, exactly like every other unreadable evidence a job_records still reports.

    :param job: Supply the validated job whose declared documents are available.
    :param payload: Locate the payload containing observed documents.
    :return: The side-by-side declarations and whether reading observed data
        found damage.
    """

    result: dict[str, dict[str, Mapping[str, object] | None]] = {
        name: {"declared": cast(dict[str, object], _thaw(document)), "observed": None}
        for name, document in sorted(job.declarations.items())
    }
    damaged = False
    relative = f"{JOB_STATE_DIRECTORY}/declarations"
    try:
        directory = _fs.open_dir_under(payload, relative)
    except (FileNotFoundError, NotADirectoryError):
        return result, False
    except (OSError, WorkflowError) as exc:
        _LOGGER.warning("cannot list the observed declarations of %s: %s", job.job_key, exc)
        return result, True
    try:
        stored = sorted(name for name in os.listdir(directory) if name.endswith(".json"))
    finally:
        os.close(directory)
    for file_name in stored:
        try:
            name = validate_declaration_name(file_name.removesuffix(".json"), "declaration name")
        except FormatError as exc:
            _LOGGER.warning("ignoring the observed declaration %s of %s: %s", file_name, job.job_key, exc)
            damaged = True
            continue
        entry = result.setdefault(name, {"declared": None, "observed": None})
        try:
            data = read_job_file(payload, f"{relative}/{file_name}", JSON_LIMIT)
            value = None if data is None else json.loads(data)
            if not isinstance(value, dict):
                raise FormatError("not a JSON object")
            entry["observed"] = value
        except (WorkflowError, OSError, ValueError, RecursionError) as exc:
            _LOGGER.warning("cannot read the observed declaration %s of %s: %s", name, job.job_key, exc)
            damaged = True
    return result, damaged


def _children(value: object) -> dict[str, Mapping[str, object]]:
    mapping = require_mapping({} if value is None else value, "children")
    return {
        validate_label(label, "child label"): dict(require_mapping(child, "child")) for label, child in mapping.items()
    }


def record_of(workspace: Workspace, ref: JobRef) -> JobRecord | None:
    """Return the record of the one job *ref* names.

    ``None`` means this job has no readable ``job.json`` (or it moved away while
    being read) and therefore no definition to report: the whole contract of a
    record is the *validated* job behind a result, so an unusable payload is
    reported through the module logger and left to a workspace tool instead of
    being described by guesswork.

    :param workspace: Read the workspace containing the job.
    :param ref: Identify the stopped job to read.
    :return: The validated job record, or ``None`` when its payload is unreadable.
    """

    record = _record_at(workspace, ref, None)
    assert record is not False
    return record


def _record_at(workspace: Workspace, ref: JobRef, steps: frozenset[str] | None) -> JobRecord | None | Literal[False]:
    """Return :func:`record_of`'s record, or ``False`` when the job is not at one of *steps* (``None``: any).

    With *steps*, a job whose damaged ``state.json`` hides its step is unreadable (``None``).
    """

    job, job_error = read_job(ref)
    if job is None:
        _LOGGER.error(
            "not collecting %s: %s (repair the payload with a workspace tool)",
            ref.job_key,
            job_error,
            extra={"event": "collect_unusable", "job_key": ref.job_key},
        )
        return None
    doc, state_error = read_state(ref)
    if state_error is not None and steps is not None:
        # A damaged state.json hides the step: unknown, not the initial step.
        _LOGGER.error("not collecting %s: its step is unknown: %s", ref.job_key, state_error)
        return None
    if steps is not None and current_step(job, doc) not in steps:
        return False
    if state_error is not None:
        _LOGGER.warning("collecting %s without its state.json: %s", ref.job_key, state_error)
    provenance = timeline(job_events(ref), doc)
    failure, failure_damaged = _failure_of(None if doc is None else doc.failure)
    declarations, declarations_damaged = declarations_of(job, ref.path)
    if state_error is not None or failure_damaged or declarations_damaged:
        provenance["gaps"] = True
    payload_path = PurePosixPath(ref.path.relative_to(workspace.root).as_posix())
    return JobRecord(
        workspace_root=workspace.root,
        workspace_id=workspace.workspace_id,
        job_id=ref.job_id,
        job_key=ref.job_key,
        job=_job_mapping(job, doc),
        runner_provenance=None if doc is None or doc.workflow_pin is None else dict(doc.workflow_pin),
        state=ref.state,
        failure=failure,
        placement=job.placement,
        payload_path=payload_path,
        workdir_path=payload_path / "run",
        data_path=payload_path / "data" if (ref.path / "data").is_dir() else None,
        provenance=provenance,
        runner_steps=None if doc is None else _recorded_steps(doc.runner_steps),
        children=children_of(doc),
        declarations=declarations,
    )


def collect_states(states: Iterable[str]) -> tuple[str, ...]:
    """Validate the requested states against what collect may read.

    :param states: Select the stopped states to collect.
    :return: The distinct validated states in request order.
    :raises ValueError: If no state or an uncollectable state is requested.
    """

    selected = tuple(dict.fromkeys(states))
    if not selected:
        raise ValueError("collect needs at least one state")
    unknown = [state for state in selected if state not in COLLECTABLE_STATES]
    if unknown:
        raise ValueError(
            f"collect only reads jobs that stopped, so {', '.join(unknown)} cannot be collected; "
            f"collectable states: {', '.join(COLLECTABLE_STATES)}"
        )
    return selected


def job_records(
    workspace: Workspace,
    *,
    states: Iterable[str] = DEFAULT_COLLECT_STATES,
    placement: str | PurePosixPath | None = None,
    on_skipped: Callable[[str], None] | None = None,
    jobs: Iterable[str] | None = None,
    steps: Iterable[str] | None = None,
) -> Iterator[JobRecord]:
    """Yield one :class:`~httk.workflow.collecting.JobRecord` per finished job of *workspace*.

    *states* selects which stopped jobs are reported and defaults to the
    successful ones; every requested state is validated against
    ``COLLECTABLE_STATES`` before anything is read. *placement* restricts the
    job_records to the jobs at or below one placement, exactly as
    ``httk job list --placement`` does.

    *jobs* instead selects job trees: each selector is resolved as
    ``httk job show`` resolves it (a UUID, a job key, a unique prefix, or a
    path inside the workspace, relative to the current directory), and the
    selected jobs and every descendant they spawned are reported depth-first,
    parent before its children, each job once. A selected job that has not
    finished and is not in *states* (ready, running, waiting, or paused unless
    requested) is refused; a finished job outside *states*, selected or a
    descendant, is skipped as in a sweep while its descendants are still
    walked. A
    descendant whose directory cannot be found, and a job whose ``state.json``
    is damaged so its children cannot be followed, are passed to *on_skipped*.

    *steps* reports only the jobs at one of these steps: the step of the
    current activation, or ``job.json``'s initial step before the first. With
    *jobs* it filters the reported jobs, not the walk. A job left out for its
    step is not passed to *on_skipped*; one whose damaged ``state.json``
    hides its step is, as unreadable.

    The result is a lazy iterator over one listing of the requested state
    directories. Nothing is materialized, and building a record reads only that
    job's own ``job.json``, ``state.json`` and run log, so collecting is a single
    pass over a workspace of any size. A job that moves between listing and
    reading is skipped like an unreadable one.

    :param workspace: Read jobs from this workspace.
    :param states: Select the stopped states to report.
    :param placement: Restrict results to this placement and its descendants.
    :param on_skipped: Receive the job key of every selected job dropped for an
        unreadable ``job.json`` or a missing directory, so a caller can count
        skips it never sees.
    :param jobs: Select these jobs and their descendants instead of scanning
        the requested states.
    :param steps: Report only the jobs at one of these steps.
    :yields: Mechanical job records, one for each readable selected job.
    :raises ValueError: If ``states`` contains no collectable state, a *jobs*
        selector names no single job or an unfinished job outside *states*, or *jobs* is
        combined with *placement*.
    """

    wanted = collect_states(states)
    if jobs is not None and placement is not None:
        raise ValueError("select jobs either by placement or by job, not both")
    reported: set[str] = set()

    def skip(job_key: str) -> None:
        """Pass *job_key* to *on_skipped* once: a tree walk and the record read may both find it damaged."""

        if on_skipped is not None and job_key not in reported:
            reported.add(job_key)
            on_skipped(job_key)

    refs = _job_trees(workspace, jobs, wanted, skip) if jobs is not None else None
    if refs is None:
        prefixes = () if placement is None else (normalize_placement(placement),)
        refs = (ref for state in wanted for ref in _kernel.list_jobs(workspace, state, prefixes=prefixes))
    at = None if steps is None else frozenset(steps)
    for ref in refs:
        if ref.state not in wanted:
            continue
        record = _record_at(workspace, ref, at)
        if record is False:
            continue
        if record is None:
            skip(ref.job_key)
            continue
        yield record


def _job_trees(
    workspace: Workspace,
    selectors: Iterable[str],
    wanted: tuple[str, ...],
    on_skipped: Callable[[str], None] | None,
) -> Iterator[JobRef]:
    """Yield the jobs *selectors* name and their descendants, depth-first and each once.

    A selected job neither in *wanted* nor finished is refused; any other job
    outside *wanted* is yielded for the caller to skip, and its descendants are walked. A job whose ``state.json`` cannot be read is
    yielded and also passed to *on_skipped*, since its children cannot be followed.
    """

    resolver = JobSelectorResolver(workspace, Path.cwd())
    selected = [ref for selector in selectors for ref in resolver.resolve_one(selector)]
    for ref in selected:
        # A finished job outside the states is walked, not yielded, as a sweep would treat it.
        if ref.state not in wanted and ref.state not in TERMINAL_STATES:
            raise ValueError(
                f"job {ref.job_key} is {ref.state}; collect reads only stopped jobs in --state {', '.join(wanted)}"
            )
    by_id: dict[str, JobRef] | None = None
    seen: set[str] = set()
    stack = selected[::-1]
    while stack:
        ref = stack.pop()
        if ref.job_id in seen:
            continue
        seen.add(ref.job_id)
        yield ref
        doc, damage = read_state(ref)
        if damage is not None and on_skipped is not None:
            on_skipped(ref.job_key)
        children = () if doc is None else doc.children
        if children and by_id is None:
            # ponytail: one listing of the whole workspace per selection; a
            # placement-hinted locate per child is the upgrade if this shows up.
            by_id = {job.job_id: job for job in iter_jobs(workspace)}
        found: list[JobRef] = []
        for child in children:
            child_ref = None if by_id is None else by_id.get(str(child.get("job_id")))
            if child_ref is None:
                if on_skipped is not None:
                    on_skipped(str(child.get("job_key") or child.get("job_id")))
                continue
            found.append(child_ref)
        stack.extend(reversed(found))


def _overlay_edges(
    base: tuple[httk.core.RunEdge, ...], owned: tuple[httk.core.RunEdge, ...]
) -> tuple[httk.core.RunEdge, ...]:
    replacements = {edge.label: edge for edge in owned}
    result: list[httk.core.RunEdge] = []
    replaced: set[str] = set()
    for edge in base:
        replacement = replacements.get(edge.label)
        result.append(edge if replacement is None else replacement)
        if replacement is not None:
            replaced.add(edge.label)
    result.extend(edge for edge in owned if edge.label not in replaced)
    return tuple(result)


def _workflow_document(provider: object) -> Mapping[str, object]:
    declarations = getattr(provider, "declarations", {})
    document = declarations.get("workflow") if isinstance(declarations, Mapping) else None
    return document if isinstance(document, Mapping) else {}


def _job_workflow_document(record: JobRecord, provider: object | None) -> Mapping[str, object]:
    """Select the job's observed-then-declared workflow declaration.

    The provider is only a compatibility fallback for old jobs that carried no
    workflow declaration; new jobs are interpreted from their immutable record.
    """

    entry = record.declarations.get("workflow")
    if isinstance(entry, Mapping):
        if "inputs" in entry or "outputs" in entry:
            return entry
        observed = entry.get("observed")
        declared = entry.get("declared")
        chosen = observed if observed is not None else declared
        if isinstance(chosen, Mapping):
            return chosen
    return _workflow_document(provider) if provider is not None else {}


def _output_roles(document: Mapping[str, object]) -> dict[str, Mapping[str, object]]:
    raw = document.get("outputs")
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        return {}
    return {item["name"]: item for item in raw if isinstance(item, Mapping) and isinstance(item.get("name"), str)}


def _input_roles(document: Mapping[str, object]) -> dict[str, Mapping[str, object]]:
    raw = document.get("inputs")
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        return {}
    return {item["name"]: item for item in raw if isinstance(item, Mapping) and isinstance(item.get("name"), str)}


def _provider_output_roles(provider: object | None) -> dict[str, Mapping[str, object]]:
    raw = getattr(provider, "outputs", {}) if provider is not None else {}
    if not isinstance(raw, Mapping):
        return {}
    return {str(entry.get("role", name)): entry for name, entry in raw.items() if isinstance(entry, Mapping)}


def _entry_edge(identity: str, role: str, value: object, declared: Mapping[str, object]) -> httk.core.RunEdge:
    if isinstance(value, StructureInput):
        # The run consumed exactly the staged file: its edge names the alternative that records it.
        value = value.alternative
    entry_id = getattr(value, "id", None)
    if not isinstance(entry_id, str):
        try:
            entry_id = content_id(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{identity}: output role {role!r} has no string entry id") from exc
    entry_type = getattr(value, "type", None)
    if not isinstance(entry_type, str):
        entry_type = declared.get("entry_type")
    if not isinstance(entry_type, str):
        raise ValueError(f"{identity}: output role {role!r} has no string entry type")
    return _core().RunEdge(role, entry_type, entry_id)


def _collector(value: object) -> Callable[[JobRecord], Mapping[str, object]] | None:
    if callable(value):
        return cast(Callable[[JobRecord], Mapping[str, object]], value)
    if not isinstance(value, str) or ":" not in value:
        return None
    module_name, function_name = value.rsplit(":", 1)
    function = getattr(importlib.import_module(module_name), function_name, None)
    return cast(Callable[[JobRecord], Mapping[str, object]], function) if callable(function) else None


def _workspace_file_record(
    record: JobRecord,
    recorded: str,
    *,
    published_prefix: str | None = None,
    port: str | None = None,
    index: int = 0,
    name: str | None = None,
) -> object:
    """Resolve one workspace-confined path into a core ``FileRecord``.

    A file of the job's payload that is missing because it was moved to
    another job (``job new --input-move-from-job``) is recorded by its valid
    release record: at its new location, with the sealed digest, and a warning.
    """

    from httk.core import FileRecord, reader_format_for

    root = record.workspace_root.resolve()
    recorded_path = Path(recorded)
    actual: Path | None = None
    invalid_absolute = False
    # Where the file would be in the job's payload, for a file that was moved to another job.
    expected: list[Path] = []
    try:
        if recorded_path.is_absolute():
            resolved = recorded_path.resolve()
            if not resolved.is_relative_to(root):
                invalid_absolute = True
            elif resolved.is_file():
                actual = resolved
            else:
                expected.append(resolved)
        elif record.workdir is not None:
            workdir = record.workdir.resolve()
            candidate = (workdir / recorded_path).resolve()
            if candidate.is_relative_to(workdir) and candidate.is_relative_to(root) and candidate.is_file():
                actual = candidate
            elif candidate.is_relative_to(workdir):
                expected.append(candidate)
        if (
            actual is None
            and not invalid_absolute
            and published_prefix is not None
            and port is not None
            and record.data is not None
        ):
            data_root = record.data.resolve()
            published = (data_root / published_prefix / port).resolve()
            if published.is_relative_to(data_root) and published.is_relative_to(root) and published.is_dir():
                candidate = (published / f"{index:04d}-{recorded_path.name}").resolve()
                if candidate.is_relative_to(published) and candidate.is_relative_to(root) and candidate.is_file():
                    actual = candidate
                elif candidate.is_relative_to(published):
                    expected.append(candidate)
    except (OSError, RuntimeError):
        actual = None
    payload = record.payload.resolve()
    members = [path.relative_to(payload).as_posix() for path in expected if path.is_relative_to(payload)]
    if actual is None and members:
        seal = _usable_seal(record, f"{members[0]} is missing and no release record is consulted")
        released = {} if seal is None else _valid_releases(record, seal, members)
        for member in members:
            if (release := released.get(member)) is not None:
                file_name = recorded_path.name if name is None else name
                return _released_file(record, release, file_name, member, logging.WARNING)
    if actual is None:
        raise ValueError(f"file path {recorded!r} is missing or outside the workspace/workdir/data roots")
    descriptor_path = actual.relative_to(root).as_posix()
    file_name = recorded_path.name if name is None else name
    return FileRecord(
        url=descriptor_path,
        name=file_name,
        size=actual.stat().st_size,
        sha256=sha256_file(actual),
        format=reader_format_for(file_name),
        content_sha256=content_sha256_or_none(actual),
    )


def _executable_path(provider: object, root: Path) -> Path:
    member = getattr(provider, "collector_exec", None)
    if not isinstance(member, str):
        raise ValueError("executable collector has no member")
    relative = PurePosixPath(member)
    source = root.joinpath(*relative.parts)
    resolved = source.resolve()
    if source.is_symlink() or not source.is_file() or not resolved.is_relative_to(root.resolve()):
        raise ValueError(f"executable collector member is unavailable in trusted tree: {member}")
    if not os.access(source, os.X_OK):
        raise ValueError(f"executable collector {member!r} is not executable; chmod +x")
    return source


def _fits_shape(record: type, keys: set[str]) -> bool:
    """Report whether a mapping with *keys* has the shape of *record*: no unknown key, no missing required field.

    A record that is not a dataclass has no inspectable shape and always fits.
    """

    if not is_dataclass(record):
        return True
    names = {item.name: item for item in fields(record)}
    required = {name for name, item in names.items() if item.default is MISSING and item.default_factory is MISSING}
    return required <= keys <= names.keys()


def _entry_record(value: Mapping[str, object], declared: Mapping[str, object]) -> object:
    """Reconstruct one ``{"entry": {...}}`` collector output as its registered entry.

    The entry ``type`` (checked against the declared output's ``entry_type``)
    selects the registered records and families of that type; a declared output
    ``ref`` naming one of their definition IRIs narrows the choice. A record that
    constructs itself from its mapping (``from_obj``) owns the emitted form; when
    several can, the one whose fields the mapping's keys fit is chosen (so a
    ``derivation`` key selects ``DerivedDataRecord`` over ``DataRecord``).
    Otherwise the form is the family's served OPTIMADE form, and the family's
    OPTIMADE entry binding builds it through
    :func:`httk.core.optimade.served_entry` — the same backend and view that
    read the entry from a remote service.
    """

    from httk.core.optimade import served_entry
    from httk.core.register import (
        entry_family_info,
        entry_record_info,
        known_entry_families,
        known_entry_records,
        optimade_entry_binding,
        resolve_entry_family,
        resolve_entry_record,
    )

    entry_type = value.get("type")
    if not isinstance(entry_type, str):
        raise ValueError("entry output must contain a string type")
    declared_type = declared.get("entry_type")
    if isinstance(declared_type, str) and declared_type != entry_type:
        raise ValueError(f"entry output type {entry_type!r} does not match the declared entry_type {declared_type!r}")
    families: dict[str, tuple[type, str | None]] = {}
    known: set[str] = set()
    for name in known_entry_families():
        try:
            family = resolve_entry_family(name)
        except (ImportError, ModuleNotFoundError, TypeError, ValueError):
            continue
        family_definition = entry_family_info(name)[1]
        family_type = getattr(family, "type", None)
        if not isinstance(family_type, str) and isinstance(family_definition, str):
            family_type = family_definition.rsplit("/", 1)[-1]
        if isinstance(family_type, str):
            known.add(family_type)
            if family_type == entry_type:
                families[name] = (family, family_definition)
    records: list[tuple[str, type, str | None]] = []
    for name in known_entry_records():
        _, family_name, definition_id = entry_record_info(name)
        if family_name is not None:
            if family_name not in families:
                continue
            definition_id = definition_id or families[family_name][1]
        elif isinstance(definition_id, str):
            # A family-less record is typed by its definition IRI alone.
            record_type = definition_id.rsplit("/", 1)[-1]
            known.add(record_type)
            if record_type != entry_type:
                continue
        else:
            continue
        try:
            records.append((name, resolve_entry_record(name), definition_id))
        except (ImportError, ModuleNotFoundError, TypeError, ValueError):
            continue
    ref = declared.get("ref")
    if isinstance(ref, str):
        # An output ref is a free declaration reference; it selects only when it
        # names one of these definition IRIs.
        narrowed_records = [item for item in records if item[2] == ref]
        narrowed_families = {name: item for name, item in families.items() if item[1] == ref}
        if narrowed_records or narrowed_families:
            records, families = narrowed_records, narrowed_families
        else:
            _LOGGER.warning(
                "output ref %r names no registered %s definition; resolving the entry by its type alone",
                ref,
                entry_type,
            )
    fields = dict(value)
    fields.pop("type", None)
    expected_id = fields.pop("id", None)
    constructible = [item for item in records if callable(getattr(item[1], "from_obj", None))]
    if len(constructible) > 1:
        names = ", ".join(name for name, _, _ in constructible)
        shaped = [item for item in constructible if _fits_shape(item[1], set(fields))]
        if not shaped:
            raise ValueError(
                f"the {entry_type!r} entry fits none of records {names} (unknown or missing fields); "
                "declare the output ref"
            )
        if len(shaped) > 1:
            names = ", ".join(name for name, _, _ in shaped)
            raise ValueError(f"entry type {entry_type!r} is ambiguous between records {names}; declare the output ref")
        constructible = shaped
    if constructible:
        result = cast(Any, constructible[0][1]).from_obj(fields)
        if expected_id is not None and expected_id != getattr(result, "id", None):
            raise ValueError(f"entry output id {expected_id!r} does not match the constructed record")
        return result
    for family, definition_id in families.values():
        binding = optimade_entry_binding(definition_id) if isinstance(definition_id, str) else None
        if binding is None:
            continue
        factory = getattr(family, "entry_type_definition", None)
        definition = cast(Any, factory)() if callable(factory) else definition_id
        result = served_entry(entry_type, fields, definition=definition, entry_id="collected")
        if expected_id is not None and expected_id != content_id(result):
            raise ValueError(f"entry output id {expected_id!r} does not match the constructed entry")
        return result
    if families or records:
        raise ValueError(f"entry type {entry_type!r} has no record or OPTIMADE binding that can construct it")
    raise ValueError(f"unknown entry type {entry_type!r}; known types: {', '.join(sorted(known)) or '(none)'}")


def _resolve_executable_output(
    record: JobRecord,
    provider: object,
    role: str,
    value: object,
    declared: Mapping[str, object] | None = None,
    *,
    validate: bool = True,
) -> object:
    """Resolve one executable-collector descriptor; *declared* overrides the output role's declaration.

    Without *validate*, a ``{"value": ...}`` of a declared ``ref`` is not checked against its definition, so
    httk-store is not needed.
    """

    if not isinstance(value, Mapping):
        raise ValueError("output must be exactly one of {'entry': {...}}, {'value': ...}, or {'file': '...'}")
    keys = set(value)
    if declared is None:
        declared = _provider_output_roles(provider).get(role, {})
    if keys == {"entry"} and isinstance(value.get("entry"), Mapping):
        return _entry_record(cast(Mapping[str, object], value["entry"]), declared)
    if keys == {"value"}:
        raw = value["value"]
        ref = declared.get("ref")
        if isinstance(ref, str) and not validate:
            definition = _core().load_property_definition(ref)
            return _core().DataRecord.from_value(definition.definition_id, definition.name, raw)
        if isinstance(ref, str):
            try:
                from httk.store import validation  # pyright: ignore[reportMissingImports]
            except ImportError as exc:
                raise _CollectEnvironmentError(
                    "hard collect validation requires httk-store; install with `pip install httk-store`"
                ) from exc
            definition = _core().load_property_definition(ref)
            validation.validate_property(definition, raw)
            return _core().DataRecord.from_value(definition.definition_id, definition.name, raw)
        from .compat import _data_record

        return _data_record(role, raw)
    if keys == {"file"} and isinstance(value.get("file"), str):
        return _workspace_file_record(record, value["file"])
    raise ValueError("output must be exactly one of {'entry': {...}}, {'value': ...}, or {'file': '...'}")


def _run_executable_collector(
    records: Sequence[JobRecord], provider: object, root: Path, *, validate: bool = True
) -> tuple[dict[int, Collected], dict[int, str], int | None]:
    """Run one executable collector and resolve its ordered responses (*validate*: see :func:`_resolve_executable_output`).

    The third element is the collector's exit status when it is nonzero after a
    complete set of responses, so that a stored result can surface a collector
    that answered every record but still exited nonzero; it is ``None`` otherwise.
    """

    def group_failures(reason: str) -> dict[int, str]:
        return {index: reason for index in range(len(records))}

    try:
        executable = _executable_path(provider, root)
    except (OSError, RuntimeError, ValueError) as exc:
        return {}, group_failures(f"executable collector cannot be resolved: {exc}"), None
    environment = dict(os.environ)
    for variable in tuple(environment):
        if variable.startswith("HTTK_WORKFLOW_"):
            environment.pop(variable)
    environment["HTTK_WORKFLOW_WORKSPACE_DIR"] = str(records[0].workspace_root)
    environment["PYTHONDONTWRITEBYTECODE"] = "1"  # never bytecode beside a digest-pinned tree
    payload = "\n".join(
        [
            json.dumps(
                {"format": COLLECT_STREAM_FORMAT, "format_version": COLLECT_STREAM_VERSION}, separators=(",", ":")
            ),
            *(json.dumps({"record": record.as_mapping()}, separators=(",", ":")) for record in records),
            "",
        ]
    ).encode("utf-8")
    try:
        process = subprocess.Popen(
            [str(executable)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=root,
            env=environment,
            start_new_session=True,
        )
    except OSError as exc:
        return (
            {},
            group_failures(
                f"executable collector could not be launched: {exc}; check its shebang and executable permissions"
            ),
            None,
        )

    stdin = process.stdin
    stdout = process.stdout
    stderr = process.stderr
    assert stdin is not None and stdout is not None and stderr is not None
    response_lines: list[bytes] = []
    stderr_capture = bytearray()
    breach_reason: str | None = None
    breach_lock = threading.Lock()
    termination_lock = threading.Lock()
    terminated = False

    def terminate_group() -> None:
        nonlocal terminated
        with termination_lock:
            if terminated:
                return
            terminated = True
            try:
                os.killpg(process.pid, signal.SIGTERM)
            except ProcessLookupError:
                return
            try:
                process.wait(timeout=0.2)
            except subprocess.TimeoutExpired:
                pass
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass

    def breach(reason: str) -> None:
        nonlocal breach_reason
        with breach_lock:
            if breach_reason is None:
                breach_reason = reason
        terminate_group()

    def drain_stdout() -> None:
        current = bytearray()
        while True:
            try:
                chunk = stdout.read(64 * 1024)
            except (OSError, ValueError):
                return
            if not chunk:
                break
            if breach_reason is not None:
                continue
            start = 0
            while start < len(chunk):
                newline = chunk.find(b"\n", start)
                end = len(chunk) if newline < 0 else newline + 1
                part = chunk[start : newline if newline >= 0 else end]
                if len(current) + len(part) > MAX_COLLECT_RESPONSE_LINE_BYTES:
                    breach(f"executable collector response line exceeded {MAX_COLLECT_RESPONSE_LINE_BYTES} bytes")
                    current.clear()
                    break
                current.extend(part)
                if newline >= 0:
                    line = bytes(current)
                    current.clear()
                    if len(response_lines) < len(records):
                        response_lines.append(line)
                    elif line.strip():
                        breach("executable collector emitted surplus response lines; write diagnostics to stderr")
                        break
                start = end
            if breach_reason is not None:
                continue
        if breach_reason is None and current:
            if len(response_lines) < len(records):
                response_lines.append(bytes(current))
            elif current.strip():
                breach("executable collector emitted surplus response lines; write diagnostics to stderr")

    def drain_stderr() -> None:
        current_length = 0
        total_length = 0
        while True:
            try:
                chunk = stderr.read(64 * 1024)
            except (OSError, ValueError):
                return
            if not chunk:
                break
            if len(stderr_capture) < MAX_COLLECT_STDERR_BYTES:
                stderr_capture.extend(chunk[: MAX_COLLECT_STDERR_BYTES - len(stderr_capture)])
            total_length += len(chunk)
            if total_length > MAX_COLLECT_STDERR_BYTES:
                breach(f"executable collector stderr exceeded {MAX_COLLECT_STDERR_BYTES} bytes")
                continue
            start = 0
            while start < len(chunk):
                newline = chunk.find(b"\n", start)
                end = len(chunk) if newline < 0 else newline + 1
                current_length += (newline if newline >= 0 else end) - start
                if current_length > MAX_COLLECT_STDERR_LINE_BYTES:
                    breach(f"executable collector stderr line exceeded {MAX_COLLECT_STDERR_LINE_BYTES} bytes")
                    break
                if newline >= 0:
                    current_length = 0
                start = end

    def feed_stdin() -> None:
        try:
            stdin.write(payload)
            stdin.close()
        except (BrokenPipeError, OSError, ValueError):
            try:
                stdin.close()
            except (OSError, ValueError):
                pass

    def close_pipes() -> None:
        for stream in (stdin, stdout, stderr):
            try:
                stream.close()
            except (OSError, ValueError):
                pass

    deadline = None if DEFAULT_COLLECT_TIMEOUT is None else time.monotonic() + DEFAULT_COLLECT_TIMEOUT

    def remaining() -> float | None:
        return None if deadline is None else max(0.0, deadline - time.monotonic())

    stdout_thread = threading.Thread(target=drain_stdout, daemon=True)
    stderr_thread = threading.Thread(target=drain_stderr, daemon=True)
    stdin_thread = threading.Thread(target=feed_stdin, daemon=True)
    stdout_thread.start()
    stderr_thread.start()
    stdin_thread.start()
    timed_out = False
    try:
        process.wait(timeout=remaining())
    except subprocess.TimeoutExpired:
        timed_out = True
        breach("executable collector timed out before responding")
        process.wait()
    if breach_reason is not None:
        close_pipes()
    for thread in (stdin_thread, stdout_thread, stderr_thread):
        timeout = remaining()
        thread.join(timeout=timeout)
        if thread.is_alive():
            timed_out = True
            breach("executable collector drain did not finish before the deadline")
            close_pipes()
            thread.join(timeout=0.1)
    close_pipes()
    if timed_out:
        return {}, group_failures("executable collector timed out before responding"), None
    if breach_reason is not None:
        _LOGGER.warning(
            "%s; stderr capture truncated to %d bytes: %s",
            breach_reason,
            MAX_COLLECT_STDERR_BYTES,
            bytes(stderr_capture).decode("utf-8", errors="replace"),
        )
        return {}, group_failures(breach_reason), None

    responses = response_lines
    resolve = _resolve_executable_output if validate else functools.partial(_resolve_executable_output, validate=False)
    resolved: dict[int, Collected] = {}
    failures: dict[int, str] = {}
    for index, record in enumerate(records):
        identity = f"{record.workspace_id}:{record.job_id}"
        if index >= len(responses):
            failures[index] = f"{identity}: executable collector ended before responding"
            continue
        line = responses[index]
        if len(line) > MAX_COLLECT_RESPONSE_LINE_BYTES:
            failures[index] = (
                f"{identity}: executable collector response line exceeded {MAX_COLLECT_RESPONSE_LINE_BYTES} bytes"
            )
            continue
        try:
            response = json.loads(line.decode("utf-8"))
            if not isinstance(response, Mapping):
                raise ValueError("response is not a JSON object")
            if response.get("job_id") != record.job_id:
                raise ValueError(f"response job_id {response.get('job_id')!r} does not match {record.job_id!r}")
            if isinstance(response.get("error"), str):
                raise ValueError(response["error"])
            outputs = response.get("outputs")
            if not isinstance(outputs, Mapping):
                raise ValueError("response has no outputs mapping")
            inputs = response.get("inputs", {})
            if not isinstance(inputs, Mapping):
                raise ValueError("response inputs is not a mapping")
            input_roles = _input_roles(_job_workflow_document(record, provider)) if inputs else {}
            resolved[index] = Collected(
                {str(role): resolve(record, provider, str(role), output) for role, output in outputs.items()},
                {
                    str(role): resolve(record, provider, str(role), item, input_roles.get(role, {}))
                    for role, item in inputs.items()
                },
            )
        except (ImportError, _CollectEnvironmentError):
            raise
        except UnicodeDecodeError as exc:
            failures[index] = f"{identity}: executable collector response is not UTF-8: {exc}"
        except ValueError as exc:
            failures[index] = f"{identity}: executable collector response failed: {exc}"
        except TypeError as exc:
            failures[index] = f"{identity}: executable collector response is malformed: {exc}"
        except Exception as exc:
            failures[index] = f"{identity}: executable collector output failed: {exc}"
    exit_status: int | None = None
    if len(responses) == len(records) and process.returncode:
        exit_status = process.returncode
        _LOGGER.warning(
            "executable collector %s exited with status %s after complete responses", executable, process.returncode
        )
    return resolved, failures, exit_status


def _snapshot(
    tree: Path, digest: Callable[[Path], str], pinned: str, modified: str, snapshots: list[Path], older: str = ""
) -> tuple[Path | None, str | None]:
    """Copy a job-writable workflow tree into a fresh private directory and verify the copy against *pinned*.

    The copy is made descriptor-anchored, refusing symlinks, hard links and special files, and is appended to
    *snapshots* for the caller to remove (:func:`_remove_snapshots`), so nothing the job changes afterwards is run.

    :param tree: The job-writable tree.
    :param digest: The digest function the tree was pinned with.
    :param pinned: The pinned digest.
    :param modified: The reason prefix of a refused tree.
    :param snapshots: The caller's snapshot list.
    :param older: Appended to a digest mismatch: what to do when an older httk made the pin.
    :return: The verified snapshot, or ``None`` and the reason (prefixed by *modified*).
    """

    import tempfile

    snapshots.append(Path(tempfile.mkdtemp(prefix="httk-collect-")))
    snapshot = snapshots[-1] / "tree"
    try:
        _fs.copy_tree(tree, snapshot, durable=False, limits=_fs.DEFAULT_LIMITS)
        actual = digest(snapshot)
    except Exception as exc:
        return None, f"{modified}: {tree} could not be verified: {exc}"
    if actual != pinned:
        return None, f"{modified}: digest {actual} does not match pinned {pinned}{older}"
    return snapshot, None


def _remove_snapshots(snapshots: list[Path]) -> None:
    """Remove the collector snapshots :func:`_snapshot` made (read-only copied directories included)."""

    from .packages import _evict_modules

    for path in snapshots:
        _evict_modules(path)
        _store._writable(path)
        _fs._remove_tree(_fs.loc(path))
    snapshots.clear()


def _job_installed(
    workspace: Workspace, record: JobRecord, workflow_id: str, snapshots: list[Path]
) -> tuple[_store.Installed | None, str | None]:
    """Resolve the job's installed workflow package, verified against the job's pin, or ``None`` and the reason.

    A tree from the job's own payload (an embedded ``workflow/``, or an unlocked job's runner copy) never runs
    there: the tree is copied into a snapshot (added to *snapshots*, which the caller removes) and the snapshot is
    verified against the job's pin, so nothing the job changes afterwards is run. A locked embedded-workflow
    job's pin must be its launch from ``workflow/`` exactly as ``job.json`` froze it. An unlocked job collects from
    its tree only when its last attempt launched from it with the digest pinned then. An unlocked job of an installed
    workflow without a copy collects, unverified, from the installed tree (operator-controlled, never job-writable).
    """

    from .packages import _OLDER_HTTK_DIGEST

    unlocked = record.job.get("unlocked") is not None
    pin = record.runner_provenance or {}
    pinned = pin.get("tree_sha256")
    if not unlocked and not isinstance(pinned, str):
        return None, "the job records no pinned installed workflow"
    embedded = record.job.get("embedded")
    if isinstance(embedded, Mapping):
        source = pin.get("source")
        modified = "embedded workflow modified since the job was created"
        if unlocked and pinned is None and source in {"copy", "embedded"}:
            return (
                None,
                (
                    "the job's workflow/ could not be digested at launch (its launch pinned no digest); "
                    "fix it and restart before collecting"
                ),
            )
        if not isinstance(pinned, str) or source not in ({"copy", "embedded"} if unlocked else {"embedded"}):
            return None, "the job's last attempt did not run from its workflow/; restart it before collecting"
        if not unlocked and pinned != embedded.get("tree_sha256"):
            return None, f"{modified}: the last launch pinned {pinned}, job.json {embedded.get('tree_sha256')}"
        snapshot, reason = _snapshot(record.payload / _store.RUNNER_COPY, embedded_digest, pinned, modified, snapshots)
        if snapshot is None:
            return None, reason
        name = record.job.get("workflow_name")
        installed = _store.Installed(
            workflow_id,
            name if isinstance(name, str) else workflow_id,
            snapshot,
            {**embedded, "build": False},
            package_override=snapshot,
            embedded=True,
        )
    elif (found := _store.lookup(workspace, workflow_id)) is None or found.id != workflow_id:
        return None, f"job workflow {workflow_id!r} is not installed in this workspace"
    else:
        installed = found
    if installed.embedded:
        pass  # its snapshot was verified above
    elif unlocked:
        if (copy := _store.runner_copy(installed, record.payload)) is not None:
            if pin.get("source") != "copy" or not isinstance(pinned, str):
                return (
                    None,
                    "the job's last attempt did not run from its runner copy; restart it before collecting",
                )
            # Verified with the digest the manager pinned the copy with at launch (the store's declaration).
            store_declaration = copy.installed_package
            snapshot, reason = _snapshot(
                copy.package,
                lambda tree: _store.source_digest(tree, declared_by=store_declaration),
                pinned,
                "runner copy modified since the job ran",
                snapshots,
                "; or an older httk whose tree digest differed pinned it: run the job from its copy again "
                "('httk job restart JOB'; a succeeded job is deleted with 'httk job delete JOB' and created again)",
            )
            if snapshot is None:
                return None, reason
            installed = replace(copy, package_override=snapshot)
    elif (current := installed.record.get("tree_sha256")) != pinned:
        assert isinstance(pinned, str)  # a locked job without a pin returned above
        reinstall = "reinstall the tree it ran with (impossible when an older httk made the pin)"
        remedy = (
            f"{reinstall}, or delete the job ('httk job delete JOB') and create it again so it runs on the "
            "installed tree"
            if record.state == "succeeded"
            else "rerun the job on the installed tree ('httk job restart JOB', or 'httk job resume --tree JOB' when "
            f"it failed waiting on failed children), or {reinstall}"
        )
        return (
            None,
            (
                f"workflow {workflow_id!r} is installed here with digest {str(current)[:12]}, but the job's last "
                f"launch pinned {pinned[:12]}: it was reinstalled since the job ran, the job ran where another tree "
                f"was installed under the same id, or an older httk whose tree digest differed made the pin; {remedy}"
            ),
        )
    else:
        try:
            actual = tree_digest(installed.package)
        except Exception as exc:
            return None, f"pinned runner tree was modified: {installed.package} could not be verified: {exc}"
        if actual != pinned:
            return (
                None,
                (
                    f"pinned runner tree was modified: {installed.package} digest {actual} does not match pinned "
                    f"{pinned}{_OLDER_HTTK_DIGEST}; the job, launched before that, must then be restarted "
                    "('httk job restart JOB') or deleted ('httk job delete JOB') and created again"
                ),
            )
    return installed, None


def _installed_provider(installed: _store.Installed) -> tuple[WorkflowProvider | None, str | None]:
    """Return the provider of a verified installed tree, or ``None`` and the reason its manifest is invalid."""

    try:
        return installed.provider(), None
    except ImportError:
        raise
    except Exception as exc:
        return None, f"job-pinned collector manifest is invalid: {exc}"


def _job_provider(
    workspace: Workspace, record: JobRecord, workflow_id: str, snapshots: list[Path]
) -> tuple[WorkflowProvider | None, str | None]:
    """Return the provider of the job's installed workflow, verified as :func:`_job_installed` verifies it.

    A snapshot it runs from is added to *snapshots*, which the caller removes after using the provider.
    """

    installed, reason = _job_installed(workspace, record, workflow_id, snapshots)
    return (None, reason) if installed is None else _installed_provider(installed)


def _job_collector(
    workspace: Workspace, record: JobRecord, workflow_id: str, snapshots: list[Path]
) -> tuple[Callable[[JobRecord], Mapping[str, object]] | None, WorkflowProvider | None, str | None]:
    """Resolve a collector from the job's installed workflow package, verified against the job's pin.

    A collector from the job's own payload (an embedded ``workflow/``, or an unlocked job's runner copy) never runs
    there: the tree is copied into a snapshot (added to *snapshots*, which the caller removes) and the snapshot is
    verified against the job's pin, so nothing the job changes afterwards is run. A locked embedded-workflow
    job's pin must be its launch from ``workflow/`` exactly as ``job.json`` froze it. An unlocked job collects from
    its tree only when its last attempt launched from it with the digest pinned then. An unlocked job of an installed
    workflow without a copy collects, unverified, from the installed tree (operator-controlled, never job-writable).
    """

    unlocked = record.job.get("unlocked") is not None
    pinned = (record.runner_provenance or {}).get("tree_sha256")
    installed, reason = _job_installed(workspace, record, workflow_id, snapshots)
    if installed is None:
        return None, None, reason
    provider, reason = _installed_provider(installed)
    if provider is None:
        return None, None, reason
    if provider.collect_file is None:
        # The verified pinned provider is returned so a caller can tell a
        # workflow with nothing to collect from one whose collector is missing.
        return None, provider, "job-pinned workflow tree has no collect hook"
    if provider.collector_exec is not None:
        return None, provider, None
    from .packages import _source_hook, _tree_hook

    if installed.embedded:
        # Verified again at the call, and loaded as a module of this snapshot only.
        hook = _tree_hook(installed.package, str(pinned), provider.collect_file, "collect", embedded=True)
    elif unlocked:
        # A snapshot of a verified runner copy, or the installed tree; a snapshot's module is its own.
        hook = _source_hook(installed.package, provider.collect_file, "collect")
    else:
        hook = _tree_hook(installed.package, str(pinned), provider.collect_file, "collect")
    return cast(Callable[[JobRecord], Mapping[str, object]], hook), provider, None


def _collect_outputs_strict(workspace: Workspace, record: JobRecord, roles: Iterable[str]) -> dict[str, object]:
    """Run one job's own collect hook, from the installed tree it is pinned to, and return the requested roles.

    This is :func:`collect`'s per-job hook run without its degradation: the Python hook is executed from the
    digest-verified pinned tree, an executable one through the collect stream, and every problem raises.

    :param workspace: The job's workspace.
    :param record: The job's record; its ``runner_provenance`` pins the installed workflow.
    :param roles: The output roles that must be returned.
    :return: The raw entries of *roles*, as the hook returned them.
    :raises ValueError: If the hook cannot be resolved, raises, answers malformed, exits nonzero, or misses a role.
    """

    workflow_id = (record.runner_provenance or {}).get("id")
    if not isinstance(workflow_id, str):
        raise ValueError("the job records no pinned installed workflow")
    snapshots: list[Path] = []
    try:
        return _collect_roles(workspace, record, workflow_id, roles, snapshots)
    finally:
        _remove_snapshots(snapshots)


def _collect_roles(
    workspace: Workspace, record: JobRecord, workflow_id: str, roles: Iterable[str], snapshots: list[Path]
) -> dict[str, object]:
    adapter, provider, reason = _job_collector(workspace, record, workflow_id, snapshots)
    if provider is None:
        raise ValueError(reason or "the job's collect hook is unavailable")
    if provider.collector_exec is not None:
        assert provider.directory is not None  # an installed package
        # The persisted value is checked for its definition and finiteness; full validation is collect's.
        resolved, failures, exit_status = _run_executable_collector(
            [record], provider, provider.directory.resolve(), validate=False
        )
        if 0 in failures:
            raise ValueError(failures[0])
        if exit_status is not None:
            raise ValueError(f"the executable collect hook exited with status {exit_status}")
        raw: object = resolved[0]
    else:
        # A language realization collects through its format's registered collector.
        adapter = adapter or _collector(provider.collector)
        if adapter is None:
            raise ValueError(reason or "the job's workflow has no collect hook")
        raw = adapter(record)
    outputs = raw.outputs if isinstance(raw, Collected) else raw
    if not isinstance(outputs, Mapping):
        raise ValueError("the collect hook must return a mapping of output roles or a Collected")
    entries = cast(Mapping[str, object], outputs)
    wanted = list(roles)
    if missing := [role for role in wanted if role not in entries]:
        raise ValueError(f"the collect hook returned no output role {missing[0]!r}")
    return {role: entries[role] for role in wanted}


def _attach_product_of(
    identity: str,
    outputs: dict[str, object],
    roles: Mapping[str, Mapping[str, object]],
    run: httk.core.Run,
    provider: object | None,
) -> dict[str, object]:
    """Write each ``product_of`` curation into its record output as a ``product_of`` edge.

    Any dataclass entry with a ``product_of`` field takes the edge: a generic data record or a
    typed record such as :class:`~httk.core.TotalEnergyRecord`.

    The edge is record content (a :class:`~httk.core.storage.StrongLink`), so it is attached
    before the run's output edges are derived from the outputs' content ids. The source is the
    run input or sibling output the curation names; a source absent from the observed provenance
    leaves the record untouched and is reported through ``products_unlinked`` as before; a source
    that is the output itself (identical content) is skipped, since there is nothing to link. The edge
    holds the source's pre-store identifier; ``--into`` rewrites it to the store-minted id.
    """
    from httk.core import RunEdge

    input_edges = {edge.label: edge for edge in run.inputs}
    for role, curation in _provider_output_roles(provider).items():
        source_role = curation.get("product_of")
        value = outputs.get(role)
        if (
            not isinstance(source_role, str)
            or not is_dataclass(value)
            or isinstance(value, type)
            or not any(item.name == "product_of" for item in fields(value))
        ):
            continue
        source_edge = input_edges.get(source_role)
        if source_edge is None and source_role in outputs:
            # ponytail: a sibling source is read as it is now; a data-record sibling amended
            # later in this loop would be named by its pre-amendment content id and fail
            # loudly at `--into` ("unresolved provenance reference"). Order-aware chains
            # of record-of-record products are the upgrade path if that ever matters.
            source_edge = _entry_edge(identity, source_role, outputs[source_role], roles[source_role])
        if source_edge is None or any(edge.label == source_role for edge in cast(Any, value).product_of):
            continue
        own = _entry_edge(identity, role, value, roles[role])
        if (source_edge.entry_type, source_edge.entry_id) == (own.entry_type, own.entry_id):
            # The output is its own source (the step reproduced it unchanged): nothing to link.
            continue
        edge = RunEdge(source_role, source_edge.entry_type, source_edge.entry_id)
        outputs[role] = replace(value, product_of=(*cast(Any, value).product_of, edge))
    return outputs


def _assemble_collected(
    identity: str,
    record: JobRecord,
    provider: object | None,
    run: httk.core.Run,
    outputs: Mapping[str, object],
    inputs: Mapping[str, object] | None = None,
    url_prefix: str | None = None,
    staged: Mapping[str, object] | None = None,
) -> CollectedJob:
    """Validate outputs and overlay their edges onto one collected run.

    A collector may also hand over the *inputs* it read; they become the run's
    input edges before ``product_of`` curations resolve. The framework's
    *staged* files (:func:`_staged_inputs`) follow them, labelled by role or
    payload-relative path without a declared-role check: the job's own
    ``declared`` metadata named them. With *url_prefix*, a workspace-relative
    file-entry URL becomes ``<url_prefix>/<url>``.
    """

    if url_prefix is not None:
        # The URL is entry content: edges, product links and the ids store_collected
        # remaps all key on the content ids derived below, so it is final here and
        # can never be rewritten at store time.
        outputs = {role: _prefixed_url(identity, role, value, url_prefix) for role, value in outputs.items()}
        inputs = {role: _prefixed_url(identity, role, value, url_prefix) for role, value in (inputs or {}).items()}
        staged = {label: _prefixed_url(identity, label, value, url_prefix) for label, value in (staged or {}).items()}
    workflow_id, _name = _producing_workflow(record)
    document = _job_workflow_document(record, provider)
    roles = _output_roles(document)
    unknown = [role for role in outputs if role not in roles]
    if unknown:
        raise ValueError(f"{identity}: unknown output role {unknown[0]!r}")
    unfulfilled = tuple(role for role in roles if role not in outputs)
    inputs = dict(inputs or {})
    if inputs:
        input_roles = _input_roles(document)
        for role in inputs:
            if role not in input_roles:
                raise ValueError(f"{identity}: unknown input role {role!r}")
        read = tuple(_entry_edge(identity, role, value, input_roles[role]) for role, value in inputs.items())
        run = replace(run, inputs=(*run.inputs, *read))
    if staged:
        # Every staged value carries its entry type: "files", or "structures" for a StructureInput.
        run = replace(
            run, inputs=(*run.inputs, *(_entry_edge(identity, label, value, {}) for label, value in staged.items()))
        )
        inputs.update(staged)
    core = _core()
    outputs = _attach_product_of(identity, dict(outputs), roles, run, provider)
    owned = tuple(_entry_edge(identity, role, value, roles[role]) for role, value in outputs.items())
    run = replace(run, artifacts=_overlay_edges(run.artifacts, owned), outputs=_overlay_edges(run.outputs, owned))
    products: list[httk.core.ProductLink] = []
    products_unlinked: list[str] = []
    input_edges = {edge.label: edge for edge in run.inputs}
    owned_edges = {edge.label: edge for edge in owned}
    for role, curation in _provider_output_roles(provider).items():
        source_role = curation.get("product_of")
        if not isinstance(source_role, str):
            continue
        output_edge = owned_edges.get(role)
        if output_edge is None:
            # The output role itself is unfulfilled; that is already reported
            # through ``unfulfilled``, so do not double-count it here.
            continue
        source_edge = input_edges.get(source_role) or owned_edges.get(source_role)
        if source_edge is not None and (source_edge.entry_type, source_edge.entry_id) == (
            output_edge.entry_type,
            output_edge.entry_id,
        ):
            # A step that reproduced its source unchanged (a relaxation already at its
            # minimum) makes the output its own source: there is nothing to link, and
            # the source edge exists, so this is not reported as unlinked either.
            continue
        if source_edge is not None:
            products.append(
                core.ProductLink(
                    source_type=source_edge.entry_type,
                    source_id=source_edge.entry_id,
                    target_type=output_edge.entry_type,
                    target_id=output_edge.entry_id,
                    label=role,
                    workflow_declaration_uri=run.workflow_declaration_uri,
                )
            )
        else:
            products_unlinked.append(f"{role} -> {source_role} (source edge absent in observed provenance)")
    return CollectedJob(
        workflow_id,
        dict(outputs),
        unfulfilled,
        run,
        tuple(products),
        record,
        products_unlinked=tuple(products_unlinked),
        inputs=inputs,
        references={
            label: core.ReferenceRecord(**table)
            for label, table in cast(Mapping[str, Mapping[str, Any]], getattr(provider, "references", {})).items()
        },
    )


def _prefixed_url(identity: str, role: str, value: object, prefix: str) -> object:
    """Prefix the URL of a ``FileRecord`` that is a normalized relative path; leave anything else alone.

    A lost file's ``None`` URL stays ``None``. An absolute or ``scheme://`` URL is left as it is. A relative URL with an
    empty, ``.`` or ``..`` segment, or one that already starts with *prefix*,
    is left as it is with a warning naming the job and the role.
    """

    from httk.core import FileRecord

    if isinstance(value, StructureInput):
        source = _prefixed_url(identity, role, value.alternative.source_file, prefix)
        return replace(value, alternative=replace(value.alternative, source_file=source))
    if not isinstance(value, FileRecord) or value.url is None or "://" in value.url or value.url.startswith("/"):
        return value
    if value.url.startswith(f"{prefix}/") or any(part in {"", ".", ".."} for part in value.url.split("/")):
        _LOGGER.warning(
            "%s: leaving the URL %r of role %r unprefixed: it is not a normalized workspace-relative path",
            identity,
            value.url,
            role,
        )
        return value
    return replace(value, url=f"{prefix}/{value.url}")


def _workspace_name(workspace: Workspace) -> str:
    """Return the registered name of *workspace*, or its root directory's name when it is unregistered."""

    from .serving import workspace_data_name

    return workspace_data_name(workspace)


def _staged_inputs(record: JobRecord, run: httk.core.Run, taken: Mapping[str, object]) -> dict[str, object]:
    """Record every file staged into the job that neither the collect hook nor the run names.

    An input of the job's ``declared`` metadata with a ``destination`` was
    staged where the scaffold stages it
    (:func:`~httk.workflow.scaffold.payload_relative`: a bare name below
    ``files/``, a name with a directory as written) and is recorded under its
    role, or under its payload-relative path when the hook handed that role
    over; a file staged with ``--file``/``--files`` is listed in the job's
    ``staged_files`` and is recorded under its payload-relative path, unless it
    is a declared input's destination. Each becomes the ``FileRecord`` of one
    streamed read without a size bound, compressed or not (see
    :func:`_staged_input`). A ``structures`` input *httk₂* can read is a
    ``StructureInput`` instead, whose alternative carries that file record.
    A staged file whose ``job.json`` digest the job's usable seal confirms is
    recorded without reading it (unless it is loaded); one the job mutated or
    deleted is recorded as lost, by its staging digest only. The seal is read
    at most once.
    """

    from .scaffold import payload_relative

    declared = record.job.get("declared")
    entries = declared.get("inputs") if isinstance(declared, Mapping) else None
    staged = record.job.get("staged_files")
    skip = {*taken, *(edge.label for edge in run.inputs)}
    wanted: dict[str, tuple[PurePosixPath, str | None, bool]] = {}
    destinations: set[str] = set()
    for entry in entries.values() if isinstance(entries, Mapping) else ():
        if not isinstance(entry, Mapping):
            continue
        destination, entry_type, role = entry.get("destination"), entry.get("entry_type"), entry.get("role")
        # An input without a destination is a value the job was handed (a port), not a staged file.
        if not isinstance(destination, str) or not isinstance(role, str):
            continue
        try:
            relative = payload_relative(destination)
        except (ValueError, WorkflowError) as exc:
            _LOGGER.warning("not collecting input %r of %s: %s", role, record.job_key, exc)
            continue
        path = relative.as_posix()
        destinations.add(path)
        if role not in skip:
            typed = entry_type if isinstance(entry_type, str) else None
            wanted[role] = (relative, typed, entry.get("required") is not False)
        elif path not in skip:
            # The hook (or the run) names the role's entry; the staged file is still recorded, by its path.
            wanted[path] = (relative, None, False)
    digests: dict[str, tuple[int, str] | None] = {}
    originals: dict[str, Mapping[str, object]] = {}
    for item in staged if isinstance(staged, list) else ():
        staged_path = item.get("path") if isinstance(item, Mapping) else None
        if isinstance(staged_path, str):
            if isinstance(original := item.get("original"), Mapping):
                originals[staged_path] = original
            size, sha256 = item.get("size"), item.get("sha256")
            digests[staged_path] = (size, sha256) if isinstance(size, int) and isinstance(sha256, str) else None
            if staged_path not in destinations and staged_path not in skip:
                wanted[staged_path] = (PurePosixPath(staged_path), None, False)
    staging = {label: digests.get(relative.as_posix()) for label, (relative, _, _) in wanted.items()}
    seal = _usable_seal(record, "staged inputs are hashed") if any(staging.values()) else None
    sealed = None if seal is None else _sealed_digests(seal.seal)
    released = (
        {}
        if seal is None
        else _valid_releases(record, seal, [relative.as_posix() for relative, _, _ in wanted.values()])
    )
    loaded: dict[str, object] = {}
    for label, (relative, entry_type, required) in wanted.items():
        value = _staged_input(
            record, label, relative, entry_type, required, staging[label], sealed, released.get(relative.as_posix())
        )
        original = originals.get(relative.as_posix())
        if isinstance(value, StructureInput) and original is not None:
            try:
                value = replace(value, imported=_import_record(original, value.alternative))
            except (TypeError, ValueError) as exc:
                _LOGGER.warning("input %r of %s: its import is not recorded: %s", label, record.job_key, exc)
        if value is not None:
            loaded[label] = value
    return loaded


def _import_record(original: Mapping[str, object], alternative: Any) -> Any:
    """Record the import of a structure input from the original file ``job.json`` describes.

    The file is recorded by its content only (``url=None``: its bytes are not held), with the reader format of
    its name, as collect records any file; ``source_uri`` is its path relative to the job's source root, or its
    name when none was named. The imported structure is the input's reading, *alternative* without its file.
    """

    from httk.atomistic import UnitcellStructureImportRecord  # pyright: ignore[reportMissingImports]
    from httk.core import FileRecord, reader_format_for

    name = str(original["name"])
    source_file = FileRecord(
        None, name, sha256=str(original["sha256"]), size=cast(int, original["size"]), format=reader_format_for(name)
    )
    return UnitcellStructureImportRecord(
        str(original.get("path", name)),
        _importer(),
        "imported",
        source_file=source_file,
        structure=replace(alternative, source_file=None),
    )


@functools.cache
def _importer() -> str:
    """Name *httk-workflow*, with its version, as the importer of a job's structure input files."""

    from importlib.metadata import version

    return f"httk-workflow {version('httk-workflow')}"


@dataclass
class _SealVerdicts:
    """The job seal verdicts one collect run observed, for its command line's upgrade hint.

    :param documents: ``(project root, verdict, verified signers, their algorithms)`` per job seal consulted.
    :param anchors: The project and the trust snapshot (default anchors, policy and revoked keys) of each workspace
        root, resolved once; ``None`` for a root whose anchors cannot be read.
    """

    documents: list[tuple[Path | None, str, tuple[str, ...], tuple[str, ...]]] = field(default_factory=list)
    anchors: dict[Path, tuple[Path | None, _Anchors] | None] = field(default_factory=dict)


#: Set by :func:`_observe_seal_verdicts` while a command line collects: job seals are then also verified against
#: their workspace's trust anchors, and their verdicts recorded. Libraries never print or log the hint.
_SEAL_VERDICTS: ContextVar[_SealVerdicts | None] = ContextVar("httk_workflow_seal_verdicts", default=None)


@contextmanager
def _observe_seal_verdicts() -> Iterator[list[tuple[Path | None, str, tuple[str, ...], tuple[str, ...]]]]:
    """Record the verdict of every job seal collection consults, verified against its workspace's anchors.

    The command line uses the verdicts for its one ``httk project upgrade`` hint; collection itself behaves alike.

    :yields: The list ``(project root, verdict, verified signers, their algorithms)`` is appended to.
    """

    observed = _SealVerdicts()
    token = _SEAL_VERDICTS.set(observed)
    try:
        yield observed.documents
    finally:
        _SEAL_VERDICTS.reset(token)


def _usable_seal(record: JobRecord, consequence: str) -> LayeredSeal | None:
    """Return the job's seal, or ``None`` when it has none or it is not usable (logged with *consequence*).

    The seal sits in the trust domain of ``job.json``, so it is usable when its
    recorded body digest matches its body; a signature adds nothing there, but
    a signed seal whose signatures (or signature layers) do not verify is not
    used. A seal whose signatures use an algorithm this installation cannot
    check is used by its digests, with a warning, so its sealed provenance is
    not dropped.
    """

    from .projects import LegacyProjectError, discover_project
    from .seals import _integrity_reasons, _job_seal_bytes, _parse_job_seal, _seal_check, _tree_anchors, job_seal_path

    try:
        data = _job_seal_bytes(record.payload)
        if data is None:
            return None
        seal = _parse_job_seal(data, job_seal_path(record.payload))
    except (ValueError, OSError) as exc:
        _LOGGER.info("%s: %s: the job seal is unreadable: %s", record.job_key, consequence, exc)
        return None
    observed = _SEAL_VERDICTS.get()
    root = record.workspace_root
    if observed is not None and root not in observed.anchors:
        try:
            try:
                project = discover_project(root)
            except LegacyProjectError:
                project = None
            observed.anchors[root] = (project, _tree_anchors(root))
        except (OSError, ValueError):
            observed.anchors[root] = None  # no hint for a tree whose anchors cannot be read; collection goes on
    anchors = None if observed is None else observed.anchors[root]
    if observed is None or anchors is None:
        verification = _seal_check(seal)
    else:
        project, snapshot = anchors
        verification = _seal_check(seal, trusted_keys=snapshot.trusted, accepted_algorithms=snapshot.accepted)
        observed.documents.append((project, verification.verdict, verification.signers, verification.signer_algorithms))
    invalid, unverifiable = _integrity_reasons(verification)
    if invalid is not None:
        _LOGGER.info("%s: %s: the job seal is invalid: %s", record.job_key, consequence, invalid)
        return None
    if unverifiable is not None:
        _LOGGER.warning(
            "%s: the job seal's signatures cannot be checked here (%s); it is used by its digests",
            record.job_key,
            unverifiable,
        )
    return seal


def _valid_releases(record: JobRecord, seal: LayeredSeal, paths: Iterable[str]) -> dict[str, Release]:
    """Return the job's valid release records of the missing files among *paths*, by released payload path.

    Records are authorized as ``workspace verify`` and ``job verify`` authorize them: under the default trust
    anchors and accepted-algorithm policy of the workspace the record was collected from, never of whatever
    project metadata the payload holds. Records carrying a signature that cannot be checked here are used by
    their digests, with a warning, as the seal is.
    """

    from .seals import valid_job_releases

    return valid_job_releases(
        record.payload, seal, paths, trusted_keys=None, unverifiable=True, anchor_root=record.workspace_root
    )


def _released_file(record: JobRecord, release: Release, name: str, what: str, level: int) -> httk.core.FileRecord:
    """Record a file moved out of *record*'s job by its release: the new location and the sealed digest.

    The receiving job is in the same workspace, so the URL is the
    workspace-relative path of the file in its payload (prefixed like any
    other file URL). Only a stable location is recorded: while the receiving
    job has not succeeded (it still moves between states), or when it cannot
    be found, the file has no URL, and the receiving job's own collect
    records the location (a store keeps the first non-null URL). The move is
    logged at *level*, naming *what* moved.
    """

    from httk.core import FileRecord, reader_format_for

    from .models import parse_job_key

    url: str | None = None
    try:
        # ponytail: the release names the job, not its placement, so this walks every placement once per file.
        ref = _kernel.locate(
            Workspace(record.workspace_root), parse_job_key(release.to_job_key)[1], placement_hint=None, exhaustive=True
        )
    except (WorkflowError, OSError, ValueError) as exc:
        _LOGGER.warning("%s: cannot locate job %s: %s", record.job_key, release.to_job_key, exc)
        ref = None
    if ref is not None and ref.state == "succeeded":
        url = f"{ref.path.relative_to(record.workspace_root).as_posix()}/{release.to_path}"
        _LOGGER.log(
            level,
            "%s: %s was moved to job %s; it is recorded at its new location",
            record.job_key,
            what,
            release.to_job_key,
        )
    else:
        _LOGGER.log(
            level,
            "%s: %s was moved to job %s, which has not succeeded; it is recorded without a location, which that "
            "job's own collect records",
            record.job_key,
            what,
            release.to_job_key,
        )
    return FileRecord(url, name, sha256=release.sha256, size=release.size, format=reader_format_for(name))


def _relocations(record: JobRecord, url_prefix: str) -> tuple[tuple[str, str | None, str], ...]:
    """Return ``(old URL, new URL, sha256)`` of every file moved out of the job, by its valid release records.

    The new URL is ``None`` while the receiving job has not succeeded (see :func:`_released_file`).
    """

    from .seals import job_releases_path

    if not os.path.lexists(job_releases_path(record.payload)):
        return ()
    seal = _usable_seal(record, "its released files are not relocated")
    relocations: list[tuple[str, str | None, str]] = []
    records = () if seal is None else seal.seal.records
    sealed = [str(entry["path"]) for entry in records if entry.get("type") == "file"]
    for path, release in ({} if seal is None else _valid_releases(record, seal, sealed)).items():
        moved = _released_file(record, release, PurePosixPath(path).name, path, logging.DEBUG)
        old = f"{url_prefix}/{record.payload_path.as_posix()}/{path}"
        relocations.append((old, None if moved.url is None else f"{url_prefix}/{moved.url}", release.sha256))
    return tuple(relocations)


def _sealed_digests(seal: Seal) -> dict[str, str]:
    """Return the SHA-256 of every file a usable job seal records; the payload is not re-hashed."""

    return {
        str(entry["path"]): str(entry["sha256"])
        for entry in seal.records
        if entry.get("type") == "file" and isinstance(entry.get("sha256"), str)
    }


def _staged_input(
    record: JobRecord,
    label: str,
    relative: PurePosixPath,
    entry_type: str | None,
    required: bool,
    staging: tuple[int, str] | None = None,
    sealed: Mapping[str, str] | None = None,
    release: Release | None = None,
) -> object | None:
    """Record one staged file: its ``FileRecord``, or a ``StructureInput`` when it reads as a structure.

    With its *staging* digest from ``job.json``, a file the usable job seal
    (*sealed*) records with that digest is as staged and is recorded without
    reading it, unless it is loaded; a file the seal records otherwise, or not
    at all, was mutated or deleted during the job and is recorded as lost: a
    ``FileRecord`` with a ``None`` URL and the staging digest, never the
    current bytes. Without a usable seal the file is read and a missing file or
    another digest is likewise lost. Without a staging digest it cannot be
    told lost and is recorded as read.

    The file is read once, streamed without a size bound and without following
    a symlink (:func:`~httk.workflow.introspection._reading.digest_job_file`),
    and the ``FileRecord`` holds its size and SHA-256; a compressed file is
    hashed as stored, its ``format`` the reader format of the uncompressed name.
    A ``structures`` input that is not compressed and at most
    :data:`READ_FILE_LIMIT` bytes is also loaded from exactly the bytes hashed:
    its reading, numbers as written (wrapped as a ``UnitcellStructureView`` when
    it loads as something else), and an alternative holding that same reading
    with the file record as ``source_file``. A structure that is
    compressed, too large or not loadable is recorded as its file, with a
    warning naming why; any other entry type is recorded as its file. Without a
    staging digest, an unsafe file is skipped with a warning, an absent one
    likewise (at info level when it is not required).

    :param record: The job.
    :param label: The input edge label: the declared role, or the staged path.
    :param relative: The payload-relative path of the staged file.
    :param entry_type: The declared entry type, if any.
    :param required: Whether an absent file is worth a warning.
    :param staging: The ``(size, sha256)`` ``job.json`` recorded at staging, if any.
    :param sealed: The digests of the files the usable job seal records, if there is one.
    :param release: The valid release record of a file moved out of the job, if any: when the file is
        absent, it is recorded at its new location with the sealed digest, without reading it.
    :return: The recorded value, or ``None`` when nothing is recorded.
    """

    from httk.core import FileRecord, reader_format_for

    from .introspection._reading import digest_job_file

    name = relative.name
    path = relative.as_posix()

    def lost(how: str) -> FileRecord:
        assert staging is not None
        _LOGGER.info(
            "input %r of %s: %s was %s during the job; it is recorded by its staged digest only",
            label,
            record.job_key,
            path,
            how,
        )
        return FileRecord(None, name, sha256=staging[1], size=staging[0], format=reader_format_for(name))

    compressed = split_compression_suffix(name)[1] is not None
    load = entry_type == "structures" and not compressed
    confirmed = staging is not None and sealed is not None and sealed.get(path) == staging[1]
    url = f"{record.payload_path.as_posix()}/{path}"
    if staging is not None and sealed is not None and not confirmed:
        return lost("mutated or deleted")
    if release is not None and not os.path.lexists(record.payload.joinpath(*relative.parts)):
        return _released_file(record, release, name, f"input {label!r} ({path})", logging.INFO)
    data: bytes | None = None
    content_sha256: str | None = None
    if confirmed and not load:
        assert staging is not None
        size, sha256 = staging
    else:
        # A compressed file could decompress past any bound, so its bytes are never kept to load.
        try:
            digested = digest_job_file(record.payload, relative, READ_FILE_LIMIT if load else -1)
        except (WorkflowError, OSError, ValueError) as exc:
            if staging is not None:
                return lost(f"made unreadable ({exc})")
            _LOGGER.warning("not collecting input %r of %s: cannot read %s: %s", label, record.job_key, relative, exc)
            return None
        if digested is None:
            if staging is not None:
                return lost("deleted")
            level = logging.WARNING if required else logging.INFO
            _LOGGER.log(level, "not collecting input %r of %s: %s is not staged", label, record.job_key, relative)
            return None
        size, sha256, data = digested
        if staging is not None and sha256 != staging[1]:
            return lost("mutated")
        content_sha256 = content_sha256_or_none(record.payload.joinpath(*relative.parts))
    file_record = FileRecord(
        url=url, name=name, size=size, sha256=sha256, format=reader_format_for(name), content_sha256=content_sha256
    )
    if entry_type in (None, "files"):
        return file_record
    if entry_type != "structures":
        _LOGGER.info(
            "input %r of %s: %s is recorded as a file; collect does not read %r entries",
            label,
            record.job_key,
            relative,
            entry_type,
        )
        return file_record
    if compressed:
        reason = "it is compressed"
    elif data is None:
        reason = f"it is larger than {READ_FILE_LIMIT} bytes"
    else:
        try:
            return _structure_input(data, relative, file_record)
        except Exception as exc:
            reason = f"it does not load as a structure ({exc})"
    _LOGGER.warning("input %r of %s: %s is recorded as a file only: %s", label, record.job_key, relative, reason)
    return file_record


def _structure_input(data: bytes, relative: PurePosixPath, file_record: httk.core.FileRecord) -> StructureInput:
    """Load a staged structure's bytes once, into its reading and the alternative recording its file."""

    from httk.atomistic import (  # pyright: ignore[reportMissingImports]
        UnitcellStructureRecord,
        UnitcellStructureView,
    )

    value = _loaded_structure(data, relative.name)
    alternative = replace(
        UnitcellStructureRecord.from_structure(UnitcellStructureView(cast(Any, value))),
        source_file=file_record,
    )
    return StructureInput(value, alternative, f"file_{content_id(file_record)[:16]}")


def _loaded_structure(data: bytes, name: str) -> object:
    """Load staged-input bytes by the reader *name* selects, as a ``structures`` entry.

    A structure that loads as something else is wrapped as a ``UnitcellStructureView``.

    :param data: The staged file's bytes.
    :param name: The staged file name, which selects the reader.
    :return: The loaded entry.
    :raises ValueError: If a structure needs httk-atomistic.
    """

    from httk.core.loading import load_source

    value = load_source(io.BytesIO(data), name)
    if getattr(value, "type", None) == "structures":
        return value
    try:
        from httk.atomistic import UnitcellStructureView  # pyright: ignore[reportMissingImports]
    except ImportError as exc:
        raise ValueError("loading a structure needs httk-atomistic") from exc
    return UnitcellStructureView(value)


def _degraded_job(record: JobRecord, provider: object | None, run: httk.core.Run, reason: str) -> CollectedJob:
    """Represent one job that could not be collected, naming every unmet role.

    A degraded job produced no output, so every declared output role is
    unfulfilled — the caller must be able to tell a degradation apart from a
    complete collection that happened to declare no outputs.

    :param record: Supply the mechanical readout of the job that degraded.
    :param provider: Supply the workflow provider, when one resolved.
    :param run: Supply the run assembled for the job, empty when unavailable.
    :param reason: Explain, in teaching-error style, why collecting failed.
    :return: The degraded collected job with all declared roles unfulfilled.
    """

    workflow_id, _name = _producing_workflow(record)
    unfulfilled = tuple(_output_roles(_job_workflow_document(record, provider)))
    return CollectedJob(workflow_id, {}, unfulfilled, run, (), record, reason)


def _nothing_to_collect(record: JobRecord, provider: WorkflowProvider) -> bool:
    """Report whether a known workflow has no collector and declares no outputs."""

    if provider.collector is not None or provider.collector_exec is not None:
        return False
    return not _output_roles(_job_workflow_document(record, provider))


def _child_runs(record: JobRecord) -> tuple[tuple[str, str], ...]:
    """Return the ``(label, run source id)`` of every child this job published.

    A child's run source id is ``"<workspace_id>:<job_id>"``, exactly as
    :func:`~httk.workflow.provenance.run_record` forms it, so linking the
    parent's run to its children's runs needs no scan.
    """

    return tuple(
        (label, f"{record.workspace_id}:{child['job_id']}")
        for label, child in record.children.items()
        if isinstance(child.get("job_id"), str)
    )


def _registered_provider(record: JobRecord) -> WorkflowProvider | None:
    """Return the provider registered in this process for the workflow that produced the record.

    A pinned git id selects its installed git workflow; any other job is matched
    by its workflow's short name, then by its id.
    """

    from .scaffold import workflow_provider

    workflow_id, name = _producing_workflow(record)
    if workflow_id.startswith(EMBEDDED_WORKFLOW_PREFIX):
        return None  # a job's own workflow: a registered one of the same name is another workflow
    if isinstance(workflow_id, str) and workflow_id.startswith("git+"):
        return workflow_provider(workflow_id)
    for candidate in (name, workflow_id):
        if isinstance(candidate, str) and candidate and (provider := workflow_provider(candidate)) is not None:
            return provider
    return None


def _validate_batch_size(value: object) -> int:
    """Return one positive collection window size."""

    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError("batch_size must be a positive integer")
    return value


def collect(
    workspace: Workspace,
    *,
    states: Iterable[str] = DEFAULT_COLLECT_STATES,
    placement: str | PurePosixPath | None = None,
    allow_job_collector: bool = False,
    on_skipped: Callable[[str], None] | None = None,
    fail_fast: bool = False,
    batch_size: int = 64,
    jobs: Iterable[str] | None = None,
    steps: Iterable[str] | None = None,
    force: bool = False,
    skip: Callable[[JobRecord], bool] | None = None,
) -> Iterator[CollectedJob]:
    """Collect records through registered or explicitly allowed job collectors.

    Edge ids of not-yet-stored outputs are content ids; ``--into`` rewrites
    them to the store-minted ids.

    The fallback reads the collector from the job's installed workflow package
    in the workspace store, verified against the tree digest the job ran with. Per-job collector, load, and assembly failures degrade that job
    and do not stop the sweep unless *fail_fast* is set. Records are consumed in
    bounded windows; executable collectors run once per matching collector in
    each window, and yielded results retain scan order.

    :param workspace: Read jobs from this workspace.
    :param states: Select the stopped states to report.
    :param placement: Restrict results to this placement and its descendants.
    :param allow_job_collector: Permit digest-verified collectors from the
        job's installed workflow package in the workspace store.
    :param on_skipped: Receive the job key of every selected job dropped for an
        unreadable ``job.json``, forwarded to :func:`job_records`.
    :param fail_fast: Use single-job windows and raise the first per-job
        collection failure instead of yielding its degraded result.
    :param batch_size: Limit records retained and executable requests grouped at
        once; must be a positive integer.
    :param jobs: Collect only these jobs and their descendants, selected as
        :func:`job_records` selects them.
    :param steps: Collect only the jobs at one of these steps, as
        :func:`job_records` selects them.
    :param force: Collect unlocked jobs (debug mode) too, each job collector of one
        unverified from its runner copy when it has one; without it they degrade.
    :param skip: Called with each selected record before anything runs for it;
        a record it returns true for is not collected and not yielded (no
        collector runs). It may count the records it skips, as ``httk collect
        --into`` does for the jobs a store already holds.
    :yields: Framework-assembled collected jobs, including degraded jobs.
    :raises ValueError: If ``batch_size`` is invalid, or
        *fail_fast* observes a per-job collection failure.
    """

    from .provenance import _record_definition_uri, run_record

    batch_size = _validate_batch_size(batch_size)
    # Fail-fast must not execute later collectors after observing a failed job.
    if fail_fast:
        batch_size = 1
    records = job_records(workspace, states=states, placement=placement, on_skipped=on_skipped, jobs=jobs, steps=steps)
    if skip is not None:
        records = (record for record in records if not skip(record))
    url_prefix = f"data/{_workspace_name(workspace)}"

    def assemble(
        identity: str, record: JobRecord, provider: object | None, run: httk.core.Run, raw: object
    ) -> CollectedJob:
        outputs, inputs = (raw.outputs, raw.inputs) if isinstance(raw, Collected) else (raw, {})
        if not isinstance(outputs, Mapping) or not isinstance(inputs, Mapping):
            raise ValueError("collector must return a mapping of output roles or a Collected")
        outputs, inputs = cast(Mapping[str, object], outputs), cast(Mapping[str, object], inputs)
        staged = _staged_inputs(record, run, inputs)
        collected = _assemble_collected(
            identity, record, provider, run, outputs, inputs=inputs, staged=staged, url_prefix=url_prefix
        )
        return replace(collected, relocations=_relocations(record, url_prefix))

    while window := list(islice(records, batch_size)):
        snapshots: list[Path] = []  # collector trees copied out of job payloads, removed with the window
        try:
            results: list[CollectedJob | None] = [None] * len(window)
            executable_groups: dict[str, list[tuple[int, JobRecord, WorkflowProvider, httk.core.Run]]] = {}

            for index, record in enumerate(window):
                identity = f"{record.workspace_id}:{record.job_id}"
                workflow_id, _name = _producing_workflow(record)
                provider = _registered_provider(record)
                try:
                    run = run_record(record)
                except ValueError as exc:
                    empty_run = _core().Run(
                        workflow_declaration_uri=None,
                        workflow_definition_uri=_record_definition_uri(record),
                        inputs=(),
                        artifacts=(),
                        outputs=(),
                        source_id=identity,
                        last_modified=None,
                    )
                    results[index] = _degraded_job(
                        record,
                        provider,
                        empty_run,
                        f"{identity}: provenance declaration is unusable: {exc}; "
                        f"inspect {record.payload}/.httk-job/declarations/provenance.json",
                    )
                    continue
                if not force and record.job.get("unlocked") is not None:
                    results[index] = _degraded_job(record, provider, run, _UNLOCKED_REASON)
                    continue
                fallback = False
                if provider is not None and provider.collector_exec is not None:
                    if provider.directory is None:
                        raise ValueError(f"{identity}: executable collector has no trusted package directory")
                    key = f"{provider.directory.resolve()}:{provider.collector_exec}"
                    executable_groups.setdefault(key, []).append((index, record, provider, run))
                    continue
                try:
                    adapter = _collector(provider.collector if provider is not None else None)
                except ImportError:
                    raise
                except Exception as exc:
                    results[index] = _degraded_job(
                        record, provider, run, f"{identity}: collector resolution failed: {exc}"
                    )
                    continue
                if adapter is None:
                    parameters = record.job.get("parameters")
                    language_realization = False
                    language_name: object = None
                    if isinstance(parameters, Mapping):
                        language_realization = parameters.get("workflow_realization") == "language"
                        language_name = parameters.get("workflow_language")
                    package_collect = (
                        language_realization
                        and isinstance(parameters, Mapping)
                        and parameters.get("workflow_collect") == "package"
                    )
                    if provider is None and package_collect:
                        results[index] = _degraded_job(
                            record,
                            provider,
                            run,
                            f"{identity}: workflow package collect hook is unavailable without its registered provider; "
                            "collect while the package is registered",
                        )
                        continue
                    if provider is None and language_realization and isinstance(language_name, str):
                        try:
                            lang = compat.language(language_name)
                            if not lang.has_default_collector:
                                results[index] = _degraded_job(
                                    record,
                                    provider,
                                    run,
                                    f"{identity}: workflow format {language_name!r} has no default collector; "
                                    "its package declares [workflow.collect]",
                                )
                                continue
                            adapter = lang.collect
                        except ImportError:
                            raise
                        except Exception as exc:
                            results[index] = _degraded_job(
                                record,
                                provider,
                                run,
                                f"{identity}: workflow format {language_name!r} collector unavailable: {exc}",
                            )
                            continue
                if (
                    adapter is None
                    and provider is not None
                    and not allow_job_collector
                    and _nothing_to_collect(record, provider)
                ):
                    # A workflow without a collector or declared outputs completes
                    # collection with its run as the only product. With the pinned
                    # fallback enabled, the job's own pinned tree decides instead. Its staged files are its inputs.
                    results[index] = replace(assemble(identity, record, provider, run, {}), run_only=True)
                    continue
                if adapter is None:
                    if not allow_job_collector:
                        reason = (
                            f"no provider for workflow {workflow_id!r}; pass allow_job_collector=True to use the "
                            "job's installed workflow package"
                            if provider is None
                            else f"no collector registered for workflow {workflow_id!r}; pass "
                            "allow_job_collector=True to use the job's installed workflow package"
                        )
                        results[index] = _degraded_job(record, provider, run, reason)
                        continue
                    adapter, fallback_provider, fallback_reason = _job_collector(
                        workspace, record, workflow_id, snapshots
                    )
                    if fallback_provider is not None and fallback_provider.collector_exec is not None:
                        if fallback_provider.directory is None:
                            raise ValueError(f"{identity}: executable collector has no trusted package directory")
                        key = f"{fallback_provider.directory.resolve()}:{fallback_provider.collector_exec}"
                        executable_groups.setdefault(key, []).append((index, record, fallback_provider, run))
                        continue
                    # The verified installed tree decides; a refused one leaves it to the registered provider.
                    deciding = fallback_provider or provider
                    if adapter is None and deciding is not None and _nothing_to_collect(record, deciding):
                        results[index] = replace(assemble(identity, record, deciding, run, {}), run_only=True)
                        continue
                    if adapter is None or fallback_provider is None:
                        results[index] = _degraded_job(
                            record, fallback_provider or provider, run, fallback_reason or "job collector unavailable"
                        )
                        continue
                    provider = fallback_provider
                    fallback = True
                try:
                    results[index] = assemble(identity, record, provider, run, adapter(record))
                except (ImportError, _CollectEnvironmentError):
                    raise
                except Exception as exc:
                    from .packages import _PinnedTreeError

                    if fallback and isinstance(exc, _PinnedTreeError):
                        results[index] = _degraded_job(record, provider, run, f"pinned runner tree was modified: {exc}")
                    elif isinstance(exc, compat.LanguageOutputsMissingError):
                        results[index] = _degraded_job(record, provider, run, str(exc))
                    else:
                        results[index] = _degraded_job(record, provider, run, f"{identity}: collector failed: {exc}")

            for entries in executable_groups.values():
                group_records = [entry[1] for entry in entries]
                provider = entries[0][2]
                assert provider.directory is not None
                resolved, failures, exit_status = _run_executable_collector(
                    group_records, provider, provider.directory.resolve()
                )
                for local_index, (index, record, group_provider, run) in enumerate(entries):
                    identity = f"{record.workspace_id}:{record.job_id}"
                    failure_reason = failures.get(local_index)
                    if failure_reason is not None:
                        built = _degraded_job(record, group_provider, run, failure_reason)
                    else:
                        try:
                            built = assemble(identity, record, group_provider, run, resolved[local_index])
                        except (ImportError, _CollectEnvironmentError):
                            raise
                        except Exception as exc:
                            built = _degraded_job(
                                record, group_provider, run, f"{identity}: executable collector output failed: {exc}"
                            )
                    results[index] = built if exit_status is None else replace(built, collector_exit_status=exit_status)
        finally:
            _remove_snapshots(snapshots)

        for result in results:
            assert result is not None
            if fail_fast and result.missing_collector is not None:
                raise ValueError(result.missing_collector)
            child_runs = _child_runs(result.record)
            yield replace(result, child_runs=child_runs) if child_runs else result

"""Store collected jobs into a file-backed SQLite store.

:func:`store_collected` is the storage counterpart of
:func:`~httk.workflow.collecting.collect` and
:func:`~httk.workflow.calculations.collect_tree`: it saves each collected job's
entries, its run and its product links, rewriting the content ids the
collectors produced into the ids the store mints (or an id ledger allocates).
:func:`store_postprocess` is the counterpart of
:func:`~httk.workflow.postprocessing.collect_postprocess`: it stores each
postprocess execution as its own run, fed by the stored run of its job.
"""

import contextlib
import importlib
import json
import logging
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import fields, is_dataclass, replace
from datetime import datetime
from pathlib import Path
from typing import Any, cast

from httk.core import DataRecord, FileRecord, ReferenceRecord, Run, RunEdge, standard_links
from httk.core.project.sealing import SealKey
from httk.core.storage import content_id, project_storage_record, resolve_storage_record
from httk.core.storage.identity import CANONICAL_SOURCE_ATTRIBUTE

from .collecting import CollectedJob, JobRecord, StructureInput
from .id_keys import UnstableIdentityError, ledger_key
from .postprocessing import CollectedPostprocess

__all__ = ["store_collected", "store_postprocess"]

_LOGGER = logging.getLogger(__name__)
_CONTENT_ID_RE = re.compile(r"[0-9a-f]{64}\Z")
#: The pinned order of the core records of the ``records`` family, as registry
#: names: the generic ``DataRecord`` first, then the typed core records. A record's
#: position in its family decides the numbers of the ids the store mints, so this
#: order is fixed when a store is created, and every core record is declared then.
#: Other registered records of the family follow in name order. A later additive
#: upgrade may only append to this order, never insert or reorder.
_CORE_RECORDS_ORDER = ("core-data-record", "core-total-energy", "core-average-total-energy")
_REBUILD_KEEP = (
    "delete {target} and collect again, keeping the id ledger beside it, so record and run ids are preserved."
)
_PREDATES_TYPED = "{target} predates typed records: its values are stored as generic DataRecord rows. Rebuild it: " + (
    _REBUILD_KEEP
)
_RUN_TIMING = ("name", "started_at", "finished_at")
_RUN_PREDATES_TIMING = (
    "run stored before run names and times existed; rebuild the store from the workspace "
    "(collect into a new file) to name and time it"
)
_REBUILD_TYPED = (
    "{target} holds generic DataRecord rows of definitions that are now stored as typed records ({ids}); "
    "rebuild it: " + _REBUILD_KEEP
)


_RUN_TIMES = ("started_at", "finished_at", "last_modified")
_FINISHED_AGAIN = (
    "run metadata changed since it was stored: the job finished again with results identical to the stored ones; "
    "only its run times differ ({times}). Pass --skip-identical (skip_identical=True) to keep the stored run"
)


def _changed_run_times(stored: Run, new: Run) -> str:
    """Describe how the times of two equal-content runs differ, when the times are all that differs, else ``""``.

    A stored run without a name or times predates them; that is another case (see ``_RUN_PREDATES_TIMING``).
    """

    if (
        stored.name != new.name
        or all(getattr(stored, name, None) is None for name in _RUN_TIMING)
        # A missing new time (an unreadable run log) is not a job that finished again.
        or any(getattr(new, name) is None for name in _RUN_TIMES)
    ):
        return ""
    return ", ".join(
        f"stored {name} {getattr(stored, name)}, now {getattr(new, name)}"
        for name in _RUN_TIMES
        if getattr(stored, name) != getattr(new, name)
    )


def _edge_counts(run: Run) -> dict[str, int]:
    return {side: len(getattr(run, side)) for side in ("inputs", "artifacts", "outputs")}


def _stored_entry_id(store: Any, entry_type: str, entry_id: str) -> str | None:
    """Resolve a stored public id or content-id through the destination store."""

    family = next(
        (candidate for candidate in store.entry_records if getattr(candidate, "type", None) == entry_type),
        None,
    )
    if family is None:
        return None

    # ``fetch_entry`` is content-id based.  Public ids are queried through the
    # backing records instead, so an already stored entry id is preserved as-is
    # rather than being mistaken for a content id.
    for record_type in store.entry_records[family]:
        searcher = store.searcher()
        variable = searcher.variable(record_type)
        searcher.add(variable.id == entry_id)
        row = searcher.results(entry=variable).first()
        if row is None:
            continue
        fetched = row.entry
        if isinstance(getattr(fetched, "id", None), str):
            return entry_id

    fetched = store.fetch_entry(family, entry_id, eager=True)
    fetched_id = getattr(fetched, "id", None)
    return fetched_id if isinstance(fetched_id, str) else None


def _resolve_entry_id(store: Any, remap: dict[str, str], entry_type: str, entry_id: str) -> str:
    replacement = remap.get(entry_id)
    if replacement is not None:
        return replacement
    resolved = _stored_entry_id(store, entry_type, entry_id)
    if resolved is not None:
        return resolved
    if _CONTENT_ID_RE.fullmatch(entry_id) is not None:
        raise ValueError(f"unresolved provenance reference {entry_type}/{entry_id}")
    # Provenance edges may intentionally point outside this store.  Preserve
    # those loose served-entry references instead of requiring a local row.
    return entry_id


def _rewrite_product_of(value: Any, store: Any, remap: dict[str, str]) -> Any:
    """Rewrite a data record's ``product_of`` edges to ids minted by the destination store."""
    edges = tuple(
        RunEdge(edge.label, edge.entry_type, _resolve_entry_id(store, remap, edge.entry_type, edge.entry_id))
        for edge in value.product_of
    )
    return value if edges == tuple(value.product_of) else replace(value, product_of=edges)


def _rewrite_run_edges(run: Run, store: Any, remap: dict[str, str]) -> Run:
    """Rewrite content-id references to ids minted by the destination store."""

    def _rewrite_edges(source_edges: tuple[RunEdge, ...]) -> tuple[RunEdge, ...]:
        rewritten: list[RunEdge] = []
        for edge in source_edges:
            rewritten.append(
                RunEdge(edge.label, edge.entry_type, _resolve_entry_id(store, remap, edge.entry_type, edge.entry_id))
            )
        return tuple(rewritten)

    return replace(
        run,
        inputs=_rewrite_edges(run.inputs),
        artifacts=_rewrite_edges(run.artifacts),
        outputs=_rewrite_edges(run.outputs),
    )


def _children_first(items: Sequence[CollectedJob]) -> list[int]:
    """Order a sweep so every job comes after the children it spawned in it."""

    by_source = {item.run.source_id: index for index, item in enumerate(items) if item.run.source_id is not None}
    ordered: list[int] = []
    placed: set[int] = set()

    def place(index: int, visiting: set[int]) -> None:
        if index in placed or index in visiting:
            return
        visiting.add(index)
        for _label, source in items[index].child_runs:
            child = by_source.get(source)
            if child is not None:
                place(child, visiting)
        placed.add(index)
        ordered.append(index)

    for index in range(len(items)):
        place(index, set())
    return ordered


def _latest_stored_run(store: Any, source_id: str) -> Run | None:
    """Return the latest stored revision of the run of one job, by its source id."""

    family = next((candidate for candidate in store.entry_records if getattr(candidate, "type", None) == "runs"), None)
    if family is None:
        return None
    for record_type in store.entry_records[family]:
        searcher = store.searcher(only_latest=True)
        variable = searcher.variable(record_type)
        searcher.add(variable.source_id == source_id)
        row = searcher.results(entry=variable).first()
        if row is not None and isinstance(getattr(row.entry, "id", None), str):
            return cast(Run, row.entry)
    return None


def _stored_runs(path: str | Path) -> dict[str, datetime | None]:
    """Return ``source_id -> finished_at`` of the latest revision of every run stored at *path*.

    A missing file, or a store without runs, yields ``{}``. Nothing is created
    or upgraded. A store that cannot be opened in its persisted layout also
    yields ``{}``, so the storing call that follows reports the actual problem.
    Without *httk-store*, an existing file is refused with the ``ValueError`` storing raises.
    """

    target = Path(path).expanduser()
    if not target.is_file():
        return {}
    _require_store()
    from httk.store import SqliteStore  # pyright: ignore[reportMissingImports]

    try:
        store = SqliteStore(target)
    except Exception:
        return {}
    stored: dict[str, datetime | None] = {}
    with store:
        family = next((family for family in store.entry_records if getattr(family, "type", None) == "runs"), None)
        for record_type in () if family is None else store.entry_records[family]:
            searcher = store.searcher(only_latest=True)
            variable = searcher.variable(record_type)
            for row in searcher.results(source_id=variable.source_id, finished_at=variable.finished_at):
                if isinstance(row.source_id, str):
                    stored[row.source_id] = row.finished_at
    return stored


def _with_child_runs(
    run: Run,
    item: CollectedJob,
    store: Any,
    run_ids_by_source: Mapping[str, str],
    stored_cache: dict[str, str | None],
) -> Run:
    """Add a ``has_artifact`` edge from *run* to the run of each child *item* spawned.

    A child counts when its run was stored earlier in this sweep, or else by an
    earlier one, also when it is part of this sweep but was not stored now
    (degraded, skipped, or failed): the edge names the child run's entry id,
    which all its revisions share, so a failed child store never drops the
    edge. A child never stored is left out. The spawn label names
    the edge, or the child's run source id when the label would repeat one
    already on the artifact side.
    """

    if not item.child_runs:
        return run
    labels = {edge.label for edge in run.artifacts}
    edges = list(run.artifacts)
    for label, source in item.child_runs:
        child_run = run_ids_by_source.get(source)
        if child_run is None:
            if source not in stored_cache:
                stored = _latest_stored_run(store, source)
                stored_cache[source] = None if stored is None else stored.id
            child_run = stored_cache[source]
        if child_run is None:
            continue
        name = label if label not in labels else source
        if name in labels:
            continue
        labels.add(name)
        edges.append(RunEdge(name, "runs", child_run))
    return replace(run, artifacts=tuple(edges))


def _collected_mapping(item: CollectedJob) -> dict[str, object]:
    outputs = item.outputs

    def _output_id(value: object) -> str:
        entry_id = getattr(value, "id", None)
        if isinstance(entry_id, str):
            return entry_id
        try:
            return content_id(value)
        except (TypeError, ValueError):
            return ""

    mapping: dict[str, object] = {
        "format": "httk-workflow-collected",
        "format_version": 2,
        "job_id": item.record.job_id,
        "job_key": item.record.job_key,
        "workflow": item.workflow_id,
        "outputs": {
            role: {"type": getattr(value, "type", ""), "id": _output_id(value)} for role, value in outputs.items()
        },
        "unfulfilled": list(item.unfulfilled),
        "missing_collector": item.missing_collector,
        "run": {
            "workflow_declaration_uri": item.run.workflow_declaration_uri,
            "workflow_definition_uri": item.run.workflow_definition_uri,
            "edges": _edge_counts(item.run),
        },
        "products": [
            {
                "source_type": product.source_type,
                "source_id": product.source_id,
                "target_type": product.target_type,
                "target_id": product.target_id,
                "label": product.label,
                "workflow_declaration_uri": product.workflow_declaration_uri,
            }
            for product in item.products
        ],
    }
    if item.products_unlinked:
        mapping["products_unlinked"] = list(item.products_unlinked)
    if item.collector_exit_status is not None:
        mapping["collector_exit_status"] = item.collector_exit_status
    if item.identity_stable is not None:
        mapping["identity_stable"] = item.identity_stable
    if item.run_only:
        mapping["run_only"] = True
    if item.record.job.get("unlocked") is not None:
        mapping["unlocked"] = True
    if item.references:
        mapping["references"] = sorted(item.references)
    if item.child_runs:
        mapping["children"] = [{"label": label, "run_source_id": source} for label, source in item.child_runs]
    # A recognized calculation's stand-in record is coordinated by its collector
    # (``workspace_id`` is the collector's name, which is also its workflow); name
    # its directory, relative to the swept root, since its id is only a digest.
    if (
        item.identity_stable is True
        and item.record.workspace_id == item.workflow_id
        and item.record.workdir_path is not None
    ):
        mapping["directory"] = item.record.workdir_path.as_posix()
    return mapping


def _entry_family_name(entry_type: str) -> tuple[str | None, list[BaseException]]:
    """Name the registered entry family of *entry_type*, with the import failures met looking for it."""

    from httk.core.register import known_entry_families, resolve_entry_family

    import_failures: list[BaseException] = []
    for candidate in known_entry_families():
        try:
            family = resolve_entry_family(candidate)
        except (ImportError, ModuleNotFoundError) as exc:
            import_failures.append(exc)
            continue
        if getattr(family, "type", None) == entry_type:
            return candidate, import_failures
    return None, import_failures


def _record_selection(entry_records: Mapping[str, Sequence[str]]) -> dict[str, tuple[str, ...]]:
    """Validate a per-entry-type record selection into each type's record registry names, in order.

    :param entry_records: Map entry types to registered record names.
    :return: Map each entry type to its selected record registry names.
    :raises ValueError: If an entry type or record is unknown, a record is not of
        its type's family, or a type selects no record or one record twice.
    """

    from httk.core.register import known_entry_records, resolve_entry_record

    selection: dict[str, tuple[str, ...]] = {}
    for entry_type, records in entry_records.items():
        family_name, import_failures = _entry_family_name(entry_type)
        if family_name is None:
            detail = f" ({import_failures[-1]})" if import_failures else ""
            raise ValueError(f"cannot select records for unknown entry type {entry_type!r}{detail}")
        if isinstance(records, str) or not records:
            raise ValueError(f"select a non-empty sequence of records for entry type {entry_type!r}")
        family_records = known_entry_records(family_name)
        names: list[str] = []
        for name in records:
            # A non-name (a record class) is never in the registry, so it is refused here as unknown.
            if name not in family_records:
                problem = (
                    f"unknown record {name!r}"
                    if name not in known_entry_records()
                    else f"record {name!r} is not of entry type {entry_type!r}"
                )
                raise ValueError(f"{problem}; entry type {entry_type!r} has: {', '.join(family_records)}")
            try:
                resolve_entry_record(name)
            except (ImportError, TypeError, ValueError) as exc:
                raise ValueError(f"record {name!r} cannot be resolved: {exc}") from exc
            if name in names:
                raise ValueError(f"record {name!r} is selected twice for entry type {entry_type!r}")
            names.append(name)
        selection[entry_type] = tuple(names)
    return selection


def _storage_layout(
    items: list[CollectedJob],
    persisted: Mapping[str, Sequence[str]] | None = None,
    extra_types: Sequence[str] = (),
    selected: Mapping[str, Sequence[str]] | None = None,
) -> tuple[dict[type, tuple[type, ...]], dict[int, str]]:
    """Resolve the lazy core entry registry for the values this sweep stores.

    A family an existing store already declares keeps its *persisted* record
    order, with newly registered records appended after it, because a record's
    position is part of the store's id numbering and a reorder is never an
    additive upgrade. A new family (and a new store) uses the pinned core order
    for ``records`` and name order otherwise. *extra_types* names the entry
    types needed beyond ``records``, ``runs`` and those of *items*. An entry
    type in *selected* (validated by :func:`_record_selection`) is declared even
    when no item stores it, with only the record names given for it, appended
    after any persisted ones.
    """

    from httk.core.register import known_entry_records, resolve_entry_family, resolve_entry_record

    required_types = {"records", "runs", *extra_types, *(selected or ())}
    selected_records = (
        None
        if selected is None or "structures" not in selected
        else tuple(resolve_entry_record(name) for name in selected["structures"])
    )
    failures: dict[int, str] = {}
    for index, item in enumerate(items):
        if item.references:
            required_types.add("references")
        for value in (*item.outputs.values(), *item.inputs.values()):
            entry_type = getattr(value, "type", None)
            if not isinstance(entry_type, str):
                failures[index] = "cannot store an output without a string entry type"
                continue
            required_types.add(entry_type)
            if isinstance(value, StructureInput) and _embeddable(value, selected_records):
                # The import record's original file is a FileRecord, so the store declares the
                # files family now: rows stored before the family exists could never join it.
                required_types.update(("imports", "files"))
        for edge in (*item.run.inputs, *item.run.artifacts, *item.run.outputs):
            required_types.add(edge.entry_type)
        for value in item.outputs.values():
            for edge in getattr(value, "product_of", ()):
                required_types.add(edge.entry_type)
        for product in item.products:
            required_types.add(product.source_type)
            required_types.add(product.target_type)

    required_families: set[str] = set()
    for entry_type in required_types:
        family_name, import_failures = _entry_family_name(entry_type)
        if family_name is None:
            detail = f": {import_failures[-1]}" if import_failures else ""
            message = f"cannot store entry type {entry_type!r}: no registered entry family{detail}"
            for index, item in enumerate(items):
                if any(
                    getattr(value, "type", None) == entry_type
                    for value in (*item.outputs.values(), *item.inputs.values())
                ):
                    failures[index] = message
            continue

        required_families.add(family_name)

    configurations: dict[str, tuple[type, tuple[type, ...]]] = {}
    for family_name in required_families | set(persisted or ()):
        try:
            family = resolve_entry_family(family_name)
        except (ImportError, ModuleNotFoundError, TypeError, ValueError):
            if family_name in (persisted or {}):
                raise
            continue
        names = known_entry_records(family_name)
        chosen = (selected or {}).get(str(getattr(family, "type", "")))
        if chosen is not None:
            names = list(chosen)
        elif family_name == "records":
            names = [name for name in _CORE_RECORDS_ORDER if name in names] + [
                name for name in names if name not in _CORE_RECORDS_ORDER
            ]
        stored = [] if persisted is None else list(persisted.get(family_name, ()))
        names = [*stored, *(name for name in names if name not in stored)]
        try:
            records = tuple(resolve_entry_record(name) for name in names)
        except (ImportError, ModuleNotFoundError, TypeError, ValueError) as exc:
            if family_name in (persisted or {}):
                raise
            entry_type = str(getattr(family, "type", ""))
            message = f"cannot store entry type {entry_type!r}: {exc}"
            for index, item in enumerate(items):
                if any(
                    getattr(value, "type", None) == entry_type
                    for value in (*item.outputs.values(), *item.inputs.values())
                ):
                    failures[index] = message
            continue
        configurations[family_name] = (family, records)

    layout: dict[type, tuple[type, ...]] = {}
    for family, records in configurations.values():
        layout[family] = records
    return layout, failures


def _typed_record_classes(records: Sequence[type]) -> dict[str, type]:
    """Map each property IRI a typed record of the ``records`` family carries to that class.

    A typed record is mapped by its core spec's definition IRI (it may also serve a
    normalization count such as ``_httk_natoms``); any other record must declare exactly
    one property in ``__httk_property_definitions__``. Both need a ``from_data_record``
    classmethod to be mapped; a class without them is skipped with a warning. Derived (statistics) kinds of
    :class:`httk.core.TypedRecord` are skipped silently: they are keyed by an ad-hoc
    served IRI no generic record carries and are built with ``from_value`` only. This
    is the one place workflow reads the core typed-record spec
    (``__httk_typed_record__``).
    """

    typed: dict[str, type] = {}
    for record in records:
        definitions = getattr(record, "__httk_property_definitions__", None)
        if record is DataRecord or not definitions:
            continue
        spec = getattr(record, "__httk_typed_record__", None)
        if getattr(spec, "derivation", None) is not None:
            continue
        if not callable(getattr(record, "from_data_record", None)) or (spec is None and len(definitions) != 1):
            # Its values would silently stay generic and unserved; the class owner must fix it.
            _LOGGER.warning(
                "typed record %s is not used for collected values: it needs a from_data_record classmethod "
                "and exactly one property definition",
                record.__qualname__,
                extra={"context": "workflow"},
            )
            continue
        definition_id = spec.definition_id if spec is not None else next(iter(definitions.values())).definition_id
        typed.setdefault(definition_id, record)
    return typed


def _typed(value: object, typed: Mapping[str, type]) -> object:
    """Return a generic data record as the typed record class carrying its definition, if any."""

    if isinstance(value, DataRecord) and value.definition_id in typed:
        return cast(Any, typed[value.definition_id]).from_data_record(value)
    return value


#: The explicit conversions collection applies to a value of a selected entry type
#: whose storage record is not selected, keyed by the first selected record's
#: registry name: the value class whose constructor builds that record's value.
#: A record not keyed here is built through its own canonical-source projection instead.
_CONVERSIONS = {
    "atomistic-numeric-unitcell-structure": ("httk.atomistic", "NumericUnitcellStructure"),
    "atomistic-unitcell-structure": ("httk.atomistic", "UnitcellStructureView"),
}


def _selected(value: object, selection: Mapping[str, Sequence[str]], typed: Mapping[str, type]) -> object:
    """Return *value* as a value its entry type's record *selection* stores, converting it when needed.

    A value of an unselected entry type is returned as is. A value whose storage
    record (after :func:`_typed`) is selected is unchanged; any other is converted
    by :data:`_CONVERSIONS` for the first selected record, a lossy conversion the
    selection asked for, or else, when the value is an instance of that record's
    ``__httk_canonical_source__``, built from the record's ``__httk_project__``. A
    :class:`~httk.workflow.collecting.StructureInput` has its main converted and
    its alternative, unless already a selected record, rebuilt as the converted
    main's record (the main itself when that is already a selected record) with
    the staged file carried over as its ``source_file``.

    :param value: The collected value.
    :param selection: The validated selection of :func:`_record_selection`.
    :param typed: The typed records of the ``records`` family, by property definition.
    :return: The value to store.
    :raises ValueError: If no conversion to the first selected record is defined,
        the conversion refuses the value, or a staged structure input's record
        cannot carry its file.
    :raises TypeError: If the value is not storable.
    """

    entry_type = getattr(value, "type", None)
    names = selection.get(entry_type) if isinstance(entry_type, str) else None
    if names is None:
        return value
    from httk.core.register import resolve_entry_record

    allowed = tuple(resolve_entry_record(name) for name in names)
    if isinstance(value, StructureInput):
        main = _selected(value.main, selection, typed)
        alternative = value.alternative
        if type(alternative) not in allowed:
            base: Any
            if type(main) in allowed:
                base = main
            else:
                record = resolve_storage_record(main)
                from_structure = getattr(record, "from_structure", None)
                if from_structure is None:
                    raise ValueError(f"no file-recording alternative of {record.__name__} is defined")
                base = from_structure(main)
            if "source_file" not in {item.name for item in fields(base)}:
                raise ValueError(
                    f"{type(base).__name__} declares no source_file field to record a staged structure input"
                )
            alternative = replace(base, source_file=alternative.source_file)
        return replace(value, main=main, alternative=alternative)
    value = _typed(value, typed)
    if resolve_storage_record(value) in allowed:
        return value
    conversion = _CONVERSIONS.get(names[0])
    if conversion is not None:
        module, name = conversion
        try:
            return getattr(importlib.import_module(module), name)(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"cannot convert to {names[0]}: {exc}") from exc
    record = allowed[0]
    source = getattr(record, CANONICAL_SOURCE_ATTRIBUTE, None)
    if not (isinstance(source, type) and isinstance(value, source)):
        raise ValueError(f"no conversion to {names[0]} is defined")
    try:
        return record(**project_storage_record(record, value))
    except Exception as exc:
        # The projection is foreign user code: any failure fails this job, never the sweep.
        raise ValueError(f"cannot convert to {names[0]}: {exc}") from exc


def _import(imported: Any, alternative: Any) -> Any:
    """Return *imported* importing the stored *alternative* without its file, or ``None`` when it cannot embed it."""

    try:
        return replace(imported, structure=replace(alternative, source_file=None))
    except (TypeError, ValueError):
        return None


def _embeddable(value: StructureInput, selected: Sequence[type] | None) -> bool:
    """Report whether the import of a staged structure input is stored, so the store needs the ``imports`` family.

    A *selected* record selection of ``structures`` keeps the input's alternative only when its record is selected
    (:func:`_selected`); otherwise the alternative is rebuilt as a selected record, which the import cannot embed.
    """

    if value.imported is None or (selected is not None and type(value.alternative) not in selected):
        return False
    return _import(value.imported, value.alternative) is not None


def _save_import(store: Any, item: CollectedJob, role: str, imported: Any, alternative: Any) -> list[str]:
    """Store the import record of a staged structure input's original file and return its entry id, if stored.

    The structure is the stored *alternative* without its file, which is the input's main entry when it was stored
    as that record; an alternative of a record selection the import record cannot embed records no import.
    """

    record = _import(imported, alternative)
    if record is None:
        _LOGGER.warning(
            "%s: the import of input %r is not recorded: the stored %s cannot be embedded in it",
            item.record.job_key,
            role,
            type(alternative).__name__,
            extra={"context": "workflow"},
        )
        return []
    return [str(store.fetch(type(record), store.save(record)).id)]


def _persisted_record_order(path: Path) -> dict[str, tuple[str, ...]] | None:
    """Return each family's persisted record order of an existing store, or ``None``.

    It reads the stored ``entry_declaration`` through httk-store's
    ``read_store_metadata`` without opening the store, so it also works on a store
    whose declaration upgrade was interrupted. A missing store, or one without a
    readable declaration, yields ``None``.
    """

    if not path.is_file():
        return None
    from httk.store.backend.sql import Backend  # pyright: ignore[reportMissingImports]
    from httk.store.backend.sql.layout import read_store_metadata  # pyright: ignore[reportMissingImports]

    with Backend.sqlite(path) as database, database.engine.connect() as connection:
        metadata = read_store_metadata(connection)
    try:
        families = json.loads(cast(Any, metadata)["entry_declaration"])["families"]
        return {family["family"]: tuple(record["record"] for record in family["records"]) for family in families}
    except (KeyError, TypeError, ValueError):
        return None


def _predates_typed_records(diff: object) -> bool:
    """Report whether a layout refusal is a ``records`` family declared before typed records existed.

    That is a stored ``records`` family without ``core-total-energy``, the first typed
    record: its generic total energies cannot move to the typed backing under their
    ids. A store that has it and only lacks records appended later is not this case.
    """

    try:
        stored = json.loads(cast(Any, diff)["declaration"]["entry_declaration"]["expected"])
        families = {family["family"]: family for family in stored["families"]}
        names = {record["record"] for record in families["records"]["records"]}
    except (KeyError, TypeError, ValueError):
        return False
    return "core-total-energy" not in names


def _layout_additions(diff: object) -> str | None:
    """Name the record kinds an additive declaration change appends, from the refusal diff."""

    try:
        entry = cast(Any, diff)["declaration"]["entry_declaration"]
        stored = {
            family["family"]: [record["record"] for record in family["records"]]
            for family in json.loads(entry["expected"])["families"]
        }
        target = {
            family["family"]: [record["record"] for record in family["records"]]
            for family in json.loads(entry["actual"])["families"]
        }
    except (KeyError, TypeError, ValueError):
        return None
    added = [f"{name}/{record}" for name, records in target.items() for record in records[len(stored.get(name, ())) :]]
    return "new record kinds: " + ", ".join(added) if added else None


def _holds_generic_typed(path: Path, typed: Mapping[str, type]) -> tuple[str, ...]:
    """Return the now-typed definitions an existing store, opened in its persisted layout, holds generic rows of.

    A store that cannot be opened in its persisted layout (an interrupted upgrade)
    is not inspected here; the check after the open covers it.
    """

    from httk.store import SqliteStore  # pyright: ignore[reportMissingImports]

    try:
        current = SqliteStore(path)
    except Exception:
        return ()
    with current:
        return _stored_generic_typed(current, typed)


def _stored_generic_typed(store: Any, typed: Mapping[str, type]) -> tuple[str, ...]:
    """Return the now-typed definitions the store holds generic data records of, sorted; empty when none."""

    if not typed or not any(DataRecord in records for records in store.entry_records.values()):
        return ()
    searcher = store.searcher()
    variable = searcher.variable(DataRecord)
    searcher.add(variable.definition_id.is_in(*typed))
    return tuple(sorted({row.definition_id for row in searcher.results(definition_id=variable.definition_id)}))


def _latest_stored_entry(store: Any, value: object, entry_id: str) -> Any:
    """Return the latest stored revision of the entry *value* is saved as under *entry_id*, if any."""

    searcher = store.searcher(only_latest=True)
    variable = searcher.variable(resolve_storage_record(value))
    searcher.add(variable.id == entry_id)
    row = searcher.results(entry=variable).first()
    return None if row is None else row.entry


def _id_settable(value: object) -> bool:
    """Report whether an output value can be handed an explicit entry id.

    Only a dataclass carrying its own ``id`` field — a record like ``DataRecord``
    or ``Run`` that is its own storage record — can be given a ledger id through
    :func:`dataclasses.replace`. A view over a record whose backing dataclass has
    no ``id`` field (a structure view) cannot, so the store mints its id instead.

    :param value: The collected output value.
    :return: Whether an explicit id can be threaded onto it.
    """

    return is_dataclass(value) and any(field.name == "id" for field in fields(value))


def _sweep_ledger_families(items: list[CollectedJob]) -> list[str]:
    """Return the sorted entry types of the id-settable values a collected sweep stores."""

    values = [
        value
        for item in items
        if item.missing_collector is None
        for value in (*item.outputs.values(), *item.inputs.values(), item.run)
    ]
    return sorted(
        {str(getattr(value, "type", "")) for value in values if getattr(value, "type", None) and _id_settable(value)}
    )


def _require_ledger_signing(id_ledger: Any, keys: Sequence[SealKey]) -> None:
    """Refuse, before the ledger is touched, keys the installed *httk-store* cannot sign id-ledger segments with.

    An *httk-store* that predates version 2 ledger segments (it has no
    ``LEDGER_FORMAT_VERSIONS``) signs Ed25519 only, and would commit a segment
    no key signed; the ledger would then refuse to reopen.

    :param id_ledger: The installed ``httk.store.id_ledger`` module.
    :param keys: The ledger signing keys.
    :raises ValueError: If a key is not Ed25519 and *httk-store* is too old for it.
    """

    if getattr(id_ledger, "LEDGER_FORMAT_VERSIONS", None) is not None:
        return
    from httk.core.crypto import ED25519

    from .seals import signing_key

    algorithms = sorted({signing_key(key).algorithm for _role, key in keys} - {ED25519})
    if algorithms:
        raise ValueError(f"httk-store is too old to sign id ledgers with {', '.join(algorithms)} keys; upgrade it")


def _open_id_ledger(
    ledger_path: str, keys: Sequence[SealKey], id_base: str, id_series: str, families: Sequence[str]
) -> Any:
    """Create or open the sweep's id ledger, deriving its per-family bases.

    Each family gets a distinct base ``<id_base>.<family>`` (the store's
    ``type_in_base`` convention), so ids are ``<id_base>.<family>-<series>-<n>``
    and never collide across families — the ledger enforces id uniqueness
    globally, not per family, so one shared base would brick a second sweep.

    :param ledger_path: Where the ledger database lives.
    :param keys: The signing keys used to seal the ledger.
    :param id_base: The entry-id namespace base minted ids carry.
    :param id_series: The entry-id series minted ids carry.
    :param families: The entry types a newly created ledger gets bases for.
    :return: The open, locked ledger, or ``None`` when nothing in the sweep can
        be allocated through it (no family).
    """

    from httk.store import IdLedger, id_ledger  # pyright: ignore[reportMissingImports]

    if not families:
        _LOGGER.info("no id-settable entries in this sweep; not creating an id ledger at %s", ledger_path)
        return None
    _require_ledger_signing(id_ledger, keys)
    location = Path(ledger_path).expanduser()
    location.parent.mkdir(parents=True, exist_ok=True)
    if location.exists():
        return IdLedger.open(location, keys=keys)
    _LOGGER.warning(
        "creating id ledger %s: entry ids for this store are now allocated through it and stay stable across "
        "rebuilds. Keep this file with the store (commit it alongside it) — deleting it re-mints every id.",
        location,
    )
    bases = {family: f"{id_base}.{family}" for family in families}
    return IdLedger.create(location, bases=bases, series=id_series, keys=keys)


def _stored_ledger_id(store: Any, type_to_family: dict[str, type], entry_type: str, identity: str) -> str | None:
    """Return the public id an entry-type row already stored under one content id.

    This is how a *later* sweep aliases onto content an *earlier* sweep stored in
    the same store (the ledger maps keys, not content, so a brand-new key for
    already-stored content is invisible to it otherwise).

    :param store: The destination store.
    :param type_to_family: Entry type to its registered family class.
    :param entry_type: The value's entry type.
    :param identity: The content id to look up.
    :return: The stored public id, or ``None`` when the content is not present.
    """

    family = type_to_family.get(entry_type)
    if family is None:
        return None
    try:
        existing = store.fetch_entry(family, identity, eager=False)
    except Exception:
        # The content is not stored (the normal miss), or the family is not
        # content-addressable; either way there is no id to alias onto.
        return None
    stored = getattr(existing, "id", None)
    return stored if isinstance(stored, str) else None


def _ledger_entry_id(
    ledger: Any,
    store: Any,
    type_to_family: dict[str, type],
    item: CollectedJob | JobRecord,
    role: str | None,
    value: object,
    original_id: object,
    content_to_ledger: dict[str, str],
    warned_unstable: set[str],
    shared_ids: set[str],
) -> str | None:
    """Return the ledger id to save an output under, or ``None`` to let the store mint.

    An output already carrying a real (non-content) public id is never
    overwritten; a value that cannot carry an explicit id is minted by the store;
    an unstable-identity job warns once and is minted; content already allocated
    a ledger id this sweep is aliased onto that id, and anything else mints a
    fresh id keyed by the job coordinate.

    :param ledger: The open id ledger.
    :param store: The destination store, consulted for already-stored content.
    :param type_to_family: Entry type to its registered family class.
    :param item: The collected job the output belongs to, or its record.
    :param role: The declared output role, or ``None`` for the job's run.
    :param value: The output value.
    :param original_id: The value's own ``id`` before storing, if any.
    :param content_to_ledger: The sweep's content-id to ledger-id map, updated in place.
    :param warned_unstable: Job coordinates already warned about, updated in place.
    :param shared_ids: Ids more than one key resolves to (alias targets), updated in
        place when this call aliases a key onto an id.
    :return: The ledger id to inject, or ``None`` to fall back to store minting.
    """

    from httk.store import IdLedgerError  # pyright: ignore[reportMissingImports]

    if isinstance(original_id, str) and _CONTENT_ID_RE.fullmatch(original_id) is None:
        # The value already carries a user-assigned id (conforming or not); never
        # overwrite it.  Only a content-id-shaped placeholder (64 lowercase hex)
        # is treated as "no id yet" and gets allocated one here.
        # ponytail: a user id that is itself exactly 64 lowercase hex is misread as a content id and overwritten; carry an explicit "has real id" flag if that collision must be ruled out.
        return None
    if not _id_settable(value):
        return None
    try:
        key = ledger_key(item, role=role)
    except UnstableIdentityError:
        record = item.record if isinstance(item, CollectedJob) else item
        coordinate = f"{record.workspace_id}:{record.job_id}"
        if coordinate not in warned_unstable:
            warned_unstable.add(coordinate)
            _LOGGER.warning(
                "job %s has an unstable identity (a v1 tree with no manifest); its entry ids are store-minted "
                "and will NOT be stable across rebuilds.",
                coordinate,
            )
        return None
    identity = content_id(value)
    prior = ledger.lookup(key)
    if prior is not None:
        # A later job with identical content must alias onto this id, not mint.
        content_to_ledger.setdefault(identity, prior)
        return prior
    entry_type = str(getattr(value, "type", ""))
    # Alias onto an id this content already holds: allocated earlier this sweep,
    # or stored by an earlier sweep into this same store.  This is the residual
    # dedup case the plan calls out; resolving it here (before the save) aliases
    # cleanly and never writes a bogus assignment the append-only ledger cannot
    # take back.
    allocated = content_to_ledger.get(identity) or _stored_ledger_id(store, type_to_family, entry_type, identity)
    try:
        if allocated is not None:
            ledger.alias(key, allocated)
            content_to_ledger[identity] = allocated
            shared_ids.add(allocated)
            return allocated
        entry_id = ledger.assign(key, entry_type)
    except IdLedgerError as exc:
        if allocated is not None:
            # The content is stored under an id outside the ledger (mixed
            # ledger/no-ledger use of one store); reuse it so the store stays
            # consistent, without a ledger record.
            _LOGGER.warning("reusing store id %s for %s (not ledger-managed): %s", allocated, key, exc)
            shared_ids.add(allocated)
            return allocated
        _LOGGER.warning("id ledger could not allocate for %s: %s; falling back to store minting.", key, exc)
        return None
    content_to_ledger[identity] = entry_id
    return entry_id


def _relocate(store: Any, item: CollectedJob, old_url: str, new_url: str | None, sha256: str) -> None:
    """Re-point the stored ``FileRecord`` of *sha256* from *old_url* to *new_url* (compare-and-swap).

    A *new_url* of ``None`` (the receiving job has not succeeded) leaves the row without a location until the
    receiving job's own collect fills it in. A store that cannot mutate rows in place is left as it is.
    """

    if not getattr(getattr(store, "backend_facts", None), "supports_incremental_save", True):
        return
    files = [
        value
        for value in (*item.outputs.values(), *item.inputs.values())
        if isinstance(value, FileRecord) and value.sha256 == sha256
    ]
    try:
        sid = next((sid for value in files if (sid := store.sid_of(value)) is not None), None)
        if sid is None:
            _LOGGER.debug("%s: no stored file %s to re-point", item.record.job_key, sha256)
            return
        if store.relocate_file(sid, new_url, expected=old_url):
            return
        # Not at the old location: already re-pointed by an earlier sweep (quietly), or by someone else.
        if store.fetch(FileRecord, sid).url != new_url:
            _LOGGER.info(
                "%s: the stored file %s is not at %s; leaving its location as it is",
                item.record.job_key,
                sha256,
                old_url,
            )
    except Exception as exc:
        _LOGGER.warning(
            "%s: could not re-point the stored file %s to %s: %s", item.record.job_key, sha256, new_url, exc
        )


def _require_store() -> None:
    """Refuse storing when *httk-store* or its database dependencies are not installed."""

    try:
        import httk.store.backend.sql  # noqa: F401  # pyright: ignore[reportMissingImports]
        from httk.store import EntryIdScheme, SqliteStore  # noqa: F401  # pyright: ignore[reportMissingImports]
    except ImportError as exc:
        raise ValueError("--into requires httk-store with its database dependencies") from exc


def _open_store(
    stack: contextlib.ExitStack,
    target: Path,
    layout: dict[type, tuple[type, ...]],
    typed: Mapping[str, type],
    requested: Sequence[str],
    *,
    id_base: str,
    id_series: str,
    upgrade: bool,
    validate: bool = False,
) -> Any:
    """Open the SQLite store at *target* in *layout* on *stack*, applying an additive upgrade only when asked.

    :param stack: The exit stack the open store is entered on.
    :param target: The store file.
    :param layout: The entry families and their record order.
    :param typed: The typed records of the ``records`` family, by property definition.
    :param requested: The entry types the caller stores, named in a layout refusal.
    :param id_base: The entry-id namespace base.
    :param id_series: The entry-id campaign series.
    :param upgrade: Apply an additive layout upgrade instead of refusing it.
    :param validate: Open the store with ``validate_records``, so every write runs its records' validators.
    :return: The open store.
    :raises ValueError: If the store's layout is refused, needs an upgrade that
        *upgrade* does not allow, or holds generic rows of now-typed definitions.
    """

    from httk.store import EntryIdScheme, SqliteStore  # pyright: ignore[reportMissingImports]
    from httk.store.backend.sql import StorageLayoutUpgradeRequiredError  # pyright: ignore[reportMissingImports]

    def refusal(exc: Any) -> ValueError:
        """Turn a layout refusal into the collect error its remedy calls for."""
        if exc.remedy == "upgrade":
            additions = _layout_additions(exc.diff) or exc.hint or "an additive layout change"
            return ValueError(
                f"{target} needs an additive layout upgrade ({additions}); rerun with --upgrade "
                "(upgrade=True), keeping a backup of the store first"
            )
        if exc.remedy in ("reopen", "retry"):
            return ValueError(f"{target}: {exc}")
        if _predates_typed_records(exc.diff):
            return ValueError(_PREDATES_TYPED.format(target=target))
        needs = ", ".join(requested) or "no entry types"
        return ValueError(
            f"{target} was created for a different set of entry types than this sweep needs ({needs}); "
            f"its stored layout differs in {json.dumps(exc.diff, sort_keys=True, default=str)}. "
            "Collect into a new store file."
        )

    try:
        store = stack.enter_context(
            SqliteStore(
                target, entry_records=layout, entry_ids=EntryIdScheme(id_base, id_series), validate_records=validate
            )
        )
    except StorageLayoutUpgradeRequiredError as exc:
        if exc.remedy != "upgrade" or not upgrade:
            if exc.remedy == "upgrade" and (ids := _holds_generic_typed(target, typed)):
                raise ValueError(_REBUILD_TYPED.format(target=target, ids=", ".join(ids))) from exc
            raise refusal(exc) from exc
        # Checked before anything is upgraded: generic rows of a definition that is
        # now typed cannot move to the typed backing under their ids, so appending
        # the typed record would leave them stranded. Only a rebuild fixes that.
        if ids := _holds_generic_typed(target, typed):
            raise ValueError(_REBUILD_TYPED.format(target=target, ids=", ".join(ids))) from exc
        try:
            store = stack.enter_context(
                SqliteStore(
                    target,
                    entry_records=layout,
                    entry_ids=EntryIdScheme(id_base, id_series),
                    upgrade=True,
                    validate_records=validate,
                )
            )
        except StorageLayoutUpgradeRequiredError as again:
            raise refusal(again) from again
    if ids := _stored_generic_typed(store, typed):
        raise ValueError(_REBUILD_TYPED.format(target=target, ids=", ".join(ids)))
    return store


def store_collected(
    items: list[CollectedJob],
    path: str,
    *,
    id_base: str,
    id_series: str = "1",
    ledger_path: str | None = None,
    ledger_keys: Sequence[SealKey] = (),
    bare_runs: bool = True,
    upgrade: bool = False,
    entry_records: Mapping[str, Sequence[str]] | None = None,
    validate: bool = False,
    skip_identical: bool = False,
) -> list[dict[str, object]]:
    """Save one bounded collected sweep into a file-backed SQLite store.

    Every job's run is stored, including the run of a job whose workflow has
    nothing to collect (a *bare* run) unless *bare_runs* is off, so parent and
    child jobs alike leave provenance naming their workflow declarations. A
    parent's run gains one ``has_artifact`` edge to the run of each child it
    spawned that is stored in this sweep or already in the store; children are
    stored first so their run ids exist when the parent's run is written.

    The entries a recognized calculation read (the ``inputs`` of
    :class:`~httk.workflow.collecting.CollectedJob`) are stored like its
    outputs, and the run's input edges name their stored ids. A staged
    structure input is read once and stored as the main entry, with that same
    reading plus its staged file as ``source_file`` as the alternative
    ``<main id>~file_<hex>``, which its input edge names.
    Collector outputs arrive carrying content ids; every edge, product link and
    ``product_of`` reference is rewritten to the id the store stored it under.

    With an id ledger, each record and run is keyed by its job coordinate and
    role (:func:`~httk.workflow.ledger_key`), so a store rebuilt from the
    same jobs keeps its ids. A job collected again with changed content is a
    revision: the record or run keeps its id and the store appends a new
    revision to its lineage. Views that cannot carry an explicit id, such as
    structures, are store-minted and deduplicated by content.

    A generic ``DataRecord`` whose property definition a typed record of the
    ``records`` family carries (``TotalEnergyRecord`` for the core total energy)
    is stored as that typed record, so its value is served and filterable; any
    other definition stays a generic record, stored but not served as a value.
    A dataclass entry that is not a registered record of its family is a
    storage error rather than a row in an unserved table.

    The literature references the job's workflow package declares
    (``CollectedJob.references``) are stored as ``references`` entries,
    deduplicated by content, and weak-linked from every stored output entry
    whose record declares the ``references`` link and from the job's run, so
    they serve as ``relationships.references``. An output whose record declares
    no such link is stored uncited, with a warning and its role in
    ``"references_uncited"``.

    By default a new store declares every registered record of each entry
    family the sweep needs, and the ``files`` family, so
    :func:`store_postprocess` can store into it without an upgrade. *entry_records* selects the records of an entry
    type instead: a new store declares exactly those, in the given order, and
    an existing store that lacks one needs *upgrade*. A value of a selected
    type whose storage record is not selected is converted to the first
    selected record, where a conversion is defined
    (``atomistic-numeric-unitcell-structure`` builds a
    ``NumericUnitcellStructure``, lossy by this explicit choice;
    ``atomistic-unitcell-structure`` builds a ``UnitcellStructureView``). A
    value without a conversion, or one the conversion refuses (a structure
    with assemblies as numeric), fails its job with ``"storage_error"``; it is
    never dropped or stored as an unselected record. Run edges and
    ``product_of`` references follow the converted entries. Selecting
    ``records`` keeps generic ``DataRecord`` values only if it lists
    ``core-data-record``.

    Each report is the job's collected summary plus ``"stored"`` (the stored
    entry ids, run id, any reference ids and uncited output roles, or ``None`` when nothing was stored, with
    ``"skipped"`` saying why), ``"storage_error"`` when the job could not be
    stored, and ``"revised"``, which is true when this call replaced an
    existing entry of the job (its run, or one of its records) with a new
    revision.

    A job that finished again with a run identical to its stored one except
    for its times (``started_at``, ``finished_at``, ``last_modified``) is a
    storage error, since stored metadata is never rewritten. With
    *skip_identical* the stored run, and its times, are kept instead: nothing
    is written for the run and the report carries ``"identical": true``.

    :param items: The collected jobs to store.
    :param path: The SQLite store file path.
    :param id_base: The entry-id namespace base.
    :param id_series: The entry-id campaign series.
    :param ledger_path: An id-ledger database to allocate stable ids
        through, or ``None`` to let the store mint ids directly.
    :param ledger_keys: The signing keys (Ed25519 seeds or private keys) each appended segment is signed with.
    :param bare_runs: Store the runs of jobs whose workflows have nothing to collect.
    :param upgrade: Apply an additive layout upgrade the store needs (new record
        kinds or families, for example a typed record a newer *httk* ships)
        instead of refusing. Keep a backup of the store first.
    :param entry_records: Map entry types (``"structures"``) to the registered
        record names (``"atomistic-numeric-unitcell-structure"``) to declare and
        store them as, or ``None`` for every registered record.
    :param validate: Run each stored record's class validators (``__httk_validate__``)
        before storing it; a refused record fails its job with ``"storage_error"``.
        Off by default: the store trusts its input.
    :param skip_identical: Keep the stored run of a job whose run differs from it
        only in its times, instead of failing the job.
    :return: One report mapping per collected job.
    :raises ValueError: If *httk-store* is unavailable or too old to sign the id
        ledger with *ledger_keys*, *entry_records* names an unknown entry type or record, a record outside its type's family, or an
        empty or repeated selection, or the store at *path* was created for a
        different set of entry types, predates typed records, or needs an
        additive upgrade and *upgrade* is false.
    """

    _require_store()
    selection = None if entry_records is None else _record_selection(entry_records)
    from httk.store.backend.schema import SchemaError  # pyright: ignore[reportMissingImports]
    from httk.store.store_common import EntryMetadataConflictError  # pyright: ignore[reportMissingImports]

    target = Path(path).expanduser()
    target.parent.mkdir(parents=True, exist_ok=True)
    persisted = _persisted_record_order(target)
    try:
        # A new store (no persisted layout) declares the files family up front, so storing postprocess output
        # into it later needs no upgrade; an existing store keeps its layout (no silent change).
        layout, failures = _storage_layout(
            items, persisted, extra_types=("files",) if persisted is None else (), selected=selection
        )
    except (ImportError, ModuleNotFoundError, TypeError, ValueError) as exc:
        raise ValueError(
            f"{target} cannot resolve its stored entry layout: {exc}. Restore the missing entry registration and "
            "package, or collect into a new store file."
        ) from exc
    requested = sorted(
        {
            str(getattr(value, "type", ""))
            for item in items
            for value in (*item.outputs.values(), *item.inputs.values())
            if getattr(value, "type", None)
        }
    )
    reports = [{**_collected_mapping(item), "revised": False} for item in items]
    with contextlib.ExitStack() as stack:
        ledger = (
            _open_id_ledger(ledger_path, ledger_keys, id_base, id_series, _sweep_ledger_families(items))
            if ledger_path is not None
            else None
        )
        if ledger is not None:
            stack.enter_context(ledger)
        content_to_ledger: dict[str, str] = {}
        warned_unstable: set[str] = set()
        # An id several keys resolve to belongs to no single job, so no job may revise it.
        shared_ids: set[str] = (
            set() if ledger is None else {binding.id for binding in ledger.bindings().values() if binding.is_alias}
        )
        type_to_family: dict[str, type] = {
            str(getattr(family, "type", "")): family for family in layout if getattr(family, "type", None)
        }
        records_family = next(
            (records for family, records in layout.items() if family is type_to_family.get("records")), ()
        )
        typed = _typed_record_classes(records_family)

        store = _open_store(
            stack,
            target,
            layout,
            typed,
            requested,
            id_base=id_base,
            id_series=id_series,
            upgrade=upgrade,
            validate=validate,
        )
        # A dataclass entry is stored only as a record of its family; anything else
        # would land in a private table no provider serves.
        members = {record for records in layout.values() for record in records}
        # Each value's selected form, converted once for the member check and the save.
        conversions: dict[tuple[int, str, int], Any] = {}

        def _stored_form(index: int, role: str, value: Any) -> Any:
            """Return *value* as the record selection stores it, cached per job, role and value."""
            if not selection:
                return value
            key = (index, role, id(value))
            if key not in conversions:
                conversions[key] = _selected(value, selection, typed)
            return conversions[key]

        for index, item in enumerate(items):
            for role, value in (*item.outputs.items(), *item.inputs.items()):
                if index in failures:
                    break
                try:
                    form = _stored_form(index, role, value)
                    stored_as = _typed(form.alternative if isinstance(form, StructureInput) else form, typed)
                except (SchemaError, TypeError, ValueError) as exc:
                    # A value the typed or selected record refuses (a list-valued total energy, an
                    # unstorable or unconvertible structure) fails this job only.
                    failures[index] = f"cannot store role {role!r}: {exc}"
                    break
                if is_dataclass(stored_as) and type(stored_as) not in members:
                    failures[index] = (
                        f"cannot store role {role!r}: {type(stored_as).__name__} is not a registered record of the "
                        f"{getattr(stored_as, 'type', None)!r} entry family; register it with "
                        "httk.core.register.register_entry_record, or return a registered record"
                    )
        stored_output_ids: dict[int, list[str]] = {}
        # The stored outputs (never inputs or alternatives) each job's references are linked from.
        cited_outputs: dict[int, list[tuple[str, Any]]] = {}
        deferred_outputs: dict[int, list[tuple[str, Any]]] = {}
        remap: dict[str, str] = {}

        def _save_output(
            item: CollectedJob,
            role: str,
            value: Any,
            *,
            original_key: str,
            pending_remap: dict[str, str],
            entry_ids: list[str],
            cited: list[tuple[str, Any]] | None = None,
        ) -> bool:
            """Store one output, recording its minted id under ``original_key`` and any prior id.

            Return whether the save replaced an earlier revision stored under the same ledger id.
            With *cited*, ``(role, stored entry)`` is appended to it, to link the job's references from.
            A generic data record whose definition a typed record carries is stored as that
            typed record; ``original_key`` stays the generic record's content id, which is
            what run and ``product_of`` edges name, while ledger and alias lookups see the
            typed content.
            """
            value = _typed(value, typed)
            original_id = getattr(value, "id", None)
            chosen = (
                _ledger_entry_id(
                    ledger,
                    store,
                    type_to_family,
                    item,
                    role,
                    value,
                    original_id,
                    content_to_ledger,
                    warned_unstable,
                    shared_ids,
                )
                if ledger is not None
                else None
            )
            # Only an id-settable dataclass reaches a non-None id, so
            # this replace never lands on the view-fallback branch.
            saved = replace(cast(Any, value), id=chosen) if chosen is not None else value
            # A ledger id this job's key owns outright, already in the store, names the
            # entry an earlier sweep collected: changed content is its next revision, as
            # for runs. An id other keys share is never revised; the plain save then
            # refuses the changed content under it, as before revisions existed.
            owned = chosen is not None and chosen not in shared_ids
            predecessor = _latest_stored_entry(store, saved, chosen) if owned and chosen is not None else None
            revised = False
            if predecessor is not None and content_id(predecessor) != content_id(saved):
                before = store.sid_of(predecessor)
                sid = store.replace(predecessor, saved)
                # Content equal to an earlier revision of the lineage is a no-op
                # that returns that revision's sid instead of writing a row.
                revised = before is not None and sid > before
            else:
                sid = store.save(saved)
            try:
                fetched = store.fetch(type(saved), sid)
            except (SchemaError, TypeError) as exc:
                # Structure-family collectors may return a view over
                # a storable record; fetch the record backing that
                # view when the view class itself is not a dataclass.
                try:
                    record_type = resolve_storage_record(saved)
                except (SchemaError, TypeError):
                    raise exc
                fetched = store.fetch(record_type, sid)
            fetched_id = getattr(fetched, "id", None)
            if not isinstance(fetched_id, str):
                raise ValueError(f"stored output {type(value).__name__} has no string entry id")
            # A ledger-chosen id always matches what the store stores
            # under it: the pre-check in _ledger_entry_id aliases onto
            # already-stored content rather than minting a colliding id,
            # so the store never deduplicates onto a different id here.
            entry_ids.append(fetched_id)
            if cited is not None:
                cited.append((role, fetched))
            pending_remap[original_key] = fetched_id
            if isinstance(original_id, str) and original_id != fetched_id:
                pending_remap[original_id] = fetched_id
            return revised

        # Pass one stores every output and builds a sweep-wide map.  The map is
        # published only after each job transaction commits, so rolled-back
        # outputs cannot be referenced by a later job.  Data records carrying
        # ``product_of`` edges wait for pass two: the edge is record content and
        # must hold the store-minted id of the entry it describes.
        for index, item in enumerate(items):
            report = reports[index]
            if item.run_only and not bare_runs:
                report["stored"] = None
                report["skipped"] = "run-only"
                continue
            if item.missing_collector is not None:
                # A degraded job produced no outputs: store nothing, and never a
                # bare Run, so the store cannot fill with empty provenance.
                report["stored"] = None
                report["skipped"] = "degraded"
                continue
            error = failures.get(index)
            if error is not None:
                report["storage_error"] = error
                continue
            try:
                with store.transaction():
                    pending_remap: dict[str, str] = {}
                    entry_ids: list[str] = []
                    cited: list[tuple[str, Any]] = []
                    revised = False
                    for role, value in (*item.outputs.items(), *item.inputs.items()):
                        if getattr(value, "product_of", ()):
                            deferred_outputs.setdefault(index, []).append((role, value))
                            continue
                        form = _stored_form(index, role, value)
                        if isinstance(value, StructureInput):
                            # The main is stored as any structure; the alternative records the staged
                            # file under it, addressed as <main id>~<kind>, which the run's edge names.
                            # Edges name the collected (unconverted) readings, so they key the remap.
                            main_key = content_id(value.main)
                            revised |= _save_output(
                                item,
                                role,
                                form.main,
                                original_key=main_key,
                                pending_remap=pending_remap,
                                entry_ids=entry_ids,
                            )
                            main_id = pending_remap[main_key]
                            # The alternative is the main's reading plus its file, so a main id and kind
                            # name one content: saving it again is a no-op, and another reading has another main.
                            # ponytail: assumes the main id follows content (readers return views, which the
                            # ledger cannot pin); a ledger-pinned main would need its alternative revised too.
                            store.save(form.alternative, alternative_of=main_id, alternative_kind=value.kind)
                            pending_remap[content_id(value.alternative)] = f"{main_id}~{value.kind}"
                            entry_ids.append(f"{main_id}~{value.kind}")
                            if value.imported is not None:
                                entry_ids.extend(_save_import(store, item, role, value.imported, form.alternative))
                            continue
                        revised |= _save_output(
                            item,
                            role,
                            form,
                            original_key=content_id(value),
                            pending_remap=pending_remap,
                            entry_ids=entry_ids,
                            cited=cited if _is_output(item, value) else None,
                        )
                remap.update(pending_remap)
                stored_output_ids[index] = entry_ids
                cited_outputs[index] = cited
                report["revised"] = revised
            except Exception as exc:
                report["storage_error"] = f"could not store job {item.record.job_id}: {exc}"
        # A file moved to another job since an earlier sweep stored it keeps its old location
        # (first non-null wins): re-point that row, unless someone re-pointed it first.
        for item in items:
            for old_url, new_url, sha256 in item.relocations:
                _relocate(store, item, old_url, new_url, sha256)
        # Pass two resolves all run and product references after every output
        # in the sweep has contributed to the shared remap. Children go first, so
        # a parent's run can name the runs of the children it spawned.
        run_ids_by_source: dict[str, str] = {}
        stored_cache: dict[str, str | None] = {}
        for index in _children_first(items):
            item = items[index]
            report = reports[index]
            if index not in stored_output_ids:
                continue
            entry_ids = stored_output_ids[index]
            cited = cited_outputs[index]
            try:
                with store.transaction():
                    pending_remap = {}
                    revised = identical = False
                    for role, value in deferred_outputs.get(index, ()):
                        # The run's output edge names the record by its pre-rewrite
                        # content id, so that is the key the remap must carry.
                        rewritten = _rewrite_product_of(_stored_form(index, role, value), store, remap)
                        revised |= _save_output(
                            item,
                            role,
                            rewritten,
                            original_key=content_id(value),
                            pending_remap=pending_remap,
                            entry_ids=entry_ids,
                            cited=cited if _is_output(item, value) else None,
                        )
                    # Resolve against the committed map plus this job's pending ids, but
                    # publish the pending ids only after the transaction commits (as in
                    # pass one), so a rolled-back record is never referenced by a later job.
                    job_remap = {**remap, **pending_remap}
                    rewritten_run = _with_child_runs(
                        _rewrite_run_edges(item.run, store, job_remap),
                        item,
                        store,
                        run_ids_by_source,
                        stored_cache,
                    )
                    rewritten_products = tuple(
                        replace(
                            product,
                            source_id=_resolve_entry_id(store, job_remap, product.source_type, product.source_id),
                            target_id=_resolve_entry_id(store, job_remap, product.target_type, product.target_id),
                        )
                        for product in item.products
                    )
                    # The run is the provenance hub every relationship points
                    # at, so it takes a ledger id too, keyed by the bare job
                    # coordinate.  The edges were already rewritten above; the
                    # run's own id is orthogonal to them.
                    # A job collected before is revised, never duplicated: its run
                    # may have changed since (a parent whose children have since
                    # been collected gains their edges), and the new revision
                    # extends the same lineage under the same entry id.
                    predecessor = (
                        None if rewritten_run.source_id is None else _latest_stored_run(store, rewritten_run.source_id)
                    )
                    if predecessor is not None:
                        rewritten_run = replace(rewritten_run, id=predecessor.id)
                        try:
                            if content_id(predecessor) == content_id(rewritten_run):
                                times = _changed_run_times(predecessor, rewritten_run)
                                if times and skip_identical:
                                    # Nothing is written: the stored run and its times stand.
                                    run_sid = cast(int, store.sid_of(predecessor))
                                    identical = True
                                elif times:
                                    raise ValueError(_FINISHED_AGAIN.format(times=times))
                                else:
                                    run_sid = store.save(rewritten_run)
                            else:
                                before = store.sid_of(predecessor)
                                run_sid = store.replace(predecessor, rewritten_run)
                                revised = revised or (before is not None and run_sid > before)
                        except EntryMetadataConflictError as exc:
                            # Stored metadata is never rewritten silently, so the job is a storage error.
                            if all(getattr(predecessor, name, None) is None for name in _RUN_TIMING):
                                raise ValueError(_RUN_PREDATES_TIMING) from exc
                            raise ValueError(f"run metadata changed since it was stored: {exc}") from exc
                    else:
                        run_chosen = (
                            _ledger_entry_id(
                                ledger,
                                store,
                                type_to_family,
                                item,
                                None,
                                rewritten_run,
                                getattr(rewritten_run, "id", None),
                                content_to_ledger,
                                warned_unstable,
                                shared_ids,
                            )
                            if ledger is not None
                            else None
                        )
                        if run_chosen is not None:
                            rewritten_run = replace(rewritten_run, id=run_chosen)
                        run_sid = store.save(rewritten_run)
                    fetched_run = store.fetch(type(rewritten_run), run_sid)
                    run_id = getattr(fetched_run, "id", None)
                    if not isinstance(run_id, str):
                        raise ValueError("stored run has no string entry id")
                    for product in rewritten_products:
                        store.save(product)
                    reference_ids, uncited = _link_references(store, item, cited, fetched_run)
                remap.update(pending_remap)
                if item.run.source_id is not None:
                    run_ids_by_source[item.run.source_id] = run_id
                stored: dict[str, object] = {"entries": entry_ids, "run": run_id}
                if reference_ids:
                    stored["references"] = reference_ids
                if uncited:
                    stored["references_uncited"] = uncited
                report["stored"] = stored
                report["revised"] = bool(report["revised"]) or revised
                if identical:
                    report["identical"] = True
            except Exception as exc:
                report["storage_error"] = f"could not store job {item.record.job_id}: {exc}"
    return reports


def _is_output(item: CollectedJob, value: object) -> bool:
    """Report whether *value* is one of the job's outputs (by identity), not one of its inputs."""

    return any(value is output for output in item.outputs.values())


def _link_references(
    store: Any, item: CollectedJob, outputs: Sequence[tuple[str, Any]], run: Any
) -> tuple[list[str], list[str]]:
    """Store the job's references and link each from the stored run and every stored output that declares the link.

    Saving is content-deduplicated and linking idempotent, so storing the same
    job again adds nothing. An output whose record class declares no
    ``references`` weak link (a third-party record) is stored uncited, with one
    warning per job.

    :param store: The open store, inside the job's transaction.
    :param item: The collected job whose ``references`` are stored.
    :param outputs: The job's stored outputs, as ``(role, stored entry)``.
    :param run: The job's stored run.
    :return: The sorted ids of the stored references and the sorted roles of the uncited outputs.
    """

    if not item.references:
        return [], []
    citing = [run]
    uncited: dict[str, str] = {}
    for role, stored in outputs:
        record = resolve_storage_record(stored)
        links = (*getattr(getattr(record, "__httk_storage__", None), "links", ()), *standard_links(record))
        if any(link.name == "references" for link in links):
            citing.append(stored)
        else:
            uncited[role] = record.__name__
    if uncited:
        _LOGGER.warning(
            "job %s: outputs %s are stored without citing the workflow's references: their record class declares "
            "no 'references' weak link",
            item.record.job_id,
            ", ".join(f"{role!r} ({name})" for role, name in sorted(uncited.items())),
        )
    reference_ids: set[str] = set()
    for reference in item.references.values():
        stored_reference = store.fetch(ReferenceRecord, store.save(reference))
        reference_ids.add(stored_reference.id)
        for source in citing:
            store.link(source, "references", stored_reference)
    return sorted(reference_ids), sorted(uncited)


class _StorageRefusal(ValueError):
    """A postprocess execution the store refuses, reported with exactly this message."""


class _LedgerUnavailable(ValueError):
    """The id ledger cannot be opened; it aborts the whole call, not one item."""


def _postprocess_mapping(item: CollectedPostprocess) -> dict[str, object]:
    """Return the report mapping of one collected postprocess execution, before any storage."""

    mapping: dict[str, object] = {
        "format": "httk-workflow-postprocess-collected",
        "format_version": 1,
        "job": f"{item.record.workspace_id}:{item.record.job_id}",
        "job_key": item.record.job_key,
        "script": item.script,
        "workflow_id": item.workflow_id,
        "files": [
            {"path": path, "url": file.url, "size": file.size, "sha256": file.sha256} for path, file in item.files
        ],
    }
    if item.skipped is not None:
        mapping["skipped"] = item.skipped
    if item.error is not None:
        mapping["error"] = item.error
    return mapping


def store_postprocess(
    items: Iterable[CollectedPostprocess],
    path: str,
    *,
    id_base: str,
    id_series: str = "1",
    ledger_path: str | None = None,
    ledger_keys: Sequence[SealKey] = (),
    upgrade: bool = False,
    validate: bool = False,
) -> list[dict[str, object]]:
    """Store each collected postprocess execution as a run of an existing SQLite store.

    The store must already hold the run of every job (``httk collect --into``).
    The postprocess run's inputs are that job run's output edges plus one
    ``job`` edge to the job run itself (labeled by the job run's source id when
    an output already takes the label ``job``); its outputs are the collected
    files, labeled by their output-relative paths. Files are store-minted and
    deduplicated by content, so identical bytes share the first stored row and
    its URL. The run's source id is ``<workspace id>:<job id>:postprocess:<script>``:
    an unchanged execution stores nothing, a changed one becomes a revision of
    the same run id, and a new one takes its id from the id ledger, keyed by
    ``ledger_key(record, role="postprocess:<script>")``, or from the store. The
    ledger is opened only when a new run needs an id (created, when it does not
    exist, with a base for every family of the store). Content equal to an earlier, superseded
    revision of the run is a storage error: the store cannot make an earlier
    revision current again. The store keeps its persisted layout plus the
    ``files`` and ``runs`` families.

    Each report is the item's mapping plus ``"stored"`` (``{"run", "files"}``,
    or ``None``), ``"unchanged"`` and ``"revised"``, and ``"storage_error"``
    when the execution could not be stored. Items carrying ``skipped`` or
    ``error`` are reported and not stored.

    :param items: The collected postprocess executions to store.
    :param path: The SQLite store file path.
    :param id_base: The entry-id namespace base.
    :param id_series: The entry-id campaign series.
    :param ledger_path: An id-ledger database to allocate stable run ids
        through, or ``None`` to let the store mint ids directly.
    :param ledger_keys: The signing keys each appended ledger segment is signed with.
    :param upgrade: Apply an additive layout upgrade the store needs instead of
        refusing. Keep a backup of the store first.
    :param validate: Run each stored record's class validators (``__httk_validate__``)
        before storing it; a refused record fails its execution with ``"storage_error"``.
        Off by default: the store trusts its input.
    :return: One report mapping per item.
    :raises ValueError: If *httk-store* is unavailable or too old to sign the id
        ledger with *ledger_keys*, the store does not exist, or its layout is refused.
    """

    _require_store()
    target = Path(path).expanduser()
    if not target.is_file():
        raise ValueError(f"{target} does not exist: collect the jobs into this store first (httk collect --into)")
    items = list(items)
    try:
        layout, _failures = _storage_layout([], _persisted_record_order(target), extra_types=("files",))
    except (ImportError, ModuleNotFoundError, TypeError, ValueError) as exc:
        raise ValueError(
            f"{target} cannot resolve its stored entry layout: {exc}. Restore the missing entry registration and "
            "package, or collect into a new store file."
        ) from exc
    type_to_family: dict[str, type] = {
        str(getattr(family, "type", "")): family for family in layout if getattr(family, "type", None)
    }
    records_family = next(
        (records for family, records in layout.items() if family is type_to_family.get("records")), ()
    )
    typed = _typed_record_classes(records_family)
    reports: list[dict[str, object]] = [
        {**_postprocess_mapping(item), "stored": None, "unchanged": False, "revised": False} for item in items
    ]
    with contextlib.ExitStack() as stack:
        ledger: Any = None

        def id_ledger() -> Any:
            """Open the id ledger on first use, so a sweep storing no new run never creates one."""
            nonlocal ledger
            if ledger is None and ledger_path is not None:
                # A ledger created here gets a base for every family of the store, so the job
                # collects that later share it allocate ledger ids rather than falling back.
                try:
                    ledger = _open_id_ledger(ledger_path, ledger_keys, id_base, id_series, sorted(type_to_family))
                except Exception as exc:
                    raise _LedgerUnavailable(str(exc)) from exc
                if ledger is not None:
                    stack.enter_context(ledger)
            return ledger

        store = _open_store(
            stack,
            target,
            layout,
            typed,
            ("files", "runs"),
            id_base=id_base,
            id_series=id_series,
            upgrade=upgrade,
            validate=validate,
        )
        for item, report in zip(items, reports):
            if item.skipped is not None or item.error is not None:
                continue
            record = item.record
            job = f"{record.workspace_id}:{record.job_id}"
            try:
                with store.transaction():
                    job_run = _latest_stored_run(store, job)
                    if job_run is None or job_run.id is None:
                        raise _StorageRefusal(
                            f"job {job} has no run in this store (not collected, or collected with --no-bare-runs)"
                        )
                    labels = {edge.label for edge in job_run.outputs}
                    job_label = "job" if "job" not in labels else job_run.source_id or job
                    file_ids: list[str] = []
                    for _path, file in item.files:
                        stored_id = getattr(store.fetch(FileRecord, store.save(file)), "id", None)
                        if not isinstance(stored_id, str):
                            raise ValueError("stored file has no string entry id")
                        file_ids.append(stored_id)
                    run = Run(
                        workflow_declaration_uri=job_run.workflow_declaration_uri,
                        workflow_definition_uri=job_run.workflow_definition_uri,
                        inputs=(*job_run.outputs, RunEdge(job_label, "runs", job_run.id)),
                        outputs=tuple(
                            RunEdge(relative, "files", file_id)
                            for (relative, _file), file_id in zip(item.files, file_ids)
                        ),
                        source_id=f"{job}:postprocess:{item.script}",
                        name=f"{item.script} ({job_run.name or record.job_key})",
                        started_at=item.started_at,
                        finished_at=item.finished_at,
                        last_modified=item.finished_at,
                    )
                    predecessor = _latest_stored_run(store, cast(str, run.source_id))
                    if predecessor is not None:
                        run = replace(run, id=predecessor.id)
                        if content_id(predecessor) == content_id(run):
                            # Equal content: the stored run stands; its metadata is never rewritten.
                            report["unchanged"] = True
                            report["stored"] = {"run": predecessor.id, "files": file_ids}
                            continue
                        before = store.sid_of(predecessor)
                        try:
                            same = store.fetch_entry(type_to_family["runs"], content_id(run), eager=False)
                        except Exception:
                            same = None  # the normal miss: no stored row has this content
                        if same is not None and same.id == predecessor.id and store.sid_of(same) != before:
                            raise _StorageRefusal(
                                f"postprocess output equals an earlier revision ({same.immutable_id}) of run "
                                f"{predecessor.id}; the store cannot make an earlier revision current again"
                            )
                        run_sid = store.replace(predecessor, run)
                        if before is None or run_sid <= before:  # a no-op replace stored nothing new
                            raise _StorageRefusal(f"run {predecessor.id} was not revised: the store kept an older row")
                        report["revised"] = True
                    else:
                        ledger = id_ledger()
                        chosen = (
                            _ledger_entry_id(
                                ledger,
                                store,
                                type_to_family,
                                record,
                                f"postprocess:{item.script}",
                                run,
                                None,
                                {},
                                set(),
                                set(),
                            )
                            if ledger is not None
                            else None
                        )
                        run_sid = store.save(run if chosen is None else replace(run, id=chosen))
                    run_id = getattr(store.fetch(Run, run_sid), "id", None)
                    if not isinstance(run_id, str):
                        raise ValueError("stored run has no string entry id")
                report["stored"] = {"run": run_id, "files": file_ids}
            except _LedgerUnavailable:
                raise
            except _StorageRefusal as exc:
                report["unchanged"] = report["revised"] = False
                report["stored"] = None
                report["storage_error"] = str(exc)
            except Exception as exc:
                report["unchanged"] = report["revised"] = False
                report["stored"] = None
                report["storage_error"] = f"could not store postprocess {item.script} of job {job}: {exc}"
    return reports

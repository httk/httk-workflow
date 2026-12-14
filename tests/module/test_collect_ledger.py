"""The stable-id ledger hook of ``collect --into``.

The ledger keys a permanent entry id to each producing job coordinate, so a
store rebuilt from the same jobs keeps its ids no matter what order the sweep
visits them in. These tests drive the workflow helper (:func:`ledger_key`) and
the collect hook (:func:`store_collected`) that allocates through the ledger,
each asserting something that fails without the machinery it exercises.
"""

import sqlite3
from dataclasses import replace
from pathlib import Path

import pytest
from httk.core import DataRecord, Run, RunEdge
from httk.core.crypto import ed25519_generate_seed
from httk.core.storage import content_id
from test_collect_fallback import _finished, _synthetic_item

from httk.workflow import CollectedJob, JobRecord, UnstableIdentityError, job_records, ledger_key


def _ledger_records(path: Path) -> list[dict[str, str]]:
    """Read the sqlite id-ledger's records table as JSON-record-shaped dicts.

    The ledger is a stdlib-``sqlite3`` database now, not a JSON seal document;
    each row becomes a ``{key, family, id, alias_of, supersedes}`` mapping with
    absent (NULL) fields dropped, matching the old seal-record shape the
    assertions below were written against.

    :param path: The ledger database path.
    :return: The ordered ledger records.
    """

    with sqlite3.connect(path) as connection:
        rows = connection.execute("SELECT key, family, id, alias_of, supersedes FROM records ORDER BY seq").fetchall()
    fields = ("key", "family", "id", "alias_of", "supersedes")
    return [{name: value for name, value in zip(fields, row) if value is not None} for row in rows]


def _keys() -> list[tuple[str, bytes]]:
    return [("test", ed25519_generate_seed())]


# --------------------------------------------------------------------------- #
# The key helper (native grammar + the identity_stable guard).
# --------------------------------------------------------------------------- #


def test_ledger_key_shapes(tmp_path: Path) -> None:
    workspace, _ = _finished(tmp_path)
    record = next(job_records(workspace))
    item = _synthetic_item(record, "job-1", {"x": DataRecord.from_value("https://x", "a", 1)}, Run(source_id="ws:x"))
    ws, job = record.workspace_id, "job-1"

    assert ledger_key(item) == f"{ws}:{job}"
    assert ledger_key(item, role="total_energy") == f"{ws}:{job}:total_energy"
    assert ledger_key(item, path="OUTCAR") == f"{ws}:{job}:file:OUTCAR"
    assert ledger_key(item, role="total_energy", path="sub/OUTCAR") == f"{ws}:{job}:total_energy:file:sub/OUTCAR"
    # A bare JobRecord (live coordinate) yields the same base key.
    assert ledger_key(replace(record, job_id="job-1")) == f"{ws}:{job}"


def test_ledger_key_refuses_unstable_identity(tmp_path: Path) -> None:
    workspace, _ = _finished(tmp_path)
    record = next(job_records(workspace))
    stable = _synthetic_item(record, "j", {"x": DataRecord.from_value("https://x", "a", 1)}, Run(source_id="ws:x"))
    unstable = replace(stable, identity_stable=False)

    with pytest.raises(UnstableIdentityError, match="not stable"):
        ledger_key(unstable, role="x")
    # The escape hatch builds the key anyway.
    assert ledger_key(unstable, role="x", force=True) == f"{record.workspace_id}:j:x"
    # A manifest-backed (True) or live (None) job is never refused.
    assert ledger_key(replace(stable, identity_stable=True), role="x").endswith(":x")


# --------------------------------------------------------------------------- #
# The collect hook.
# --------------------------------------------------------------------------- #


def _record_item(record: JobRecord, job_id: str, uri: str, name: str, value: int) -> tuple[CollectedJob, DataRecord]:
    entry = DataRecord.from_value(uri, name, value)
    run = Run(outputs=(RunEdge("out", "records", content_id(entry)),), source_id=f"ws:{job_id}")
    return _synthetic_item(record, job_id, {"out": entry}, run), entry

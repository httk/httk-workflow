"""Seal and release record formats: version 2 writers, version 1 golden fixtures, layers and unverifiable seals.

The legacy fixtures were made by the last pre-post-quantum commits (see
``tests/data/legacy_seals/README.md``) and must verify unchanged; ``httk
project upgrade`` brings them up to date with signature layers, never by
rewriting them. The pinned version 2 and layered documents
(``tests/data/pq_seals``) are Ed25519-signed, hence byte-deterministic, and
catch a writer and reader that change together.
"""

import base64
import bz2
import hashlib
import json
import logging
import subprocess
import sys
import zipfile
from collections.abc import Callable, Sequence
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
from httk.core import crypto
from httk.core.cli import CLIContext
from httk.core.crypto import (
    ED25519,
    MLDSA87_ED448_SHAKE256,
    PrivateKey,
    ed25519_public_key,
    ed25519_sign,
    generate_private_key,
    signature_algorithm_available,
)
from httk.core.identity import (
    add_identity_key,
    ensure_identity_key,
    identity_key_paths,
    identity_ring,
    local_public_keys,
    rekey_identity,
    write_identity_config,
)
from httk.core.project import layers as core_layers
from httk.core.project import set_signature_policy
from httk.core.project import upgrade as core_upgrade
from httk.core.project.cli import command as project_command
from httk.core.project.layers import append_layer, is_layered, parse_layered, read_base_bytes, sign_layer
from httk.core.project.manifests import create_manifest
from httk.core.project.members import register_project_member, unregister_project_member
from httk.core.project.rekey import rekey_project
from httk.core.project.sealing import (
    SealKey,
    SealSelectorError,
    SealSignerError,
    build_seal_body,
    parse_seal,
    read_layered_seal,
    resolve_signing_keys,
    sign_seal_body,
    signing_key,
    verify_layered_seal,
    write_seal,
)
from httk.core.project.upgrade import BLOCKED, CURRENT, NOT_APPLICABLE, upgrade_hint, upgrade_project

from conftest import TESTS_DIR, configure_identity
from httk.workflow import Workspace, _kernel, _requests, collecting, scaffold, seals, storing
from httk.workflow._state import Release, StateDoc
from httk.workflow.errors import FormatError
from httk.workflow.manifests import is_legacy_manifest, verify_manifest
from httk.workflow.projects import initialize_project, write_project_section
from httk.workflow.registry import create_workspace
from httk.workflow.seals import (
    INVALID,
    UNVERIFIABLE,
    VALID_TRUSTED,
    VALID_UNKNOWN_KEY,
    SealKeys,
    job_releases_path,
    job_seal_path,
    read_job_release,
    read_job_releases,
    read_seal,
    read_workspace_seal,
    record_job_release,
    seal_job,
    seal_payload,
    seal_workspace,
    unseal_workspace,
    valid_job_releases,
    verify_job_seal,
    verify_tree,
    verify_workspace_seal,
    workspace_seal_path,
)
from httk.workflow.workflow_cli import command
from httk.workflow.workflow_cli._seal import render_seal_entries
from v3_helpers import cli_owner, find, install, run, state_of, submit, workspace

if TYPE_CHECKING:
    from httk.core.project.upgrade import UpgradeItem

_LEGACY = TESTS_DIR / "data" / "legacy_seals" / "legacy_workflow_project.zip"
_PINNED = TESTS_DIR / "data" / "pq_seals"
_PROJECT_SEED = bytes(range(32))
_IDENTITY_SEED = bytes(range(32, 64))
_PROJECT_KEY = "ed25519:A6EHv/POEL4dcN0Y50vAmWfk1jCbpQ1fHdyGZBJVMbg="
_IDENTITY_KEY = "ed25519:Kay64UG8yvCyLhqU000LxzYeUm0L/hLIl5S8kyKWbdc="
_SEALED = "golden--518d7c42-c36e-481d-bb47-caf3a0677ebd"
_SEALED_PAYLOAD = "work/jobs/succeeded/jobs/sealed/golden--518d7c42-c36e-481d-bb47-caf3a0677ebd~p500~krigzfsi32rbxhia"
_FIXED_NOW = "2026-12-19T00:00:00Z"
_FIXED_AT = "2026-12-19T00:00:00.000000Z"
_TARGET = {"job_key": "next--00000000-0000-4000-8000-000000000000", "path": "files/runner"}
_FIXED_KEYS: tuple[SealKey, ...] = (("project", _PROJECT_SEED), ("identity", _IDENTITY_SEED))
#: The fixed keys as a project whose pin they are not accepts them: there, a project-role key must be its pin.
_FOREIGN_KEYS: tuple[SealKey, ...] = (("file", _PROJECT_SEED), ("identity", _IDENTITY_SEED))
_ROGUE_SEED = bytes(range(64, 96))
#: The legacy job, its moved file's release record, and the signed documents ``httk project upgrade`` layers.
_SEALED_ID = "518d7c42-c36e-481d-bb47-caf3a0677ebd"
_MOVED_RELEASE = f"releases/{hashlib.sha256(b'files/moved.txt').hexdigest()}.json"
_DOCUMENTS = {
    "job-seal": f"{_SEALED_PAYLOAD}/.httk-job/seal.json",
    "job-release": f"{_SEALED_PAYLOAD}/.httk-job/{_MOVED_RELEASE}",
    "workspace-seal": "work/.httk-workspace/seal.json",
    "project-seal": "httk_project/seal.json",
}
#: Tests that make composite keys need the composite backend; the backend-unavailable tests patch it away after that.
requires_composite = pytest.mark.skipif(
    not signature_algorithm_available(MLDSA87_ED448_SHAKE256),
    reason="needs the composite signature backend (cryptography>=48 with OpenSSL>=3.5)",
)


@pytest.fixture
def legacy(tmp_path: Path) -> Path:
    """The legacy project, extracted: a v1 project seal over a v1 workspace seal over a v1 job seal and release."""

    root = tmp_path / "legacy"
    with zipfile.ZipFile(_LEGACY) as archive:
        archive.extractall(root)
    return root


@pytest.fixture
def fixed_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stamp every seal and release record with a fixed time, so Ed25519-signed documents are deterministic."""

    from httk.core.project import sealing

    monkeypatch.setattr(sealing, "_utc_now", lambda: _FIXED_NOW)
    monkeypatch.setattr(seals, "utc_now", lambda: _FIXED_AT)


def _install_identity(short: str, seed: bytes) -> None:
    """Make *short* the default identity, holding the fixed Ed25519 *seed*."""

    write_identity_config(
        {"identities": {short: {"name": "Fixture Operator", "email": "fixture@example.org"}}, "default_identity": short}
    )
    seed_path, _public = identity_key_paths(short)
    seed_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    seed_path.write_text(base64.b64encode(seed).decode("ascii") + "\n", encoding="ascii")
    seed_path.chmod(0o600)
    ensure_identity_key(short)


def _durable(durable: bool = False, root: Path = Path("/")) -> Workspace:
    """A stand-in for the workspace :func:`record_job_release` reads only the durability setting and root of.

    The root is where the signing keys are checked again before they sign: by default outside any project.
    """

    return cast(Workspace, SimpleNamespace(durable=durable, root=root))


def _payload(tmp_path: Path) -> Path:
    """A fixed, free-standing job payload."""

    payload = tmp_path / "payload"
    (payload / "files").mkdir(parents=True)
    for name, text in (("job.json", '{"pinned": true}\n'), ("files/runner", "#!/bin/sh\nexit 0\n")):
        (payload / name).write_text(text, encoding="utf-8")
        (payload / name).chmod(0o644)
    return payload


def _seal(payload: Path, keys: tuple[SealKey, ...] = _FIXED_KEYS) -> None:
    sha256, signed = seal_payload(
        payload,
        job_id="00000000-0000-4000-8000-000000000002",
        job_key="pinned--00000000-0000-4000-8000-000000000002",
        keys=keys,
        durable=False,
    )
    assert sha256 == hashlib.sha256(job_seal_path(payload).read_bytes()).hexdigest()
    assert signed is bool(keys)


def _release(payload: Path, keys: tuple[SealKey, ...] = _FIXED_KEYS, *, path: str = "files/runner") -> None:
    """Move *path* out of the payload and record its release."""

    (record,) = [item for item in read_layered_seal(job_seal_path(payload)).seal.records if item["path"] == path]
    (payload / path).unlink()
    record_job_release(
        _durable(),
        payload,
        path=path,
        size=int(cast(int, record["size"])),
        sha256=str(record["sha256"]),
        released_to=_TARGET,
        keys=keys,
    )


def _missing(payload: Path, **options: Any) -> set[str]:
    return {item.path for item in verify_job_seal(payload, **options).discrepancies if item.kind == "missing"}


def _rewrite(path: Path, change: Any) -> None:
    document = json.loads(path.read_bytes())
    change(document)
    path.write_text(json.dumps(document), encoding="utf-8")


# -- the version 1 golden fixtures --------------------------------------------


def test_the_legacy_seals_verify_unchanged(legacy: Path) -> None:
    before = {path: path.read_bytes() for path in legacy.rglob("*") if path.is_file()}

    report = verify_tree(legacy, trusted_keys=[_PROJECT_KEY], deep=True)

    assert report.ok, report.entries
    assert [(entry["level"], entry["verdict"]) for entry in report.entries] == [
        ("project", VALID_TRUSTED),
        ("workspace", VALID_TRUSTED),
        ("job", VALID_TRUSTED),
    ]
    assert report.entries[2]["signer_algorithms"] == [ED25519, ED25519]
    payload = legacy / _SEALED_PAYLOAD
    seal = read_seal(job_seal_path(payload))
    assert (seal.format_version, seal.signers, seal.body_digest) == (1, (), seal.body_sha256)
    (release,) = read_job_releases(payload)
    assert (release.version, release.shake256, release.amends) == (1, None, seal.body_sha256)
    assert set(valid_job_releases(payload, seal, ["files/moved.txt"], trusted_keys=[_PROJECT_KEY])) == {
        "files/moved.txt"
    }
    assert verify_workspace_seal(Workspace(legacy / "work"), trusted_keys=[_PROJECT_KEY]).verdict == VALID_TRUSTED
    assert {path: path.read_bytes() for path in legacy.rglob("*") if path.is_file()} == before


def test_an_appended_signer_cannot_authorize_a_release_against_a_v1_seal_given_anchors(legacy: Path) -> None:
    payload = legacy / _SEALED_PAYLOAD
    path = job_seal_path(payload)
    seal = read_seal(path)
    rogue = ("rogue", bytes(range(64, 96)))
    # The pre-existing v1 weakness: the signature list lies outside the body, so anybody can append a signer.
    appended = sign_seal_body(json.loads(seal.body_bytes), [rogue])[1]
    _rewrite(path, lambda document: document["signatures"].extend(appended))
    assert verify_job_seal(payload, trusted_keys=[_PROJECT_KEY]).verdict == VALID_TRUSTED
    record = next(item for item in read_seal(path).records if item["path"] == "files/runner")
    (payload / "files" / "runner").unlink()
    record_job_release(
        _durable(),
        payload,
        path="files/runner",
        size=int(cast(int, record["size"])),
        sha256=str(record["sha256"]),
        released_to=_TARGET,
        keys=[rogue],
    )

    # With trust anchors the rogue signer authorizes nothing; without any it still does (recorded limitation).
    assert _missing(payload, trusted_keys=[_PROJECT_KEY]) == {"files/runner"}
    assert _missing(payload) == set()


def test_a_v2_release_amends_a_v1_job_seal(legacy: Path, fixed_clock: None) -> None:
    payload = legacy / _SEALED_PAYLOAD
    seal = read_seal(job_seal_path(payload))

    _release(payload)

    data = (job_releases_path(payload) / f"{hashlib.sha256(b'files/runner').hexdigest()}.json").read_bytes()
    assert data == (_PINNED / "release_v2_amending_v1.json").read_bytes()
    release = read_job_release(payload, "files/runner")
    assert release is not None
    assert (release.version, release.amends, release.shake256) == (2, seal.body_sha256, None)
    assert release.body["signers"] == [
        {"role": "project", "key": _PROJECT_KEY},
        {"role": "identity", "key": _IDENTITY_KEY},
    ]
    verification = verify_job_seal(payload, trusted_keys=[_PROJECT_KEY])
    assert verification.verdict == VALID_TRUSTED and verification.discrepancies == ()
    with zipfile.ZipFile(_LEGACY) as archive:
        assert job_seal_path(payload).read_bytes() == archive.read(f"{_SEALED_PAYLOAD}/.httk-job/seal.json")


def test_a_release_against_a_v1_seal_by_a_key_that_did_not_sign_it_is_invalid(legacy: Path) -> None:
    payload = legacy / _SEALED_PAYLOAD

    _release(payload, (("project", _ROGUE_SEED),))

    assert _missing(payload, trusted_keys=[_PROJECT_KEY]) == {"files/runner"}
    assert _missing(payload) == {"files/runner"}


# -- version 2 job seals and releases -----------------------------------------


def _composite() -> PrivateKey:
    return generate_private_key(MLDSA87_ED448_SHAKE256)


@pytest.mark.parametrize(
    "algorithms",
    [
        (ED25519, ED25519),
        pytest.param((MLDSA87_ED448_SHAKE256,) * 2, marks=requires_composite),
        pytest.param((MLDSA87_ED448_SHAKE256, ED25519), marks=requires_composite),
    ],
)
def test_a_v2_job_seal_and_release_round_trip(tmp_path: Path, algorithms: tuple[str, str]) -> None:
    keys: tuple[SealKey, ...] = tuple(
        (role, generate_private_key(algorithm))
        for role, algorithm in zip(("project", "identity"), algorithms, strict=True)
    )
    payload = _payload(tmp_path)
    _seal(payload, keys)
    seal = read_seal(job_seal_path(payload))
    texts = [signing_key(key).public_key.text for _role, key in keys]

    assert seal.format_version == 2 and [item["key"] for item in seal.signers] == texts
    verification = verify_job_seal(payload, trusted_keys=[texts[0]])
    assert verification.verdict == VALID_TRUSTED
    assert verification.signer_algorithms == algorithms

    _release(payload, keys[1:])
    (release,) = read_job_releases(payload)
    assert release.amends == seal.body_shake256 and release.shake256 is not None
    assert verify_job_seal(payload, trusted_keys=[texts[1]]).discrepancies == ()
    # When a signer of the seal is trusted, only trusted signers authorize a release; otherwise any bound one does.
    assert _missing(payload, trusted_keys=[texts[0]]) == {"files/runner"}
    assert _missing(payload) == set()


@pytest.mark.parametrize("change", ["added", "removed", "reordered"])
def test_a_v2_job_seal_binds_its_signers(tmp_path: Path, change: str) -> None:
    payload = _payload(tmp_path)
    _seal(payload)
    path = job_seal_path(payload)
    seal = read_seal(path)
    rogue: SealKey = ("rogue", bytes(range(64, 96)))

    def edit(document: dict[str, Any]) -> None:
        if change == "added":
            # Signed correctly over the very same body digest, but not bound into the body.
            from httk.core.project.sealing import seal_signers

            body = {**json.loads(seal.body_bytes), "signers": seal_signers([rogue])}
            document["signatures"].append(sign_seal_body(body, [rogue], format_version=2)[1][0])
        elif change == "removed":
            document["signatures"].pop()
        else:
            document["signatures"].reverse()

    _rewrite(path, edit)
    assert verify_job_seal(payload, trusted_keys=[_PROJECT_KEY]).verdict == INVALID


def test_an_unbound_signer_cannot_authorize_a_v2_release(tmp_path: Path) -> None:
    payload = _payload(tmp_path)
    _seal(payload, _FIXED_KEYS[:1])

    _release(payload, (("project", bytes(range(64, 96))),))

    # Its body binds the rogue signer, and the seal binds only the project key: no trust anchors are needed.
    assert _missing(payload) == {"files/runner"}
    assert valid_job_releases(payload, read_seal(job_seal_path(payload)), ["files/runner"]) == {}


def test_an_unsigned_v2_job_seal_takes_an_unsigned_release(tmp_path: Path) -> None:
    payload = _payload(tmp_path)
    _seal(payload, ())
    seal = read_seal(job_seal_path(payload))
    assert seal.format_version == 2 and seal.signers == () and seal.signatures == ()
    assert verify_job_seal(payload).verdict == INVALID  # no signature, exactly as an unsigned v1 seal

    _release(payload, ())

    assert _missing(payload) == set()


def test_pinned_v2_job_seal_and_release(tmp_path: Path, fixed_clock: None) -> None:
    payload = _payload(tmp_path)
    _seal(payload)
    assert job_seal_path(payload).read_bytes() == (_PINNED / "job_seal_v2.json").read_bytes()
    _release(payload)
    release = (job_releases_path(payload) / f"{hashlib.sha256(b'files/runner').hexdigest()}.json").read_bytes()
    assert release == (_PINNED / "release_v2.json").read_bytes()


def test_the_pinned_v2_documents_verify_as_written() -> None:
    """The reader, on committed bytes: the SHAKE256 body digest over the domain, and the bound Ed25519 signatures."""

    data = (_PINNED / "job_seal_v2.json").read_bytes()
    seal = parse_seal(data, location="job_seal_v2.json")
    assert seal.body_shake256 == hashlib.shake_256(b"httk-seal-v2\0" + seal.body_bytes).hexdigest(64)
    message = b"httk-seal-v2\0" + bytes.fromhex(seal.body_shake256)
    for signature, key in zip(seal.signatures, (_PROJECT_KEY, _IDENTITY_KEY), strict=True):
        public = crypto.PublicKey.from_text(key)
        assert signature["key"] == key and public.verify(message, base64.b64decode(str(signature["signature"])))
    release = json.loads((_PINNED / "release_v2.json").read_bytes())
    body = json.dumps(release["body"], sort_keys=True, separators=(",", ":")).encode()
    assert release["body_shake256"] == hashlib.shake_256(b"httk-seal-v2\0" + body).hexdigest(64)
    assert release["body"]["amends"] == seal.body_shake256


# -- httk project upgrade: signature layers over the legacy documents --------------


class _Crash(BaseException):
    """A crash right after one document's layer was written (not an error any planner step catches)."""


def _rotate_identity(algorithm: str = ED25519) -> str:
    """Make the fixture identity local, then rotate it to a new default key; return that key."""

    _install_identity("fixture", _IDENTITY_SEED)
    rekey_identity("fixture", algorithm=algorithm)
    (default,) = [key.public_key for key in identity_ring("fixture") if key.default]
    return default


def _documents(legacy: Path) -> dict[str, Path]:
    """Where the legacy signed documents are now: every request an owner applies renames the job's directory."""

    sealed = legacy / _SEALED_PAYLOAD
    (payload,) = sealed.parent.glob(f"golden--{_SEALED_ID}~*")
    moved = payload.relative_to(legacy).as_posix()
    return {kind: legacy / relative.replace(_SEALED_PAYLOAD, moved) for kind, relative in _DOCUMENTS.items()}


def _originals() -> dict[str, bytes]:
    """The legacy signed documents as the fixture holds them."""

    with zipfile.ZipFile(_LEGACY) as archive:
        return {kind: archive.read(relative) for kind, relative in _DOCUMENTS.items()}


def _layer_keys(path: Path) -> list[list[str]]:
    """The signer keys of each signature layer of a document, innermost first."""

    return [[str(signer["key"]) for signer in layer.signers] for layer in parse_layered(path.read_bytes()).layers]


def _tree(root: Path) -> dict[str, bytes]:
    return {path.relative_to(root).as_posix(): path.read_bytes() for path in root.rglob("*") if path.is_file()}


def _by_kind(items: "Sequence[UpgradeItem]") -> dict[str, "UpgradeItem"]:
    found = {item.kind: item for item in items}
    assert len(found) == len(items), items
    return found


def _statuses(items: "Sequence[UpgradeItem]") -> dict[str, str]:
    return {kind: item.status for kind, item in _by_kind(items).items()}


def test_project_upgrade_makes_every_document_current_with_its_old_signatures_intact(
    legacy: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    new_key = _rotate_identity()
    context = CLIContext("httk", legacy)
    before = _tree(legacy)
    assert project_command(["upgrade", "--check"], context) == 5
    assert _tree(legacy) == before
    capsys.readouterr()

    assert project_command(["upgrade"], context) == 0

    assert capsys.readouterr().out.count("added a layer by identity sha256:") == 4
    original = _originals()
    for kind, path in _documents(legacy).items():
        assert is_layered(path.read_bytes()) and read_base_bytes(path) == original[kind], kind
        assert _layer_keys(path) == [[new_key]], kind
    ws = Workspace(legacy / "work")
    payload = find(ws, _SEALED_ID).path
    # Every binding digests the base: state.json and the workspace seal still bind the original job seal.
    binding = hashlib.sha256(original["job-seal"]).hexdigest()
    assert cast(dict[str, object], state_of(find(ws, _SEALED_ID)).seal)["sha256"] == binding
    report = verify_tree(legacy, trusted_keys=[_PROJECT_KEY], deep=True)
    assert report.ok and [entry["verdict"] for entry in report.entries] == [VALID_TRUSTED] * 3, report.entries
    assert _missing(payload, trusted_keys=[_PROJECT_KEY]) == set()  # the layered release still covers its file
    # The old signatures still vouch alone: an installation trusting only the old identity key trusts the seal.
    assert verify_job_seal(payload, trusted_keys=[_IDENTITY_KEY]).verdict == VALID_TRUSTED
    assert project_command(["verify"], context) == 0


@pytest.mark.parametrize("rotate", [False, True], ids=["ed25519-defaults", "rotated"])
def test_project_upgrade_is_idempotent(legacy: Path, rotate: bool) -> None:
    if rotate:
        _rotate_identity()
        assert upgrade_project(legacy).exit_code == 0
    else:
        _install_identity("fixture", _IDENTITY_SEED)  # the Ed25519 keys that signed everything are the defaults
    before = _tree(legacy)

    report = upgrade_project(legacy)

    assert report.exit_code == 0 and _statuses(report.items) == dict.fromkeys(_DOCUMENTS, CURRENT)
    assert _tree(legacy) == before


@pytest.mark.parametrize("crash_at", [1, 2, 3, 4], ids=list(_DOCUMENTS))
def test_project_upgrade_continues_after_a_crash_at_each_document(
    legacy: Path, monkeypatch: pytest.MonkeyPatch, crash_at: int
) -> None:
    new_key = _rotate_identity()
    written = [0]

    def crashing(function: Callable[..., Any]) -> Callable[..., Any]:
        def wrapped(*args: Any, **options: Any) -> Any:
            result = function(*args, **options)
            written[0] += 1
            if written[0] == crash_at:
                raise _Crash
            return result

        return wrapped

    with monkeypatch.context() as patch:
        patch.setattr(seals, "request_job_layer", crashing(seals.request_job_layer))
        patch.setattr(core_upgrade, "append_layer", crashing(append_layer))
        with pytest.raises(_Crash):
            upgrade_project(legacy)
    layered = [kind for kind, path in _documents(legacy).items() if is_layered(path.read_bytes())]
    assert layered == list(_DOCUMENTS)[:crash_at]

    report = upgrade_project(legacy)

    assert report.exit_code == 0 and _statuses(report.items) == dict.fromkeys(_DOCUMENTS, CURRENT)
    original = _originals()
    for kind, path in _documents(legacy).items():
        assert read_base_bytes(path) == original[kind] and _layer_keys(path) == [[new_key]], kind
    assert verify_tree(legacy, trusted_keys=[_PROJECT_KEY], deep=True).ok


def _unseal_project_and_workspace(legacy: Path) -> None:
    assert project_command(["unseal", "--yes"], CLIContext("httk", legacy)) == 0
    assert command(["workspace", "unseal", "--yes"], CLIContext("httk", legacy / "work")) == 0


def test_a_job_seal_layer_racing_unseal_and_seal_loses_nothing(legacy: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _unseal_project_and_workspace(legacy)
    _rotate_identity()
    ws = Workspace(legacy / "work")
    requested = seals.request_job_layer

    def racing(workspace: Workspace, ref: _kernel.JobRef, *, document: str, layer: bytes, expected: bytes) -> object:
        if document == seals.LAYER_SEAL_DOCUMENT:
            # Between the plan and the owner's append, the operator unseals the job and seals it anew.
            assert seals.unseal_job(workspace, find(workspace, ref.job_id)) is None
            assert seal_job(workspace, find(workspace, ref.job_id)) is None
        return requested(workspace, ref, document=document, layer=layer, expected=expected)

    with monkeypatch.context() as patch:
        patch.setattr(seals, "request_job_layer", racing)
        report = upgrade_project(legacy)

    items = _by_kind(report.items)
    assert items["job-seal"].status == BLOCKED and "changed since the layer was signed" in items["job-seal"].reason
    assert items["job-release"].status == BLOCKED  # the release no longer amends the job's seal
    assert report.exit_code == 1
    resealed = find(ws, _SEALED_ID)
    data = job_seal_path(resealed.path).read_bytes()
    assert not is_layered(data) and read_seal(job_seal_path(resealed.path)).format_version == 2
    assert cast(dict[str, object], state_of(resealed).seal)["sha256"] == hashlib.sha256(data).hexdigest()
    release = job_releases_path(resealed.path) / _MOVED_RELEASE.partition("/")[2]
    assert not release.exists() or not is_layered(release.read_bytes())
    assert verify_job_seal(resealed.path, trusted_keys=[_PROJECT_KEY]).verdict == VALID_TRUSTED

    rerun = upgrade_project(legacy)

    assert rerun.exit_code == 0 and _by_kind(rerun.items)["job-seal"].status == CURRENT
    assert job_seal_path(find(ws, _SEALED_ID).path).read_bytes() == data


@pytest.mark.parametrize("state", ["away", "failed"])
def test_project_upgrade_skips_the_seals_of_away_and_unsucceeded_jobs(legacy: Path, state: str) -> None:
    _rotate_identity()
    payload = legacy / _SEALED_PAYLOAD
    moved = legacy / _SEALED_PAYLOAD.replace("/succeeded/", f"/{state}/")
    moved.parent.mkdir(parents=True)
    payload.rename(moved)
    documents = _tree(moved)

    report = upgrade_project(legacy)

    items = _by_kind(report.items)
    assert items["job-seal"].status == NOT_APPLICABLE and "skipped" in items["job-seal"].reason
    assert "job-release" not in items
    assert _tree(moved) == documents
    assert items["workspace-seal"].status == CURRENT and report.exit_code == 0


def test_a_document_a_project_manifest_covers_as_a_plain_file_is_reported(legacy: Path) -> None:
    _install_identity("fixture", _IDENTITY_SEED)
    assert project_command(["unseal", "--yes"], CLIContext("httk", legacy)) == 0
    # The manifest was written while the workspace was no member: it records the workspace's files as plain files.
    unregister_project_member(legacy, "work")
    create_manifest(legacy)
    register_project_member(legacy, "work", "workspace")
    rekey_identity("fixture", algorithm=ED25519)
    documents = _documents(legacy)
    before = {kind: path.read_bytes() for kind, path in documents.items() if kind != "project-seal"}

    report = upgrade_project(legacy)

    items = _by_kind(report.items)
    for kind, data in before.items():
        assert items[kind].status == BLOCKED, items[kind]
        assert "covers it as a plain file" in items[kind].reason and "`httk project manifest`" in items[kind].reason
        assert documents[kind].read_bytes() == data
    assert items["manifest"].status == CURRENT and report.exit_code == 1


def test_a_standalone_workspace_is_upgraded_alone(legacy: Path, tmp_path: Path) -> None:
    new_key = _rotate_identity()
    alone = tmp_path / "alone"
    (legacy / "work").rename(alone)
    original = _originals()

    report = upgrade_project(alone / "jobs")

    assert report.standalone and report.root == alone and report.exit_code == 0
    assert _statuses(report.items) == {"job-seal": CURRENT, "job-release": CURRENT, "workspace-seal": CURRENT}
    seal = seals.workspace_seal_path(Workspace(alone))
    assert read_base_bytes(seal) == original["workspace-seal"] and _layer_keys(seal) == [[new_key]]
    assert verify_workspace_seal(Workspace(alone), trusted_keys=[_PROJECT_KEY]).verdict == VALID_TRUSTED


def test_a_project_upgrade_on_a_host_without_the_composite_backend(
    legacy: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _unavailable(monkeypatch)
    new_key = _rotate_identity()

    report = upgrade_project(legacy)

    assert report.exit_code == 0 and _statuses(report.items) == dict.fromkeys(_DOCUMENTS, CURRENT)
    assert all(_layer_keys(path) == [[new_key]] for path in _documents(legacy).values())
    assert verify_tree(legacy, trusted_keys=[_PROJECT_KEY], deep=True).ok


@requires_composite
def test_composite_layers_on_a_host_without_the_backend(legacy: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _rotate_identity(MLDSA87_ED448_SHAKE256)
    assert upgrade_project(legacy).exit_code == 0
    payload = find(Workspace(legacy / "work"), _SEALED_ID).path
    _unavailable(monkeypatch)
    before = _tree(legacy)

    # The Ed25519 base signatures still verify and keep the seal trusted; the composite layers cannot be checked here.
    verification = verify_job_seal(payload, trusted_keys=[_PROJECT_KEY])
    assert verification.verdict == VALID_TRUSTED and verification.discrepancies == ()
    assert "cannot be checked here" in verification.reason
    assert _missing(payload, trusted_keys=[_PROJECT_KEY]) == set()
    record = cast(collecting.JobRecord, SimpleNamespace(payload=payload, job_key=_SEALED, workspace_root=legacy))
    assert collecting._usable_seal(record, "test") is not None
    # Every document already carries the current keys' signatures, checkable here or not: nothing to layer.
    assert upgrade_project(legacy, check=True).exit_code == 0
    assert _tree(legacy) == before


@requires_composite
def test_a_project_rekey_layers_the_workspace_documents(legacy: Path) -> None:
    original = _originals()

    assert project_command(["rekey"], CLIContext("httk", legacy)) == 0

    for kind, path in _documents(legacy).items():
        assert read_base_bytes(path) == original[kind], kind
        [[key]] = _layer_keys(path)
        assert key.startswith(f"{MLDSA87_ED448_SHAKE256}:"), kind
    report = verify_tree(legacy, trusted_keys=seals._trust_anchors(legacy), deep=True)
    assert [entry["verdict"] for entry in report.entries] == [VALID_TRUSTED] * 3, report.entries
    assert project_command(["verify"], CLIContext("httk", legacy)) == 0
    assert command(["workspace", "verify", "--deep"], CLIContext("httk", legacy / "work")) == 0


def test_verify_hints_the_upgrade_once_on_stderr(legacy: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _rotate_identity()
    work = CLIContext("httk", legacy / "work")
    hint = upgrade_hint("httk")
    capsys.readouterr()
    for arguments in (
        ["workspace", "verify"],
        ["workspace", "verify", "--deep"],
        ["workspace", "verify", "--json"],
        ["job", "verify", _SEALED_ID],
        ["job", "verify", "--json", _SEALED_ID],
    ):
        assert command(arguments, work) == 0, arguments
        captured = capsys.readouterr()
        assert captured.err.count(hint) == 1 and hint not in captured.out, arguments
        if "--json" in arguments:
            json.loads(captured.out)

    assert upgrade_project(legacy).exit_code == 0

    for arguments in (["workspace", "verify", "--deep"], ["job", "verify", _SEALED_ID]):
        assert command(arguments, work) == 0
        assert hint not in capsys.readouterr().err


def test_the_layer_request(legacy: Path) -> None:
    """The owner appends a layer only over the exact bytes it was signed over, to a sealed succeeded job."""

    ws = Workspace(legacy / "work")
    ref = find(ws, _SEALED_ID)
    data = job_seal_path(ref.path).read_bytes()
    layer = sign_layer(parse_layered(data), [("identity", signing_key(_ROGUE_SEED))]).line
    expected = hashlib.sha256(data).hexdigest()
    for document, digest in (("../seal.json", expected), ("seal.json", "0" * 63), ("releases/x.json", expected)):
        with pytest.raises(FormatError):
            _requests.compose(
                action="layer",
                job_id=ref.job_id,
                placement="jobs/sealed",
                operator="op",
                reason="r",
                document=document,
                layer=layer.decode().rstrip("\n"),
                expected_sha256=digest,
            )

    changed = seals.request_job_layer(ws, ref, document=seals.LAYER_SEAL_DOCUMENT, layer=layer, expected=data + b" ")
    assert changed is not None and "changed since the layer was signed" in changed
    forged = layer.replace(b'"signature":"', b'"signature":"AAAA', 1)
    refused = seals.request_job_layer(
        ws, find(ws, _SEALED_ID), document=seals.LAYER_SEAL_DOCUMENT, layer=forged, expected=data
    )
    assert refused is not None
    unsealed = find(ws, "7ec87c86-396e-4061-84ba-34855ea9f1ad")
    refused = seals.request_job_layer(ws, unsealed, document=seals.LAYER_SEAL_DOCUMENT, layer=layer, expected=data)
    assert refused is not None and "not sealed" in refused
    assert job_seal_path(find(ws, _SEALED_ID).path).read_bytes() == data

    ref = find(ws, _SEALED_ID)
    assert seals.request_job_layer(ws, ref, document=seals.LAYER_SEAL_DOCUMENT, layer=layer, expected=data) is None

    path = job_seal_path(find(ws, _SEALED_ID).path)
    assert is_layered(path.read_bytes()) and read_base_bytes(path) == data
    assert verify_job_seal(find(ws, _SEALED_ID).path, trusted_keys=[_PROJECT_KEY]).verdict == VALID_TRUSTED


def test_pinned_layered_legacy_job_seal_and_release(legacy: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A layer by a fixed Ed25519 key, at a fixed time, over the legacy job seal and its release record."""

    monkeypatch.setattr(core_layers, "_utc_now", lambda: _FIXED_NOW)
    ws = Workspace(legacy / "work")
    for document, name in (
        (seals.LAYER_SEAL_DOCUMENT, "job_seal_v1_layered.json"),
        (_MOVED_RELEASE, "release_v1_layered.json"),
    ):
        data = seals.job_document_bytes(find(ws, _SEALED_ID).path, document)
        assert data is not None
        layer = sign_layer(parse_layered(data), [("identity", signing_key(_ROGUE_SEED))])
        assert (
            seals.request_job_layer(ws, find(ws, _SEALED_ID), document=document, layer=layer.line, expected=data)
            is None
        )
        assert seals.job_document_bytes(find(ws, _SEALED_ID).path, document) == (_PINNED / name).read_bytes(), name

    payload = find(ws, _SEALED_ID).path
    verification = verify_job_seal(payload, trusted_keys=[_PROJECT_KEY])
    assert verification.verdict == VALID_TRUSTED and verification.discrepancies == ()


def test_a_queued_release_layer_is_refused_once_the_record_covers_nothing(legacy: Path) -> None:
    """The owner checks the record is still effective immediately before it publishes a layer queued for it."""

    ws = Workspace(legacy / "work")
    ref = find(ws, _SEALED_ID)
    data = seals.job_document_bytes(ref.path, _MOVED_RELEASE)
    assert data is not None
    layer = sign_layer(parse_layered(data), [("identity", signing_key(_ROGUE_SEED))]).line
    binding = str(cast(dict[str, object], state_of(ref).seal)["sha256"])

    def owner_applies() -> str | None:
        return seals.apply_job_layer(
            ref.path,
            root=ws.root,
            binding=binding,
            document=_MOVED_RELEASE,
            layer=layer.decode("utf-8").removesuffix("\n"),
            expected_sha256=hashlib.sha256(data).hexdigest(),
            durable=False,
        )

    # While the request waited, the moved file came back: the record covers nothing now, and is not layered.
    returned = ref.path / "files" / "moved.txt"
    returned.write_text("back\n", encoding="utf-8")
    problem = owner_applies()
    assert problem is not None and "present in the job again" in problem
    assert seals.job_document_bytes(ref.path, _MOVED_RELEASE) == data
    # Once it is gone again, the record is effective, and the owner layers it.
    returned.unlink()
    assert owner_applies() is None
    layered = seals.job_document_bytes(ref.path, _MOVED_RELEASE)
    assert layered is not None and is_layered(layered) and parse_layered(layered).base == data


def test_the_owner_never_layers_through_a_symlinked_directory(legacy: Path, tmp_path: Path) -> None:
    ws = Workspace(legacy / "work")
    ref = find(ws, _SEALED_ID)
    data = job_seal_path(ref.path).read_bytes()
    layer = sign_layer(parse_layered(data), [("identity", signing_key(_ROGUE_SEED))]).line
    binding = str(cast(dict[str, object], state_of(ref).seal)["sha256"])
    elsewhere = tmp_path / "elsewhere"
    ref.path.parent.rename(elsewhere)
    ref.path.parent.symlink_to(elsewhere)

    problem = seals.apply_job_layer(
        ref.path,
        root=ws.root,
        binding=binding,
        document=seals.LAYER_SEAL_DOCUMENT,
        layer=layer.decode("utf-8").removesuffix("\n"),
        expected_sha256=hashlib.sha256(data).hexdigest(),
        durable=False,
    )

    assert problem is not None and "without following a link" in problem
    assert job_seal_path(ref.path).read_bytes() == data


def test_seal_and_release_writers_refuse_what_their_readers_refuse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fixed_clock: None
) -> None:
    """A job seal, a workspace seal and a release record are refused one byte over the limit, kept at it."""

    payload = _payload(tmp_path)
    _seal(payload)
    size = len(job_seal_path(payload).read_bytes())
    monkeypatch.setattr(seals, "_SEAL_LIMIT", size)
    _seal(payload)
    assert seals.job_seal_digest(payload) is not None  # exactly at the limit: written, and its reader accepts it
    monkeypatch.setattr(seals, "_SEAL_LIMIT", size - 1)
    before = job_seal_path(payload).read_bytes()
    with pytest.raises(FormatError, match=f"more than the {size - 1}"):
        _seal(payload)
    assert job_seal_path(payload).read_bytes() == before

    monkeypatch.setattr(seals, "_SEAL_LIMIT", 32 * 1024 * 1024)
    ws = workspace(tmp_path / "work")
    keys = SealKeys(_FIXED_KEYS, ())
    path, _unsealed = seal_workspace(ws, keys=keys)
    size = len(path.read_bytes())
    unseal_workspace(ws)
    monkeypatch.setattr(seals, "_SEAL_LIMIT", size - 1)
    with pytest.raises(FormatError, match="more than"):
        seal_workspace(ws, keys=keys)
    assert not path.exists()
    monkeypatch.setattr(seals, "_SEAL_LIMIT", size)
    seal_workspace(ws, keys=keys)
    assert read_workspace_seal(ws).seal.kind == "workspace"

    monkeypatch.setattr(seals, "_SEAL_LIMIT", 32 * 1024 * 1024)
    seal = read_layered_seal(job_seal_path(payload)).seal
    (record,) = [item for item in seal.records if item["path"] == "files/runner"]
    options: dict[str, Any] = {
        "path": "files/runner",
        "size": int(cast(int, record["size"])),
        "sha256": str(record["sha256"]),
        "released_to": _TARGET,
        "keys": _FIXED_KEYS,
    }
    _release_record, data = seals._release_document(seal, **options, root=tmp_path)
    monkeypatch.setattr(seals, "_RELEASE_LIMIT", len(data) - 1)
    with pytest.raises(FormatError, match="more than"):
        record_job_release(_durable(), payload, **options)
    assert read_job_release(payload, "files/runner") is None
    monkeypatch.setattr(seals, "_RELEASE_LIMIT", len(data))
    record_job_release(_durable(), payload, **options)
    assert read_job_release(payload, "files/runner") is not None


def test_layering_every_release_of_a_job_replans_each_document_once(
    legacy: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from httk.workflow import project_member

    ws = Workspace(legacy / "work")
    payload = find(ws, _SEALED_ID).path
    seal = read_layered_seal(job_seal_path(payload)).seal
    (record,) = [item for item in seal.records if item["path"] == "files/runner"]
    (payload / "files" / "runner").unlink()
    record_job_release(
        _durable(),
        payload,
        path="files/runner",
        size=int(cast(int, record["size"])),
        sha256=str(record["sha256"]),
        released_to=_TARGET,
        keys=_FIXED_KEYS,
    )
    _rotate_identity()
    classified: list[str] = []
    classify = project_member._classify_release

    def counting(release: seals.Release, *args: Any, **options: Any) -> "UpgradeItem":
        classified.append(release.path)
        return classify(release, *args, **options)

    monkeypatch.setattr(project_member, "_classify_release", counting)

    report = upgrade_project(legacy)

    releases = [item for item in report.items if item.kind == "job-release"]
    assert len(releases) == 2 and {item.status for item in releases} == {CURRENT}, releases
    # Planned once each, and classified again once each after its layer: never every release per layer.
    assert sorted(classified) == sorted(["files/moved.txt", "files/runner"] * 2)


def test_a_document_needing_several_layers_takes_them_through_one_request_each(
    legacy: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each layer is its own ``layer`` request, expecting the document with every earlier layer appended."""

    new_key = _rotate_identity()

    def two_layers(document: Any, keys: Any, **_options: Any) -> tuple[Any, ...]:
        first = sign_layer(document, keys)
        return first, sign_layer(core_layers.LayeredDocument(document.base, (*document.layers, first)), keys)

    monkeypatch.setattr(seals, "sign_layers", two_layers)
    requests: list[str] = []
    request = seals.request_job_layer

    def counting(*args: Any, **options: Any) -> str | None:
        requests.append(str(options["document"]))
        return request(*args, **options)

    monkeypatch.setattr(seals, "request_job_layer", counting)

    report = upgrade_project(legacy)

    assert _statuses(report.items)["job-seal"] == CURRENT and report.exit_code == 0
    assert requests.count(seals.LAYER_SEAL_DOCUMENT) == 2
    seal_file = _documents(legacy)["job-seal"]
    assert _layer_keys(seal_file) == [[new_key], [new_key]]
    assert verify_job_seal(seal_file.parent.parent, trusted_keys=[_PROJECT_KEY]).verdict == VALID_TRUSTED


def test_a_workspace_seal_of_another_workspace_or_unsigned_is_never_layered(legacy: Path) -> None:
    _rotate_identity()
    ws = Workspace(legacy / "work")
    path = seals.workspace_seal_path(ws)
    foreign, _signed = seals._signed_seal_bytes(
        "workspace",
        {"workspace_id": "another", "unsealed_jobs": 0},
        [],
        _FIXED_KEYS,
        what="a foreign seal",
        root=legacy,
        best_effort=False,
    )
    path.write_bytes(foreign)

    item = _by_kind(upgrade_project(legacy, check=True).items)["workspace-seal"]
    assert item.status == BLOCKED and "does not name this workspace" in item.reason

    unsigned, _signed = seals._signed_seal_bytes(
        "workspace",
        {"workspace_id": ws.workspace_id, "unsealed_jobs": 0},
        [],
        (),
        what="an unsigned seal",
        root=legacy,
        best_effort=False,
    )
    path.write_bytes(unsigned)
    item = _by_kind(upgrade_project(legacy, check=True).items)["workspace-seal"]
    assert item.status == NOT_APPLICABLE and "unsigned" in item.reason


def test_an_unregistered_workspace_below_the_project_is_reported(legacy: Path) -> None:
    _install_identity("fixture", _IDENTITY_SEED)
    assert project_command(["unseal", "--yes"], CLIContext("httk", legacy)) == 0
    unregister_project_member(legacy, "work")

    report = upgrade_project(legacy, check=True)

    (item,) = [item for item in report.items if item.kind == "workspace"]
    assert item.status == BLOCKED and item.member == "work" and "register the workspace" in item.reason
    assert report.exit_code == 1


def test_an_upgrade_removes_the_temporaries_a_killed_layer_left(legacy: Path) -> None:
    _rotate_identity()
    control = Workspace(legacy / "work").control
    left = control / ".seal.json.tmp.abcd1234"
    left.write_bytes(b"torn")
    kept = control / ".seal.json.tmp.other"
    kept.write_bytes(b"not ours")

    assert upgrade_project(legacy, check=True).exit_code == 5
    assert left.exists()
    assert upgrade_project(legacy).exit_code == 0
    assert not left.exists() and kept.exists()


# -- release authority under layers ---------------------------------------------------


def _layer(path: Path, keys: tuple[SealKey, ...]) -> None:
    append_layer(path, [(role, signing_key(key)) for role, key in keys], expected=path.read_bytes())


def test_an_untrusted_seal_with_an_appended_layer_cannot_excuse(tmp_path: Path) -> None:
    payload = _payload(tmp_path)
    _seal(payload, _FIXED_KEYS[:1])
    rogue: SealKey = ("identity", _ROGUE_SEED)
    _layer(job_seal_path(payload), (rogue,))
    _release(payload, (rogue,))
    rogue_key = "ed25519:" + base64.b64encode(ed25519_public_key(_ROGUE_SEED)).decode("ascii")

    layered = read_layered_seal(job_seal_path(payload))
    record = cast(collecting.JobRecord, SimpleNamespace(payload=payload, job_key="pinned--job", workspace_root=payload))

    # Untrusted (no anchor, or one that vouches for nothing here): only the base signers authorize.
    assert _missing(payload) == {"files/runner"}
    assert _missing(payload, trusted_keys=[_IDENTITY_KEY]) == {"files/runner"}
    assert valid_job_releases(payload, layered, ["files/runner"], trusted_keys=[_IDENTITY_KEY]) == {}
    assert collecting._valid_releases(record, layered, ["files/runner"]) == {}
    with pytest.raises(ValueError, match="must be signed by"):
        scaffold._require_release_signer("files/runner", layered, (rogue,), seals._tree_anchors(payload))
    # Trusted through the layer: then its trusted signer authorizes.
    assert _missing(payload, trusted_keys=[rogue_key]) == set()


@requires_composite
def test_a_trusted_layered_seal_never_lets_a_policy_excluded_base_signer_excuse(tmp_path: Path) -> None:
    composite = _composite()
    anchors = [_PROJECT_KEY, composite.public_key.text]
    policy = (MLDSA87_ED448_SHAKE256,)
    excluded = _payload(tmp_path / "excluded")
    _seal(excluded, _FIXED_KEYS[:1])
    append_layer(job_seal_path(excluded), [("project", composite)], expected=job_seal_path(excluded).read_bytes())
    _release(excluded, _FIXED_KEYS[:1])
    layered = read_layered_seal(job_seal_path(excluded))
    assert verify_layered_seal(layered, trusted_keys=anchors, accepted_algorithms=policy).verdict == VALID_TRUSTED

    assert _missing(excluded, trusted_keys=anchors, accepted_algorithms=policy) == {"files/runner"}
    with pytest.raises(ValueError, match="must be signed by"):
        scaffold._require_release_signer(
            "files/runner", layered, _FIXED_KEYS[:1], seals._Anchors(tuple(anchors), policy)
        )
    assert _missing(excluded, trusted_keys=anchors) == set()  # without the policy the base signer authorizes

    allowed = _payload(tmp_path / "allowed")
    _seal(allowed, _FIXED_KEYS[:1])
    append_layer(job_seal_path(allowed), [("project", composite)], expected=job_seal_path(allowed).read_bytes())
    _release(allowed, (("project", composite),))
    assert _missing(allowed, trusted_keys=anchors, accepted_algorithms=policy) == set()


def _composite_only(legacy: Path) -> None:
    """Unseal the legacy project, rotate its key to the composite algorithm, and accept only that algorithm."""

    assert project_command(["unseal", "--yes"], CLIContext("httk", legacy)) == 0
    rekey_project(legacy, algorithm=MLDSA87_ED448_SHAKE256)
    set_signature_policy(legacy, [MLDSA87_ED448_SHAKE256])


@requires_composite
def test_the_signature_policy_drops_legacy_seals_to_unknown_key(legacy: Path) -> None:
    _composite_only(legacy)

    report = verify_tree(legacy / "work", trusted_keys=[_PROJECT_KEY], deep=True)

    assert [entry["verdict"] for entry in report.entries] == [VALID_UNKNOWN_KEY, VALID_UNKNOWN_KEY]
    assert "accepted_signature_algorithms" in str(report.entries[0]["reason"])


# -- signatures this installation cannot check ----------------------------------


def _unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(crypto, "_composite_backend_available", lambda: False)


def _succeeded(ws: Workspace) -> _kernel.JobRef:
    """A job a CLI owner moved to ``succeeded``, without a seal."""

    ref = submit(ws, ("demo--0123456789abcdef", "demo"), {"start": "succeed"}, placement="jobs/0")
    with cli_owner(ws) as owner:
        owned = _kernel.claim(ws, owner, ref)
        assert owned is not None
        return owned.release(
            StateDoc.empty(owned.job_id).next_activation("start", "initial"), Release("succeeded", 500)
        )


@requires_composite
def test_an_unverifiable_job_seal_is_never_valid(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    payload = _payload(tmp_path)
    composite = _composite()
    _seal(payload, (("project", composite), ("identity", _IDENTITY_SEED)))
    _release(payload, (("project", composite),))
    trusted = [composite.public_key.text]
    assert verify_job_seal(payload, trusted_keys=trusted).verdict == VALID_TRUSTED

    _unavailable(monkeypatch)

    verification = verify_job_seal(payload, trusted_keys=trusted)
    assert verification.verdict == UNVERIFIABLE and not verification.valid
    assert verification.discrepancies == ()  # the release still covers its file
    assert verification.signer_algorithms == (ED25519,)
    (payload / "job.json").write_text('{"changed": true}\n', encoding="utf-8")
    assert verify_job_seal(payload, trusted_keys=trusted).verdict == INVALID


@requires_composite
@pytest.mark.parametrize("identity", [False, True], ids=["composite-only", "with-ed25519-identity"])
def test_job_verify_exits_4_for_an_unverifiable_seal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], identity: bool
) -> None:
    """Only a seal no checkable signature makes trusted is unverifiable; a trusted Ed25519 cosigner suffices."""

    project = tmp_path / "project"
    initialize_project(project, name="keys")
    if identity:
        _install_identity("fixture", _IDENTITY_SEED)
    create_workspace("default", project / "work")
    write_project_section(project, "workspace", {"default": "default"})
    ws = Workspace(project / "work")
    ref = _succeeded(ws)
    assert seal_job(ws, ref) is None
    signers = read_seal(job_seal_path(find(ws, ref.job_id).path)).signers
    algorithms = [MLDSA87_ED448_SHAKE256, ED25519] if identity else [MLDSA87_ED448_SHAKE256]
    assert [str(item["key"]).partition(":")[0] for item in signers] == algorithms
    assert command(["job", "verify", ref.job_id], CLIContext("httk", project)) == 0
    _unavailable(monkeypatch)
    capsys.readouterr()

    code = command(["job", "verify", ref.job_id], CLIContext("httk", project))

    out = capsys.readouterr().out
    assert f"verifying {MLDSA87_ED448_SHAKE256} needs" in out
    if identity:
        assert code == 0 and out.strip().splitlines()[-1] == "ok" and f"signer: {ED25519} " in out
        assert "cannot be checked here" in out
        return
    assert code == 4 and out.strip().splitlines()[-1] == "UNVERIFIABLE"
    assert command(["job", "verify", "--json", ref.job_id], CLIContext("httk", project)) == 4
    assert [entry["verdict"] for entry in json.loads(capsys.readouterr().out)["entries"]] == [UNVERIFIABLE]


@requires_composite
def test_a_release_only_the_unavailable_algorithm_signed_makes_the_verdict_unverifiable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = _payload(tmp_path)
    composite = _composite()
    _seal(payload, (("project", composite), ("identity", _IDENTITY_SEED)))
    _release(payload, (("project", composite),))
    _unavailable(monkeypatch)
    seal = read_seal(job_seal_path(payload))

    assert valid_job_releases(payload, seal, ["files/runner"]) == {}
    assert set(valid_job_releases(payload, seal, ["files/runner"], unverifiable=True)) == {"files/runner"}


@requires_composite
def test_collect_uses_an_unverifiable_seal_by_its_digests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    payload = _payload(tmp_path)
    composite = _composite()
    _seal(payload, (("project", composite),))
    _release(payload, (("project", composite),))
    _unavailable(monkeypatch)
    record = cast(collecting.JobRecord, SimpleNamespace(payload=payload, job_key="pinned--job", workspace_root=payload))

    with caplog.at_level(logging.WARNING, logger="httk.workflow"):
        seal = collecting._usable_seal(record, "test")
        assert seal is not None and seal.seal.format_version == 2
        assert set(collecting._valid_releases(record, seal, ["files/runner"])) == {"files/runner"}
    assert "cannot be checked here" in caplog.text and "used by their digests" in caplog.text

    _rewrite(job_seal_path(payload), lambda document: document.update(created_at=_FIXED_NOW))
    assert collecting._usable_seal(record, "test") is None  # an invalid seal is still not used


@requires_composite
def test_seal_payload_refuses_a_key_that_cannot_sign_unless_best_effort(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    composite = _composite()
    _unavailable(monkeypatch)
    payload = _payload(tmp_path)
    keys: list[SealKey] = [("project", composite), ("identity", _IDENTITY_SEED)]

    # A manual seal never narrows its signers: nothing is written.
    with pytest.raises(SealSignerError, match="cannot sign here"):
        seal_payload(payload, job_id="j", job_key="k", keys=keys, durable=False)
    assert not job_seal_path(payload).exists()

    # Only best-effort sealing (a manager's, of a succeeded job) leaves the key out, with a WARNING.
    with caplog.at_level(logging.WARNING, logger="httk.workflow"):
        seal_payload(payload, job_id="j", job_key="k", keys=keys, durable=False, best_effort=True)
    assert [item["role"] for item in read_seal(job_seal_path(payload)).signers] == ["identity"]
    assert "does not sign" in caplog.text

    _sha256, signed = seal_payload(
        payload, job_id="j", job_key="k", keys=[("project", composite)], durable=False, best_effort=True
    )
    assert signed is False and read_seal(job_seal_path(payload)).signatures == ()


@requires_composite
def test_the_manager_never_fails_a_succeeded_job_for_key_reasons(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    project = tmp_path / "project"
    initialize_project(project, name="keys")
    configure_identity()
    ws = workspace(project / "work")
    _unavailable(monkeypatch)
    ref = submit(ws, install(ws, tmp_path / "package"), {"start": "succeed"}, members={"files/runner": "x\n"})

    with caplog.at_level(logging.WARNING, logger="httk"):
        run(ws)

    done = find(ws, ref.job_id)
    assert done.state == "succeeded"
    doc = state_of(done)
    assert doc.seal is not None and doc.seal["signed"] is False
    assert "cannot sign here" in caplog.text


@requires_composite
def test_a_seal_request_with_keys_that_cannot_sign_is_dropped(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An operator's ``job seal`` is a manual operation: a key that cannot sign fails it, never seals unsigned."""

    project = tmp_path / "project"
    initialize_project(project, name="keys")
    ws = workspace(project / "work")
    ref = _succeeded(ws)
    _unavailable(monkeypatch)

    problem = seal_job(ws, ref)

    assert problem is not None and "cannot sign here" in problem
    doc = state_of(find(ws, ref.job_id))
    assert doc.seal is None and not job_seal_path(find(ws, ref.job_id).path).exists()


@requires_composite
def test_a_composite_workspace_seal_is_unverifiable_without_the_backend(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = tmp_path / "project"
    initialize_project(project, name="keys")
    ws = workspace(project / "work")
    seal_workspace(ws)
    assert verify_workspace_seal(ws).verdict == VALID_UNKNOWN_KEY
    _unavailable(monkeypatch)

    assert verify_workspace_seal(ws).verdict == UNVERIFIABLE
    assert command(["workspace", "verify"], CLIContext("httk", ws.root)) == 4
    assert UNVERIFIABLE in capsys.readouterr().out


# -- the typed legacy manifest dispatch ----------------------------------------


def _legacy_manifest(path: Path, *, key_bytes: int = 32) -> str:
    """Write an empty legacy *httk* 1.x manifest signed by the fixed identity seed; return its Ed25519 key."""

    raw = ed25519_public_key(_IDENTITY_SEED)
    signed = base64.b64encode(raw + b"\0" * (key_bytes - len(raw))) + b"\n\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(bz2.compress(signed + b"\n" + base64.b64encode(ed25519_sign(_IDENTITY_SEED, signed)) + b"\n"))
    return _IDENTITY_KEY


def test_a_legacy_manifest_is_recognized_by_its_content(tmp_path: Path) -> None:
    project = tmp_path / "project"
    initialize_project(project, name="manifests")
    legacy = project / "ht.project" / "manifest.bz2"
    key = _legacy_manifest(legacy)
    create_manifest(project)
    own = project / "httk_project" / "manifest.jsonl.bz2"

    assert is_legacy_manifest(legacy) and not is_legacy_manifest(own)
    assert not is_legacy_manifest(tmp_path / "absent.bz2")
    assert verify_manifest(project).manifest_format != "legacy"
    assert verify_manifest(project, manifest=own).manifest_format != "legacy"
    named = verify_manifest(project, manifest=legacy)
    assert (named.manifest_format, named.verdict) == ("legacy", VALID_UNKNOWN_KEY)
    assert verify_manifest(project, manifest=legacy, trusted_keys=[key]).verdict == VALID_TRUSTED

    own.unlink()
    with pytest.raises(ValueError, match="verified only when named: --manifest"):
        verify_manifest(project)


@requires_composite
def test_the_signature_policy_applies_to_a_named_legacy_manifest(tmp_path: Path) -> None:
    project = tmp_path / "project"
    initialize_project(project, name="manifests")
    legacy = project / "ht.project" / "manifest.bz2"
    key = _legacy_manifest(legacy)

    set_signature_policy(project, [MLDSA87_ED448_SHAKE256])

    assert verify_manifest(project, manifest=legacy, trusted_keys=[key]).verdict == VALID_UNKNOWN_KEY


def test_a_legacy_manifest_with_a_key_of_the_wrong_length_is_invalid(tmp_path: Path) -> None:
    project = tmp_path / "project"
    initialize_project(project, name="manifests")
    legacy = project / "ht.project" / "manifest.bz2"
    _legacy_manifest(legacy, key_bytes=57)

    assert is_legacy_manifest(legacy)
    assert verify_manifest(project, manifest=legacy).verdict == INVALID


# -- release authorization: anchors, policy and unchecked cosigners -------------


@requires_composite
def test_a_release_with_an_unchecked_cosigner_counts_by_its_authorized_signature(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An Ed25519 seal, its Ed25519 signer on the release, and a composite cosigner this host cannot check.

    As for every layered document, trust is decided over the checkable signatures: the authorized Ed25519
    signature verified, so the uncheckable cosigner does not make the record unverifiable.
    """

    payload = _payload(tmp_path)
    _seal(payload, _FIXED_KEYS[:1])
    _release(payload, (_FIXED_KEYS[0], ("identity", _composite())))
    assert verify_job_seal(payload, trusted_keys=[_PROJECT_KEY]).verdict == VALID_TRUSTED
    _unavailable(monkeypatch)
    seal = read_layered_seal(job_seal_path(payload))

    verification = verify_job_seal(payload, trusted_keys=[_PROJECT_KEY])

    assert (verification.verdict, verification.valid, verification.discrepancies) == (VALID_TRUSTED, True, ())
    assert set(valid_job_releases(payload, seal, ["files/runner"], trusted_keys=[_PROJECT_KEY])) == {"files/runner"}


@requires_composite
def test_an_authorized_layer_over_an_uncheckable_release_base_is_trusted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A release whose composite base signature this host cannot check, and a trusted, authorized Ed25519 layer.

    Verification, collection and ``httk project upgrade`` agree: the record is trusted through its layer.
    """

    from httk.workflow import project_member

    composite = _composite()
    payload = _payload(tmp_path)
    _seal(payload, (_FIXED_KEYS[0], ("identity", composite)))
    _release(payload, (("identity", composite),))
    record_path = job_releases_path(payload) / f"{hashlib.sha256(b'files/runner').hexdigest()}.json"
    _layer(record_path, _FIXED_KEYS[:1])
    _unavailable(monkeypatch)
    seal = read_layered_seal(job_seal_path(payload))

    verification = verify_job_seal(payload, trusted_keys=[_PROJECT_KEY])
    assert (verification.verdict, verification.valid, verification.discrepancies) == (VALID_TRUSTED, True, ())
    assert set(valid_job_releases(payload, seal, ["files/runner"], trusted_keys=[_PROJECT_KEY])) == {"files/runner"}
    release = read_job_release(payload, "files/runner")
    assert release is not None and release.layers
    context = core_upgrade.upgrade_context(None, trusted_keys=[_PROJECT_KEY])
    anchors = project_member._planning_anchors(context)
    authorized = seals._authorized_anchors(seals._authorities(seal, anchors), anchors)
    item = project_member._classify_release(
        release, record_path, context, subject="job:files/runner", authorized=authorized
    )
    assert item.status != BLOCKED, item.reason


def test_a_revoked_project_key_a_key_ring_holds_is_never_an_anchor(tmp_path: Path) -> None:
    """A revoked project key imported into a local key ring never comes back as a trust anchor.

    The revocation applies to the merged anchors — the project's, the local key rings', explicit ones — so
    verification, collection and input moves all refuse the revoked key's release record.
    """

    import httk.core.project.rekey as rekey_module
    from httk.core.project import initialize_project as initialize_anchor

    _install_identity("local", _IDENTITY_SEED)
    project = tmp_path / "project"
    initialize_anchor(project, name="p", algorithm=ED25519)
    old = PrivateKey.from_text((project / "httk_project" / "keys" / "project.seed").read_text(encoding="ascii"))
    payload = _payload(project)
    _seal(payload, (("project", old), ("identity", _IDENTITY_SEED)))
    _release(payload, (("project", old),))
    layered = read_layered_seal(job_seal_path(payload))
    record = cast(collecting.JobRecord, SimpleNamespace(payload=payload, job_key="pinned--job", workspace_root=payload))
    # While the project key is current, its release record excuses the moved file.
    assert _missing(payload, trusted_keys=seals._trust_anchors(payload)) == set()

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(rekey_module, "upgrade_project", lambda root: None)
        rekey_project(project, algorithm=ED25519, revoke=True)
    public = tmp_path / "old.pub"
    public.write_text(old.public_key.text + "\n", encoding="ascii")
    add_identity_key("local", public)
    assert old.public_key.text in local_public_keys()

    anchors = seals._trust_anchors(payload)
    assert old.public_key.text not in anchors and _IDENTITY_KEY in anchors
    # Verification: neither through the key ring nor named explicitly.
    assert _missing(payload, trusted_keys=anchors) == {"files/runner"}
    assert _missing(payload, trusted_keys=[old.public_key.text, _IDENTITY_KEY]) == {"files/runner"}
    assert valid_job_releases(payload, layered, ["files/runner"], trusted_keys=None) == {}
    explicit = [old.public_key.text, _IDENTITY_KEY]
    assert valid_job_releases(payload, layered, ["files/runner"], trusted_keys=explicit) == {}
    # Collection.
    assert collecting._valid_releases(record, layered, ["files/runner"]) == {}
    # Input moves: the revoked key cannot sign a release record the move would accept.
    with pytest.raises(ValueError, match="must be signed by"):
        scaffold._require_release_signer("files/runner", layered, (("project", old),), seals._tree_anchors(payload))


def test_revoking_the_sole_authorizing_signer_of_a_release_blocks_it(legacy: Path) -> None:
    """Codex M3: the legacy job's seal carries the project and identity signatures, its moved file's release only
    the project's. Revoking the project key before the release took a replacement layer leaves the seal trusted
    through the identity and the release without authority: planning blocks it (re-release or re-seal), so
    ``project revoke-key`` and ``project upgrade`` fail rather than report nothing to do."""

    import httk.core.project.rekey as rekey_module
    from httk.core.project.rekey import revoke_project_key

    _install_identity("fixture", _IDENTITY_SEED)
    ws = Workspace(legacy / "work")
    payload = find(ws, _SEALED_ID).path
    seal = read_layered_seal(job_seal_path(payload))
    (record,) = [item for item in seal.seal.records if item["path"] == "files/moved.txt"]
    record_job_release(
        ws,
        payload,
        path="files/moved.txt",
        size=int(cast(int, record["size"])),
        sha256=str(record["sha256"]),
        released_to=_TARGET,
        keys=(("project", _PROJECT_SEED),),
        replace=True,
    )
    assert _missing(payload, anchor_root=legacy) == set()
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(rekey_module, "upgrade_project", lambda root: None)
        rekey_project(legacy, algorithm=ED25519)

    revocation, report = revoke_project_key(legacy, _PROJECT_KEY)

    assert revocation["changed"] is True
    payload = find(ws, _SEALED_ID).path
    assert _missing(payload, anchor_root=legacy) == {"files/moved.txt"}  # what verification now reports
    item = _by_kind(report.items)["job-release"]
    assert item.status == BLOCKED and "lost trust" in item.reason and "release the file anew" in item.reason
    assert report.exit_code == 1
    assert upgrade_project(legacy).exit_code == 1
    assert _by_kind(upgrade_project(legacy, check=True).items)["job-release"].status == BLOCKED


def test_a_release_whose_only_authority_was_a_layer_signer_that_lost_trust_is_blocked(
    legacy: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Codex M2: an identity signs the pinned layer over the legacy job seal and then, alone, a release of its moved
    file. Once that identity is no longer trusted (the project's base signature still is), the release is
    ineffective, and planning blocks it: its only authority was the layer signer that lost trust."""

    _install_identity("rogue", _ROGUE_SEED)
    monkeypatch.setattr(core_layers, "_utc_now", lambda: _FIXED_NOW)
    ws = Workspace(legacy / "work")
    data = seals.job_document_bytes(find(ws, _SEALED_ID).path, seals.LAYER_SEAL_DOCUMENT)
    assert data is not None
    layer = sign_layer(parse_layered(data), [("identity", signing_key(_ROGUE_SEED))])
    assert (
        seals.request_job_layer(
            ws, find(ws, _SEALED_ID), document=seals.LAYER_SEAL_DOCUMENT, layer=layer.line, expected=data
        )
        is None
    )
    payload = find(ws, _SEALED_ID).path
    assert job_seal_path(payload).read_bytes() == (_PINNED / "job_seal_v1_layered.json").read_bytes()
    seal = read_layered_seal(job_seal_path(payload))
    (record,) = [item for item in seal.seal.records if item["path"] == "files/moved.txt"]
    record_job_release(
        ws,
        payload,
        path="files/moved.txt",
        size=int(cast(int, record["size"])),
        sha256=str(record["sha256"]),
        released_to=_TARGET,
        keys=(("identity", _ROGUE_SEED),),
        replace=True,
    )
    # Verified under the tree's anchors (the project's keys and the local identities'), the trusted layer signer
    # authorizes the release.
    assert _missing(payload, trusted_keys=seals._trust_anchors(payload)) == set()
    assert _by_kind(upgrade_project(legacy, check=True).items)["job-release"].status != BLOCKED

    _install_identity("fixture", _IDENTITY_SEED)  # the layer signer is no longer trusted here
    assert _missing(payload, trusted_keys=seals._trust_anchors(payload)) == {"files/moved.txt"}
    item = _by_kind(upgrade_project(legacy, check=True).items)["job-release"]
    assert item.status == BLOCKED and "lost trust" in item.reason and "release the file anew" in item.reason
    rogue_key = "ed25519:" + base64.b64encode(ed25519_public_key(_ROGUE_SEED)).decode("ascii")
    assert rogue_key in (seals._former_authorities(seal) or frozenset())


def _stored_seal_keys(ws: Workspace, value: str) -> Workspace:
    """Store *value* as ``seal.keys`` behind the setting writer's back (as an identity removed later leaves it)."""

    path = ws.control / "format.json"
    document = json.loads(path.read_bytes())
    document["settings"]["seal.keys"] = value
    path.write_text(json.dumps(document), encoding="utf-8")
    return Workspace(ws.root)


def test_an_explicit_identity_selector_never_narrows_the_signers_silently(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _install_identity("local", _IDENTITY_SEED)
    project = tmp_path / "project"
    initialize_project(project, name="keys")
    ws = workspace(project / "work")
    context = CLIContext("httk", ws.root)

    with pytest.raises(SealSelectorError):
        seals.default_workspace_keys(ws, ["project", "identity:missing"])
    capsys.readouterr()
    assert command(["workspace", "seal", "--keys", "project,identity:missing"], context) != 0
    assert "identity:missing" in capsys.readouterr().err
    assert not seals.is_workspace_sealed(ws)

    # A selector that stops resolving after it was stored: every manual signing fails, never signs without it.
    ws = _stored_seal_keys(ws, "identity:ghost,project")
    with pytest.raises(SealSelectorError):
        seals.default_workspace_keys(ws)
    with pytest.raises(SealSelectorError):
        seal_workspace(ws)
    with pytest.raises(SealSelectorError):
        scaffold._release_keys(ws)
    ref = _succeeded(ws)
    assert seal_job(ws, ref) is not None
    assert state_of(find(ws, ref.job_id)).seal is None


def test_only_manager_sealing_leaves_out_a_selector_that_cannot_sign(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    _install_identity("local", _IDENTITY_SEED)
    project = tmp_path / "project"
    initialize_project(project, name="keys")
    ws = _stored_seal_keys(workspace(project / "work"), "identity:ghost,identity")
    keys = seals.default_workspace_keys(ws, best_effort=True)
    assert (keys.missing_roles, len(keys.keys)) == (("identity",), 1)
    ref = submit(ws, install(ws, tmp_path / "package"), {"start": "succeed"}, members={"files/runner": "x\n"})

    with caplog.at_level(logging.WARNING, logger="httk"):
        run(ws)

    doc = state_of(find(ws, ref.job_id))
    assert doc.seal is not None and doc.seal["signed"] is True
    assert "identity:ghost" in caplog.text and "left out" in caplog.text


def test_stored_seal_keys_are_pinned_to_the_key_they_name(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _install_identity("local", _IDENTITY_SEED)
    ws = workspace(tmp_path / "work")
    (key,) = identity_ring("local")

    ws.set_setting("seal.keys", "project, identity:local#ed25519,identity:local")
    assert Workspace(ws.root).read_settings()["seal.keys"] == f"project,identity:local#{key.fingerprint},identity:local"
    ws.set_setting("seal.keys", f"identity:local#{key.fingerprint[:16]}")
    assert Workspace(ws.root).read_settings()["seal.keys"] == f"identity:local#{key.fingerprint}"
    with pytest.raises(SealSelectorError):
        ws.set_setting("seal.keys", f"identity:local#{MLDSA87_ED448_SHAKE256}")
    capsys.readouterr()
    assert command(["workspace", "set", "seal.keys=identity:nobody#ed25519"], CLIContext("httk", ws.root)) == 2
    assert "identity:nobody" in capsys.readouterr().err
    assert Workspace(ws.root).read_settings()["seal.keys"] == f"identity:local#{key.fingerprint}"


def _policy_project(tmp_path: Path) -> tuple[Path, SealKey, Path]:
    """A project with a composite project key and the fixed Ed25519 identity, and a payload inside it.

    The payload is sealed by both keys, and its file is released by the identity alone.
    """

    project = tmp_path / "project"
    initialize_project(project, name="policy")
    _install_identity("fixture", _IDENTITY_SEED)
    (project_key,) = resolve_signing_keys(["project"], project_root=project).keys
    assert signing_key(project_key[1]).algorithm == MLDSA87_ED448_SHAKE256
    payload = _payload(project)
    _seal(payload, (project_key, _FIXED_KEYS[1]))
    _release(payload, _FIXED_KEYS[1:])
    return project, project_key, payload


@requires_composite
def test_the_signature_policy_restricts_who_may_release(tmp_path: Path) -> None:
    project, project_key, payload = _policy_project(tmp_path)
    seal = read_layered_seal(job_seal_path(payload))
    anchors = [signing_key(project_key[1]).public_key.text, _IDENTITY_KEY]
    record = cast(collecting.JobRecord, SimpleNamespace(payload=payload, job_key="pinned--job", workspace_root=payload))
    # Without a policy both signers are trusted, so the identity alone may release.
    assert _missing(payload, trusted_keys=anchors) == set()
    assert set(collecting._valid_releases(record, seal, ["files/runner"])) == {"files/runner"}
    scaffold._require_release_signer("files/runner", seal, _FIXED_KEYS[1:], seals._tree_anchors(payload))

    set_signature_policy(project, [MLDSA87_ED448_SHAKE256])

    # The seal stays trusted through its composite signer, which alone may now excuse a missing file.
    verification = verify_job_seal(payload, trusted_keys=anchors, accepted_algorithms=[MLDSA87_ED448_SHAKE256])
    assert verification.verdict == INVALID and {item.path for item in verification.discrepancies} == {"files/runner"}
    policy = seals.project_signature_policy(payload)
    assert verify_job_seal(payload, trusted_keys=anchors, accepted_algorithms=policy).verdict == INVALID
    assert collecting._valid_releases(record, seal, ["files/runner"]) == {}
    with pytest.raises(ValueError, match="must be signed by sha256:"):
        scaffold._require_release_signer("files/runner", seal, _FIXED_KEYS[1:], seals._tree_anchors(payload))
    scaffold._require_release_signer("files/runner", seal, (project_key,), seals._tree_anchors(payload))


@requires_composite
def test_release_authority_is_the_owning_workspaces_not_the_payloads(tmp_path: Path) -> None:
    """Project metadata a payload holds (here a legacy project marker) never sets who may release from it."""

    project, _project_key, payload = _policy_project(tmp_path)
    set_signature_policy(project, [MLDSA87_ED448_SHAKE256])
    seal = read_layered_seal(job_seal_path(payload))
    (payload / "ht.project").mkdir()

    # Discovered from the payload, the marker hides the project's keys and policy: the identity alone releases.
    assert set(valid_job_releases(payload, seal, ["files/runner"], trusted_keys=None)) == {"files/runner"}
    # From the owning workspace (here the project root that holds the payload), collect and move apply the policy.
    assert valid_job_releases(payload, seal, ["files/runner"], trusted_keys=None, anchor_root=project) == {}
    record = cast(collecting.JobRecord, SimpleNamespace(payload=payload, job_key="pinned--job", workspace_root=project))
    assert collecting._valid_releases(record, seal, ["files/runner"]) == {}
    with pytest.raises(ValueError, match="must be signed by sha256:"):
        scaffold._require_release_signer("files/runner", seal, _FIXED_KEYS[1:], seals._tree_anchors(project))


_FUTURE_KEY = "future-alg:AAAA"


def _future_signed(body: dict[str, Any], key: str = _FUTURE_KEY) -> tuple[str, list[dict[str, object]]]:
    """Bind *key*, of an algorithm this httk does not know, as *body*'s signer: the body digest and its signatures."""

    from httk.core.project import sealing

    from httk.workflow._util import json_bytes

    body["signers"] = [{"role": "project", "key": key}]
    return sealing._v2_digest(json_bytes(body)).hex(), [{"role": "project", "key": key, "signature": "AAAA"}]


def _future_seal(payload: Path) -> None:
    """Seal *payload* as signed by a key of an unknown algorithm."""

    _seal(payload, ())
    document = json.loads(job_seal_path(payload).read_bytes())
    body = {name: value for name, value in document.items() if name not in ("body_shake256", "signatures")}
    digest, signatures = _future_signed(body)
    job_seal_path(payload).write_text(
        json.dumps({**body, "body_shake256": digest, "signatures": signatures}), encoding="utf-8"
    )


def _future_release(payload: Path, key: str) -> None:
    """Release ``files/runner`` by a record signed by *key*, of an unknown algorithm."""

    _release(payload, ())
    (path,) = job_releases_path(payload).iterdir()
    document = json.loads(path.read_bytes())
    document["body_shake256"], document["signatures"] = _future_signed(document["body"], key)
    path.write_text(json.dumps(document), encoding="utf-8")


def test_a_release_by_the_unknown_algorithm_signer_of_its_seal_is_unverifiable_not_invalid(tmp_path: Path) -> None:
    payload = _payload(tmp_path)
    _future_seal(payload)
    _future_release(payload, _FUTURE_KEY)
    seal = read_seal(job_seal_path(payload))

    verification = verify_job_seal(payload, trusted_keys=[_PROJECT_KEY])

    assert (verification.verdict, verification.valid, verification.discrepancies) == (UNVERIFIABLE, False, ())
    assert valid_job_releases(payload, seal, ["files/runner"]) == {}
    assert set(valid_job_releases(payload, seal, ["files/runner"], unverifiable=True)) == {"files/runner"}
    # Matched by its exact key text: another key of the unknown algorithm never stands in for the seal's signer.
    for path in job_releases_path(payload).iterdir():
        path.unlink()
    (payload / "files" / "runner").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    (payload / "files" / "runner").chmod(0o644)
    _future_release(payload, "future-alg:BBBB")
    verification = verify_job_seal(payload, trusted_keys=[_PROJECT_KEY])
    assert verification.verdict == INVALID
    assert [(item.path, item.kind) for item in verification.discrepancies] == [("files/runner", "missing")]
    assert valid_job_releases(payload, seal, ["files/runner"], unverifiable=True) == {}


def test_a_v1_release_counts_by_trusted_signers_only_when_one_is_trusted(legacy: Path) -> None:
    payload = legacy / _SEALED_PAYLOAD
    seal = read_seal(job_seal_path(payload))
    other = "ed25519:" + base64.b64encode(ed25519_public_key(_ROGUE_SEED)).decode("ascii")

    # No signer of the seal is trusted: any verifying signer releases, and the verdict stays unknown-key.
    verification = verify_job_seal(payload, trusted_keys=[other])
    assert (verification.verdict, verification.discrepancies) == (VALID_UNKNOWN_KEY, ())
    assert set(valid_job_releases(payload, seal, ["files/moved.txt"], trusted_keys=[other])) == {"files/moved.txt"}
    assert render_seal_entries(verify_tree(payload, trusted_keys=[other]).entries, as_json=True) == 3


@pytest.mark.parametrize("change", ["job_id", "kind", "duplicate"])
def test_a_job_seal_must_name_its_job_with_unique_records(tmp_path: Path, change: str) -> None:
    project = tmp_path / "project"
    initialize_project(project, name="subjects")
    ws = workspace(project / "work")
    ref = _succeeded(ws)
    payload = find(ws, ref.job_id).path
    _seal(payload, _FOREIGN_KEYS)  # its subject names another job id
    assert verify_job_seal(payload, trusted_keys=[_PROJECT_KEY]).verdict == INVALID
    seal_payload(payload, job_id=ref.job_id, job_key=ref.job_key, keys=_FOREIGN_KEYS, durable=False)
    assert verify_job_seal(payload, trusted_keys=[_PROJECT_KEY]).verdict == VALID_TRUSTED
    seal = read_seal(job_seal_path(payload))
    kind, subject, records = seal.kind, seal.subject, list(seal.records)
    if change == "job_id":
        subject = {**subject, "job_id": "00000000-0000-4000-8000-000000000009"}
    elif change == "kind":
        kind = "workspace"
    else:
        records.append(records[0])
    write_seal(
        job_seal_path(payload),
        build_seal_body(kind, subject, records, format_version=2, keys=_FIXED_KEYS),
        _FIXED_KEYS,
    )

    verification = verify_job_seal(payload, trusted_keys=[_PROJECT_KEY])

    assert verification.verdict == INVALID and not verification.valid
    assert (
        verification.reason
        == {
            "job_id": f"the seal's subject, job {ref.job_key} with id 00000000-0000-4000-8000-000000000009, is not this job",
            "kind": "the seal is not a job seal with a complete subject",
            "duplicate": "the seal has malformed or duplicate records",
        }[change]
    )


@pytest.mark.parametrize("change", ["workspace_id", "kind", "duplicate", "count"])
def test_a_workspace_seal_must_name_its_workspace_with_unique_records(tmp_path: Path, change: str) -> None:
    project = tmp_path / "project"
    initialize_project(project, name="subjects")
    ws = workspace(project / "work")
    _succeeded(ws)
    seal_workspace(ws, keys=seals.SealKeys(_FOREIGN_KEYS, ()))
    assert verify_workspace_seal(ws, trusted_keys=[_PROJECT_KEY]).verdict == VALID_TRUSTED
    seal = read_seal(workspace_seal_path(ws))
    kind, subject, records = seal.kind, dict(seal.subject), list(seal.records)
    if change == "workspace_id":
        subject["workspace_id"] = "another"
    elif change == "kind":
        kind = "job"
    elif change == "duplicate":
        records.append(records[0])
        subject["unsealed_jobs"] = 2
    else:
        subject["unsealed_jobs"] = 0
    write_seal(
        workspace_seal_path(ws),
        build_seal_body(kind, subject, records, format_version=2, keys=_FIXED_KEYS),
        _FIXED_KEYS,
    )

    verification = verify_workspace_seal(ws, trusted_keys=[_PROJECT_KEY])

    assert verification.verdict == INVALID and not verification.valid
    assert (
        verification.reason
        == {
            "workspace_id": "the workspace seal does not name this workspace with a complete subject",
            "kind": "the workspace seal does not name this workspace with a complete subject",
            "duplicate": "the workspace seal has malformed or duplicate records",
            "count": "the workspace seal's subject does not count its unsealed jobs",
        }[change]
    )


# -- mixed installations ----------------------------------------------------------


@pytest.mark.parametrize(
    "simulate",
    [
        "sys.modules['httk.core.format_messages'] = None",
        "import httk.core.crypto as crypto; del crypto.PublicKey",
        "import httk.core.project.sealing as sealing; del sealing.release_authorities",
        "import httk.core.project.sealing as sealing; del sealing.resolve_signing_keys",
    ],
)
@pytest.mark.parametrize("module", ["httk.workflow.seals", "httk.workflow.workflow_cli._seal"])
def test_an_older_httk_core_is_named_with_its_remedy(simulate: str, module: str) -> None:
    """A released httk-core lacks the version 2 seal names: importing the seal modules says so, not a bare name."""

    # The current httk-core loads first (its own modules need these names); then the names a released one lacks go.
    loaded = "import sys, httk.core.project.manifests, httk.core.project.sealing"
    result = subprocess.run(
        [sys.executable, "-c", f"{loaded}; {simulate}; import {module}"],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )

    assert result.returncode != 0
    assert "ImportError: httk-core is too old for this httk-workflow" in result.stderr


@requires_composite
def test_an_older_httk_store_never_receives_keys_it_cannot_sign_with(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An httk-store without ``LEDGER_FORMAT_VERSIONS`` signs Ed25519 only: other keys are refused before opening."""

    def untouched(*_args: object, **_options: object) -> None:
        raise AssertionError("the ledger was opened")

    id_ledger = ModuleType("httk.store.id_ledger")
    released = ModuleType("httk.store")
    released.__dict__.update(IdLedger=SimpleNamespace(open=untouched, create=untouched), id_ledger=id_ledger)
    monkeypatch.setitem(sys.modules, "httk.store", released)
    location = tmp_path / "ledger" / "ids.sqlite"

    with pytest.raises(ValueError, match=f"httk-store is too old to sign id ledgers with {MLDSA87_ED448_SHAKE256}"):
        storing._open_id_ledger(str(location), [("project", _composite()), _FIXED_KEYS[1]], "test", "1", ["s"])
    assert not location.exists()

    # Ed25519 keys alone are what an older httk-store signs with; a current one (it has the versions) signs any.
    storing._require_ledger_signing(id_ledger, _FIXED_KEYS)
    storing._require_ledger_signing(SimpleNamespace(LEDGER_FORMAT_VERSIONS=(1, 2)), [("project", _composite())])


# -- one trust snapshot, explicit signer failures, layer requests ---------------------------------------------


def test_revocations_come_from_the_governing_root_never_from_the_payload(tmp_path: Path) -> None:
    """The governing root's anchors, policy and revoked keys are one snapshot, used by verification, collection
    and input moves alike: project metadata a payload holds never hides a revocation, nor changes the verdict path.
    """

    import httk.core.project.rekey as rekey_module
    from httk.core.project import initialize_project as initialize_anchor

    project = tmp_path / "project"
    initialize_anchor(project, name="p", algorithm=ED25519)
    old = PrivateKey.from_text((project / "httk_project" / "keys" / "project.seed").read_text(encoding="ascii"))
    payload = _payload(project)
    _seal(payload, (("project", old),))
    _release(payload, (("project", old),))
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(rekey_module, "upgrade_project", lambda root: None)
        rekey_project(project, algorithm=ED25519, revoke=True)
    layered = read_layered_seal(job_seal_path(payload))
    record = cast(collecting.JobRecord, SimpleNamespace(payload=payload, job_key="pinned--job", workspace_root=project))

    def refused() -> None:
        # The seal is untrusted now, and its revoked base signer is no fallback authority: nothing excuses the file.
        assert valid_job_releases(payload, layered, ["files/runner"], trusted_keys=None, anchor_root=project) == {}
        assert valid_job_releases(payload, layered, ["files/runner"], trusted_keys=[], anchor_root=project) == {}
        assert _missing(payload, anchor_root=project) == {"files/runner"}
        assert collecting._valid_releases(record, layered, ["files/runner"]) == {}
        with pytest.raises(ValueError, match="must be signed by"):
            scaffold._require_release_signer("files/runner", layered, (("project", old),), seals._tree_anchors(project))

    refused()
    # A legacy project marker in the payload: discovered from the payload, it would hide the revocation.
    (payload / "ht.project").mkdir()
    assert seals._tree_anchors(payload).revoked == ()
    refused()
    # A malformed nested project is never read from the governing root.
    (payload / "ht.project").rmdir()
    (payload / "httk_project").mkdir()
    (payload / "httk_project" / "project.json").write_text("{not json", encoding="utf-8")
    refused()


def _released_by(ws: Workspace, keys: tuple[SealKey, ...]) -> tuple[Path, str, str]:
    """A succeeded job of *ws* sealed by the identity and the rogue key, whose ``extra.dat`` *keys* released.

    :return: The payload, the seal's binding and the release record's ``layer`` request document.
    """

    ref = _succeeded(ws)
    payload = find(ws, ref.job_id).path
    (payload / "extra.dat").write_text("moved\n", encoding="utf-8")
    binding, _signed = seal_payload(
        payload,
        job_id=ref.job_id,
        job_key=ref.job_key,
        keys=(("identity", _IDENTITY_SEED), ("file", _ROGUE_SEED)),
        durable=False,
        root=ws.root,
    )
    (record,) = [item for item in read_layered_seal(job_seal_path(payload)).seal.records if item["path"] == "extra.dat"]
    (payload / "extra.dat").unlink()
    record_job_release(
        ws,
        payload,
        path="extra.dat",
        size=int(cast(int, record["size"])),
        sha256=str(record["sha256"]),
        released_to=_TARGET,
        keys=keys,
    )
    return payload, binding, seals.layer_release_document("extra.dat")


def test_a_queued_layer_never_makes_an_ineffective_release_effective(tmp_path: Path) -> None:
    """The owner checks the release as it stands under the current authorities before the proposed layer.

    The record's own signer (here an untrusted cosigner of the seal) is no release authority; a layer by an
    authorized key would make the combined record effective, and is refused.
    """

    _install_identity("local", _IDENTITY_SEED)
    ws = workspace(tmp_path / "work")
    payload, binding, document = _released_by(ws, (("file", _ROGUE_SEED),))
    path = payload / ".httk-job" / document
    data = path.read_bytes()
    layer = sign_layer(core_layers.LayeredDocument(data), [("identity", PrivateKey(ED25519, _IDENTITY_SEED))])

    problem = seals.apply_job_layer(
        payload,
        root=ws.root,
        binding=binding,
        document=document,
        layer=layer.line.decode("utf-8").removesuffix("\n"),
        expected_sha256=hashlib.sha256(data).hexdigest(),
        durable=False,
    )

    assert problem is not None and "not an effective release record now" in problem
    assert path.read_bytes() == data


def test_a_layer_keeps_the_documents_exact_mode_whatever_the_umask(tmp_path: Path) -> None:
    import os

    _install_identity("local", _IDENTITY_SEED)
    ws = workspace(tmp_path / "work")
    payload, binding, document = _released_by(ws, (("identity", _IDENTITY_SEED),))
    path = payload / ".httk-job" / document
    path.chmod(0o644)
    data = path.read_bytes()
    layer = sign_layer(core_layers.LayeredDocument(data), [("file", PrivateKey(ED25519, _ROGUE_SEED))])
    previous = os.umask(0o077)
    try:
        problem = seals.apply_job_layer(
            payload,
            root=ws.root,
            binding=binding,
            document=document,
            layer=layer.line.decode("utf-8").removesuffix("\n"),
            expected_sha256=hashlib.sha256(data).hexdigest(),
            durable=False,
        )
    finally:
        os.umask(previous)

    assert problem is None
    assert path.stat().st_mode & 0o777 == 0o644 and parse_layered(path.read_bytes()).layers == (layer,)


@requires_composite
def test_release_planning_counts_only_authorized_verified_signers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An authorized signature this host cannot check plus a verified trusted cosigner that is no release
    authority is an unverifiable record for verification, so the planner never classifies it as trusted."""

    from httk.workflow import project_member

    composite = _composite()
    rogue_key = "ed25519:" + base64.b64encode(ed25519_public_key(_ROGUE_SEED)).decode("ascii")
    payload = _payload(tmp_path)
    _seal(payload, (_FIXED_KEYS[0], ("identity", composite)))
    _release(payload, (("identity", composite), ("file", _ROGUE_SEED)))
    record_path = job_releases_path(payload) / f"{hashlib.sha256(b'files/runner').hexdigest()}.json"
    _unavailable(monkeypatch)
    seal = read_layered_seal(job_seal_path(payload))
    release = read_job_release(payload, "files/runner")
    assert release is not None
    anchors = [_PROJECT_KEY, composite.public_key.text, rogue_key]

    # Verification: the record counts only by its uncheckable authorized signature.
    assert verify_job_seal(payload, trusted_keys=anchors).verdict == UNVERIFIABLE
    context = core_upgrade.upgrade_context(None, trusted_keys=anchors)
    snapshot = project_member._planning_anchors(context)
    authorized = seals._authorized_anchors(seals._authorities(seal, snapshot), snapshot)
    assert rogue_key not in authorized and composite.public_key.text in authorized

    item = project_member._classify_release(
        release, record_path, context, subject="job:files/runner", authorized=authorized
    )
    unrestricted = project_member._classify_release(
        release, record_path, context, subject="job:files/runner", authorized=context.trusted_keys
    )
    assert unrestricted.status != BLOCKED  # what counting the unrelated cosigner decided
    assert item.status == BLOCKED, item.reason


def test_explicit_refs_that_cannot_sign_fail_manual_signing(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """A ref that names a key that cannot sign fails a manual operation; only best-effort sealing leaves it out."""

    ws = workspace(tmp_path / "work")
    _install_identity("local", _IDENTITY_SEED)
    missing = str(tmp_path / "absent.seed")

    with pytest.raises(SealSignerError):
        seals.default_workspace_keys(ws, [missing, "identity"])
    with caplog.at_level(logging.WARNING, logger="httk.workflow"):
        resolved = seals.default_workspace_keys(ws, [missing, "identity"], best_effort=True)
    assert resolved.missing_roles == ("file",) and [role for role, _key in resolved.keys] == ["identity"]
    assert "cannot sign and is left out" in caplog.text
    # A ref with no key at all stays a missing role, as released.
    assert seals.default_workspace_keys(ws, ["project", "identity"]).missing_roles == ("project",)

    ws.set_setting("seal.keys", f"{missing},identity")
    with pytest.raises(SealSignerError):
        seal_workspace(ws)
    assert not workspace_seal_path(ws).exists()


def test_keys_resolved_before_a_rekey_never_sign_afterwards(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """Resolved signing keys are checked again immediately before they sign: a stale project key is refused."""

    import httk.core.project.rekey as rekey_module

    project = tmp_path / "project"
    initialize_project(project, name="stale")
    ws = workspace(project / "work")
    resolved = seals.default_workspace_keys(ws, ["project"])
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(rekey_module, "upgrade_project", lambda root: None)
        rekey_project(project, algorithm=ED25519)

    with pytest.raises(SealSignerError, match="not this project's current key"):
        seal_workspace(ws, keys=resolved)
    assert not workspace_seal_path(ws).exists()
    # The manager's best-effort sealing leaves the stale key out, with a WARNING, and seals unsigned.
    ref = _succeeded(ws)
    payload = find(ws, ref.job_id).path
    with caplog.at_level(logging.WARNING, logger="httk.workflow"):
        _sha256, signed = seal_payload(
            payload,
            job_id=ref.job_id,
            job_key=ref.job_key,
            keys=resolved.keys,
            durable=False,
            root=ws.root,
            best_effort=True,
        )
    assert signed is False and "not this project's current key" in caplog.text


def test_the_ledger_keys_of_a_sweep_never_narrow_silently(tmp_path: Path) -> None:
    project = tmp_path / "project"
    initialize_project(project, name="ledger")
    (project / "httk_project" / "keys" / "project.seed").write_text("not a seed\n", encoding="ascii")

    with pytest.raises(SealSignerError):
        seals.tree_ledger_keys(project)


def test_the_default_keys_below_a_v1_project_leave_the_roles_out_and_explicit_refs_fail(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Fable MINOR-2: the default ``project,identity`` below an httk v1 project (``ht.project``) is no failure:
    ``httk collect`` sweeps without the roles the legacy project stops, with a WARNING naming the import; refs the
    user named (``--keys``, ``seal.keys``) still fail."""

    from httk.workflow.workflow_cli import collect_command

    _install_identity("local", _IDENTITY_SEED)
    legacy = tmp_path / "legacy"
    ws = workspace(legacy / "work")  # created before the tree became a v1 project's
    (legacy / "ht.project").mkdir()
    tree = legacy / "calculations"
    tree.mkdir()
    argv = [str(tree), "--into", str(tmp_path / "store.sqlite"), "--id-base", "httk.probe"]
    with caplog.at_level(logging.WARNING, logger="httk.workflow"):
        assert collect_command(argv, CLIContext("httk", legacy)) == 0
    assert "seal key 'project' cannot be read" in caplog.text and "httk project import-v1" in caplog.text
    with pytest.raises(SealSignerError, match="import-v1"):
        seals.default_workspace_keys(ws, ["project", "identity"])
    with pytest.raises(SealSignerError, match="import-v1"):
        seals.default_workspace_keys(_stored_seal_keys(ws, "project,identity"))


def test_every_layer_a_job_document_needs_fits_its_request(tmp_path: Path) -> None:
    """Layers are budgeted against the serialized ``layer`` request, JSON escaping included."""

    payload = _payload(tmp_path)
    _seal(payload)
    data = job_seal_path(payload).read_bytes()
    document = core_layers.LayeredDocument(data)
    keys = [("file", PrivateKey(ED25519, hashlib.sha256(index.to_bytes(2, "big")).digest())) for index in range(320)]
    job_id = "00000000-0000-4000-8000-000000000002"

    def post(layer: core_layers.SignatureLayer) -> None:
        _requests.compose(
            action="layer",
            job_id=job_id,
            placement="jobs/0",
            operator="cli",
            reason="project upgrade",
            seed_path=None,
            document=seals.LAYER_SEAL_DOCUMENT,
            expected_sha256="0" * 64,
            layer=layer.line.decode("utf-8").removesuffix("\n"),
        )

    # A layer filling the layer limit is valid, yet too large for a request once escaped.
    with pytest.raises(FormatError, match="larger than"):
        post(core_layers.sign_layers(document, keys)[0])

    layers = seals._sign_request_layers(
        document, keys, job_id=job_id, placement="jobs/0", document=seals.LAYER_SEAL_DOCUMENT
    )

    assert sum(len(layer.signers) for layer in layers) == len(keys)
    for layer in layers:
        post(layer)
    job_seal_path(payload).write_bytes(core_layers.LayeredDocument(data, layers).data)
    assert verify_job_seal(payload, trusted_keys=[_PROJECT_KEY]).verdict == VALID_TRUSTED


def test_a_workspace_seal_digest_reads_at_most_a_seal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from httk.core.project import sealing as core_sealing

    from httk.workflow import project_member

    ws = workspace(tmp_path / "work")
    seal_workspace(ws)
    member = project_member.handler()
    assert member.seal_digest(ws.root)[0] == ws.workspace_id
    monkeypatch.setattr(core_sealing, "MAX_SEAL_BYTES", 16)
    with pytest.raises(ValueError):
        member.seal_digest(ws.root)


def test_a_signed_release_of_an_unsigned_seal_takes_no_layer(tmp_path: Path) -> None:
    from httk.workflow import project_member

    payload = _payload(tmp_path)
    _seal(payload, ())
    _release(payload, _FIXED_KEYS)
    ref = cast(_kernel.JobRef, SimpleNamespace(path=payload, job_key="pinned--job"))
    context = core_upgrade.upgrade_context(None, trusted_keys=[_PROJECT_KEY, _IDENTITY_KEY])

    (item,) = project_member._plan_releases(ref, read_layered_seal(job_seal_path(payload)), context)

    assert item.status == NOT_APPLICABLE and "unsigned seal" in item.reason

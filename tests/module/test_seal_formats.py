"""Seal and release record formats: version 2 writers, version 1 golden fixtures, upgrades and unverifiable seals.

The legacy fixtures were made by the last pre-post-quantum commits (see
``tests/data/legacy_seals/README.md``) and must verify unchanged. The pinned
version 2 documents (``tests/data/pq_seals``) are Ed25519-signed, hence
byte-deterministic, and catch a writer and reader that change together.
"""

import base64
import bz2
import hashlib
import json
import logging
import subprocess
import sys
import zipfile
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast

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
    ensure_identity_key,
    identity_key_paths,
    read_identity_config,
    rekey_identity,
    write_identity_config,
)
from httk.core.project import set_signature_policy
from httk.core.project.cli import command as project_command
from httk.core.project.manifests import create_manifest
from httk.core.project.rekey import rekey_project
from httk.core.project.sealing import (
    SealKey,
    build_seal_body,
    parse_seal,
    resolve_signing_keys,
    sign_seal_body,
    signing_key,
    write_seal,
)

from conftest import TESTS_DIR, configure_identity
from httk.workflow import Workspace, _kernel, collecting, scaffold, seals, storing
from httk.workflow._state import Release, StateDoc
from httk.workflow.errors import SealError
from httk.workflow.manifests import is_legacy_manifest, verify_manifest
from httk.workflow.project_member import WorkspaceMemberHandler
from httk.workflow.projects import initialize_project, write_project_section
from httk.workflow.registry import create_workspace
from httk.workflow.seals import (
    INVALID,
    UNVERIFIABLE,
    VALID_TRUSTED,
    VALID_UNKNOWN_KEY,
    job_releases_path,
    job_seal_path,
    read_job_release,
    read_job_releases,
    read_seal,
    record_job_release,
    seal_job,
    seal_payload,
    seal_workspace,
    upgrade_workspace_seal,
    valid_job_releases,
    verify_job_seal,
    verify_tree,
    verify_workspace_seal,
    workspace_seal_path,
)
from httk.workflow.workflow_cli import command
from httk.workflow.workflow_cli._seal import render_seal_entries
from v3_helpers import cli_owner, find, install, run, state_of, submit, workspace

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
_ROGUE_SEED = bytes(range(64, 96))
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


def _durable(durable: bool = False) -> Workspace:
    """A stand-in for the workspace :func:`record_job_release` reads only the durability setting of."""

    return cast(Workspace, SimpleNamespace(durable=durable))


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

    (record,) = [item for item in read_seal(job_seal_path(payload)).records if item["path"] == path]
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


# -- the workspace seal upgrade ----------------------------------------------


def test_the_workspace_seal_upgrade_rebuilds_the_v1_seal(legacy: Path, fixed_clock: None) -> None:
    _install_identity("fixture", _IDENTITY_SEED)
    ws = Workspace(legacy / "work")
    old = workspace_seal_path(ws).read_bytes()
    job_seal = job_seal_path(legacy / _SEALED_PAYLOAD).read_bytes()

    assert upgrade_workspace_seal(ws, trusted_keys=[_PROJECT_KEY]) is True

    data = workspace_seal_path(ws).read_bytes()
    assert data == (_PINNED / "workspace_seal_v2_upgraded.json").read_bytes()
    seal = parse_seal(data, location="upgraded")
    previous = parse_seal(old, location="old")
    assert seal.upgraded_from == {
        "format_version": 1,
        "digest_algorithm": "sha256",
        "digest": hashlib.sha256(old).hexdigest(),
        "created_at": previous.created_at,
        "signers": [{"role": "project", "key": _PROJECT_KEY}, {"role": "identity", "key": _IDENTITY_KEY}],
    }
    assert seal.subject == previous.subject
    assert [{**record, "seal_shake256": None} for record in seal.records] == [
        {**record, "seal_shake256": None} for record in previous.records
    ]
    assert seal.records[0]["seal_shake256"] == hashlib.shake_256(job_seal).hexdigest(64)
    assert job_seal_path(legacy / _SEALED_PAYLOAD).read_bytes() == job_seal  # a job seal is never rewritten
    assert verify_workspace_seal(ws, trusted_keys=[_PROJECT_KEY]).verdict == VALID_TRUSTED
    assert upgrade_workspace_seal(ws, trusted_keys=[_PROJECT_KEY]) is False


@requires_composite
def test_the_upgrade_continues_only_the_signers_present_here(legacy: Path) -> None:
    """The fixture identity is not local: only the project key re-signs, and a rekeyed identity signs anew."""

    ws = Workspace(legacy / "work")
    assert upgrade_workspace_seal(ws, trusted_keys=[_PROJECT_KEY])
    assert [item["role"] for item in read_seal(workspace_seal_path(ws)).signers] == ["project"]

    other = legacy.parent / "rekeyed"
    with zipfile.ZipFile(_LEGACY) as archive:
        archive.extractall(other)
    _install_identity("fixture", _IDENTITY_SEED)
    rekey_identity("fixture", algorithm=MLDSA87_ED448_SHAKE256)
    assert "fixture-ed25519" in cast(dict[str, object], read_identity_config()["identities"])
    rekeyed = Workspace(other / "work")
    assert upgrade_workspace_seal(rekeyed, trusted_keys=[_PROJECT_KEY])
    signers = read_seal(workspace_seal_path(rekeyed)).signers
    assert [item["role"] for item in signers] == ["project", "identity"]
    assert str(signers[1]["key"]).startswith(f"{MLDSA87_ED448_SHAKE256}:")


@pytest.mark.parametrize(
    "case",
    [
        "untrusted",
        pytest.param("policy", marks=requires_composite),
        "job_seal",
        "extra_job",
        "no_continuity",
        "malformed",
        "subject",
        "unsigned",
        "anchored_project_role",
        "linked_seed",
    ],
)
def test_the_workspace_seal_upgrade_refuses(legacy: Path, case: str) -> None:
    ws = Workspace(legacy / "work")
    trusted = [_PROJECT_KEY]
    match = {
        "untrusted": "does not verify as trusted .* --trusted-key",
        "policy": "does not verify as trusted",
        "job_seal": "no longer matches",
        "extra_job": "jobs its seal does not record",
        "no_continuity": "nothing here may re-sign it",
        "malformed": "malformed or duplicate",
        "subject": "does not name this workspace",
        "unsigned": "unsigned, so it cannot be upgraded: .*`httk workspace unseal` and then `httk workspace seal`",
        "anchored_project_role": "nothing here may re-sign it",
        "linked_seed": "cannot resolve the project key",
    }[case]
    if case == "untrusted":
        trusted = []
    elif case == "subject":
        _resign(ws, _FIXED_KEYS, subject={"workspace_id": "another", "unsealed_jobs": 1})
    elif case == "unsigned":
        _resign(ws, ())
    elif case == "anchored_project_role":
        # An explicit anchor makes the seal valid, never a key that continues it: it is no key of this project.
        _resign(ws, (("project", _ROGUE_SEED),))
        trusted = ["ed25519:" + base64.b64encode(ed25519_public_key(_ROGUE_SEED)).decode("ascii")]
    elif case == "linked_seed":
        # The project seed is read without following links, so a linked one never signs.
        seed = legacy / "httk_project" / "keys" / "project.seed"
        elsewhere = legacy.parent / "elsewhere.seed"
        seed.rename(elsewhere)
        seed.symlink_to(elsewhere)
    elif case == "policy":
        _composite_only(legacy)
    elif case == "job_seal":
        _rewrite(job_seal_path(legacy / _SEALED_PAYLOAD), lambda document: document.update(created_at=_FIXED_NOW))
    elif case == "extra_job":
        submit(ws, ("demo--0123456789abcdef", "demo"), {"start": "succeed"}, placement="jobs/extra")
    elif case == "no_continuity":
        # Signed only by the identity, trusted explicitly, but not local here: nobody here may re-sign it.
        _resign(ws, _FIXED_KEYS[1:])
        trusted = [_IDENTITY_KEY]
    else:
        seal = read_seal(workspace_seal_path(ws))
        _resign(ws, _FIXED_KEYS, records=[*seal.records, seal.records[0]])
    before = workspace_seal_path(ws).read_bytes()

    with pytest.raises(SealError, match=match):
        upgrade_workspace_seal(ws, trusted_keys=trusted)

    assert workspace_seal_path(ws).read_bytes() == before


def _composite_only(legacy: Path) -> None:
    """Unseal the legacy project, rotate its key to the composite algorithm, and accept only that algorithm."""

    assert project_command(["unseal", "--yes"], CLIContext("httk", legacy)) == 0
    rekey_project(legacy, algorithm=MLDSA87_ED448_SHAKE256)
    set_signature_policy(legacy, [MLDSA87_ED448_SHAKE256])


def _resign(ws: Workspace, keys: tuple[SealKey, ...], **changes: object) -> None:
    """Replace the workspace's v1 seal by one with *changes* to its body, signed by *keys* (the frozen v1 writer)."""

    body = {**json.loads(read_seal(workspace_seal_path(ws)).body_bytes), **changes}
    digest, signatures = sign_seal_body(body, keys)
    workspace_seal_path(ws).write_bytes(json.dumps({**body, "body_sha256": digest, "signatures": signatures}).encode())


def test_a_workspace_seal_upgrade_that_does_not_verify_is_restored(
    legacy: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws = Workspace(legacy / "work")
    before = workspace_seal_path(ws).read_bytes()
    failing = seals.SealVerification(False, INVALID, "simulated", (), (), ())
    monkeypatch.setattr(seals, "verify_workspace_seal", lambda *_args, **_options: failing)

    with pytest.raises(SealError, match="old seal was restored"):
        upgrade_workspace_seal(ws, trusted_keys=[_PROJECT_KEY])

    assert workspace_seal_path(ws).read_bytes() == before


def test_workspace_seal_upgrade_through_the_cli(legacy: Path, capsys: pytest.CaptureFixture[str]) -> None:
    context = CLIContext("httk", legacy / "work")
    assert command(["workspace", "seal", "--upgrade"], context) == 1
    assert "project seal --upgrade" in capsys.readouterr().err
    assert project_command(["unseal", "--yes"], CLIContext("httk", legacy)) == 0
    assert command(["workspace", "seal", "--upgrade", "--keys", "project"], context) == 1
    assert "--keys does not apply" in capsys.readouterr().err
    assert command(["workspace", "seal", "--trusted-key", _PROJECT_KEY], context) == 1
    assert "only to --upgrade" in capsys.readouterr().err

    assert command(["workspace", "seal", "--upgrade"], context) == 0
    assert "upgraded the workspace seal to version 2" in capsys.readouterr().out
    assert command(["workspace", "seal", "--upgrade"], context) == 0
    assert "already version 2" in capsys.readouterr().out
    assert command(["workspace", "verify", "--deep"], context) == 0


# -- the project seal upgrade, through the real workspace handler ---------------


def test_project_seal_upgrade_end_to_end(legacy: Path, capsys: pytest.CaptureFixture[str]) -> None:
    job_seal = job_seal_path(legacy / _SEALED_PAYLOAD).read_bytes()

    assert project_command(["seal", "--upgrade"], CLIContext("httk", legacy)) == 0

    out = capsys.readouterr().out
    assert "upgraded the seal of member work" in out and "upgraded the project seal to version 2" in out
    assert read_seal(legacy / "httk_project" / "seal.json").format_version == 2
    assert read_seal(workspace_seal_path(Workspace(legacy / "work"))).format_version == 2
    assert job_seal_path(legacy / _SEALED_PAYLOAD).read_bytes() == job_seal
    report = verify_tree(legacy, trusted_keys=[_PROJECT_KEY], deep=True)
    assert report.ok, report.entries
    assert [entry["verdict"] for entry in report.entries] == [VALID_TRUSTED] * 3
    assert project_command(["verify"], CLIContext("httk", legacy)) == 0


def test_project_seal_upgrade_resumes_after_a_stop_between_workspace_and_project(
    legacy: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    trusted = [_PROJECT_KEY]
    # The run stopped right after the workspace seal was upgraded.
    assert WorkspaceMemberHandler().upgrade_seal(legacy / "work", trusted_keys=trusted) is True
    stopped = verify_tree(legacy, trusted_keys=trusted, deep=False)
    assert not stopped.ok and "rerun `httk project seal --upgrade`" in str(stopped.entries[0]["reason"])

    assert project_command(["seal", "--upgrade"], CLIContext("httk", legacy)) == 0

    capsys.readouterr()
    assert verify_tree(legacy, trusted_keys=trusted, deep=True).ok
    project_seal = read_seal(legacy / "httk_project" / "seal.json")
    assert project_seal.format_version == 2 and project_seal.upgraded_from is not None


@requires_composite
def test_a_rekeyed_project_upgrades_its_workspace_seals(legacy: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """``project rekey`` re-signs the project seal as version 2 over a version 1 workspace seal; the upgrade continues."""

    job_seal = job_seal_path(legacy / _SEALED_PAYLOAD).read_bytes()
    assert project_command(["rekey"], CLIContext("httk", legacy)) == 0
    assert read_seal(legacy / "httk_project" / "seal.json").format_version == 2
    context = CLIContext("httk", legacy / "work")
    capsys.readouterr()
    assert command(["workspace", "seal", "--upgrade"], context) == 1
    assert "project seal --upgrade" in capsys.readouterr().err

    assert project_command(["seal", "--upgrade"], CLIContext("httk", legacy)) == 0

    assert "upgraded the seal of member work" in capsys.readouterr().out
    upgraded = read_seal(workspace_seal_path(Workspace(legacy / "work")))
    assert upgraded.format_version == 2 and upgraded.upgraded_from is not None
    assert [str(item["key"]).partition(":")[0] for item in upgraded.signers] == [MLDSA87_ED448_SHAKE256]
    assert job_seal_path(legacy / _SEALED_PAYLOAD).read_bytes() == job_seal
    report = verify_tree(legacy, trusted_keys=seals._trust_anchors(legacy), deep=True)
    assert [entry["verdict"] for entry in report.entries] == [VALID_TRUSTED] * 3, report.entries
    assert project_command(["verify"], CLIContext("httk", legacy)) == 0
    assert command(["workspace", "verify", "--deep"], context) == 0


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
def test_job_verify_exits_4_for_an_unverifiable_seal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = tmp_path / "project"
    initialize_project(project, name="keys")
    _install_identity("fixture", _IDENTITY_SEED)
    create_workspace("default", project / "work")
    write_project_section(project, "workspace", {"default": "default"})
    ws = Workspace(project / "work")
    ref = _succeeded(ws)
    assert seal_job(ws, ref) is None
    signers = read_seal(job_seal_path(find(ws, ref.job_id).path)).signers
    assert [str(item["key"]).partition(":")[0] for item in signers] == [MLDSA87_ED448_SHAKE256, ED25519]
    assert command(["job", "verify", ref.job_id], CLIContext("httk", project)) == 0
    _unavailable(monkeypatch)
    capsys.readouterr()

    assert command(["job", "verify", ref.job_id], CLIContext("httk", project)) == 4

    out = capsys.readouterr().out
    assert out.strip().splitlines()[-1] == "UNVERIFIABLE"
    assert f"signer: {ED25519} " in out and MLDSA87_ED448_SHAKE256 in out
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
        assert seal is not None and seal.format_version == 2
        assert set(collecting._valid_releases(record, seal, ["files/runner"])) == {"files/runner"}
    assert "cannot be checked here" in caplog.text and "used by their digests" in caplog.text

    _rewrite(job_seal_path(payload), lambda document: document.update(created_at=_FIXED_NOW))
    assert collecting._usable_seal(record, "test") is None  # an invalid seal is still not used


@requires_composite
def test_seal_payload_leaves_out_a_key_that_cannot_sign(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    composite = _composite()
    _unavailable(monkeypatch)
    payload = _payload(tmp_path)

    with caplog.at_level(logging.WARNING, logger="httk.workflow"):
        seal_payload(
            payload, job_id="j", job_key="k", keys=[("project", composite), ("identity", _IDENTITY_SEED)], durable=False
        )
    assert [item["role"] for item in read_seal(job_seal_path(payload)).signers] == ["identity"]
    assert "does not sign" in caplog.text

    _sha256, signed = seal_payload(payload, job_id="j", job_key="k", keys=[("project", composite)], durable=False)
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
def test_a_seal_request_with_keys_that_cannot_sign_seals_unsigned(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = tmp_path / "project"
    initialize_project(project, name="keys")
    ws = workspace(project / "work")
    ref = _succeeded(ws)
    _unavailable(monkeypatch)

    assert seal_job(ws, ref) is None

    doc = state_of(find(ws, ref.job_id))
    assert doc.seal is not None and doc.seal["signed"] is False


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


def test_the_workspace_seal_upgrade_trusts_only_its_anchors(legacy: Path) -> None:
    """Local identities are not upgrade anchors: a seal signed only by one is refused until named."""

    _install_identity("fixture", _IDENTITY_SEED)
    ws = Workspace(legacy / "work")
    _resign(ws, _FIXED_KEYS[1:])

    with pytest.raises(SealError, match="does not verify as trusted"):
        upgrade_workspace_seal(ws, trusted_keys=[_PROJECT_KEY])
    assert upgrade_workspace_seal(ws, trusted_keys=[_PROJECT_KEY, _IDENTITY_KEY])
    assert [item["role"] for item in read_seal(workspace_seal_path(ws)).signers] == ["identity"]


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
def test_a_release_with_an_unchecked_cosigner_is_unverifiable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """An Ed25519 seal, its Ed25519 signer on the release, and a composite cosigner this host cannot check."""

    payload = _payload(tmp_path)
    _seal(payload, _FIXED_KEYS[:1])
    _release(payload, (_FIXED_KEYS[0], ("identity", _composite())))
    assert verify_job_seal(payload, trusted_keys=[_PROJECT_KEY]).verdict == VALID_TRUSTED
    _unavailable(monkeypatch)
    seal = read_seal(job_seal_path(payload))

    verification = verify_job_seal(payload, trusted_keys=[_PROJECT_KEY])

    assert (verification.verdict, verification.valid, verification.discrepancies) == (UNVERIFIABLE, False, ())
    assert "cannot check" in verification.reason
    assert valid_job_releases(payload, seal, ["files/runner"], trusted_keys=[_PROJECT_KEY]) == {}
    record = cast(collecting.JobRecord, SimpleNamespace(payload=payload, job_key="pinned--job", workspace_root=payload))
    with caplog.at_level(logging.WARNING, logger="httk.workflow"):
        assert set(collecting._valid_releases(record, seal, ["files/runner"])) == {"files/runner"}
    assert "cannot check" in caplog.text and "used by their digests" in caplog.text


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
    seal = read_seal(job_seal_path(payload))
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
    seal = read_seal(job_seal_path(payload))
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
    _seal(payload)  # its subject names another job id
    assert verify_job_seal(payload, trusted_keys=[_PROJECT_KEY]).verdict == INVALID
    seal_payload(payload, job_id=ref.job_id, job_key=ref.job_key, keys=_FIXED_KEYS, durable=False)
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
    seal_workspace(ws, keys=seals.SealKeys(_FIXED_KEYS, ()))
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
        "import httk.core.project.sealing as sealing; del sealing.seal_upgrade_provenance",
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

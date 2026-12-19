"""Strict validation for the workspace daemon policy."""

import base64
import importlib
import json
import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from httk.core.crypto import (
    ED25519,
    MLDSA87_ED448_SHAKE256,
    SIGNATURE_ALGORITHMS,
    PublicKey,
    generate_private_key,
    signature_algorithm_available,
)

from httk.workflow import _daemon_policy as policy_module
from httk.workflow._daemon_policy import (
    MAX_POLICY_BYTES,
    PUBLIC_KEY_BYTES,
    SIGNATURE_BYTES,
    ApprovedLauncher,
    canonical_key_text,
    load_policy,
    policy_document,
)

#: Tests that create or check composite keys: the backend (cryptography>=48 with OpenSSL >= 3.5) is optional.
_COMPOSITE = pytest.mark.skipif(
    not signature_algorithm_available(MLDSA87_ED448_SHAKE256),
    reason="needs the composite signature backend (cryptography>=48 with OpenSSL >= 3.5)",
)

AUTHORIZED_KEY = "ed25519:" + base64.b64encode(bytes(range(32))).decode("ascii")
DIGEST = "0123456789abcdef" * 4


def _document(tmp_path: Path) -> dict[str, object]:
    runtime = tmp_path / "runtime"
    broker = tmp_path / "broker"
    return {
        "format": "httk-workspace-daemon-policy",
        "format_version": 6,
        "workspace": str(tmp_path / "site/workspace"),
        "workspace_id": "12345678-1234-1234-1234-123456789abc",
        "enrollment_id": "0123456789abcdef0123456789abcdef",
        "bwrap": str(runtime / "bin/bwrap"),
        "python": str(runtime / "bin/python"),
        "sbatch": str(broker / "bin/sbatch"),
        "squeue": str(broker / "bin/squeue"),
        "scancel": str(broker / "bin/scancel"),
        "cluster": "cluster-1",
        "authorized_keys": [AUTHORIZED_KEY],
        "launchers": {
            "cpu": {
                "settings": {"manager.confine": "bwrap", "slurm.cpus_per_task": "8", "slurm.mem": "16G"},
                "digest": DIGEST,
            },
            "long-1": {
                "settings": {
                    "manager.confine": "bwrap",
                    "slurm.partition": "compute.1",
                    "slurm.time_limit": 1440,
                    "environment.prelude": "module load approved\nexport SITE=yes",
                    "manager.workers": None,
                    "confine.isolate_network": 0.0,
                },
                "digest": "f" * 64,
            },
        },
    }


def _write(tmp_path: Path, document: object) -> Path:
    path = tmp_path / "policy.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def test_policy_loads_exact_fields_and_defaults(tmp_path: Path) -> None:
    policy = load_policy(_write(tmp_path, _document(tmp_path)))

    assert policy.workspace == tmp_path / "site/workspace"
    assert policy.exchange == tmp_path / "site/workspace/exchange"
    assert policy.requests == tmp_path / "site/workspace/exchange/requests"
    assert policy.responses == tmp_path / "site/workspace/exchange/responses"
    assert policy.daemon == tmp_path / "site/workspace/.httk-workspace/daemon"
    assert policy.broker == policy.daemon / "broker"
    assert policy.snapshots == policy.daemon / "snapshots"
    assert policy.response_seed == policy.daemon / "response.seed"
    assert policy.max_records == 4096
    assert policy.max_submissions == 128
    assert policy.poll_seconds == 1.0
    assert policy.command_timeout == 30.0
    assert policy.max_output_bytes == 65536
    assert policy.request_max_age == 3600
    assert policy.authorized_keys == (AUTHORIZED_KEY,)
    assert policy.launcher("cpu") == ApprovedLauncher(
        "cpu", (("manager.confine", "bwrap"), ("slurm.cpus_per_task", "8"), ("slurm.mem", "16G")), DIGEST
    )
    assert dict(policy.launcher("long-1").settings)["manager.workers"] is None
    with pytest.raises(ValueError, match="unknown daemon launcher"):
        policy.launcher("missing")


def test_runtime_policy_document_round_trips_frozen_launchers(tmp_path: Path) -> None:
    policy = load_policy(_write(tmp_path, _document(tmp_path)))
    serialized = policy_document(policy)
    assert serialized["format_version"] == 6 and "exchange" not in serialized
    assert "state" not in serialized and "snapshots" not in serialized
    round_trip = tmp_path / "round-trip.json"
    round_trip.write_text(json.dumps(serialized), encoding="utf-8")
    assert load_policy(round_trip) == policy
    settings = dict(policy.launcher("long-1").settings)
    assert settings["environment.prelude"] == "module load approved\nexport SITE=yes"
    assert settings["slurm.time_limit"] == 1440 and settings["confine.isolate_network"] == 0.0


def test_configuration_digest_binds_the_launcher_and_the_submission_identity(tmp_path: Path) -> None:
    policy = load_policy(_write(tmp_path, _document(tmp_path)))
    digest = policy.configuration_digest("cpu")
    assert len(digest) == 64 and digest != policy.configuration_digest("long-1")
    assert (
        replace(
            policy,
            authorized_keys=("ed25519:" + base64.b64encode(bytes(reversed(range(32)))).decode("ascii"),),
            max_records=2048,
            max_submissions=64,
            poll_seconds=2.0,
            command_timeout=15.0,
            max_output_bytes=32768,
            request_max_age=7200,
            bwrap=policy.bwrap.with_name("other-bwrap"),
            squeue=policy.squeue.with_name("other-squeue"),
            scancel=policy.scancel.with_name("other-scancel"),
            sacct=Path("/usr/bin/sacct"),
            launchers=(policy.launcher("cpu"),),
        ).configuration_digest("cpu")
        == digest
    )
    other_launcher = replace(policy.launcher("cpu"), digest="e" * 64)
    for changed in (
        replace(policy, workspace_id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"),
        replace(policy, python=policy.python.with_name("other-python")),
        replace(policy, sbatch=policy.sbatch.with_name("other-sbatch")),
        replace(policy, cluster="cluster-2"),
        replace(policy, slurm_conf=Path("/etc/slurm/slurm.conf")),
        replace(policy, launchers=(other_launcher, policy.launcher("long-1"))),
    ):
        assert changed.configuration_digest("cpu") != digest
    renamed = replace(policy, launchers=(replace(policy.launcher("cpu"), name="cpu2"),))
    assert renamed.configuration_digest("cpu2") != digest


@pytest.mark.parametrize(
    ("entry", "message"),
    [
        ({"settings": {}}, "exactly settings and digest"),
        ({"settings": {}, "digest": DIGEST, "extra": 1}, "exactly settings and digest"),
        ({"settings": [], "digest": DIGEST}, "settings must be an object"),
        ({"settings": {}, "digest": "ABC"}, "invalid launcher digest"),
        ({"settings": {"bad key": "x"}, "digest": DIGEST}, "invalid launcher setting name"),
        ({"settings": {"slurm.mem": True}, "digest": DIGEST}, "JSON scalar"),
        ({"settings": {"slurm.mem": ["4G"]}, "digest": DIGEST}, "JSON scalar"),
        ({"settings": {"slurm.mem": "4\u0000G"}, "digest": DIGEST}, "JSON scalar"),
        ({"settings": {"slurm.export": "ALL"}, "digest": DIGEST}, "slurm.export must be exactly"),
        ({"settings": {"slurm.export": "none"}, "digest": DIGEST}, "slurm.export must be exactly"),
        ({"settings": {"slurm.export": " NONE"}, "digest": DIGEST}, "slurm.export must be exactly"),
        ({"settings": {"slurm.export": "NONE\n"}, "digest": DIGEST}, "slurm.export must be exactly"),
        ({"settings": {"slurm.export": ""}, "digest": DIGEST}, "slurm.export must be exactly"),
        ({"settings": {"slurm.export": 1}, "digest": DIGEST}, "slurm.export must be exactly"),
    ],
)
def test_launcher_entries_are_strict(tmp_path: Path, entry: object, message: str) -> None:
    document = _document(tmp_path)
    document["launchers"] = {"cpu": entry}
    with pytest.raises(ValueError, match=message):
        load_policy(_write(tmp_path, document))


def test_launcher_names_are_daemon_configuration_names(tmp_path: Path) -> None:
    document = _document(tmp_path)
    launchers = document["launchers"]
    assert isinstance(launchers, dict)
    launchers["Bad Name"] = launchers.pop("cpu")
    with pytest.raises(ValueError, match="invalid launcher name"):
        load_policy(_write(tmp_path, document))
    with pytest.raises(ValueError, match="sorted with unique keys"):
        ApprovedLauncher("cpu", (("slurm.mem", "1G"), ("manager.confine", "bwrap")), DIGEST)
    with pytest.raises(ValueError, match="sorted with unique keys"):
        ApprovedLauncher("cpu", (("slurm.mem", "1G"), ("slurm.mem", "2G")), DIGEST)
    with pytest.raises(ValueError, match="key/value pairs"):
        ApprovedLauncher("cpu", (("slurm.mem",),), DIGEST)  # type: ignore[arg-type]


@pytest.mark.parametrize("value", ["NONE", "NIL"])
def test_slurm_export_is_frozen_when_valid(value: str) -> None:
    launcher = ApprovedLauncher("cpu", (("slurm.export", value),), DIGEST)
    assert dict(launcher.settings)["slurm.export"] == value


@pytest.mark.parametrize("value", ["ALL", "none", "nil", " NONE", "NONE\n", "", "NONE,FOO", 1])
def test_slurm_export_is_refused_when_invalid(value: object) -> None:
    with pytest.raises(ValueError, match="slurm.export must be exactly"):
        ApprovedLauncher("cpu", (("slurm.export", value),), DIGEST)  # type: ignore[arg-type]


def test_slurm_export_null_reads_as_unset() -> None:
    launcher = ApprovedLauncher("cpu", (("slurm.export", None),), DIGEST)
    assert dict(launcher.settings)["slurm.export"] is None


def test_policy_without_slurm_export_loads_and_a_present_one_round_trips(tmp_path: Path) -> None:
    # A legacy snapshot without the key loads (it resolves to NONE only at submission time).
    legacy = load_policy(_write(tmp_path, _document(tmp_path)))
    assert "slurm.export" not in dict(legacy.launcher("cpu").settings)
    document = _document(tmp_path)
    launchers = document["launchers"]
    assert isinstance(launchers, dict)
    launchers["cpu"]["settings"]["slurm.export"] = "NIL"
    policy = load_policy(_write(tmp_path, document))
    assert dict(policy.launcher("cpu").settings)["slurm.export"] == "NIL"
    round_trip = tmp_path / "round-trip.json"
    round_trip.write_text(json.dumps(policy_document(policy)), encoding="utf-8")
    assert load_policy(round_trip) == policy


@pytest.mark.parametrize("field", ["workspace", "workspace_id", "launchers", "bwrap", "cluster"])
def test_required_policy_fields_cannot_be_omitted(tmp_path: Path, field: str) -> None:
    document = _document(tmp_path)
    del document[field]
    with pytest.raises(ValueError, match="missing or unknown"):
        load_policy(_write(tmp_path, document))


def test_authorized_keys_must_be_explicit_and_nonempty(tmp_path: Path) -> None:
    missing = _document(tmp_path)
    del missing["authorized_keys"]
    with pytest.raises(ValueError, match="authorized_keys.*required.*nonempty"):
        load_policy(_write(tmp_path, missing))

    empty = _document(tmp_path)
    empty["authorized_keys"] = []
    with pytest.raises(ValueError, match="authorized_keys.*nonempty"):
        load_policy(_write(tmp_path, empty))


def test_unknown_and_duplicate_keys_are_refused(tmp_path: Path) -> None:
    document = _document(tmp_path)
    document["argv"] = ["sh"]
    with pytest.raises(ValueError, match="missing or unknown"):
        load_policy(_write(tmp_path, document))

    raw = json.dumps(_document(tmp_path))[:-1] + ',"cluster":"other"}'
    path = tmp_path / "duplicate.json"
    path.write_text(raw, encoding="utf-8")
    with pytest.raises(ValueError, match="invalid policy document"):
        load_policy(path)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("format_version", True),
        ("format_version", 1),
        ("format_version", 2),
        ("format_version", 3),
        ("workspace_id", 7),
        ("launchers", []),
        ("poll_seconds", True),
        ("max_records", 1.0),
    ],
)
def test_policy_field_types_are_exact(tmp_path: Path, field: str, value: object) -> None:
    document = _document(tmp_path)
    document[field] = value
    with pytest.raises(ValueError):
        load_policy(_write(tmp_path, document))


@pytest.mark.parametrize("number", ["NaN", "Infinity", "1e9999"])
def test_nonfinite_json_numbers_are_refused(tmp_path: Path, number: str) -> None:
    raw = json.dumps(_document(tmp_path)).replace(
        '"cluster": "cluster-1"', f'"poll_seconds": {number}, "cluster": "cluster-1"'
    )
    path = tmp_path / "nonfinite.json"
    path.write_text(raw, encoding="utf-8")
    with pytest.raises(ValueError, match="invalid policy document"):
        load_policy(path)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("max_records", 0),
        ("max_records", 100001),
        ("max_submissions", 0),
        ("poll_seconds", 0.049),
        ("poll_seconds", 60.1),
        ("poll_seconds", 10**400),
        ("command_timeout", 0.09),
        ("command_timeout", 601),
        ("max_output_bytes", 1023),
        ("max_output_bytes", 1048577),
        ("request_max_age", 0),
        ("request_max_age", 86401),
        ("request_max_age", True),
    ],
)
def test_policy_numeric_bounds_are_enforced(tmp_path: Path, field: str, value: object) -> None:
    document = _document(tmp_path)
    document[field] = value
    with pytest.raises(ValueError):
        load_policy(_write(tmp_path, document))


def test_submission_quota_cannot_exceed_record_quota(tmp_path: Path) -> None:
    document = _document(tmp_path)
    document.update(max_records=5, max_submissions=6)
    with pytest.raises(ValueError, match="max_submissions"):
        load_policy(_write(tmp_path, document))


def test_authorized_keys_are_canonical_unique_ed25519_values(tmp_path: Path) -> None:
    document = _document(tmp_path)
    document["request_max_age"] = 7200
    policy = load_policy(_write(tmp_path, document))
    assert policy.authorized_keys == (AUTHORIZED_KEY,)
    assert policy.request_max_age == 7200

    for invalid in (
        AUTHORIZED_KEY.removeprefix("ed25519:"),
        "rsa:" + AUTHORIZED_KEY.removeprefix("ed25519:"),
        "ed25519:AAAA",
        "ed25519:not-base64",
    ):
        document = _document(tmp_path)
        document["authorized_keys"] = [invalid]
        with pytest.raises(ValueError, match="canonical public keys"):
            load_policy(_write(tmp_path, document))

    document = _document(tmp_path)
    document["authorized_keys"] = [AUTHORIZED_KEY, AUTHORIZED_KEY]
    with pytest.raises(ValueError, match="unique"):
        load_policy(_write(tmp_path, document))

    document = _document(tmp_path)
    document["authorized_keys"] = AUTHORIZED_KEY
    with pytest.raises(ValueError, match="array"):
        load_policy(_write(tmp_path, document))


def test_workspace_cannot_be_the_filesystem_root(tmp_path: Path) -> None:
    document = _document(tmp_path)
    document["workspace"] = "/"
    with pytest.raises(ValueError, match="filesystem root"):
        load_policy(_write(tmp_path, document))


def test_policy_has_no_broker_paths_or_job_sandbox_settings(tmp_path: Path) -> None:
    document = _document(tmp_path)
    policy = load_policy(_write(tmp_path, document))
    for field in ("broker_paths", "readonly_paths", "isolate_network", "mpi", "profiles"):
        assert field not in policy_document(policy)
        assert not hasattr(policy, field)
        with pytest.raises(ValueError, match="fields are missing or unknown"):
            load_policy(_write(tmp_path, {**document, field: []}))


def test_broker_executables_need_no_approved_runtime_roots(tmp_path: Path) -> None:
    # The broker sees the host read-only and managers run unconfined, so no tool is tied to a mount list.
    document = _document(tmp_path)
    for field in ("python", "sbatch", "squeue", "scancel", "bwrap"):
        document[field] = str(tmp_path / "unapproved" / field)
    document["slurm_conf"] = str(tmp_path / "unapproved/slurm.conf")
    assert load_policy(_write(tmp_path, document)).python == tmp_path / "unapproved/python"


@pytest.mark.parametrize("field", ["workspace", "python", "slurm_conf"])
def test_paths_must_be_absolute_strings_without_parent_segments(tmp_path: Path, field: str) -> None:
    document = _document(tmp_path)
    document[field] = "/safe/../bad"
    with pytest.raises(ValueError, match="absolute path"):
        load_policy(_write(tmp_path, document))

    document = _document(tmp_path)
    document[field] = 7
    with pytest.raises(ValueError, match="string"):
        load_policy(_write(tmp_path, document))


def test_policy_source_is_bounded_regular_and_nofollow(tmp_path: Path) -> None:
    target = _write(tmp_path, _document(tmp_path))
    link = tmp_path / "link.json"
    link.symlink_to(target)
    with pytest.raises(OSError):
        load_policy(link)

    directory = tmp_path / "directory"
    directory.mkdir()
    with pytest.raises(ValueError, match="regular"):
        load_policy(directory)

    large = tmp_path / "large.json"
    large.write_bytes(b"x" * (MAX_POLICY_BYTES + 1))
    with pytest.raises(ValueError, match="too large"):
        load_policy(large)


def test_policy_walk_closes_new_descriptor_after_old_close_error(monkeypatch: pytest.MonkeyPatch) -> None:
    module: Any = importlib.import_module("httk.workflow._daemon_policy")
    opened = iter((10, 11))
    closed: list[int] = []

    def fake_open(*_args: object, **_kwargs: object) -> int:
        return next(opened)

    def fake_close(descriptor: int) -> None:
        closed.append(descriptor)
        if descriptor == 10:
            raise OSError("injected close failure")

    fake_os = SimpleNamespace(
        open=fake_open,
        close=fake_close,
        O_RDONLY=module.os.O_RDONLY,
        O_DIRECTORY=module.os.O_DIRECTORY,
        O_CLOEXEC=module.os.O_CLOEXEC,
        O_NOFOLLOW=module.os.O_NOFOLLOW,
        O_NONBLOCK=module.os.O_NONBLOCK,
    )
    monkeypatch.setattr(module, "os", fake_os)
    with pytest.raises(OSError, match="injected"):
        module._open_nofollow(Path("/parent/policy.json"))
    assert closed == [10, 11]


def test_policy_walk_closes_file_after_final_parent_close_error(monkeypatch: pytest.MonkeyPatch) -> None:
    module: Any = importlib.import_module("httk.workflow._daemon_policy")
    opened = iter((10, 11))
    closed: list[int] = []

    def fake_open(*_args: object, **_kwargs: object) -> int:
        return next(opened)

    def fake_close(descriptor: int) -> None:
        closed.append(descriptor)
        if descriptor == 10:
            raise OSError("injected close failure")

    fake_os = SimpleNamespace(
        open=fake_open,
        close=fake_close,
        O_RDONLY=module.os.O_RDONLY,
        O_DIRECTORY=module.os.O_DIRECTORY,
        O_CLOEXEC=module.os.O_CLOEXEC,
        O_NOFOLLOW=module.os.O_NOFOLLOW,
        O_NONBLOCK=module.os.O_NONBLOCK,
    )
    monkeypatch.setattr(module, "os", fake_os)
    with pytest.raises(OSError, match="injected"):
        module._open_nofollow(Path("/policy.json"))
    assert closed == [10, 11]


def test_direct_dataclasses_enforce_the_same_invariants(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        ApprovedLauncher("bad name", (), DIGEST)
    policy = load_policy(_write(tmp_path, _document(tmp_path)))
    with pytest.raises(ValueError, match="launcher names must be unique"):
        replace(policy, launchers=(policy.launcher("cpu"), policy.launcher("cpu")))


def _failing_rename(code: int) -> Any:
    def rename(*_args: object, **_kwargs: object) -> None:
        raise OSError(code, os.strerror(code))

    return rename


def test_sacct_is_written_only_when_set_and_never_binds_the_digest(tmp_path: Path) -> None:
    document = _document(tmp_path)
    policy = load_policy(_write(tmp_path, document))
    assert policy.sacct is None
    # Documents and digests of policies without sacct are those of enrollments made before the setting existed.
    assert "sacct" not in policy_document(policy)
    accounting = replace(policy, sacct=Path("/usr/bin/sacct"))
    assert policy_document(accounting) == {**policy_document(policy), "sacct": "/usr/bin/sacct"}
    assert accounting.configuration_digest("cpu") == policy.configuration_digest("cpu")
    assert load_policy(_write(tmp_path, policy_document(accounting))) == accounting
    for value in ("relative/sacct", None, 1):
        with pytest.raises(ValueError, match="sacct"):
            load_policy(_write(tmp_path, {**document, "sacct": value}))


def test_a_previous_version_policy_is_refused_as_unsupported(tmp_path: Path) -> None:
    document = {**_document(tmp_path), "format_version": 5}
    with pytest.raises(ValueError, match="unsupported policy format or version"):
        load_policy(_write(tmp_path, document))
    with pytest.raises(ValueError, match="fields are missing or unknown"):
        load_policy(_write(tmp_path, {**_document(tmp_path), "exchange": str(tmp_path / "site/exchange")}))


def _key_text_samples() -> list[object]:
    """Valid and invalid key texts of both algorithms, including every spelling a strict check must refuse."""

    ed25519 = generate_private_key(ED25519).public_key
    composite = generate_private_key(MLDSA87_ED448_SHAKE256).public_key
    mldsa, ed448 = composite.raw[:2592], composite.raw[2592:]
    prime = 2**448 - 2**224 - 1
    ed448_points = [
        bytes(57),  # y = 0, small order
        b"\x01" + bytes(56),  # y = 1, the identity
        b"\x01" + bytes(55) + b"\x80",  # y = 1 with the sign bit
        (prime - 1).to_bytes(57, "little"),  # y = -1, small order
        prime.to_bytes(57, "little"),  # y = p, a non-canonical encoding
    ]
    encoded = base64.b64encode(ed25519.raw).decode("ascii")
    return [
        ed25519.text,
        composite.text,
        encoded,  # bare base64 is the legacy Ed25519 spelling, never canonical text
        "ed25519:" + encoded[:-2] + "B=",  # nonzero padding bits
        "ed25519:" + encoded.rstrip("="),
        "ed25519:" + encoded + "\n",
        " " + ed25519.text,
        "ED25519:" + encoded,
        "rsa:" + encoded,
        "ed25519:" + base64.b64encode(ed25519.raw[:31]).decode("ascii"),
        "ed25519:" + base64.b64encode(composite.raw).decode("ascii"),
        "mldsa87-ed448-shake256:" + encoded,
        "mldsa87-ed448-shake256:" + base64.b64encode(composite.raw[:-1]).decode("ascii"),
        "mldsa87-ed448-shake256:" + base64.b64encode(composite.raw + b"\0").decode("ascii"),
        composite.text + "=",
        composite.text.removeprefix("mldsa87-ed448-shake256:"),
        *("mldsa87-ed448-shake256:" + base64.b64encode(mldsa + point).decode("ascii") for point in ed448_points),
        "mldsa87-ed448-shake256:" + base64.b64encode(mldsa + ed448).decode("ascii"),
        "ed25519:",
        ":",
        "",
        None,
        32,
        b"ed25519:" + encoded.encode("ascii"),
    ]


def _core_canonical(value: object) -> bool:
    try:
        return PublicKey.from_text(value).text == value  # type: ignore[arg-type]
    except ValueError:
        return False


@_COMPOSITE
def test_bootstrap_key_validator_has_parity_with_core_public_key_text() -> None:
    samples = _key_text_samples()
    assert [canonical_key_text(value) for value in samples] == [_core_canonical(value) for value in samples]
    assert sum(_core_canonical(value) for value in samples) == 3  # both generated keys and the rebuilt composite


@_COMPOSITE
def test_bootstrap_length_tables_have_parity_with_core_keys_and_signatures() -> None:
    assert set(PUBLIC_KEY_BYTES) == set(SIGNATURE_BYTES) == set(SIGNATURE_ALGORITHMS)
    for algorithm in SIGNATURE_ALGORITHMS:
        key = generate_private_key(algorithm)
        assert len(key.public_key.raw) == PUBLIC_KEY_BYTES[algorithm]
        assert len(key.sign(b"daemon")) == SIGNATURE_BYTES[algorithm]


@_COMPOSITE
def test_isolated_policy_module_validates_key_text_without_site_packages(tmp_path: Path) -> None:
    samples = [value for value in _key_text_samples() if isinstance(value, str)]
    script = (
        "import json, runpy, sys\n"
        "try:\n"
        "    import httk.core\n"
        "except ImportError:\n"
        "    pass\n"
        "else:\n"
        "    raise SystemExit('httk.core is importable in the isolated bootstrap')\n"
        "api = runpy.run_path(sys.argv[1])\n"
        "print(json.dumps([api['canonical_key_text'](value) for value in json.load(sys.stdin)]))\n"
    )
    result = subprocess.run(
        [sys.executable, "-I", "-S", "-c", script, str(Path(policy_module.__file__))],
        input=json.dumps(samples),
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == [_core_canonical(value) for value in samples]


@_COMPOSITE
def test_policy_accepts_composite_authorized_keys_and_bounds_them(tmp_path: Path) -> None:
    composite = generate_private_key(MLDSA87_ED448_SHAKE256).public_key.text
    document = _document(tmp_path)
    document["authorized_keys"] = [AUTHORIZED_KEY, composite]
    assert load_policy(_write(tmp_path, document)).authorized_keys == (AUTHORIZED_KEY, composite)
    for invalid in (composite.removeprefix("mldsa87-ed448-shake256:"), composite + "=", composite[:-4]):
        document["authorized_keys"] = [invalid]
        with pytest.raises(ValueError, match="canonical public keys"):
            load_policy(_write(tmp_path, document))
    # 128 composite operators fit the bound; a policy file beyond it is refused when read.
    many = [generate_private_key(MLDSA87_ED448_SHAKE256).public_key.text for _ in range(128)]
    document["authorized_keys"] = many
    path = _write(tmp_path, document)
    assert path.stat().st_size < MAX_POLICY_BYTES
    assert load_policy(path).authorized_keys == tuple(many)
    document["authorized_keys"] = many * 2
    with pytest.raises(ValueError, match=f"too large: the limit is {MAX_POLICY_BYTES} bytes"):
        load_policy(_write(tmp_path, document))

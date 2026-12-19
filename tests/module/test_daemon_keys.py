"""Protected workspace-daemon response key lifecycle tests."""

import base64
import importlib
import os
import sys
import types
from pathlib import Path

import pytest
from httk.core.crypto import (
    ED25519,
    MLDSA87_ED448_SHAKE256,
    PrivateKey,
    default_signature_algorithm,
    ed25519_public_key,
)

from httk.workflow import _daemon_keys as keys_module
from httk.workflow._daemon_keys import (
    initialize_response_seed,
    read_response_seed,
    require_response_signing,
    response_public_key,
    response_seed_path,
)


def test_response_seed_is_exclusive_private_and_stable(tmp_path: Path) -> None:
    state = tmp_path / "state"
    state.mkdir()
    path = initialize_response_seed(state)
    key = read_response_seed(path)
    assert path == state / "response.seed"
    assert key.algorithm == default_signature_algorithm()
    assert path.read_text(encoding="ascii") == key.text + "\n"
    assert path.stat().st_mode & 0o777 == 0o600
    assert response_public_key(path) == key.public_key.text
    assert require_response_signing(path) == key

    with pytest.raises(FileExistsError):
        initialize_response_seed(state)
    assert read_response_seed(path) == key


def test_existing_ed25519_response_seed_keeps_working(tmp_path: Path) -> None:
    state = tmp_path / "state"
    state.mkdir()
    path = response_seed_path(state)
    seed = bytes(range(32))
    path.write_bytes(base64.b64encode(seed) + b"\n")  # the bare base64 every enrollment before composite keys wrote
    path.chmod(0o600)
    assert read_response_seed(path) == PrivateKey(ED25519, seed)
    assert response_public_key(path) == "ed25519:" + base64.b64encode(ed25519_public_key(seed)).decode("ascii")
    explicit = tmp_path / "explicit"
    explicit.mkdir()
    assert read_response_seed(initialize_response_seed(explicit, algorithm=ED25519)).algorithm == ED25519


@pytest.mark.parametrize(
    "text",
    [
        PrivateKey(ED25519, bytes(range(32))).text + "\n\n",
        " " + PrivateKey(ED25519, bytes(range(32))).text,
        "ed25519:" + PrivateKey(ED25519, bytes(range(32))).text,  # the tagged spelling of an Ed25519 seed
        base64.b64encode(bytes(range(31))).decode("ascii"),
        "ed25519x:" + base64.b64encode(bytes(range(32))).decode("ascii"),
        # Non-canonical base64: the final character carries nonzero padding bits.
        base64.b64encode(bytes(range(32))).decode("ascii")[:-2] + "B=",
    ],
)
def test_noncanonical_response_seed_text_is_refused(tmp_path: Path, text: str) -> None:
    state = tmp_path / "state"
    state.mkdir()
    path = response_seed_path(state)
    path.write_text(text, encoding="ascii")
    path.chmod(0o600)
    with pytest.raises(ValueError, match="canonical base64"):
        read_response_seed(path)


def test_response_signing_preflight_names_the_remedy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    state = tmp_path / "state"
    state.mkdir()
    path = response_seed_path(state)
    path.write_text(PrivateKey(MLDSA87_ED448_SHAKE256, bytes(89)).text + "\n", encoding="ascii")
    path.chmod(0o600)
    monkeypatch.setattr(keys_module, "signature_algorithm_available", lambda name: name == ED25519)
    with pytest.raises(
        ValueError, match=r"signing daemon responses with mldsa87-ed448-shake256 needs cryptography>=48"
    ):
        require_response_signing(path)


def test_missing_corrupt_permissive_and_symlinked_seeds_fail_closed(tmp_path: Path) -> None:
    state = tmp_path / "state"
    state.mkdir()
    path = response_seed_path(state)
    with pytest.raises(FileNotFoundError):
        read_response_seed(path)

    path.write_text("not-base64\n", encoding="ascii")
    path.chmod(0o600)
    with pytest.raises(ValueError, match="canonical base64"):
        read_response_seed(path)

    path.write_bytes(base64.b64encode(b"x" * 32) + b"\n")
    path.chmod(0o640)
    with pytest.raises(ValueError, match="0600"):
        read_response_seed(path)

    path.unlink()
    target = tmp_path / "target.seed"
    target.write_bytes(base64.b64encode(b"y" * 32) + b"\n")
    target.chmod(0o600)
    path.symlink_to(target)
    with pytest.raises(OSError):
        read_response_seed(path)


def test_response_seed_refuses_symlinked_parent_and_partial_file_is_not_replaced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = tmp_path / "real"
    real.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(real, target_is_directory=True)
    with pytest.raises(OSError):
        initialize_response_seed(alias)

    state = tmp_path / "state"
    state.mkdir()
    original_write = os.write
    calls = 0

    def fail_after_prefix(descriptor: int, data: bytes) -> int:
        nonlocal calls
        calls += 1
        if calls == 1:
            return original_write(descriptor, data[:4])
        raise OSError("injected seed write failure")

    monkeypatch.setattr("httk.workflow._daemon_keys.os.write", fail_after_prefix)
    with pytest.raises(OSError, match="injected"):
        initialize_response_seed(state)
    partial = response_seed_path(state)
    assert partial.exists()
    with pytest.raises(FileExistsError):
        initialize_response_seed(state)
    with pytest.raises(ValueError):
        read_response_seed(partial)


def test_a_given_response_key_is_stored_as_it_is(tmp_path: Path) -> None:
    key = PrivateKey.from_text(base64.b64encode(bytes(range(32))).decode("ascii"))
    path = initialize_response_seed(tmp_path, key=key)
    assert read_response_seed(path).text == key.text
    with pytest.raises(ValueError, match="give a response key or its algorithm, not both"):
        initialize_response_seed(tmp_path / "other", algorithm=ED25519, key=key)


@pytest.mark.parametrize("module", ["_daemon_keys", "_daemon_client", "_daemon_setup"])
def test_a_released_httk_core_is_named_with_its_remedy(module: str, monkeypatch: pytest.MonkeyPatch) -> None:
    # A released httk-core: its crypto module has the Ed25519 functions only, none of the algorithm-agile names.
    released = types.ModuleType("httk.core.crypto")
    released.ed25519_public_key = ed25519_public_key  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "httk.core.crypto", released)
    monkeypatch.delitem(sys.modules, f"httk.workflow.{module}", raising=False)
    with pytest.raises(ImportError, match=r"^httk-core is too old for this httk-workflow; upgrade httk-core$"):
        importlib.import_module(f"httk.workflow.{module}")

"""Mandatory request and response authentication tests."""

import base64
from dataclasses import replace
from pathlib import Path

import pytest
from httk.core.crypto import ED25519, MLDSA87_ED448_SHAKE256, generate_private_key, signature_algorithm_available
from httk.core.identity import identity_public_key

from httk.workflow._daemon_auth import (
    CLOCK_SKEW_SECONDS,
    check_request_time,
    sign_request,
    sign_response,
    verify_request,
    verify_response,
)
from httk.workflow._daemon_protocol import (
    _MAX_REQUEST_SIZE,
    Request,
    Response,
    decode_request,
    encode_request,
    encode_response,
    request_digest,
)

#: Tests that create or check composite keys: the backend (cryptography>=48 with OpenSSL >= 3.5) is optional.
_COMPOSITE = pytest.mark.skipif(
    not signature_algorithm_available(MLDSA87_ED448_SHAKE256),
    reason="needs the composite signature backend (cryptography>=48 with OpenSSL >= 3.5)",
)

REQUEST_ID = "0123456789abcdef0123456789abcdef"
WORKSPACE_ID = "12345678-1234-1234-1234-123456789abc"
ENROLLMENT_ID = "fedcba9876543210fedcba9876543210"
CONFIGURATION_DIGEST = "b" * 64


def _seed(tmp_path: Path, byte: int = 1) -> Path:
    path = tmp_path / f"{byte}.seed"
    path.write_text(base64.b64encode(bytes([byte]) * 32).decode("ascii") + "\n", encoding="ascii")
    path.chmod(0o600)
    return path


def _request() -> Request:
    return Request(REQUEST_ID, WORKSPACE_ID, "health", enrollment_id=ENROLLMENT_ID)


def _response(request: Request) -> Response:
    return Response(REQUEST_ID, WORKSPACE_ID, ENROLLMENT_ID, request_digest(request), "ready")


def test_sign_request_requires_an_existing_identity(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("HTTK_CONFIG_HOME", str(tmp_path / "config"))

    with pytest.raises(ValueError, match="operator_key"):
        sign_request(_request(), now=100)
    with pytest.raises(ValueError):
        sign_request(_request(), seed_path=tmp_path / "missing.seed", now=100)


def test_request_signature_covers_every_field_and_requires_allowlist(tmp_path: Path) -> None:
    seed = _seed(tmp_path)
    signed = sign_request(_request(), seed_path=seed, now=100, lifetime=60)
    public_key = identity_public_key(seed)
    assert public_key is not None

    assert (signed.created_at, signed.expires_at, signed.operator_key) == (100, 160, public_key)
    verify_request(signed, [public_key])
    with pytest.raises(ValueError, match="not authorized"):
        verify_request(signed, [])
    for tampered in (
        replace(signed, request_id="f" * 32),
        replace(signed, workspace_id="00000000-0000-0000-0000-000000000000"),
        replace(signed, enrollment_id="e" * 32),
        replace(signed, expires_at=161),
    ):
        with pytest.raises(ValueError, match="signature"):
            verify_request(tampered, [public_key])


def test_request_signature_covers_configuration_digest(tmp_path: Path) -> None:
    seed = _seed(tmp_path)
    request = Request(
        REQUEST_ID,
        WORKSPACE_ID,
        "start_manager",
        profile="cpu",
        enrollment_id=ENROLLMENT_ID,
        configuration_digest=CONFIGURATION_DIGEST,
    )
    signed = sign_request(request, seed_path=seed, now=100)
    public_key = identity_public_key(seed)
    assert public_key is not None

    verify_request(signed, [public_key])
    with pytest.raises(ValueError, match="signature"):
        verify_request(replace(signed, configuration_digest="c" * 64), [public_key])


def test_request_signature_refuses_forged_unlisted_and_noncanonical_encodings(tmp_path: Path) -> None:
    seed = _seed(tmp_path)
    other_seed = _seed(tmp_path, 2)
    signed = sign_request(_request(), seed_path=seed, now=100)
    public_key = identity_public_key(seed)
    other_key = identity_public_key(other_seed)
    assert public_key is not None and other_key is not None

    with pytest.raises(ValueError, match="not authorized"):
        verify_request(signed, [other_key])
    with pytest.raises(ValueError, match="signature"):
        verify_request(replace(signed, signature="A" * 88), [public_key])
    with pytest.raises(ValueError, match="canonical"):
        verify_request(replace(signed, operator_key=public_key.removeprefix("ed25519:")), [public_key])
    with pytest.raises(ValueError, match="canonical"):
        verify_request(replace(signed, operator_key=public_key + "="), [public_key])


def test_request_time_accepts_inclusive_skew_boundaries(tmp_path: Path) -> None:
    request = sign_request(_request(), seed_path=_seed(tmp_path), now=10_000, lifetime=3600)

    check_request_time(request, now=10_000 - CLOCK_SKEW_SECONDS)
    check_request_time(request, now=13_600 + CLOCK_SKEW_SECONDS)
    with pytest.raises(ValueError, match="time window"):
        check_request_time(request, now=10_000 - CLOCK_SKEW_SECONDS - 1)
    with pytest.raises(ValueError, match="time window"):
        check_request_time(request, now=13_600 + CLOCK_SKEW_SECONDS + 1)


@pytest.mark.parametrize(
    "daemon_request",
    [
        replace(_request(), created_at=0, expires_at=1),
        replace(_request(), created_at=1, expires_at=0),
        replace(_request(), created_at=10, expires_at=10),
        replace(_request(), created_at=10, expires_at=3611),
    ],
)
def test_request_time_refuses_invalid_intervals(daemon_request: Request) -> None:
    with pytest.raises(ValueError):
        check_request_time(daemon_request, now=10, max_age=3600)


@pytest.mark.parametrize(("field", "value"), [("created_at", True), ("expires_at", False)])
def test_request_timestamp_fields_refuse_booleans(field: str, value: bool) -> None:
    with pytest.raises(ValueError):
        if field == "created_at":
            replace(_request(), created_at=value)
        else:
            replace(_request(), expires_at=value)


def test_time_arguments_refuse_booleans_and_nonpositive_values(tmp_path: Path) -> None:
    seed = _seed(tmp_path)
    with pytest.raises(ValueError):
        sign_request(_request(), seed_path=seed, now=True)
    with pytest.raises(ValueError):
        sign_request(_request(), seed_path=seed, now=1, lifetime=False)
    valid = sign_request(_request(), seed_path=seed, now=1)
    with pytest.raises(ValueError):
        check_request_time(valid, now=True)
    with pytest.raises(ValueError):
        check_request_time(valid, now=1, max_age=False)


def test_response_signature_requires_seed_pin_and_untampered_document(tmp_path: Path) -> None:
    request = sign_request(_request(), seed_path=_seed(tmp_path), now=100)
    response_seed = _seed(tmp_path, 3)
    other_seed = _seed(tmp_path, 4)
    response = sign_response(_response(request), seed_path=response_seed)
    public_key = identity_public_key(response_seed)
    other_key = identity_public_key(other_seed)
    assert public_key is not None and other_key is not None

    verify_response(response, public_key)
    with pytest.raises(ValueError, match="pinned"):
        verify_response(response, other_key)
    with pytest.raises(ValueError, match="signature"):
        verify_response(replace(response, reason="tampered", outcome="refused"), public_key)
    with pytest.raises(ValueError):
        sign_response(_response(request), seed_path=tmp_path / "missing.seed")


def _key_seed(tmp_path: Path, algorithm: str, name: str) -> Path:
    path = tmp_path / f"{name}.seed"
    path.write_text(generate_private_key(algorithm).text + "\n", encoding="ascii")
    path.chmod(0o600)
    return path


@pytest.mark.parametrize(
    ("operator", "daemon"),
    [
        pytest.param(MLDSA87_ED448_SHAKE256, MLDSA87_ED448_SHAKE256, marks=_COMPOSITE),
        pytest.param(ED25519, MLDSA87_ED448_SHAKE256, marks=_COMPOSITE),
        pytest.param(MLDSA87_ED448_SHAKE256, ED25519, marks=_COMPOSITE),
        (ED25519, ED25519),
    ],
)
def test_every_algorithm_pairing_authenticates_requests_and_responses(
    tmp_path: Path, operator: str, daemon: str
) -> None:
    operator_seed = _key_seed(tmp_path, operator, "operator")
    daemon_seed = _key_seed(tmp_path, daemon, "daemon")
    operator_key, daemon_key = identity_public_key(operator_seed), identity_public_key(daemon_seed)
    assert operator_key is not None and operator_key.startswith(f"{operator}:")
    assert daemon_key is not None and daemon_key.startswith(f"{daemon}:")

    signed = sign_request(_request(), seed_path=operator_seed, now=100)
    assert signed.operator_key == operator_key
    verify_request(signed, [operator_key])
    with pytest.raises(ValueError, match="not authorized"):
        verify_request(signed, [daemon_key])
    with pytest.raises(ValueError, match="signature"):
        verify_request(replace(signed, expires_at=signed.expires_at + 1), [operator_key])
    response = sign_response(_response(signed), seed_path=daemon_seed)
    verify_response(response, daemon_key)
    with pytest.raises(ValueError, match="pinned"):
        verify_response(response, operator_key)
    with pytest.raises(ValueError, match="signature"):
        verify_response(replace(response, outcome="refused", reason="tampered"), daemon_key)


@_COMPOSITE
def test_composite_signatures_are_randomized_but_verify_alike(tmp_path: Path) -> None:
    seed = _key_seed(tmp_path, MLDSA87_ED448_SHAKE256, "daemon")
    key = identity_public_key(seed)
    assert key is not None
    request = sign_request(_request(), seed_path=_key_seed(tmp_path, ED25519, "operator"), now=100)
    first, second = (sign_response(_response(request), seed_path=seed) for _ in range(2))
    assert first.signature != second.signature
    assert replace(first, signature=None) == replace(second, signature=None)
    verify_response(first, key)
    verify_response(second, key)


def _noncanonical_padding(text: str) -> str:
    """Flip padding bits of base64 text ending in ``==``, which decodes to the same bytes."""

    assert text.endswith("==")
    alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
    last = alphabet.index(text[-3])
    return text[:-3] + alphabet[last | 1 if last % 2 == 0 else last & ~1] + "=="


@_COMPOSITE
def test_strict_key_and_signature_text_is_required_for_every_algorithm(tmp_path: Path) -> None:
    seed = _key_seed(tmp_path, MLDSA87_ED448_SHAKE256, "operator")
    signed = sign_request(_request(), seed_path=seed, now=100)
    key = signed.operator_key
    assert key is not None and signed.signature is not None
    encoded = key.removeprefix("mldsa87-ed448-shake256:")
    small_order = base64.b64encode(base64.b64decode(encoded)[:2592] + b"\x01" + bytes(56)).decode("ascii")
    for operator_key in (
        encoded,  # bare base64 is read as an Ed25519 key, of the wrong length
        key + "=",
        " " + key,
        "mldsa87-ed448-shake256:" + encoded[:-4],
        "mldsa87-ed448-shake256:" + small_order,
        "ed25519:" + encoded,
        "rsa:" + encoded,
    ):
        with pytest.raises(ValueError, match="canonical public key"):
            verify_request(replace(signed, operator_key=operator_key), [key, operator_key])
    ed25519_length = base64.b64encode(bytes(64)).decode("ascii")
    for signature in (ed25519_length, _noncanonical_padding(signed.signature), signed.signature + "\n", ""):
        with pytest.raises(ValueError, match="canonical mldsa87-ed448-shake256 signature"):
            verify_request(replace(signed, signature=signature), [key])
    assert base64.b64decode(_noncanonical_padding(signed.signature)) == base64.b64decode(signed.signature)
    with pytest.raises(ValueError, match="canonical public key"):
        verify_response(sign_response(_response(signed), seed_path=seed), encoded)


@_COMPOSITE
def test_signed_composite_documents_fit_the_protocol_bound(tmp_path: Path) -> None:
    seed = _key_seed(tmp_path, MLDSA87_ED448_SHAKE256, "operator")
    signed = sign_request(_request(), seed_path=seed, now=100)
    response = sign_response(_response(signed), seed_path=seed)
    assert 9_000 < len(encode_request(signed)) < _MAX_REQUEST_SIZE
    assert 9_000 < len(encode_response(response)) < _MAX_REQUEST_SIZE
    with pytest.raises(ValueError, match=f"too large: .* the limit is {_MAX_REQUEST_SIZE}"):
        encode_request(replace(signed, signature="A" * _MAX_REQUEST_SIZE))
    with pytest.raises(ValueError, match=f"too large: .* the limit is {_MAX_REQUEST_SIZE}"):
        decode_request(encode_request(signed) + b" " * _MAX_REQUEST_SIZE)

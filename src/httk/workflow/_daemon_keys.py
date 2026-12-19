"""Protected response-signing key lifecycle for the workspace daemon, and its canonical key and signature text.

Every daemon site that compares or pins key text (request signers, the response pin, policies, bundle owners,
job ownership) accepts only canonical ``<algorithm>:<base64>`` text of a supported algorithm and compares it by
exact string equality, so one key has exactly one spelling.
"""

import base64
import binascii
import os
import stat
from collections.abc import Iterable
from pathlib import Path

# Names a released httk-core lacks are imported inside this guard, so an older httk-core is named with its remedy
# rather than surfacing as a bare ImportError.
try:
    from httk.core.crypto import (
        PrivateKey,
        PublicKey,
        generate_private_key,
        signature_algorithm_available,
    )
    from httk.core.format_messages import missing_backend_message
except ImportError as _missing:
    raise ImportError("httk-core is too old for this httk-workflow; upgrade httk-core") from _missing

from . import _fs
from ._daemon_policy import SIGNATURE_BYTES

RESPONSE_SEED_NAME = "response.seed"
#: Appended to every ownership refusal: control stays with the signing key and the keys the daemon rotated it to.
REKEY_OWNERSHIP_HINT = (
    "control stays with the key that signed the submission or start, and with the keys the daemon rotated it to; "
    "after 'httk identity rekey' the old key stays in the identity's key ring: sign with it "
    "(--operator SHORT#sha256:FINGERPRINT; 'httk identity show' lists the ring), or rotate the daemon's "
    "authorization to the new key ('httk manager rotate-key -w REMOTE:WS')"
)
#: The largest response seed file: the composite's tagged text of 143 characters and a newline fit well within it.
_MAX_SEED_FILE_BYTES = 256


def canonical_public_key(value: object, name: str) -> PublicKey:
    """Parse canonical public-key text, refusing every other spelling of a key.

    :param value: The candidate ``<algorithm>:<base64>`` text.
    :param name: What the value is, for the message.
    :return: The parsed key, whose ``text`` equals *value*.
    :raises ValueError: If *value* is not canonical key text of a supported algorithm.
    """

    if type(value) is str:
        try:
            key = PublicKey.from_text(value)
        except ValueError as exc:
            raise ValueError(f"{name} must be a canonical public key (<algorithm>:<base64>): {exc}") from None
        if key.text == value:
            return key
    raise ValueError(f"{name} must be a canonical public key (<algorithm>:<base64>)")


def canonical_signature(value: object, key: PublicKey, name: str = "signature") -> str:
    """Return canonical base64 signature text of the length *key*'s algorithm signs.

    :param value: The candidate signature text.
    :param key: The key the signature claims to be made by.
    :param name: What the value is, for the message.
    :return: The signature text, unchanged.
    :raises ValueError: If it is not canonical base64 of the algorithm's signature length.
    """

    message = f"{name} must be a canonical {key.algorithm} signature"
    if type(value) is not str:
        raise ValueError(message)
    try:
        raw = base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise ValueError(message) from exc
    if len(raw) != SIGNATURE_BYTES[key.algorithm] or base64.b64encode(raw).decode("ascii") != value:
        raise ValueError(message)
    return value


def _open_directory(path: Path) -> int:
    """Open an absolute directory without following any path component."""

    if not isinstance(path, Path) or not path.is_absolute() or ".." in path.parts or "\0" in str(path):
        raise ValueError("response key directory must be an absolute Path without '..' or NUL")
    descriptor = os.open(path.anchor or "/", os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW)
    try:
        for component in path.parts[1:]:
            next_descriptor = os.open(
                component,
                os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW,
                dir_fd=descriptor,
            )
            previous, descriptor = descriptor, next_descriptor
            os.close(previous)
        return descriptor
    except BaseException:
        os.close(descriptor)
        raise


def _decode_seed(data: bytes) -> PrivateKey:
    """Decode the one canonical seed file representation: the key's seed text and an optional newline."""

    encoded = data[:-1] if data.endswith(b"\n") else data
    try:
        text = encoded.decode("ascii")
        key = PrivateKey.from_text(text)
    except (UnicodeDecodeError, ValueError) as exc:
        raise ValueError("daemon response seed is not canonical base64 seed text") from exc
    if key.text != text:
        raise ValueError("daemon response seed is not canonical base64 seed text")
    return key


def response_seed_path(directory: Path) -> Path:
    """Return the protected response seed path below the daemon directory.

    :param directory: Protected daemon directory.
    :return: Absolute path of the response-signing seed.
    """

    if not isinstance(directory, Path) or not directory.is_absolute() or ".." in directory.parts:
        raise ValueError("response key directory must be an absolute Path without '..'")
    return directory / RESPONSE_SEED_NAME


def initialize_response_seed(directory: Path, *, algorithm: str | None = None, key: PrivateKey | None = None) -> Path:
    """Exclusively create and synchronize a protected response-signing seed.

    A new enrollment's key uses the default signature algorithm (the post-quantum hybrid when this installation
    supports it; the fallback to Ed25519 logs a WARNING naming the remedy).

    :param directory: Existing protected daemon directory.
    :param algorithm: The signature algorithm of a generated key, or ``None`` for the default.
    :param key: Store this key instead of generating one (then *algorithm* must be ``None``).
    :return: Path of the newly created seed.
    :raises FileExistsError: If this enrollment already has a response seed.
    :raises ValueError: If both *algorithm* and *key* are given.
    :raises httk.core.crypto.SignatureAlgorithmUnavailable: If an explicit *algorithm* cannot run here.
    """

    if key is None:
        key = generate_private_key(algorithm)
    elif algorithm is not None:
        raise ValueError("give a response key or its algorithm, not both")
    directory_fd = _open_directory(directory)
    try:
        data = key.text.encode("ascii") + b"\n"
        descriptor = _fs.create_exclusive(_fs.anchored(directory_fd, RESPONSE_SEED_NAME), data, durable=True)
        try:
            os.fchmod(descriptor, 0o600)
        finally:
            os.close(descriptor)
    finally:
        os.close(directory_fd)
    return response_seed_path(directory)


def read_response_seed(path: Path) -> PrivateKey:
    """Read and validate one protected response-signing seed without symlinks.

    An existing Ed25519 seed (bare base64) keeps working; a composite seed is its tagged seed text.

    :param path: Absolute response seed path.
    :return: The response-signing private key.
    :raises OSError: If the seed cannot be opened safely.
    :raises ValueError: If its type, mode, ownership, or encoding is invalid.
    """

    if not isinstance(path, Path) or path.name != RESPONSE_SEED_NAME:
        raise ValueError(f"response seed path must end in {RESPONSE_SEED_NAME}")
    directory_fd = _open_directory(path.parent)
    descriptor = -1
    try:
        descriptor = os.open(
            path.name,
            os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK,
            dir_fd=directory_fd,
        )
        information = os.fstat(descriptor)
        if not stat.S_ISREG(information.st_mode):
            raise ValueError("daemon response seed must be a regular file")
        if stat.S_IMODE(information.st_mode) != 0o600:
            raise ValueError("daemon response seed must have mode 0600")
        if information.st_uid != os.geteuid():
            raise ValueError("daemon response seed must be owned by the daemon user")
        data = bytearray()
        while len(data) <= _MAX_SEED_FILE_BYTES:
            chunk = os.read(descriptor, _MAX_SEED_FILE_BYTES + 1 - len(data))
            if not chunk:
                break
            data.extend(chunk)
        if len(data) > _MAX_SEED_FILE_BYTES:
            raise ValueError("daemon response seed is too large")
        return _decode_seed(bytes(data))
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        os.close(directory_fd)


def require_response_signing(path: Path) -> PrivateKey:
    """Read the response seed and require that this installation can sign with its algorithm.

    The daemon runs this before it serves anything, so a host whose ``cryptography`` cannot run the key's
    algorithm stops with the remedy instead of refusing every request.

    :param path: Protected response seed path.
    :return: The response-signing private key.
    :raises OSError: If the seed cannot be opened safely.
    :raises ValueError: If the seed is invalid or its algorithm cannot sign here.
    """

    key = read_response_seed(path)
    if not signature_algorithm_available(key.algorithm):
        raise ValueError(missing_backend_message(key.algorithm, operation="signing daemon responses with"))
    return key


def require_request_verification(authorized_keys: Iterable[str]) -> None:
    """Require that this installation can verify a request signed by every authorized key.

    The daemon runs this before it serves anything, beside :func:`require_response_signing`: a request it cannot
    verify would otherwise be discarded unanswered, so that its client waits in vain.

    :param authorized_keys: The policy's canonical authorized keys, or the keys it accepts through their
        successions.
    :raises ValueError: If an authorized key's algorithm cannot run here, naming the remedy.
    """

    for algorithm in sorted({key.partition(":")[0] for key in authorized_keys}):
        if not signature_algorithm_available(algorithm):
            raise ValueError(
                missing_backend_message(algorithm, operation="verifying the requests of authorized keys of")
                + "; or remove those keys from authorized_keys, or clear the successions that rotated a key to one "
                "(httk daemon succession clear OLD WORKSPACE)"
            )


def response_public_key(path: Path) -> str:
    """Return the canonical public key for a validated response seed.

    :param path: Protected response seed path.
    :return: Canonical ``<algorithm>:<base64>`` public key.
    :raises httk.core.crypto.SignatureAlgorithmUnavailable: If this installation cannot derive the key.
    """

    return read_response_seed(path).public_key.text


__all__ = [
    "REKEY_OWNERSHIP_HINT",
    "RESPONSE_SEED_NAME",
    "canonical_public_key",
    "canonical_signature",
    "initialize_response_seed",
    "read_response_seed",
    "require_request_verification",
    "require_response_signing",
    "response_public_key",
    "response_seed_path",
]

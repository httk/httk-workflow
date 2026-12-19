"""The workspace daemon's ``exchange/daemon.json``: the unsigned menu a client reads, never a trust anchor.

Both the operator's setup (``init``, activation, relocation, succession changes) and the broker (at its first poll,
and whenever the keys it accepts changed since it last installed the document) install it, from the same policy
and the same builder.
"""

import json
from collections.abc import Mapping, Sequence

from ._daemon_policy import PUBLISHED_LAUNCHER_SETTINGS, Policy
from ._daemon_protocol import MAX_DAEMON_DOCUMENT_BYTES
from ._daemon_succession import Successions, key_fingerprint
from ._durations import effective_time_limit, format_duration, time_limit_bound

#: The file name in the exchange.
DAEMON_DOCUMENT = "daemon.json"
_FORMAT = "httk-workspace-daemon"
#: Version 4 lists ``signature_algorithms``, ``key_rotation`` and ``accepted_keys``; clients still read version 3.
_VERSION = 4
_PROTOCOL_VERSION = 5


def published_settings(settings: Mapping[str, object]) -> dict[str, object]:
    """Return the allow-listed launcher settings ``daemon.json`` publishes to clients.

    Values are verbatim except the two durations, which are canonical ``[D-]HH:MM:SS``, with
    ``slurm.time_limit_max`` resolved to its default, the time limit.

    :param settings: The settings of an approved launcher.
    :return: The allow-listed settings that are set, in :data:`PUBLISHED_LAUNCHER_SETTINGS` order.
    """

    bound = time_limit_bound(settings)
    durations = {
        "slurm.time_limit": effective_time_limit(settings, None),
        "slurm.time_limit_max": None if bound is None else format_duration(bound),
    }
    published: dict[str, object] = {}
    for key in PUBLISHED_LAUNCHER_SETTINGS:
        value = durations[key] if key in durations else settings.get(key)
        if value is not None:
            published[key] = value
    return published


def accepted_keys(policy: Policy, successions: Successions) -> tuple[str, ...]:
    """Return the keys a request may be signed with, as ``daemon.json`` advertises them.

    They are the listed keys not rotated and the tips of the chains rooted in listed keys
    (:meth:`httk.workflow._daemon_succession.Successions.accepted`), also with ``key_rotation=false``, which refuses
    only new rotations; a version 6 policy honours no succession, so its keys are the listed ones.

    :param policy: The active policy.
    :param successions: The recorded successions.
    :return: The canonical keys.
    """

    if policy.key_epochs is None:
        return policy.authorized_keys
    return successions.accepted(policy.listings)


def daemon_document(
    policy: Policy,
    *,
    public_key: str,
    configuration_digest: str,
    algorithms: Sequence[str],
    accepted_keys: Sequence[str],
) -> bytes:
    """Return the bytes of ``exchange/daemon.json``, refusing a document that could not be served or read.

    ``signature_algorithms`` lists *algorithms*, those the daemon's interpreter can verify, so a client signing
    with another one refuses before it sends anything. ``key_rotation`` tells whether clients may rotate their
    keys, and ``accepted_keys`` the fingerprints of the keys a request may be signed with now, so a client picks
    one, rotates to its default key, or fails fast before it sends anything.

    :param policy: The compiled policy.
    :param public_key: The canonical response public key.
    :param configuration_digest: The active configuration digest.
    :param algorithms: What the daemon's interpreter can sign and verify with.
    :param accepted_keys: The canonical accepted keys (:func:`accepted_keys`); the document lists their
        fingerprints.
    :return: The canonical document and its newline.
    :raises ValueError: If the daemon could not sign with its response key or verify the requests of an authorized
        or an accepted key, or the document is larger than clients read.
    """

    remedy = (
        f"(it supports {', '.join(algorithms)}); install cryptography>=48 with OpenSSL >= 3.5 for it, as in the "
        "PyPI wheels, or set python= to an interpreter that has it"
    )
    algorithm = public_key.partition(":")[0]
    if algorithm not in algorithms:
        raise ValueError(
            f"the daemon's interpreter {policy.python} cannot sign with the enrollment's {algorithm} response key "
            + remedy
        )
    unverifiable = sorted({key.partition(":")[0] for key in policy.authorized_keys} - set(algorithms))
    if unverifiable:
        raise ValueError(
            f"the daemon's interpreter {policy.python} cannot verify the requests of the {', '.join(unverifiable)} "
            f"keys in authorized_keys {remedy}; or remove those keys"
        )
    # The tips of chains are verified as listed keys are: a client rotated to them.
    unverifiable = sorted({key.partition(":")[0] for key in accepted_keys} - set(algorithms))
    if unverifiable:
        raise ValueError(
            f"the daemon's interpreter {policy.python} cannot verify the requests of the {', '.join(unverifiable)} "
            f"keys that successions made acceptable {remedy}; or clear those successions (httk daemon succession "
            "clear OLD WORKSPACE)"
        )
    document = {
        "format": _FORMAT,
        "format_version": _VERSION,
        "protocol_version": _PROTOCOL_VERSION,
        "workspace_id": policy.workspace_id,
        "enrollment_id": policy.enrollment_id,
        "daemon_public_key": public_key,
        "configuration_digest": configuration_digest,
        "configurations": {
            launcher.name: {
                "digest": policy.configuration_digest(launcher.name),
                "settings": published_settings(dict(launcher.settings)),
            }
            for launcher in policy.launchers
        },
        "request_max_age": policy.request_max_age,
        "signature_algorithms": list(algorithms),
        "key_rotation": policy.rotation_enabled,
        "accepted_keys": [key_fingerprint(key) for key in accepted_keys],
    }
    data = json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii") + b"\n"
    if len(data) > MAX_DAEMON_DOCUMENT_BYTES:
        raise ValueError(
            f"{DAEMON_DOCUMENT} would be {len(data)} bytes, more than the {MAX_DAEMON_DOCUMENT_BYTES} clients read; "
            "approve fewer launchers or authorize fewer keys"
        )
    return data


__all__ = ["DAEMON_DOCUMENT", "accepted_keys", "daemon_document", "published_settings"]

"""What ``job verify`` and ``workspace verify`` share: the default trust anchors and the verdict report.

The ``seal``/``unseal``/``verify`` verbs live beside the subjects they act on: ``job`` and ``workspace`` here,
``project`` in httk-core.
"""

import json
from collections.abc import Mapping, Sequence
from pathlib import Path

from ..seals import UNVERIFIABLE, VALID_TRUSTED, VALID_UNKNOWN_KEY, _trust_anchors


def _default_trusted_keys(path: Path, explicit: list[str]) -> list[str]:
    """Return the trust anchors a seal verification uses by default.

    A tree sealed by its own project or its own operator identity should verify
    as trusted without the operator having to name a key: the project's pinned
    keys, plus every explicitly supplied key, plus the local identities' public
    keys when they exist. Verification applies the project's
    ``accepted_signature_algorithms`` to all of them.

    :param path: The tree to verify, from which the project is discovered.
    :param explicit: The ``--trusted-key`` values, keys or ``*.pub`` files.
    :return: The trust anchors to classify signers against.
    :raises ValueError: If an explicit key cannot be canonicalized.
    """

    return list(_trust_anchors(path, explicit))


def render_seal_entries(entries: Sequence[Mapping[str, object]], *, as_json: bool) -> int:
    """Print the verdicts of a seal verification and return its exit status.

    Two independent axes, exactly as a signed manifest reports them: whether the seals still describe the tree, and
    whether every signer is a trusted anchor. Exit codes mirror ``httk project verify``: 0 when every seal is valid
    and trusted, 3 when one is valid but signed by an unknown key, 4 when one is unverifiable (its digests are good
    but a signature uses an algorithm this installation cannot check) and none is invalid, 1 otherwise. Each verified
    signer is listed with its algorithm.

    :param entries: The verdict entries (``SealVerification.as_entry``).
    :param as_json: Print one JSON document (``entries``, ``ok``, ``trusted``) instead of one line per entry.
    :return: The exit status.
    """

    verdicts = [str(entry["verdict"]) for entry in entries]
    ok = bool(entries) and all(bool(entry["valid"]) for entry in entries)
    trusted_only = bool(entries) and all(verdict == VALID_TRUSTED for verdict in verdicts)
    if not ok and (not verdicts or any(not entry["valid"] and entry["verdict"] != UNVERIFIABLE for entry in entries)):
        exit_code, final = 1, "FAILED"
    elif UNVERIFIABLE in verdicts:
        exit_code, final = 4, "UNVERIFIABLE"
    elif VALID_UNKNOWN_KEY in verdicts:
        exit_code, final = 3, "UNTRUSTED"
    else:
        exit_code, final = 0, "ok"
    if as_json:
        print(json.dumps({"entries": list(entries), "ok": ok, "trusted": trusted_only}, indent=2, sort_keys=True))
        return exit_code
    for entry in entries:
        print(f"{entry['level']}\t{entry['subject']}\t{entry['verdict']}\t{entry['reason'] or '-'}")
        signers, algorithms = entry.get("signers", []), entry.get("signer_algorithms", [])
        assert isinstance(signers, list) and isinstance(algorithms, list)
        for signer, algorithm in zip(signers, algorithms, strict=False):
            print(f"  signer: {algorithm} {signer}")
        discrepancies = entry["discrepancies"]
        assert isinstance(discrepancies, list)
        for discrepancy in discrepancies:
            print(f"  {discrepancy['kind']}\t{discrepancy['path']}")
    print(final)
    return exit_code

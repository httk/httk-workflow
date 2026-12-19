"""What ``job verify`` and ``workspace verify`` share: the default trust anchors and the verdict report.

The ``seal``/``unseal``/``verify`` verbs live beside the subjects they act on: ``job`` and ``workspace`` here,
``project`` in httk-core.
"""

import json
import sys
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path

from httk.core.cli import CLIContext

from ..projects import LegacyProjectError, discover_project
from ..seals import UNVERIFIABLE, VALID_TRUSTED, VALID_UNKNOWN_KEY, _trust_anchors

#: One verified document for the upgrade hint: its project root (``None`` outside any), verdict, verified signers
#: and their algorithms (parallel to the signers, as a verification reports them).
type HintDocument = tuple[Path | None, str, Sequence[str], Sequence[str]]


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


def enclosing_project(path: Path) -> Path | None:
    """Return the project whose continuity the upgrade hint compares against: the one enclosing *path*.

    :param path: The verified tree.
    :return: The project root, or ``None`` outside any (or inside a legacy) project.
    """

    try:
        return discover_project(path)
    except (LegacyProjectError, OSError, ValueError):
        return None


def entry_documents(project: Path | None, entries: Iterable[Mapping[str, object]]) -> list[HintDocument]:
    """Return the upgrade-hint documents of seal verification entries (``SealVerification.as_entry``).

    :param project: The project the entries' tree lies in, or ``None``.
    :param entries: The verdict entries.
    :return: One document per entry.
    """

    documents: list[HintDocument] = []
    for entry in entries:
        signers, algorithms = entry.get("signers"), entry.get("signer_algorithms")
        documents.append(
            (
                project,
                str(entry.get("verdict")),
                [str(item) for item in signers] if isinstance(signers, list) else [],
                [str(item) for item in algorithms] if isinstance(algorithms, list) else [],
            )
        )
    return documents


def print_upgrade_hint(documents: Iterable[HintDocument], context: CLIContext) -> None:
    """Print the ``httk project upgrade`` hint once on stderr when a verified document can take current signatures.

    It is computed from verification results the command already has, compared once per project against the
    local key rings and the project's pin (:func:`~httk.core.project.upgrade.upgrade_hint_needed`), with each
    verified signer's algorithm, so a signer the project's accepted-algorithm policy excludes never continues.
    Blocked and not-applicable documents never trigger it; a key ring or project that cannot be read only
    suppresses it. It never changes the command's output or exit status.

    :param documents: The verified documents.
    :param context: The command's context, for its program name.
    """

    from httk.core.project.upgrade import signer_continuity, upgrade_hint, upgrade_hint_needed

    by_project: dict[Path | None, list[tuple[str, Sequence[str], Sequence[str]]]] = {}
    for project, verdict, signers, algorithms in documents:
        by_project.setdefault(project, []).append((verdict, signers, algorithms))
    try:
        needed = any(upgrade_hint_needed(found, signer_continuity(project)) for project, found in by_project.items())
    except (OSError, ValueError):
        return
    if needed:
        print(upgrade_hint(context.program), file=sys.stderr)

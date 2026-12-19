"""Durable key successions of the workspace daemon: which authorized key was rotated to which.

A succession is one record directory, ``<broker>/successions/<hex>.<digest>/``, where ``<hex>`` is the SHA-256
fingerprint of the old key without its ``sha256:`` prefix and ``<digest>`` names the record's set of listing epochs
(:attr:`httk.workflow._daemon_policy.Policy.key_epochs`): the epochs of every listed key whose honoured chain reached
the old key when it was recorded, its own listing included. It is published once and never rewritten
(:func:`httk.workflow._fs.publish_record`: a staged directory renamed onto a name that must not exist), so of two
rotations of one key under one set of epochs exactly one is recorded, without a lock or a hard link; only the operator
removes one (``httk daemon succession clear``, and the pruning of every activation). Its ``record`` holds the old
key, the new key, the epochs and, for a client rotation, the rotation statement the new key signed; an operator's
declaration has none.

A record is live, and honoured, while ANY of its epochs is listed in the current policy: the listing of a key whose
chain authorized the old key continues. An activation keeps a key's epoch while the key stays in
``authorized_keys`` and draws a new one when it is listed again after a removal, so a record whose every listing
ended is inert, whether or not pruning removed it yet: removing a key and listing it again revives nothing, nor does
an activation interrupted before its pruning, nor a record an old daemon instance published after it. A key with a
live succession stays retired also when it is listed directly, until the operator clears the succession.

Every listing that reaches a key must be among the epochs of its succession, or the chain loses the key once the
other listings end. Recording under the epochs of the chains reaching the old key at that moment is not enough when
recordings race (two rotations prepared from one snapshot), nor when an activation lists a retired key or removes the
listing a chain was recorded under, so the records are healed (:func:`heal_successions`): after every recording, and
by every activation before it publishes a new policy, each honoured succession that lacks the epoch of a listed key
reaching it is recorded again, as a twin with the same keys and statement under the larger set of epochs. Twins name
one successor, so they never conflict.

Healing never resurrects what the operator cleared (``httk daemon succession clear``, :func:`clear_succession`):
a clearing publishes a ``clearing.<hex>.<nonce>`` marker before it removes the key's records, removes them twice
(the second pass catches a twin published meanwhile), and a ``cleared.<hex>.<nonce>`` marker once done. A healer
reads the markers before it reads the records: it records no twin of a key whose clearing is under way, and withdraws
a twin it recorded when a clearing of its key started meanwhile, so a twin computed before a clearing never survives
it. Pruning (which removes inert records) is no clearing: a twin carrying a pruned record's succession into the
listings of a new policy stays. The markers are removed once they are a week old; a healer that took longer than
half of that withdraws its twins and fails.

A clearing interrupted before its ``cleared`` marker stays under way (:func:`pending_clearings`) until the operator
runs it again, also when no record names the key any more. Meanwhile no new succession of the key is recorded
(:func:`clearing_refusal`): healing carries none of its records, so one recorded then would end with the next
activation that changes the listings.

Two live records of one key naming different successors are a conflict (concurrent recordings under different sets
of epochs): neither is honoured, and the key's chain authorizes nothing, as a cycle, until the operator clears one.

The records are separate from the ledger, whose history is retired: a succession stays until the operator clears
it or an activation prunes it, because it carries authorization and ownership.

Resolution over the records (:class:`Successions`) is bounded and cycle-safe: a chain counts at most
:data:`MAX_CHAIN` successions from a key of ``authorized_keys``, and a key whose chain revisits a key is in a cycle,
which authorizes nothing until the operator clears one of its records.
"""

import hashlib
import json
import logging
import os
import re
import secrets
import stat
import time
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType

from httk.core.identity import verify_document

from . import _fs
from ._daemon_keys import canonical_public_key, canonical_signature
from ._daemon_protocol import ROTATION_KIND, ROTATION_MEMBERS

_LOGGER = logging.getLogger(__name__)

#: The directory of the succession records below the broker's state directory.
SUCCESSIONS_DIRECTORY = "successions"
#: The most successions a chain counts from a key of ``authorized_keys``; a longer chain authorizes nothing more.
MAX_CHAIN = 8
#: The most succession records a daemon keeps; more is refused when recorded and is an error when read.
MAX_SUCCESSIONS = 4096
#: The most listing epochs one record carries: listed keys whose chains reach one key.
MAX_EPOCHS = 1024
_FORMAT = "httk-workspace-daemon-key-succession"
_FORMAT_VERSION = 1
_RECORD = "record"
#: A record holds two composite keys, a statement signed by one, and at most MAX_EPOCHS epochs: well under this.
_MAX_RECORD_BYTES = 128 * 1024
_NAME = re.compile(r"([0-9a-f]{64})\.([0-9a-f]{32})\Z")
#: The markers of a clearing (:func:`clear_succession`): started, and done, for the old key's fingerprint.
_MARKER = re.compile(r"(clearing|cleared)\.([0-9a-f]{64})\.([0-9a-f]{32})\Z")
_STARTED = "clearing"
_DONE = "cleared"
#: Clearing markers are removed once they are this old.
_MARKER_SECONDS = 7 * 86400.0
#: A healer that took longer than this, between reading the markers and checking them again, withdraws its twins:
#: the markers of a clearing it raced may have been removed meanwhile.
_HEAL_SECONDS = _MARKER_SECONDS / 2
_EPOCH = re.compile(r"[0-9a-f]{32}\Z")
_FINGERPRINT = re.compile(r"[0-9a-f]{64}\Z")
#: Stagings and trash a crash left behind are removed once they are this old.
_LEFTOVER_SECONDS = 3600.0
#: The defects of a chain (:meth:`_Resolution.walk`).
_CYCLE = "cycle"
_CONFLICT = "conflict"


def key_fingerprint(key: str) -> str:
    """Return the ``sha256:`` fingerprint of canonical public-key text.

    :param key: Canonical ``<algorithm>:<base64>`` public-key text.
    :return: Its fingerprint, as ``httk identity`` and ``daemon.json`` name keys.
    :raises ValueError: If the key text is not canonical.
    """

    return canonical_public_key(key, "key").fingerprint


@dataclass(frozen=True, slots=True)
class Succession:
    """One recorded succession: *old_key* was rotated to *new_key*, honoured while any of *epochs* is listed.

    :param old_key: The canonical text of the key that was rotated.
    :param new_key: The canonical text of its successor.
    :param epochs: The listing epochs of the listed keys whose honoured chains reached *old_key* when it was
        recorded, its own listing included; stored sorted and without repetition.
    :param rotation: The rotation statement the new key signed, for a client rotation; ``None`` for one the operator
        declared (``httk daemon succession add``).
    :raises ValueError: If a key is not canonical, the keys are equal, the epochs are invalid, empty or more than
        :data:`MAX_EPOCHS`, or the statement does not bind the keys.
    """

    old_key: str
    new_key: str
    epochs: tuple[str, ...]
    rotation: Mapping[str, str] | None = None

    def __post_init__(self) -> None:
        """Validate the keys, the epochs and the statement's binding to the keys; the statement's signature is
        checked when it is recorded (:func:`check_rotation`)."""

        canonical_public_key(self.old_key, "old_key")
        canonical_public_key(self.new_key, "new_key")
        if self.old_key == self.new_key:
            raise ValueError("a succession names two different keys")
        if isinstance(self.epochs, str) or not isinstance(self.epochs, Collection):
            raise ValueError("a succession's epochs must be a collection of epochs")
        epochs = tuple(self.epochs)
        if any(type(epoch) is not str or _EPOCH.fullmatch(epoch) is None for epoch in epochs):
            raise ValueError("a succession's epochs must be 32 lowercase hexadecimal digits each")
        if not epochs or len(set(epochs)) > MAX_EPOCHS:
            raise ValueError(f"a succession carries between 1 and {MAX_EPOCHS} listing epochs")
        object.__setattr__(self, "epochs", tuple(sorted(set(epochs))))
        if self.rotation is not None:
            if not isinstance(self.rotation, Mapping) or set(self.rotation) != ROTATION_MEMBERS:
                raise ValueError("a succession's rotation statement has invalid members")
            if (self.rotation.get("old_key"), self.rotation.get("new_key")) != (self.old_key, self.new_key):
                raise ValueError("a succession's rotation statement names other keys")
            if any(type(value) is not str for value in self.rotation.values()):
                raise ValueError("a succession's rotation statement has invalid members")
            object.__setattr__(self, "rotation", MappingProxyType(dict(self.rotation)))

    @property
    def name(self) -> str:
        """The record's directory name: the old key's fingerprint and a digest of the epochs."""

        digest = hashlib.sha256(",".join(self.epochs).encode("ascii")).hexdigest()[:32]
        return f"{key_fingerprint(self.old_key).removeprefix('sha256:')}.{digest}"

    def live(self, listings: Mapping[str, str]) -> bool:
        """Return whether any of the record's epochs is listed: whether it is honoured (unless in a conflict).

        :param listings: The policy's listings (:attr:`httk.workflow._daemon_policy.Policy.listings`).
        :return: Whether a listing it was recorded under continues.
        """

        return not set(self.epochs).isdisjoint(listings.values())

    def encode(self) -> bytes:
        """Return the canonical record content.

        :return: Canonical ASCII JSON and a newline.
        """

        value = {
            "format": _FORMAT,
            "format_version": _FORMAT_VERSION,
            "old_key": self.old_key,
            "new_key": self.new_key,
            "epochs": list(self.epochs),
            "rotation": None if self.rotation is None else dict(self.rotation),
        }
        return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii") + b"\n"

    @classmethod
    def decode(cls, data: bytes) -> "Succession":
        """Decode and validate one canonical record.

        :param data: The record content.
        :return: The succession.
        :raises ValueError: If the content is not a canonical succession record.
        """

        try:
            value = json.loads(data)
        except (UnicodeDecodeError, ValueError, RecursionError) as exc:
            raise ValueError("a succession record is not valid JSON") from exc
        if not isinstance(value, dict) or set(value) != {
            "format",
            "format_version",
            "old_key",
            "new_key",
            "epochs",
            "rotation",
        }:
            raise ValueError("a succession record has invalid members")
        if value["format"] != _FORMAT or value["format_version"] != _FORMAT_VERSION:
            raise ValueError("unsupported succession record format")
        rotation, epochs = value["rotation"], value["epochs"]
        if rotation is not None and not isinstance(rotation, dict):
            raise ValueError("a succession's rotation statement must be an object")
        if not isinstance(epochs, list):
            raise ValueError("a succession's epochs must be an array")
        succession = cls(value["old_key"], value["new_key"], tuple(epochs), rotation)
        if succession.encode() != data:
            raise ValueError("a succession record is not canonical")
        return succession


def rotation_statement(
    *, old_key: str, new_key: str, workspace_id: str, enrollment_id: str, request_id: str
) -> dict[str, object]:
    """Return the unsigned rotation statement a ``rotate_key`` request carries once the new key signed it.

    :param old_key: The canonical text of the key that signs the request and is rotated.
    :param new_key: The canonical text of its successor, which signs this statement.
    :param workspace_id: The daemon's workspace.
    :param enrollment_id: The daemon's enrollment.
    :param request_id: The request's identifier.
    :return: The statement, to be signed with :func:`httk.core.identity.sign_document` by the new key.
    """

    return {
        "kind": ROTATION_KIND,
        "old_key": old_key,
        "new_key": new_key,
        "workspace_id": workspace_id,
        "enrollment_id": enrollment_id,
        "request_id": request_id,
    }


def check_rotation(
    rotation: Mapping[str, str], *, old_key: str, workspace_id: str, enrollment_id: str, request_id: str
) -> str:
    """Verify a rotation statement: its binding to the request and the new key's signature over it.

    :param rotation: The statement a ``rotate_key`` request carries.
    :param old_key: The canonical key that signed the request.
    :param workspace_id: The request's workspace.
    :param enrollment_id: The request's enrollment.
    :param request_id: The request's identifier.
    :return: The canonical new key.
    :raises ValueError: If the statement binds anything else, its keys or signature are not canonical, or its
        signature does not verify (also when this installation cannot verify the new key's algorithm).
    """

    if not isinstance(rotation, Mapping) or set(rotation) != ROTATION_MEMBERS:
        raise ValueError("the rotation statement has invalid members")
    expected = rotation_statement(
        old_key=old_key,
        new_key=str(rotation.get("new_key")),
        workspace_id=workspace_id,
        enrollment_id=enrollment_id,
        request_id=request_id,
    )
    if any(rotation.get(name) != value for name, value in expected.items()):
        raise ValueError("the rotation statement does not bind this request and its signing key")
    new = canonical_public_key(rotation["new_key"], "rotation new_key")
    if rotation["operator_key"] != new.text:
        raise ValueError("the rotation statement is not signed by its new key")
    canonical_signature(rotation["signature"], new, "rotation signature")
    result = verify_document(dict(rotation))
    if not result.valid or result.operator_key != new.text:
        reason = "" if result.reason is None else f": {result.reason}"
        raise ValueError(f"the rotation statement's signature does not verify{reason}")
    return new.text


@dataclass(frozen=True, slots=True)
class _Resolution:
    """The resolution of the records under one policy's listings (:meth:`Successions._resolve`)."""

    #: The honoured succession of each rotated key: its live record, when its live records agree on the successor.
    successors: dict[str, Succession]
    #: The keys whose live records name different successors, with those successors, sorted.
    conflicts: dict[str, tuple[str, ...]]
    #: The chain of each listed key: the keys after it, and its defect (a cycle or a conflict), if any.
    chains: dict[str, tuple[tuple[str, ...], str | None]] = field(default_factory=dict)
    #: The least number of successions from a listed key to each key a chain without a defect reaches within
    #: :data:`MAX_CHAIN` successions.
    distances: dict[str, int] = field(default_factory=dict)

    def walk(self, key: str) -> tuple[tuple[str, ...], str | None]:
        """Return the keys after *key* along its honoured chain, and the chain's defect: a key it revisits (a cycle)
        or a key with conflicting successions on it."""

        if key in self.conflicts:
            return (), _CONFLICT
        seen = {key}
        chain: list[str] = []
        current = key
        while (record := self.successors.get(current)) is not None:
            if record.new_key in seen:
                return tuple(chain), _CYCLE
            seen.add(record.new_key)
            chain.append(record.new_key)
            if record.new_key in self.conflicts:
                return tuple(chain), _CONFLICT
            current = record.new_key
        return tuple(chain), None

    def through(self, key: str) -> list[str]:
        """Return the listed keys whose chains reach *key*, in listing order."""

        return [root for root, (chain, _defect) in self.chains.items() if root == key or key in chain]

    def tip(self, key: str) -> str | None:
        """Return the accepted key at the end of *key*'s chain, if it has one."""

        chain, _defect = self.walk(key)
        for candidate in reversed(chain):
            if candidate in self.distances and candidate not in self.successors:
                return candidate
        return None


@dataclass(frozen=True)
class Successions:
    """The successions recorded at one moment, and the bounded, cycle-safe resolution over them.

    Every query takes the policy's *listings* (:attr:`httk.workflow._daemon_policy.Policy.listings`): each
    authorized key with its listing epoch. A record is live while any of its epochs is listed; a key's live records
    are honoured when they agree on the successor, and are a conflict otherwise. Every listed key roots a chain along
    the honoured successions; a chain with a cycle or a conflict authorizes nothing.

    :param records: The successions, by record name (:attr:`Succession.name`).
    """

    records: Mapping[str, Succession] = field(default_factory=dict)

    @classmethod
    def of(cls, *records: Succession) -> "Successions":
        """Return the successions of *records*, by name.

        :param *records: The records.
        :return: The successions.
        """

        return cls(MappingProxyType({record.name: record for record in records}))

    def _resolve(self, listings: Mapping[str, str]) -> _Resolution:
        """Resolve the records under *listings*: the honoured successions of the live records, then each listed key's
        chain, then the bounded distances along chains without a defect."""

        live: dict[str, list[Succession]] = {}
        for record in self.records.values():
            if record.live(listings):
                live.setdefault(record.old_key, []).append(record)
        successors: dict[str, Succession] = {}
        conflicts: dict[str, tuple[str, ...]] = {}
        for old, records in live.items():
            successors_named = sorted({record.new_key for record in records})
            if len(successors_named) > 1:
                conflicts[old] = tuple(successors_named)
            else:
                successors[old] = min(records, key=lambda record: record.name)
        resolution = _Resolution(successors, conflicts)
        for root in listings:
            resolution.chains[root] = resolution.walk(root)
        for root, (chain, defect) in resolution.chains.items():
            if defect is not None:
                continue  # a cycle or a conflict authorizes nothing, not even its listed root, until cleared
            for distance, key in enumerate([root, *chain]):
                if distance > MAX_CHAIN:
                    break
                if distance < resolution.distances.get(key, MAX_CHAIN + 1):
                    resolution.distances[key] = distance
        return resolution

    def with_record(self, succession: Succession) -> "Successions":
        """Return these successions with *succession* recorded too, to check it before it is recorded.

        :param succession: The prospective record.
        :return: The successions.
        """

        return Successions(MappingProxyType({**self.records, succession.name: succession}))

    def honoured(self, listings: Mapping[str, str]) -> dict[str, Succession]:
        """Return the honoured succession of every rotated key.

        :param listings: The policy's listings.
        :return: The successions, by old key.
        """

        return dict(self._resolve(listings).successors)

    def conflicts(self, listings: Mapping[str, str]) -> dict[str, tuple[str, ...]]:
        """Return the keys whose live records name different successors: none of them is honoured.

        :param listings: The policy's listings.
        :return: The successors each such key's live records name, by old key.
        """

        return dict(self._resolve(listings).conflicts)

    def inert(self, listings: Mapping[str, str]) -> tuple[Succession, ...]:
        """Return the records none of whose listing epochs is listed: those an activation prunes.

        :param listings: The policy's listings.
        :return: The records, by old key's fingerprint and epochs.
        """

        inert = [record for record in self.records.values() if not record.live(listings)]
        return tuple(sorted(inert, key=lambda record: (key_fingerprint(record.old_key), record.epochs)))

    def successor(self, key: str | None, listings: Mapping[str, str]) -> str | None:
        """Return the key *key* was rotated to, if any: its honoured successor.

        :param key: A canonical key.
        :param listings: The policy's listings.
        :return: Its honoured successor, or ``None``.
        """

        if key is None:
            return None
        record = self._resolve(listings).successors.get(key)
        return None if record is None else record.new_key

    def retired(self, key: str, listings: Mapping[str, str]) -> bool:
        """Return whether *key* has a live succession: an honoured one, or conflicting ones.

        :param key: A canonical key.
        :param listings: The policy's listings.
        :return: Whether a live record names *key* as its old key.
        """

        resolution = self._resolve(listings)
        return key in resolution.successors or key in resolution.conflicts

    def epochs(self, key: str, listings: Mapping[str, str]) -> tuple[str, ...]:
        """Return the listing epochs a succession of *key* is recorded under: those of the listed keys whose chains
        reach it, its own listing included.

        :param key: A canonical key.
        :param listings: The policy's listings.
        :return: The epochs, sorted; empty when no listed key's chain reaches the key.
        """

        return tuple(sorted({listings[root] for root in self._resolve(listings).through(key)}))

    def defect(self, old_key: str, new_key: str, listings: Mapping[str, str]) -> tuple[str, str] | None:
        """Return why the succession of *old_key* to *new_key* is unsound with the other records, or ``None``.

        The whole chain through it is checked, from every listed key that reaches it: the succession must be the
        honoured one of *old_key*, and every such chain end in an accepted key within :data:`MAX_CHAIN`
        successions, without a cycle or a conflict.

        :param old_key: The canonical old key.
        :param new_key: The canonical new key.
        :param listings: The policy's listings.
        :return: A protocol reason code and its detail, or ``None`` when the succession is sound.
        """

        resolution = self._resolve(listings)
        if old_key in resolution.conflicts:
            return "key_rotated", "another rotation of the key to another successor was recorded at the same time"
        record = resolution.successors.get(old_key)
        if record is None or record.new_key != new_key:
            return "not_authorized", "no listing of an authorized key whose chain reaches the old key continues"
        roots = resolution.through(old_key)
        if not roots:
            return "not_authorized", "the old key is neither in authorized_keys nor reached by a chain rooted there"
        for root in roots:
            chain, defect = resolution.chains[root]
            if defect == _CYCLE:
                return "invalid_rotation", "the chain through it would revisit a key (a succession cycle)"
            if defect == _CONFLICT:
                return "invalid_rotation", "the chain through it reaches a key with conflicting successions"
            if len(chain) > MAX_CHAIN:
                detail = (
                    f"a key is rotated at most {MAX_CHAIN} times from an authorized key; ask the operator to list "
                    f"the new key {key_fingerprint(new_key)} in authorized_keys"
                )
                return "chain_too_long", detail
        return None

    def augmentations(
        self, listings: Mapping[str, str], target: Mapping[str, str] | None = None
    ) -> tuple[Succession, ...]:
        """Return the twin records that keep every honoured succession live under the listings of *target*.

        A succession must carry the epoch of every listed key whose chain reaches its old key, or the chain loses
        it once another listing ends: a concurrent recording (two rotations prepared from one snapshot) records
        the later link under fewer epochs than the chain now reaching it, and an activation that lists a retired
        key, or removes the listing a chain was recorded under, changes which listings reach it. Each honoured
        succession under *listings* whose records (with the same successor) lack the epoch of a key *target*
        lists that is its old key, or whose chain under *listings* reaches it without a defect, gets one twin: the
        same keys and statement, its epochs still live in either policy, and the missing ones. A twin is another
        record of the same succession (records are named by their epochs), so it never conflicts.

        :param listings: The listings the successions are honoured under now.
        :param target: The listings to keep them live under, as those of a policy about to be activated; default
            *listings*.
        :return: The twins to record, by old key's fingerprint.
        """

        target = listings if target is None else target
        resolution = self._resolve(listings)
        reaching: dict[str, set[str]] = {}
        for root, epoch in target.items():
            chain, defect = resolution.walk(root)
            if defect is None:  # a cycle or a conflict authorizes nothing: no listing is carried along it
                for key in (root, *chain):
                    reaching.setdefault(key, set()).add(epoch)
        live = set(listings.values()) | set(target.values())
        twins: list[Succession] = []
        for old, honoured in resolution.successors.items():
            carried = {
                epoch
                for record in self.records.values()
                if (record.old_key, record.new_key) == (old, honoured.new_key)
                for epoch in record.epochs
            }
            if (required := reaching.get(old, set())) <= carried:
                continue
            epochs = (set(honoured.epochs) & live) | required
            twins.append(Succession(old, honoured.new_key, tuple(epochs), honoured.rotation))
        return tuple(sorted(twins, key=lambda record: key_fingerprint(record.old_key)))

    def known(self, listings: Mapping[str, str]) -> frozenset[str]:
        """Return the keys whose signatures the daemon verifies: listed keys and the keys of their chains within
        :data:`MAX_CHAIN` successions, without a defect; a rotated one among them is then refused with its successor.

        :param listings: The policy's listings.
        :return: The keys.
        """

        return frozenset(self._resolve(listings).distances)

    def accepted(self, listings: Mapping[str, str]) -> tuple[str, ...]:
        """Return the keys a request may be signed with: listed keys not rotated, and the tips of chains rooted in
        listed keys within :data:`MAX_CHAIN` successions, without a defect.

        :param listings: The policy's listings.
        :return: The accepted keys, listed keys first in their order, then the other tips sorted.
        """

        resolution = self._resolve(listings)
        reach, rotated = resolution.distances, resolution.successors
        accepted = [key for key in listings if key in reach and key not in rotated]
        tips = sorted(key for key in reach if key not in rotated and key not in listings)
        return (*accepted, *tips)

    def authorized(self, key: str | None, listings: Mapping[str, str]) -> bool:
        """Return whether a request signed by *key* is authorized.

        :param key: The canonical key that signed the request.
        :param listings: The policy's listings.
        :return: Whether the key is accepted (:meth:`accepted`).
        """

        if key is None:
            return False
        resolution = self._resolve(listings)
        return key in resolution.distances and key not in resolution.successors

    def depth(self, key: str, listings: Mapping[str, str]) -> int | None:
        """Return the least number of successions from a listed key to *key*.

        :param key: A canonical key.
        :param listings: The policy's listings.
        :return: The distance, or ``None`` when no chain within the bound reaches the key.
        """

        return self._resolve(listings).distances.get(key)

    def tip(self, key: str | None, listings: Mapping[str, str]) -> str | None:
        """Return the accepted key at the end of *key*'s chain.

        :param key: A canonical key.
        :param listings: The policy's listings.
        :return: The key, or ``None`` when *key* was not rotated or its chain has no accepted key.
        """

        if key is None:
            return None
        resolution = self._resolve(listings)
        return None if key not in resolution.successors else resolution.tip(key)

    def rotated_to(self, key: str | None, listings: Mapping[str, str]) -> str | None:
        """Return the key to sign with instead of a rotated *key*: its chain's accepted tip, else its successor.

        :param key: A canonical key.
        :param listings: The policy's listings.
        :return: The key, or ``None`` when *key* was not rotated.
        """

        if key is None:
            return None
        resolution = self._resolve(listings)
        record = resolution.successors.get(key)
        if record is None:
            return None
        return resolution.tip(key) or record.new_key

    def owns(self, request_key: str | None, owner_key: str | None, listings: Mapping[str, str]) -> bool:
        """Return whether *request_key* controls what *owner_key* owns: they are equal, or *owner_key* is a
        predecessor of *request_key* on a chain rooted in a listed key.

        This is the one ownership rule of the daemon: manager control, job resolution, the owner recheck before a
        job command is executed, and the observation of job commands all use it.

        :param request_key: The key that signed the request.
        :param owner_key: The key that owns the manager, the job or the command; ``None`` owns nothing.
        :param listings: The policy's listings.
        :return: Whether the request's key controls it.
        """

        if request_key is None or owner_key is None:
            return False
        if request_key == owner_key:
            return True
        resolution = self._resolve(listings)
        if owner_key not in resolution.distances or request_key not in resolution.distances:
            return False
        chain, defect = resolution.walk(owner_key)
        return defect is None and request_key in chain

    def predecessors(self, key: str, listings: Mapping[str, str]) -> tuple[str, ...]:
        """Return the keys *key* owns the work of (:meth:`owns`), other than itself.

        :param key: A canonical key.
        :param listings: The policy's listings.
        :return: The predecessors, sorted.
        """

        rotated = self._resolve(listings).successors
        return tuple(sorted(other for other in rotated if other != key and self.owns(key, other, listings)))


def ownership(state: Path, listings: Mapping[str, str] | None) -> Callable[[str | None, str | None], bool]:
    """Return the daemon's ownership rule over the succession records of a state directory, read at each call.

    :param state: The broker's state directory.
    :param listings: The policy's listings (:attr:`httk.workflow._daemon_policy.Policy.listings`); ``None`` for a
        version 6 policy, which honours no succession, so only the same key owns.
    :return: ``owns(request_key, owner_key)``, as :meth:`Successions.owns`.
    """

    def owns(request_key: str | None, owner_key: str | None) -> bool:
        if request_key is None or owner_key is None:
            return False
        if request_key == owner_key:
            return True
        return listings is not None and read_successions(state).owns(request_key, owner_key, listings)

    return owns


def _directory(state: Path) -> Path:
    return state / SUCCESSIONS_DIRECTORY


def _names(directory: Path) -> list[str]:
    try:
        entries = os.listdir(directory)
    except FileNotFoundError:
        return []
    names = [name for name in entries if _NAME.fullmatch(name) is not None]
    if len(names) > MAX_SUCCESSIONS:
        raise ValueError(f"the daemon keeps more than {MAX_SUCCESSIONS} successions in {directory}")
    return sorted(names)


def _read(directory: Path, name: str) -> Succession | None:
    try:
        data = _fs.read_bounded(_fs.loc(directory / name / _RECORD), _MAX_RECORD_BYTES, nonblock=True)
    except (NotADirectoryError, FileNotFoundError):
        return None
    except (_fs.UnsafePath, _fs.TooLarge) as exc:
        raise ValueError(f"succession record {directory / name}: {exc}") from exc
    if data is None:
        return None  # removed meanwhile
    try:
        succession = Succession.decode(data)
    except ValueError as exc:
        raise ValueError(f"succession record {directory / name}: {exc}") from exc
    if succession.name != name:
        raise ValueError(
            f"succession record {directory / name} is not named by its old key's fingerprint and its epochs"
        )
    return succession


def read_successions(state: Path) -> Successions:
    """Read every succession record of a daemon state directory, validating each.

    :param state: The broker's state directory (``.httk-workspace/daemon/broker``).
    :return: The successions; none when the directory has none.
    :raises ValueError: If a record is invalid, or there are more than :data:`MAX_SUCCESSIONS`.
    """

    directory = _directory(state)
    records: dict[str, Succession] = {}
    for name in _names(directory):
        succession = _read(directory, name)
        if succession is not None:
            records[name] = succession
    return Successions(MappingProxyType(records))


def record_succession(state: Path, succession: Succession) -> tuple[bool, Succession]:
    """Publish a succession record once: the first record of an old key under a set of epochs wins, durably, and is
    never rewritten.

    :param state: The broker's state directory.
    :param succession: The succession to record.
    :return: Whether this call recorded it, and the recorded succession (another one when another was first).
    :raises ValueError: If the record cannot be read back, or the daemon keeps too many.
    :raises OSError: If the record cannot be published.
    """

    directory = _directory(state)
    name = succession.name
    if len(_names(directory)) >= MAX_SUCCESSIONS:
        raise ValueError(f"the daemon keeps {MAX_SUCCESSIONS} successions already; clear some first")
    _fs.make_dirs(directory, durable=True, mode=0o700)
    won = _fs.publish_record(
        directory, name, succession.encode(), nonce=secrets.token_hex(16).encode("ascii"), durable=True
    )
    recorded = _read(directory, name)
    if recorded is None:
        raise ValueError(f"the succession record {directory / name} vanished as it was recorded")
    return won, recorded


def heal_successions(
    state: Path, listings: Mapping[str, str], target: Mapping[str, str] | None = None
) -> tuple[Succession, ...]:
    """Record the twins that keep every honoured succession live under *target*
    (:meth:`Successions.augmentations`), over the records read now.

    A broker and the operator run this after every recording, under the listings they recorded with: whichever of
    two concurrent recordings publishes last reads both, so the later link of a chain carries the epochs of every
    listing now reaching it. An activation runs it before it publishes a new policy, with that policy's listings as
    *target*, again right after it published it (a rotation recorded meanwhile under the earlier policy is carried
    over too), and under the policy active once it pruned.

    A twin never outlives an operator's clearing of its key (:func:`clear_succession`): the clearing markers are
    read before the records, no twin of a key whose clearing is under way is recorded, and a twin recorded while a
    clearing of its key started is withdrawn again.

    :param state: The broker's state directory.
    :param listings: The listings the successions are honoured under now.
    :param target: The listings to keep them live under; default *listings*.
    :return: The twins this call recorded (and kept).
    :raises ValueError: If a record is invalid, the daemon keeps too many, a twin's name holds another
        succession, or the healing took so long that its twins were withdrawn.
    :raises OSError: If a twin cannot be published.
    """

    directory = _directory(state)
    started = time.monotonic()
    markers = _markers(directory)  # before the records: a clearing that removed what we read is seen below
    recorded: list[Succession] = []
    for twin in read_successions(state).augmentations(listings, target):
        key = key_fingerprint(twin.old_key).removeprefix("sha256:")
        if _clearing(markers, key):
            _LOGGER.info("daemon_succession_not_carried old=%s: its successions are being cleared", f"sha256:{key}")
            continue
        won, record = record_succession(state, twin)
        if record.new_key != twin.new_key:
            raise ValueError(
                f"the succession record {record.name} names another successor than its twin; clear the conflict "
                "(httk daemon succession clear OLD WORKSPACE)"
            )
        if not won:
            continue
        cleared = _of_key(_markers(directory), key) - markers
        delayed = time.monotonic() - started > _HEAL_SECONDS
        if cleared or delayed:
            clear_succession(state, twin.old_key, twin)
            _LOGGER.info(
                "daemon_succession_twin_withdrawn old=%s new=%s: %s",
                f"sha256:{key}",
                key_fingerprint(twin.new_key),
                "the operator cleared its successions meanwhile" if cleared else "the healing was delayed too long",
            )
            if delayed:
                raise ValueError("the key successions' healing was delayed too long and was withdrawn; run it again")
            continue
        recorded.append(twin)
        _LOGGER.info(
            "daemon_succession_carried old=%s new=%s epochs=%d: recorded again under every listing that reaches it",
            f"sha256:{key}",
            key_fingerprint(twin.new_key),
            len(twin.epochs),
        )
    return tuple(recorded)


def _markers(directory: Path) -> frozenset[str]:
    """Return the names of the clearing markers in the successions directory."""

    try:
        entries = os.listdir(directory)
    except FileNotFoundError:
        return frozenset()
    return frozenset(name for name in entries if _MARKER.fullmatch(name) is not None)


def _of_key(markers: Collection[str], key: str) -> frozenset[str]:
    """Return the markers of the clearings of the key whose fingerprint's hexadecimal digits are *key*."""

    return frozenset(name for name in markers if (match := _MARKER.fullmatch(name)) is not None and match[2] == key)


def _clearing(markers: Collection[str], key: str) -> bool:
    """Return whether a clearing of the key *key* (fingerprint digits) started and is not done among *markers*."""

    matches = [match for name in _of_key(markers, key) if (match := _MARKER.fullmatch(name)) is not None]
    started = {match[3] for match in matches if match[1] == _STARTED}
    done = {match[3] for match in matches if match[1] == _DONE}
    return bool(started - done)


def _digits(key: str) -> str:
    """Return the hexadecimal digits of the fingerprint of *key*: canonical key text, or a ``sha256:`` fingerprint."""

    if not key.startswith("sha256:"):
        return key_fingerprint(key).removeprefix("sha256:")
    digits = key.removeprefix("sha256:")
    if _FINGERPRINT.fullmatch(digits) is None:
        raise ValueError("a key fingerprint is 'sha256:' and 64 lowercase hexadecimal digits")
    return digits


def pending_clearings(state: Path) -> tuple[str, ...]:
    """Return the keys whose clearing (:func:`clear_succession`) started and is not done: one under way, or one
    interrupted before its ``cleared`` marker, which running ``httk daemon succession clear`` again completes.

    :param state: The broker's state directory.
    :return: The keys' ``sha256:`` fingerprints, sorted.
    """

    markers = _markers(_directory(state))
    keys = {match[2] for name in markers if (match := _MARKER.fullmatch(name)) is not None}
    return tuple(f"sha256:{key}" for key in sorted(keys) if _clearing(markers, key))


def clearing_markers(state: Path, key: str) -> frozenset[str]:
    """Return the markers of the clearings of *key* now: read before a succession of it is recorded, for
    :func:`clearing_refusal` after.

    :param state: The broker's state directory.
    :param key: The canonical key.
    :return: The markers' names.
    """

    return _of_key(_markers(_directory(state)), _digits(key))


def clearing_refusal(state: Path, key: str, before: Collection[str] | None = None) -> str | None:
    """Return why no succession of *key* may be recorded now, or ``None`` when one may.

    While a clearing of the key is under way (:func:`pending_clearings`) no healing carries its records, so a record
    published then would end with the next activation that changes the listings: it is refused until the operator
    completes the clearing. After a recording, given the key's markers read before it (:func:`clearing_markers`), a
    clearing that started since is a refusal too: the clearing wins, and the record is withdrawn.

    :param state: The broker's state directory.
    :param key: The canonical old key of the succession.
    :param before: The key's markers before the recording; ``None`` before it.
    :return: The refusal's detail, naming the remedy, or ``None``.
    """

    digits = _digits(key)
    markers = _markers(_directory(state))
    if _clearing(markers, digits):
        return f"a clearing of this key is under way; rerun httk daemon succession clear sha256:{digits} WORKSPACE"
    if before is not None and _of_key(markers, digits) - frozenset(before):
        return "the operator cleared the successions of this key while it was recorded"
    return None


def _mark(directory: Path, kind: str, key: str, nonce: str) -> None:
    """Publish one clearing marker, durably."""

    _fs.publish_record(
        directory, f"{kind}.{key}.{nonce}", b"", nonce=secrets.token_hex(16).encode("ascii"), durable=True
    )


def clear_succession(state: Path, old_key: str, record: Succession | None = None) -> int:
    """Remove the succession records of an old key: the one equal to *record*, or every one.

    Removing every record is the operator's clearing: it publishes a ``clearing`` marker first, removes every record
    of the key (every set of epochs, twins included), lists them again and removes any that a concurrent healer or
    recording published meanwhile, and publishes a ``cleared`` marker for this clearing and for every earlier one of
    the key left unfinished (this one cleared after them). A healer that read the records before the clearing never
    keeps a twin of them (:func:`heal_successions`). Running it again completes a clearing that was interrupted
    before its ``cleared`` marker; the key may then be given by its fingerprint alone, as no record may name it.

    :param state: The broker's state directory.
    :param old_key: The canonical old key; to remove every record, also its ``sha256:`` fingerprint.
    :param record: The one record to remove, when its name still holds it; ``None`` removes every record of the key.
    :return: How many records were removed.
    :raises ValueError: If *record* is not a succession of *old_key*, the fingerprint is invalid, or a record to
        remove is invalid.
    :raises OSError: If a marker cannot be published.
    """

    directory = _directory(state)
    if record is not None:
        if record.old_key != old_key:
            raise ValueError("the record to clear is no succession of the old key")
        current = _read(directory, record.name)
        return _remove(directory, [record.name] if current == record else [])
    key = _digits(old_key)
    if not os.path.lexists(directory):
        return 0
    unfinished = {
        match[3]
        for name in _of_key(_markers(directory), key)
        if (match := _MARKER.fullmatch(name)) is not None and match[1] == _STARTED
    }
    nonce = secrets.token_hex(16)
    _mark(directory, _STARTED, key, nonce)
    removed = 0
    for _pass in range(2):  # the second pass removes what a concurrent healer published during the first
        names = [name for name in _names(directory) if (match := _NAME.fullmatch(name)) is not None and match[1] == key]
        removed += _remove(directory, names)
    for finished in sorted(unfinished | {nonce}):
        if not os.path.lexists(directory / f"{_DONE}.{key}.{finished}"):
            _mark(directory, _DONE, key, finished)
    return removed


def _remove(directory: Path, names: Collection[str]) -> int:
    """Discard the named records and return how many were there."""

    removed = 0
    for name in names:
        target = _fs.loc(directory / name)
        if _fs.exists(target):
            _fs.discard(target, trash_dir=directory, durable=True)
            removed += 1
    return removed


def prune_successions(state: Path, listings: Callable[[], Mapping[str, str] | None]) -> tuple[Succession, ...]:
    """Remove the succession records that no listing of the policy active now honours, the leftovers of crashes, and
    the clearing markers a week old.

    The records are read first and the active policy's listings after them (*listings* re-reads it), so a stale
    activation never prunes by the listings it compiled: a record is removed only when none of its epochs is listed
    by a policy that was active after the record existed. An epoch that ended never returns, since a key listed again
    draws a new one, so such a record stays inert. Every activation runs this, also one that changed nothing. It is
    housekeeping only: an inert record authorizes nothing whether or not it was pruned.

    :param state: The broker's state directory.
    :param listings: Return the listings of the policy active now, read when called; ``None`` (a version 6 policy,
        which predates successions) prunes nothing.
    :return: The records removed.
    :raises ValueError: If a record is invalid.
    """

    directory = _directory(state)
    records = read_successions(state)
    current = listings()
    pruned = () if current is None else records.inert(current)
    for record in pruned:
        clear_succession(state, record.old_key, record)
        _LOGGER.info(
            "daemon_succession_pruned old=%s new=%s: no authorized key's listing it was recorded under continues",
            key_fingerprint(record.old_key),
            key_fingerprint(record.new_key),
        )
    cutoff = time.time() - _LEFTOVER_SECONDS
    try:
        entries = os.listdir(directory)
    except FileNotFoundError:
        entries = []
    marker_cutoff = time.time() - _MARKER_SECONDS
    for name in entries:
        if _MARKER.fullmatch(name) is not None:
            limit = marker_cutoff
        elif name.startswith(".") and _fs.STAGING_MARK in name or name.startswith("trash."):
            limit = cutoff
        else:
            continue
        information = _fs.lstat(_fs.loc(directory / name))
        if information is None or not stat.S_ISDIR(information.st_mode) or information.st_mtime >= limit:
            continue
        _fs.discard(_fs.loc(directory / name), trash_dir=directory, durable=False)
    return pruned


__all__ = [
    "MAX_CHAIN",
    "MAX_EPOCHS",
    "MAX_SUCCESSIONS",
    "SUCCESSIONS_DIRECTORY",
    "Succession",
    "Successions",
    "check_rotation",
    "clear_succession",
    "clearing_markers",
    "clearing_refusal",
    "heal_successions",
    "key_fingerprint",
    "ownership",
    "pending_clearings",
    "prune_successions",
    "read_successions",
    "record_succession",
    "rotation_statement",
]

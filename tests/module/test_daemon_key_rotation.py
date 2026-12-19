"""Daemon key rotation: succession records, authorization, ownership, advertisement and the client's signer choice."""

import base64
import json
import threading
import time
from dataclasses import replace
from itertools import pairwise
from pathlib import Path
from typing import Any, cast

import pytest
from httk.core.crypto import MLDSA87_ED448_SHAKE256, PublicKey, generate_private_key, signature_algorithm_available
from httk.core.identity import (
    OperatorIdentity,
    add_identity,
    identity_public_key,
    rekey_identity,
    resolve_operator_identity,
    sign_document,
)
from test_daemon_job_control import CONFIGURATION_DIGEST
from test_daemon_job_control import ENROLLMENT_ID as JOB_ENROLLMENT_ID
from test_daemon_job_control import _request as _job_request
from test_daemon_job_control import _seed as _job_seed
from test_daemon_job_control import _setup as _job_setup
from test_daemon_service import (
    ENROLLMENT_ID,
    WORKSPACE_ID,
    RecordingGateway,
    _open,
    _operator_seed,
    _policy,
    _publish,
    _read,
    _request,
    _seed,
)

from httk.workflow import _daemon_service as service_module
from httk.workflow import _daemon_setup, _daemon_state, _kernel
from httk.workflow import _daemon_succession as succession_module
from httk.workflow._bundles import exchange_pool
from httk.workflow._daemon_activation import _canonical_policy
from httk.workflow._daemon_adapter import _MAX_ADAPTER_DOCUMENT_BYTES
from httk.workflow._daemon_auth import sign_request
from httk.workflow._daemon_client import (
    _MAX_CACHE_DOCUMENT_BYTES,
    DaemonSigner,
    Endpoint,
    prepare_request,
    rotated_as_intended,
    rotation_intent,
    select_signer,
)
from httk.workflow._daemon_document import accepted_keys, daemon_document
from httk.workflow._daemon_jobs import JobExecutor
from httk.workflow._daemon_policy import Policy, load_policy, policy_document
from httk.workflow._daemon_protocol import (
    _MAX_REQUEST_SIZE,
    ROTATION_KIND,
    Request,
    Response,
    decode_response,
    encode_request,
    encode_response,
)
from httk.workflow._daemon_service import Broker
from httk.workflow._daemon_setup import _key_epochs, _unfinished_starts
from httk.workflow._daemon_slurm import manager_argv
from httk.workflow._daemon_succession import (
    MAX_CHAIN,
    Succession,
    Successions,
    check_rotation,
    clear_succession,
    heal_successions,
    ownership,
    prune_successions,
    read_successions,
    record_succession,
    rotation_statement,
)

#: Tests that create or check composite keys: the backend (cryptography>=48 with OpenSSL >= 3.5) is optional.
_COMPOSITE = pytest.mark.skipif(
    not signature_algorithm_available(MLDSA87_ED448_SHAKE256),
    reason="needs the composite signature backend (cryptography>=48 with OpenSSL >= 3.5)",
)


def _key(seed: Path) -> str:
    key = identity_public_key(seed)
    assert key is not None
    return key


def _fingerprint(key: str) -> str:
    return PublicKey.from_text(key).fingerprint


def _keys(count: int) -> list[str]:
    """Distinct canonical Ed25519 keys, for resolution over records alone."""

    return ["ed25519:" + base64.b64encode(bytes([index + 1]) * 32).decode("ascii") for index in range(count)]


def _epoch(number: int) -> str:
    return f"{number:032x}"


def _successions(*records: tuple[str, str, str | tuple[str, ...]]) -> Successions:
    """Successions from ``(old, new, epochs)`` triples; one epoch may be given alone."""

    return Successions.of(
        *(Succession(old, new, (epochs,) if isinstance(epochs, str) else epochs) for old, new, epochs in records)
    )


def _rotating(tmp_path: Path, *, key_rotation: bool | None = True, extra: tuple[str, ...] = ()) -> Policy:
    policy = _policy(tmp_path)
    keys = (*policy.authorized_keys, *extra)
    epochs = None if key_rotation is None else tuple(_epoch(index + 1) for index in range(len(keys)))
    return replace(policy, key_rotation=key_rotation, authorized_keys=keys, key_epochs=epochs)


def _relisted(policy: Policy, keys: tuple[str, ...], previous: Policy | None = None) -> Policy:
    """*policy* with *keys* listed as an activation lists them after *previous* (default: *policy*)."""

    return replace(policy, authorized_keys=keys, key_epochs=_key_epochs(keys, policy if previous is None else previous))


def _rotation(number: int, old_seed: Path, new_seed: Path, *, new_key: str | None = None) -> Request:
    """A ``rotate_key`` request: the old key signs the envelope, the new key the statement bound to it."""

    request_id = f"{number:032x}"
    statement = sign_document(
        rotation_statement(
            old_key=_key(old_seed),
            new_key=_key(new_seed) if new_key is None else new_key,
            workspace_id=WORKSPACE_ID,
            enrollment_id=ENROLLMENT_ID,
            request_id=request_id,
        ),
        seed_path=new_seed,
    )
    intent = Request(
        request_id,
        WORKSPACE_ID,
        "rotate_key",
        enrollment_id=ENROLLMENT_ID,
        rotation={name: str(value) for name, value in statement.items()},
    )
    return sign_request(intent, seed_path=old_seed)


def _process(broker: Broker, *requests: Request) -> list[Response]:
    for request in requests:
        _publish(broker, request)
    broker.process_once(threading.Event())
    return [_read(broker, request) for request in requests]


def _unanswered(broker: Broker, request: Request) -> bool:
    return broker.responses.lstat(f"{request.request_id}.json") is None


def _advertised(policy: Policy) -> dict[str, object]:
    return json.loads((policy.exchange / "daemon.json").read_bytes())


# -- resolution over the records ----------------------------------------------------------------------------------


def test_the_accepted_keys_are_the_unrotated_listed_keys_and_the_tips_of_their_chains() -> None:
    a, b, c, d = _keys(4)
    ea, ed = _epoch(1), _epoch(2)
    successions = _successions((a, b, ea), (b, c, ea))
    listed, only_a = {a: ea, d: ed}, {a: ea}
    assert successions.accepted(listed) == (d, c)
    assert successions.authorized(c, only_a) and not successions.authorized(a, only_a)
    assert not successions.authorized(b, only_a)
    assert successions.rotated_to(a, only_a) == c and successions.rotated_to(c, only_a) is None
    # Ownership follows the chain forward only, and only from a listed root.
    assert successions.owns(c, a, only_a) and successions.owns(b, a, only_a) and successions.owns(c, b, only_a)
    assert not successions.owns(a, c, only_a) and not successions.owns(c, a, {d: ed})
    assert successions.predecessors(c, only_a) == tuple(sorted((a, b)))
    assert successions.epochs(c, listed) == (ea,) and successions.epochs(d, listed) == (ed,)
    # A key two listed keys' chains reach is recorded under both listings.
    assert successions.epochs(c, {a: ea, b: ed}) == (ea, ed) and successions.epochs(d, only_a) == ()


def test_a_succession_is_honoured_while_any_listing_it_was_recorded_under_continues() -> None:
    a, b, c = _keys(3)
    successions = _successions((a, b, _epoch(1)))
    assert successions.accepted({a: _epoch(1)}) == (b,) and successions.inert({a: _epoch(1)}) == ()
    # Listed again (a new epoch), the key starts afresh, and the record is inert.
    relisted = {a: _epoch(2)}
    assert successions.accepted(relisted) == (a,) and successions.successor(a, relisted) is None
    assert successions.inert(relisted) == (Succession(a, b, (_epoch(1),)),) and successions.known(relisted) == {a}
    # Any of a record's epochs keeps it live, whichever listed key's chain it was.
    both = _successions((a, b, (_epoch(1), _epoch(3))))
    assert both.accepted({c: _epoch(3)}) == (c,) and both.successor(a, {c: _epoch(3)}) == b
    assert both.inert({c: _epoch(4)}) == (Succession(a, b, (_epoch(1), _epoch(3))),)


def test_an_allowlist_edit_never_unretires_a_key_or_loses_a_tip() -> None:
    a, b, c, d = _keys(4)
    ea, eb = _epoch(1), _epoch(2)
    # X: a and b listed; a -> b, then b -> c, recorded under the listings of both keys whose chains reach b.
    x = _successions((a, b, ea))
    assert x.epochs(b, {a: ea, b: eb}) == (ea, eb)
    x = _successions((a, b, ea), (b, c, x.epochs(b, {a: ea, b: eb})))
    assert x.accepted({a: ea, b: eb}) == (c,)
    # Removing b from authorized_keys: b stays retired, c stays accepted, and nothing is inert.
    assert x.accepted({a: ea}) == (c,) and not x.authorized(b, {a: ea}) and x.inert({a: ea}) == ()
    # Y: only a listed, a -> b -> c; listing b directly leaves it retired: it signs nothing until cleared.
    y = _successions((a, b, ea), (b, c, ea))
    assert y.accepted({a: ea, b: eb}) == (c,) and y.successor(b, {a: ea, b: eb}) == c
    assert y.rotated_to(b, {a: ea, b: eb}) == c and y.owns(c, b, {a: ea, b: eb})
    # Z: a and b both rotated to c, c -> d under both listings; reordering or removing either keeps d.
    z = _successions((a, c, ea), (b, c, eb))
    assert z.epochs(c, {a: ea, b: eb}) == (ea, eb)
    z = _successions((a, c, ea), (b, c, eb), (c, d, (ea, eb)))
    for listings in ({a: ea, b: eb}, {b: eb, a: ea}, {b: eb}, {a: ea}):
        assert z.accepted(listings) == (d,) and z.owns(d, c, listings)
    # Codex B2: a -> b -> c under a's listing; listing b and removing it again changes nothing.
    chain = _successions((a, b, ea), (b, c, ea))
    for listings in ({a: ea}, {a: ea, b: eb}, {a: ea}):
        assert chain.accepted(listings) == (c,) and chain.inert(listings) == ()


def _healed(successions: Successions, listings: dict[str, str], target: dict[str, str] | None = None) -> Successions:
    """*successions* with the twins healing them under *target* recorded."""

    return Successions.of(*successions.records.values(), *successions.augmentations(listings, target))


def test_healing_carries_every_listing_that_reaches_a_key() -> None:
    a, b, c, d = _keys(4)
    ea, eb, eb2 = _epoch(1), _epoch(2), _epoch(3)
    # Codex B1: a and b listed; a -> b and b -> c prepared from one snapshot, so b -> c carries only b's listing.
    raced = _successions((a, b, ea), (b, c, eb))
    both, only_a = {a: ea, b: eb}, {a: ea}
    assert raced.accepted(both) == (c,) and raced.accepted(only_a) == (b,)  # removing b would un-retire it
    [twin] = raced.augmentations(both)
    assert twin == Succession(b, c, (ea, eb)) and twin.name != Succession(b, c, (eb,)).name
    healed = _healed(raced, both)
    assert healed.augmentations(both) == () and healed.conflicts(both) == {}
    for listings in (both, only_a, {b: eb}):
        assert healed.accepted(listings) == (c,) and healed.retired(b, listings)
    # Fable MINOR-1: only a listed, a -> b -> c; listing b, then removing a, keeps b retired and c accepted.
    chain = _successions((a, b, ea), (b, c, ea))
    added = {a: ea, b: eb2}
    assert chain.accepted({b: eb2}) == (b,)  # unhealed, removing a would un-retire b
    healed = _healed(chain, only_a, added)
    assert healed.accepted(added) == (c,) and healed.retired(b, added)
    assert healed.augmentations(added, {b: eb2}) == ()
    assert healed.accepted({b: eb2}) == (c,) and healed.retired(b, {b: eb2}) and healed.owns(c, b, {b: eb2})
    # Both edits in one activation: listing b and removing a at once.
    at_once = _healed(chain, only_a, {b: eb2})
    assert at_once.accepted({b: eb2}) == (c,) and at_once.retired(b, {b: eb2})
    # A newly listed key whose chain reaches a retired key carries its listing along the chain.
    longer = _successions((a, d, ea), (d, b, ea), (b, c, ea))
    healed = _healed(longer, only_a, {d: eb2})
    assert healed.accepted({d: eb2}) == (c,) and healed.retired(b, {d: eb2})
    # Nothing carries a listing along a cycle or a conflict, nor to a chain no listed key reaches.
    cycle = _successions((a, b, ea), (b, c, eb), (c, b, eb))
    assert cycle.augmentations(both) == ()
    assert _successions((b, c, ea)).augmentations({d: eb}) == ()


def test_two_successors_of_one_key_conflict_and_authorize_nothing() -> None:
    a, b, c, d, r = _keys(5)
    ea, er = _epoch(1), _epoch(2)
    # Two live records of a, recorded under different listings, name different successors.
    conflict = _successions((a, b, ea), (a, c, er), (r, a, er))
    listings = {a: ea, r: er}
    assert conflict.conflicts(listings) == {a: tuple(sorted((b, c)))}
    assert conflict.successor(a, listings) is None and conflict.retired(a, listings)
    # Like a cycle: a, its successors and every chain through a authorize nothing until the operator clears them.
    assert conflict.accepted(listings) == () and conflict.known(listings) == frozenset()
    assert conflict.accepted({**listings, d: _epoch(3)}) == (d,)
    defect = conflict.defect(r, a, listings)
    assert defect is not None and defect[0] == "invalid_rotation" and "conflicting successions" in defect[1]
    # A conflict whose one side's listing ended is none: the other is honoured.
    assert conflict.conflicts({a: ea}) == {} and conflict.accepted({a: ea}) == (b,)
    # Records agreeing on the successor are no conflict.
    agreeing = _successions((a, b, ea), (a, b, er))
    assert agreeing.conflicts(listings) == {} and agreeing.successor(a, listings) == b


def test_a_chain_is_bounded_and_a_cycle_authorizes_nothing() -> None:
    keys = _keys(MAX_CHAIN + 2)
    e = _epoch(1)
    root = {keys[0]: e}
    chain = _successions(*((old, new, e) for old, new in pairwise(keys)))
    # The tip MAX_CHAIN successions away is accepted; one further is not even known.
    assert chain.accepted(root) == ()
    bounded = _successions(*((old, new, e) for old, new in pairwise(keys[: MAX_CHAIN + 1])))
    assert bounded.accepted(root) == (keys[MAX_CHAIN],)
    assert keys[MAX_CHAIN + 1] not in chain.known(root) and chain.depth(keys[MAX_CHAIN], root) == MAX_CHAIN

    a, b, c, d = _keys(4)
    cycle = _successions((a, b, e), (b, c, e), (c, b, e))
    assert cycle.accepted({a: e, d: _epoch(2)}) == (d,)
    assert not cycle.authorized(b, {a: e}) and not cycle.authorized(c, {a: e}) and not cycle.owns(c, a, {a: e})
    assert cycle.known({a: e}) == frozenset() and cycle.inert({a: e}) == ()


def _chain_records(state: Path) -> tuple[list[str], dict[str, str], dict[str, str]]:
    """a -> b -> c recorded under a's listing; the listings with a alone, and with b listed too."""

    a, b, c = _keys(3)
    record_succession(state, Succession(a, b, (_epoch(1),)))
    record_succession(state, Succession(b, c, (_epoch(1),)))
    return [a, b, c], {a: _epoch(1)}, {a: _epoch(1), b: _epoch(2)}


def test_a_clearing_racing_a_delayed_heal_never_restores_the_successor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Codex B2: an activation listing b computes a twin of b -> c; the operator clears b's successions before the
    twin is published. Whenever the twin lands, the clearing wins: b signs again and c is not accepted."""

    record = succession_module.record_succession
    remove = succession_module._remove

    # 1. The twin is published after the clearing removed the records (and listed them twice): it is withdrawn.
    state = tmp_path / "late"
    (a, b, c), old, added = _chain_records(state)

    def cleared_first(at: Path, succession: Succession) -> tuple[bool, Succession]:
        assert clear_succession(at, b) == 1
        return record(at, succession)

    monkeypatch.setattr(succession_module, "record_succession", cleared_first)
    assert heal_successions(state, old, added) == ()
    monkeypatch.setattr(succession_module, "record_succession", record)
    successions = read_successions(state)
    assert [item.old_key for item in successions.records.values()] == [a]
    assert successions.successor(b, added) is None and successions.accepted(added) == (b,)
    assert successions.accepted({b: _epoch(2)}) == (b,)

    # 2. The healer reads while a clearing is under way: it records no twin of the key being cleared.
    state = tmp_path / "during"
    (a, b, c), old, added = _chain_records(state)
    healed: list[tuple[Succession, ...]] = []

    def heal_during(directory: Path, names: list[str]) -> int:
        if not healed:
            healed.append(heal_successions(state, old, added))
        return remove(directory, names)

    monkeypatch.setattr(succession_module, "_remove", heal_during)
    clear_succession(state, b)
    monkeypatch.setattr(succession_module, "_remove", remove)
    assert healed == [()] and read_successions(state).successor(b, added) is None
    # Once the clearing is done, a new succession of b is carried as before.
    record_succession(state, Succession(b, c, (_epoch(1),)))
    assert heal_successions(state, old, added) == (Succession(b, c, (_epoch(1), _epoch(2))),)

    # 3. A twin published during the clearing's first pass is removed by its second.
    state = tmp_path / "between"
    (a, b, c), old, added = _chain_records(state)
    published: list[bool] = []

    def twin_during(directory: Path, names: list[str]) -> int:
        if not published:
            published.append(record(state, Succession(b, c, (_epoch(1), _epoch(2))))[0])
        return remove(directory, names)

    monkeypatch.setattr(succession_module, "_remove", twin_during)
    assert clear_succession(state, b) == 2 and published == [True]
    monkeypatch.setattr(succession_module, "_remove", remove)
    assert [item.old_key for item in read_successions(state).records.values()] == [a]

    # 4. Pruning is no clearing: a twin carrying a pruned record's succession over stays.
    state = tmp_path / "pruned"
    (a, b, c), old, added = _chain_records(state)

    def pruned_first(at: Path, succession: Succession) -> tuple[bool, Succession]:
        assert clear_succession(at, b, Succession(b, c, (_epoch(1),))) == 1
        return record(at, succession)

    monkeypatch.setattr(succession_module, "record_succession", pruned_first)
    assert heal_successions(state, old, added) == (Succession(b, c, (_epoch(1), _epoch(2))),)
    monkeypatch.setattr(succession_module, "record_succession", record)
    assert read_successions(state).successor(b, {b: _epoch(2)}) == c

    # 5. A healer delayed beyond the markers' lifetime withdraws its twin and fails.
    state = tmp_path / "delayed"
    (a, b, c), old, added = _chain_records(state)
    monkeypatch.setattr(succession_module, "_HEAL_SECONDS", -1.0)
    with pytest.raises(ValueError, match="delayed too long"):
        heal_successions(state, old, added)
    assert len(read_successions(state).records) == 2


def test_records_are_exclusive_validated_and_cleared(tmp_path: Path) -> None:
    a, b, c = _keys(3)
    e = (_epoch(1),)
    assert record_succession(tmp_path, Succession(a, b, e)) == (True, Succession(a, b, e))
    # A second record of the same old key under the same epochs loses, and the first one stays.
    assert record_succession(tmp_path, Succession(a, c, e)) == (False, Succession(a, b, e))
    assert read_successions(tmp_path).records == {Succession(a, b, e).name: Succession(a, b, e)}
    [record] = list((tmp_path / "successions").iterdir())
    assert record.name == Succession(a, b, e).name and (record / "record").is_file()
    assert record.name.startswith(_fingerprint(a).removeprefix("sha256:") + ".")
    # A record under another key's or epochs' name is refused when read.
    for name in ("0" * 64 + record.name[64:], Succession(a, b, (_epoch(2),)).name):
        (tmp_path / "successions" / record.name).rename(tmp_path / "successions" / name)
        with pytest.raises(ValueError, match="not named by its old key's fingerprint and its epochs"):
            read_successions(tmp_path)
        (tmp_path / "successions" / name).rename(record)
    # The epochs are stored sorted and without repetition; an empty, invalid or unsorted set is refused.
    assert Succession(a, b, (_epoch(2), _epoch(1), _epoch(2))).epochs == (_epoch(1), _epoch(2))
    for epochs in ((), ("X" * 32,), _epoch(1)):
        with pytest.raises(ValueError, match="epochs"):
            Succession(a, b, epochs)  # type: ignore[arg-type]
    unsorted = (
        Succession(a, b, (_epoch(1), _epoch(2)))
        .encode()
        .replace(f'"{_epoch(1)}","{_epoch(2)}"'.encode(), f'"{_epoch(2)}","{_epoch(1)}"'.encode())
    )
    with pytest.raises(ValueError, match="not canonical"):
        Succession.decode(unsorted)
    # Another epochs' record of the same key is another record; clearing removes one record, or every one.
    other = Succession(a, c, (_epoch(2),))
    assert record_succession(tmp_path, other)[0]
    # A record is cleared only while its name still holds it.
    assert clear_succession(tmp_path, a, Succession(a, b, (_epoch(2),))) == 0
    assert clear_succession(tmp_path, a, other) == 1 and len(read_successions(tmp_path).records) == 1
    with pytest.raises(ValueError, match="no succession of the old key"):
        clear_succession(tmp_path, b, other)
    record_succession(tmp_path, other)
    assert clear_succession(tmp_path, a) == 2 and clear_succession(tmp_path, a) == 0
    assert read_successions(tmp_path).records == {}


def test_two_writers_racing_one_rotation_record_exactly_one(tmp_path: Path) -> None:
    keys = _keys(9)
    old, candidates = keys[0], keys[1:]
    results: list[tuple[bool, Succession]] = []
    barrier = threading.Barrier(len(candidates))

    def record(new: str) -> None:
        barrier.wait()
        results.append(record_succession(tmp_path, Succession(old, new, (_epoch(1),))))

    threads = [threading.Thread(target=record, args=(new,)) for new in candidates]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    winners = [recorded for won, recorded in results if won]
    assert len(winners) == 1 and {recorded for _won, recorded in results} == set(winners)
    assert read_successions(tmp_path).records == {winners[0].name: winners[0]}


def test_pruning_drops_the_records_no_listing_honours(tmp_path: Path) -> None:
    a, b, c, d, e = _keys(5)
    ea, ed = _epoch(1), _epoch(2)
    for old, new, epoch in ((a, b, ea), (b, c, ea), (d, e, ed)):
        record_succession(tmp_path, Succession(old, new, (epoch,)))
    assert prune_successions(tmp_path, lambda: {a: ea, d: ed}) == ()
    pruned = prune_successions(tmp_path, lambda: {d: ed})
    assert {record.old_key for record in pruned} == {a, b}
    kept = Succession(d, e, (ed,))
    assert read_successions(tmp_path).records == {kept.name: kept}
    # Listing a again later starts it afresh: the old chain is gone, and was inert before it was pruned.
    assert read_successions(tmp_path).accepted({a: _epoch(3), d: ed}) == (a, e)
    # A version 6 policy prunes nothing.
    assert prune_successions(tmp_path, lambda: None) == ()


def test_a_delayed_prune_reads_the_active_policy_after_the_records(tmp_path: Path) -> None:
    a, b, c, d = _keys(4)
    ea, eb = _epoch(1), _epoch(2)
    stale = {a: ea}  # what an earlier activation compiled, and then was delayed
    later = {a: ea, b: eb}  # a later activation listed b, and b rotated under it
    record_succession(tmp_path, Succession(b, c, (eb,)))
    # The stale activation prunes by the policy active when it prunes, never by the one it compiled.
    assert read_successions(tmp_path).inert(stale) != ()
    assert prune_successions(tmp_path, lambda: later) == ()
    assert len(read_successions(tmp_path).records) == 1

    # A record published while the pruning reads the policy is not among the records it read: it stays.
    def recorded_meanwhile() -> dict[str, str]:
        record_succession(tmp_path, Succession(d, c, (_epoch(9),)))
        return later

    assert prune_successions(tmp_path, recorded_meanwhile) == ()
    assert len(read_successions(tmp_path).records) == 2


# -- the broker -----------------------------------------------------------------------------------------------------


def test_a_rotation_is_recorded_advertised_and_the_old_key_is_refused(tmp_path: Path) -> None:
    policy = _rotating(tmp_path)
    old_seed, new_seed = _operator_seed(tmp_path), _seed(tmp_path / "new.seed", 9)
    old, new = _key(old_seed), _key(new_seed)
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        # Unknown before the rotation: discarded without an answer.
        early = _request(tmp_path, 1, seed=new_seed)
        _publish(broker, early)
        broker.process_once(threading.Event())
        assert _unanswered(broker, early)

        rotation = _rotation(2, old_seed, new_seed)
        [rotated] = _process(broker, rotation)
        assert (rotated.outcome, rotated.reason, rotated.handle) == ("rotated", None, None)
        [record] = read_successions(policy.broker).records.values()
        assert (record.old_key, record.new_key) == (old, new) and record.rotation == rotation.rotation
        advertised = _advertised(policy)
        assert (advertised["key_rotation"], advertised["accepted_keys"]) == (True, [_fingerprint(new)])

        refused, ready = _process(broker, _request(tmp_path, 3), _request(tmp_path, 4, seed=new_seed))
        assert (refused.outcome, refused.reason) == ("refused", "key_rotated")
        assert f"this key was rotated to {_fingerprint(new)}" in str(refused.detail)
        assert ready.outcome == "ready"
    finally:
        stack.close()


def test_an_identical_rotation_retry_replays_and_another_rotation_is_refused(tmp_path: Path) -> None:
    policy = _rotating(tmp_path)
    old_seed = _operator_seed(tmp_path)
    new_seed, other_seed = _seed(tmp_path / "new.seed", 9), _seed(tmp_path / "other.seed", 10)
    stack, broker, ledger = _open(tmp_path, policy)
    try:
        rotation = _rotation(1, old_seed, new_seed)
        [first] = _process(broker, rotation)
        # The ledger lookup comes before the rotated-key refusal: the exact retry replays its result.
        [replayed] = _process(broker, rotation)
        assert first.outcome == replayed.outcome == "rotated"
        stored = ledger.lookup_request(rotation.request_id)
        assert stored is not None and stored.response is not None and stored.response.outcome == "rotated"
        [again] = _process(broker, _rotation(2, old_seed, other_seed))
        assert (again.outcome, again.reason) == ("refused", "key_rotated")
        assert read_successions(policy.broker).successor(_key(old_seed), policy.listings) == _key(new_seed)
    finally:
        stack.close()


def test_a_rotation_statement_must_bind_the_request_and_be_signed_by_the_new_key(tmp_path: Path) -> None:
    policy = _rotating(tmp_path)
    old_seed, new_seed = _operator_seed(tmp_path), _seed(tmp_path / "new.seed", 9)
    other = _key(_seed(tmp_path / "other.seed", 10))
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        # A statement whose signature does not verify is refused, and nothing is recorded.
        honest = _rotation(1, old_seed, new_seed)
        statement = dict(honest.rotation or {})
        signature = bytearray(base64.b64decode(statement["signature"]))
        signature[0] ^= 1
        statement["signature"] = base64.b64encode(bytes(signature)).decode("ascii")
        unsigned = replace(honest, operator_key=None, signature=None, created_at=0, expires_at=0, rotation=statement)
        [forged] = _process(broker, sign_request(unsigned, seed_path=old_seed))
        assert (forged.outcome, forged.reason) == ("refused", "invalid_rotation")
        assert "signature does not verify" in str(forged.detail)
        assert read_successions(policy.broker).records == {}
    finally:
        stack.close()
    # A statement the new key signed for another key is no rotation statement at all.
    with pytest.raises(ValueError, match="invalid rotation"):
        _rotation(3, old_seed, new_seed, new_key=other)
    rotation = _rotation(2, old_seed, new_seed)
    assert check_rotation(
        dict(rotation.rotation or {}),
        old_key=_key(old_seed),
        workspace_id=WORKSPACE_ID,
        enrollment_id=ENROLLMENT_ID,
        request_id=rotation.request_id,
    ) == _key(new_seed)
    with pytest.raises(ValueError, match="does not bind this request"):
        check_rotation(
            dict(rotation.rotation or {}),
            old_key=_key(old_seed),
            workspace_id=WORKSPACE_ID,
            enrollment_id=ENROLLMENT_ID,
            request_id="f" * 32,
        )
    # The request itself refuses a statement bound to another request.
    with pytest.raises(ValueError, match="does not bind this request"):
        replace(rotation, request_id="f" * 32)


def test_the_successor_controls_and_pools_what_the_old_key_started(tmp_path: Path) -> None:
    other_seed = _seed(tmp_path / "listed.seed", 11)
    policy = _rotating(tmp_path, extra=(_key(other_seed),))
    old_seed, new_seed = _operator_seed(tmp_path), _seed(tmp_path / "new.seed", 9)
    old, new = _key(old_seed), _key(new_seed)
    stack, broker, _ledger = _open(tmp_path, policy)
    gateway = broker.gateway
    assert isinstance(gateway, RecordingGateway)
    try:
        [started] = _process(broker, _request(tmp_path, 1, "start_manager", profile="cpu"))
        handle = started.handle
        assert handle is not None and gateway.predecessors == [()]
        assert _process(broker, _rotation(2, old_seed, new_seed))[0].outcome == "rotated"
        status, foreign = _process(
            broker,
            _request(tmp_path, 3, "manager_status", handle=handle, seed=new_seed),
            _request(tmp_path, 4, "manager_status", handle=handle, seed=other_seed),
        )
        assert status.outcome == "status" and (foreign.outcome, foreign.reason) == ("refused", "not_owner")
        [cancelled] = _process(broker, _request(tmp_path, 5, "cancel_manager", handle=handle, seed=new_seed))
        assert cancelled.outcome == "cancel_requested"
        # A manager the successor starts claims the jobs of both keys' exchange pools.
        [second] = _process(broker, _request(tmp_path, 6, "start_manager", profile="cpu", seed=new_seed))
        assert second.outcome == "submitted"
        assert gateway.operator_keys[-1] == new and gateway.predecessors[-1] == (old,)
    finally:
        stack.close()
    argv = manager_argv(policy, new, (old,))
    pools = [argv[index + 1] for index, word in enumerate(argv) if word == "--pool"]
    assert pools == [exchange_pool(new), exchange_pool(old)]


def test_two_brokers_racing_two_rotations_of_one_key_record_one(tmp_path: Path) -> None:
    policy = _rotating(tmp_path)
    old_seed = _operator_seed(tmp_path)
    first_seed, second_seed = _seed(tmp_path / "first.seed", 9), _seed(tmp_path / "second.seed", 10)
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        with _daemon_state.Ledger(policy.broker, policy.workspace_id, policy.enrollment_id) as other_ledger:
            other = Broker(
                policy,
                RecordingGateway(policy),
                other_ledger,
                broker.requests,
                broker.responses,
                response_seed=broker.response_seed,
            )
            rotations = [_rotation(1, old_seed, first_seed), _rotation(2, old_seed, second_seed)]
            for request in rotations:
                _publish(broker, request)
            barrier = threading.Barrier(2)

            def serve(instance: Broker) -> None:
                barrier.wait()
                instance.process_once(threading.Event())

            threads = [threading.Thread(target=serve, args=(instance,)) for instance in (broker, other)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            outcomes = sorted((_read(broker, request).outcome, _read(broker, request).reason) for request in rotations)
        assert outcomes == [("refused", "key_rotated"), ("rotated", None)]
        [record] = read_successions(policy.broker).records.values()
        assert record.new_key in {_key(first_seed), _key(second_seed)}
    finally:
        stack.close()


@pytest.mark.parametrize("first", ["a_to_b", "b_to_c"])
def test_concurrent_rotations_along_one_chain_never_unretire_a_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, first: str
) -> None:
    """Codex B1: with a and b listed, a -> b and b -> c are prepared from one snapshot and recorded by two brokers in
    either order; whichever records last heals b -> c, so removing b's listing keeps b retired and c accepted."""

    b_seed, c_seed = _seed(tmp_path / "b.seed", 9), _seed(tmp_path / "c.seed", 10)
    policy = _rotating(tmp_path, extra=(_key(b_seed),))
    a_seed = _operator_seed(tmp_path)
    a, b, c = _key(a_seed), _key(b_seed), _key(c_seed)
    ea, eb = policy.listings[a], policy.listings[b]
    record = service_module.record_succession
    # The other broker's record, prepared from the same snapshot: a -> b under a's listing, b -> c under b's only.
    other = Succession(a, b, (ea,)) if first == "a_to_b" else Succession(b, c, (eb,))

    def racing(state: Path, succession: Succession) -> tuple[bool, Succession]:
        record(state, other)  # another broker, a moment earlier
        return record(state, succession)

    monkeypatch.setattr(service_module, "record_succession", racing)
    rotation = _rotation(1, b_seed, c_seed) if first == "a_to_b" else _rotation(1, a_seed, b_seed)
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        [rotated] = _process(broker, rotation)
        assert rotated.outcome == "rotated"
    finally:
        stack.close()
    successions = read_successions(policy.broker)
    assert successions.augmentations(policy.listings) == ()
    without_b = _relisted(policy, (a,))
    assert without_b.listings[a] == ea
    assert successions.accepted(without_b.listings) == (c,) and successions.retired(b, without_b.listings)
    assert successions.owns(c, b, without_b.listings) and successions.owns(c, a, without_b.listings)


@pytest.mark.parametrize("carried", [False, True], ids=["missed", "carried"])
def test_a_rotation_recorded_as_an_activation_publishes_is_withdrawn_and_retried_under_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, carried: bool
) -> None:
    """Codex B1: a listed, a -> b recorded. An activation replaces a with b, and publishes just after a broker still
    serving the earlier policy recorded b -> c under a's listing: the broker's postcheck sees the change, withdraws
    its record and refuses for a retry, which the new policy's broker decides. Whether or not the activation carried
    the record over before the withdrawal, b ends retired and c accepted, never b accepted again."""

    policy = _rotating(tmp_path)
    a_seed, b_seed, c_seed = _operator_seed(tmp_path), _seed(tmp_path / "b.seed", 9), _seed(tmp_path / "c.seed", 10)
    b, c = _key(b_seed), _key(c_seed)
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        assert _process(broker, _rotation(1, a_seed, b_seed))[0].outcome == "rotated"
    finally:
        stack.close()
    new = _relisted(policy, (b,))
    record = service_module.record_succession
    published: list[bool] = []

    def publishes_meanwhile(state: Path, succession: Succession) -> tuple[bool, Succession]:
        recorded = record(state, succession)
        if not published:
            published.append(True)  # the activation publishes its policy now, then carries what it reads over
            if carried:
                heal_successions(state, policy.listings, new.listings)
        return recorded

    def activation() -> None:
        if published:
            raise ValueError("the active daemon snapshot changed")

    monkeypatch.setattr(service_module, "record_succession", publishes_meanwhile)
    stack, broker, _ledger = _open(tmp_path, policy, initialize=False)
    broker.activation = activation
    try:
        [refused] = _process(broker, _rotation(2, b_seed, c_seed))
    finally:
        stack.close()
    assert (refused.outcome, refused.reason) == ("refused", "rotation_unavailable")
    assert "withdrawn; retry" in str(refused.detail)
    successions = read_successions(policy.broker)
    assert successions.successor(b, new.listings) == (c if carried else None)
    monkeypatch.setattr(service_module, "record_succession", record)
    stack, broker, _ledger = _open(tmp_path, new, initialize=False)
    try:
        [retried] = _process(broker, _rotation(3, b_seed, c_seed))
    finally:
        stack.close()
    # Recorded afresh, or (carried over) found recorded already: either is the intended rotation for the client.
    assert retried.outcome == ("refused" if carried else "rotated") and rotated_as_intended(retried, c)
    assert retried.chain_tip == _fingerprint(c)
    successions = read_successions(policy.broker)
    assert successions.accepted(new.listings) == (c,) and successions.retired(b, new.listings)


def test_a_chain_longer_than_its_bound_is_refused(tmp_path: Path) -> None:
    policy = _rotating(tmp_path)
    seeds = [
        _operator_seed(tmp_path),
        *(_seed(tmp_path / f"k{index}.seed", 20 + index) for index in range(MAX_CHAIN + 1)),
    ]
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        for number, (old, new) in enumerate(pairwise(seeds[: MAX_CHAIN + 1]), 1):
            assert _process(broker, _rotation(number, old, new))[0].outcome == "rotated"
        [refused] = _process(broker, _rotation(100, seeds[MAX_CHAIN], seeds[MAX_CHAIN + 1]))
        assert (refused.outcome, refused.reason) == ("refused", "chain_too_long")
        assert _advertised(policy)["accepted_keys"] == [_fingerprint(_key(seeds[MAX_CHAIN]))]
    finally:
        stack.close()


def test_without_key_rotation_new_rotations_are_refused_and_recorded_successions_still_honoured(
    tmp_path: Path,
) -> None:
    for key_rotation in (None, False):  # a version 6 policy, and version 7 with key_rotation = false
        directory = tmp_path / str(key_rotation)
        directory.mkdir()
        policy = _rotating(directory, key_rotation=key_rotation)
        old_seed, new_seed = _operator_seed(directory), _seed(directory / "new.seed", 9)
        old, new = _key(old_seed), _key(new_seed)
        stack, broker, _ledger = _open(directory, policy)
        try:
            [refused] = _process(broker, _rotation(1, old_seed, new_seed))
            assert (refused.outcome, refused.reason) == ("refused", "key_rotation_disabled")
            # The operator's declaration (or a rotation recorded while key_rotation was on).
            record_succession(policy.broker, Succession(old, new, (_epoch(1),)))
            first, second = _request(directory, 2), _request(directory, 3, seed=new_seed)
            _publish(broker, first)
            _publish(broker, second)
            broker.process_once(threading.Event())
            if key_rotation is None:
                # Version 6 predates successions and honours none: it stays byte for byte as it was.
                assert _read(broker, first).outcome == "ready" and _unanswered(broker, second)
                assert accepted_keys(policy, read_successions(policy.broker)) == (old,)
            else:
                # key_rotation = false refuses new rotations only; turning it off is no recovery from a rotation.
                assert (_read(broker, first).outcome, _read(broker, first).reason) == ("refused", "key_rotated")
                assert _read(broker, second).outcome == "ready"
                assert accepted_keys(policy, read_successions(policy.broker)) == (new,)
                assert _advertised(policy)["accepted_keys"] == [_fingerprint(new)]
        finally:
            stack.close()


def test_a_removed_key_listed_again_never_revives_its_successions_whatever_pruning_did(tmp_path: Path) -> None:
    policy = _rotating(tmp_path)
    a_seed, b_seed, c_seed = _operator_seed(tmp_path), _seed(tmp_path / "b.seed", 9), _seed(tmp_path / "c.seed", 10)
    a, b, c = _key(a_seed), _key(b_seed), _key(c_seed)
    other = _key(_seed(tmp_path / "other.seed", 11))
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        assert _process(broker, _rotation(1, a_seed, b_seed))[0].outcome == "rotated"
        # Interleaving 1: an activation removes a and is interrupted before it prunes; a later one lists a again.
        removed = _relisted(policy, (other,))
        again = _relisted(policy, (other, a), removed)
        assert again.listings[a] != policy.listings[a] and again.listings[other] == removed.listings[other]
        # A new listing's epoch is drawn fresh, never derived from what was listed before.
        assert _key_epochs((a,), None) != _key_epochs((a,), None)
        # Interleaving 2: an instance still serving the earlier policy records a rotation after the activation.
        assert _process(broker, _rotation(2, b_seed, c_seed))[0].outcome == "rotated"
    finally:
        stack.close()
    assert len(read_successions(policy.broker).records) == 2  # nothing pruned them
    stack, broker, _ledger = _open(tmp_path, again, initialize=False)
    try:
        requests = [_request(tmp_path, 3), _request(tmp_path, 4, seed=b_seed), _request(tmp_path, 5, seed=c_seed)]
        for request in requests:
            _publish(broker, request)
        broker.process_once(threading.Event())
        # a signs again; the keys of its ended listing's chain are unknown.
        assert _read(broker, requests[0]).outcome == "ready"
        assert _unanswered(broker, requests[1]) and _unanswered(broker, requests[2])
        assert accepted_keys(again, read_successions(again.broker)) == (other, a)
        assert {record.old_key for record in read_successions(again.broker).inert(again.listings)} == {a, b}
        # The inert records block nothing: a rotates afresh under its new listing.
        assert _process(broker, _rotation(6, a_seed, c_seed))[0].outcome == "rotated"
        assert _advertised(again)["accepted_keys"] == [_fingerprint(other), _fingerprint(c)]
    finally:
        stack.close()
    # An activation that kept a listed (its listing continues) honours what the earlier instance recorded.
    kept = _relisted(policy, (*policy.authorized_keys, other))
    assert kept.listings[a] == policy.listings[a]
    successions = read_successions(policy.broker)
    assert successions.accepted(kept.listings) == (other, c) and successions.owns(c, a, kept.listings)


def test_a_version_6_policy_is_kept_byte_for_byte_with_rotation_off(tmp_path: Path) -> None:
    v6 = _policy(tmp_path)
    assert v6.key_rotation is None and not v6.rotation_enabled
    document = policy_document(v6)
    assert document["format_version"] == 6 and "key_rotation" not in document
    path = tmp_path / "v6.json"
    data = json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")
    path.write_bytes(data)
    loaded = load_policy(path)
    assert loaded == v6 and _canonical_policy(loaded) == data
    for key_rotation in (True, False):
        v7 = policy_document(replace(v6, key_rotation=key_rotation, key_epochs=(_epoch(1),)))
        assert (v7["format_version"], v7["key_rotation"], v7["key_epochs"]) == (7, key_rotation, [_epoch(1)])
        path.write_text(json.dumps(v7), encoding="utf-8")
        assert load_policy(path).rotation_enabled is key_rotation
    for member in ("key_rotation", "key_epochs"):
        broken = dict(v7)
        del broken[member]
        path.write_text(json.dumps(broken), encoding="utf-8")
        with pytest.raises(ValueError):
            load_policy(path)
    for epochs in ((), (_epoch(1), _epoch(2)), ("X" * 32,)):
        with pytest.raises(ValueError, match="key_epochs"):
            replace(v6, key_rotation=True, key_epochs=epochs)
    with pytest.raises(ValueError, match="key_epochs require key_rotation"):
        replace(v6, key_epochs=(_epoch(1),))


# -- job ownership --------------------------------------------------------------------------------------------------


def test_the_successor_controls_and_observes_the_old_keys_jobs_and_commands(tmp_path: Path) -> None:
    workspace, ref, state = _job_setup(tmp_path)
    old_seed, new_seed = _job_seed(tmp_path), _seed(tmp_path / "new.seed", 9)
    old, new = _key(old_seed), _key(new_seed)
    owns = ownership(state, {old: _epoch(1)})
    ledger = _daemon_state.Ledger(state, workspace.workspace_id, JOB_ENROLLMENT_ID)
    try:
        with _kernel.register_owner(workspace, kind="daemon", label="daemon", allocation=None, advertised={}) as owner:
            executor = JobExecutor(workspace, ledger, owner, configuration_digest=CONFIGURATION_DIGEST, owns=owns)
            before = _job_request(tmp_path, workspace.workspace_id, ref.job_id, number=1, signer_seed=new_seed)
            refused = executor.execute(ledger.admit(before))
            assert (refused.outcome, refused.reason) == ("refused", "not_owner")
            command = _job_request(tmp_path, workspace.workspace_id, ref.job_id, number=2)
            assert executor.execute(ledger.admit(command)).outcome == "applied"

            record_succession(state, Succession(old, new, (_epoch(1),)))
            resumed = _job_request(
                tmp_path,
                workspace.workspace_id,
                ref.job_id,
                number=3,
                action="set_priority",
                priority=5,
                signer_seed=new_seed,
            )
            applied = executor.execute(ledger.admit(resumed))
            assert applied.outcome == "applied", applied.detail
            # Attribution stays exact: the frozen target names the key that signed.
            target = ledger.read_target(ledger.lookup_request(resumed.request_id))  # type: ignore[arg-type]
            assert target is not None and json.loads(target)["operator_key"] == new

            status = Request(
                f"{4:032x}",
                workspace.workspace_id,
                "job_request_status",
                enrollment_id=JOB_ENROLLMENT_ID,
                command_id=command.request_id,
            )
            observed = executor.status(sign_request(status, seed_path=new_seed, now=int(time.time()), lifetime=300))
            assert observed.outcome == "applied" and observed.job_id == ref.job_id
            # The old key observes nothing of its successor's commands.
            backwards = replace(status, request_id=f"{5:032x}", command_id=resumed.request_id)
            unseen = executor.status(sign_request(backwards, seed_path=old_seed, now=int(time.time()), lifetime=300))
            assert unseen.reason == "unknown_command"
    finally:
        ledger.close()


# -- the client -----------------------------------------------------------------------------------------------------


def _live(*accepted: str, key_rotation: bool = True) -> dict[str, object]:
    return {"accepted_keys": tuple(accepted), "key_rotation": key_rotation}


def test_the_client_signs_rotates_or_fails_fast_from_the_accepted_keys() -> None:
    add_identity("alice", "Alice", "alice@example.test", algorithm="ed25519")
    old = resolve_operator_identity("alice")
    old_key = _key(old.seed_path)  # type: ignore[arg-type]
    rekey_identity("alice", algorithm="ed25519")
    new = resolve_operator_identity("alice")
    new_key = _key(new.seed_path)  # type: ignore[arg-type]
    old_fp, new_fp = _fingerprint(old_key), _fingerprint(new_key)

    assert select_signer(_live(new_fp), new, explicit=False) == DaemonSigner(new)
    # A version 3 daemon advertises nothing: the selected key signs and the daemon decides.
    assert select_signer({"accepted_keys": None, "key_rotation": False}, new, explicit=False) == DaemonSigner(new)
    # Exactly one other key of the ring is accepted: it is rotated to the default key first.
    assert select_signer(_live(old_fp), new, explicit=False) == DaemonSigner(new, old.seed_path)
    with pytest.raises(ValueError, match=f"does not accept the selected key {new_fp}: ask the daemon's operator"):
        select_signer(_live(old_fp), new, explicit=True)
    with pytest.raises(ValueError, match="does not rotate keys: sign with the key it accepts"):
        select_signer(_live(old_fp, key_rotation=False), new, explicit=False)
    with pytest.raises(ValueError, match="the daemon accepts no key of identity 'alice'"):
        select_signer(_live(), new, explicit=False)
    rekey_identity("alice", algorithm="ed25519")
    newest = resolve_operator_identity("alice")
    with pytest.raises(ValueError, match="accepts several of its other keys"):
        select_signer(_live(old_fp, new_fp), newest, explicit=False)


def test_a_rotation_intent_is_bound_and_signed_by_both_keys(tmp_path: Path) -> None:
    endpoint = Endpoint(tmp_path, WORKSPACE_ID, ENROLLMENT_ID, _key(_seed(tmp_path / "response.seed", 3)))
    old_seed, new_seed = _seed(tmp_path / "old.seed", 4), _seed(tmp_path / "new.seed", 5)
    intent = rotation_intent(endpoint, "a" * 32, old_seed=old_seed, new_seed=new_seed)
    assert intent.operation == "rotate_key" and intent.operator_key is None and intent.rotation is not None
    assert intent.rotation["kind"] == ROTATION_KIND and intent.rotation["operator_key"] == _key(new_seed)
    assert check_rotation(
        intent.rotation,
        old_key=_key(old_seed),
        workspace_id=WORKSPACE_ID,
        enrollment_id=ENROLLMENT_ID,
        request_id="a" * 32,
    ) == _key(new_seed)
    with pytest.raises(ValueError, match="two different keys"):
        rotation_intent(endpoint, "a" * 32, old_seed=old_seed, new_seed=old_seed)


@_COMPOSITE
def test_the_largest_composite_rotation_request_fits_every_bound(tmp_path: Path) -> None:
    seeds = []
    for name in ("old", "new"):
        seed = tmp_path / f"{name}.seed"
        seed.write_text(generate_private_key(MLDSA87_ED448_SHAKE256).text + "\n", encoding="ascii")
        seed.chmod(0o600)
        seeds.append(seed)
    old_seed, new_seed = seeds
    policy = replace(_policy(tmp_path), key_rotation=True, authorized_keys=(_key(old_seed),), key_epochs=(_epoch(1),))
    rotation = _rotation(1, old_seed, new_seed)
    size = len(encode_request(rotation))
    # Two composite keys and two composite signatures: the largest request of the protocol.
    assert 16 * 1024 < size < _MAX_REQUEST_SIZE
    assert size + 1024 < _MAX_CACHE_DOCUMENT_BYTES and size + 1024 < _MAX_ADAPTER_DOCUMENT_BYTES
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        assert _process(broker, rotation)[0].outcome == "rotated"
        [ready] = _process(broker, _request(tmp_path, 2, seed=new_seed))
        assert ready.outcome == "ready"
    finally:
        stack.close()


def test_a_cached_request_of_a_rotated_key_is_retried_by_its_successor(tmp_path: Path) -> None:
    add_identity("alice", "Alice", "alice@example.test", algorithm="ed25519")
    old = resolve_operator_identity("alice")
    exchange = tmp_path / "exchange"
    for name in ("requests", "responses"):
        (exchange / name).mkdir(parents=True)
    public_key = _key(_seed(tmp_path / "response.seed", 3))
    endpoint = Endpoint(exchange, WORKSPACE_ID, ENROLLMENT_ID, public_key)

    def advertise(*accepted: str) -> None:
        document = {
            "format": "httk-workspace-daemon",
            "format_version": 4,
            "protocol_version": 5,
            "workspace_id": WORKSPACE_ID,
            "enrollment_id": ENROLLMENT_ID,
            "daemon_public_key": public_key,
            "configuration_digest": "a" * 64,
            "configurations": {},
            "request_max_age": 3600,
            "signature_algorithms": ["ed25519"],
            "key_rotation": True,
            "accepted_keys": list(accepted),
        }
        (exchange / "daemon.json").write_text(json.dumps(document), encoding="utf-8")

    old_fp = _fingerprint(_key(old.seed_path))  # type: ignore[arg-type]
    advertise(old_fp)
    intent = Request("b" * 32, WORKSPACE_ID, "health", enrollment_id=ENROLLMENT_ID)
    signed = prepare_request(endpoint, intent, seed_path=old.seed_path)
    rekey_identity("alice", algorithm="ed25519")
    new = resolve_operator_identity("alice")
    new_fp = _fingerprint(_key(new.seed_path))  # type: ignore[arg-type]
    # Before the daemon rotated the old key, the new key does not own what it signed.
    with pytest.raises(ValueError, match="signer conflicts"):
        prepare_request(endpoint, intent, seed_path=new.seed_path)
    advertise(new_fp)
    assert prepare_request(endpoint, intent, seed_path=new.seed_path) == signed


def test_an_identity_without_a_signing_key_fails_fast() -> None:
    identity = OperatorIdentity("x", "X", "x@example.test", None)
    with pytest.raises(ValueError, match="no signing key"):
        select_signer(_live(), identity, explicit=False)


# -- recovery and convergence ---------------------------------------------------------------------------------------


def test_an_admitted_undecided_request_of_a_since_rotated_key_executes_nothing(tmp_path: Path) -> None:
    policy = _rotating(tmp_path)
    old_seed, new_seed = _operator_seed(tmp_path), _seed(tmp_path / "new.seed", 9)
    stack, broker, ledger = _open(tmp_path, policy)
    gateway = broker.gateway
    assert isinstance(gateway, RecordingGateway)
    try:
        start, health, decided = (
            _request(tmp_path, 1, "start_manager", profile="cpu"),
            _request(tmp_path, 2),
            _request(tmp_path, 3, "start_manager", profile="cpu"),
        )
        # An instance admitted them and crashed: before deciding anything, and after deciding one start's refusal.
        for request in (start, health, decided):
            ledger.admit(request)
        ledger.decide(decided.request_id, reason="stale_configuration")
        assert _process(broker, _rotation(4, old_seed, new_seed))[0].outcome == "rotated"
        # The exact retries replay what was decided, and refuse what was not, instead of executing it now.
        refused_start, refused_health, recovered = _process(broker, start, health, decided)
        assert (refused_start.outcome, refused_start.reason) == ("refused", "key_rotated")
        assert (refused_health.outcome, refused_health.reason) == ("refused", "key_rotated")
        assert "rotated to" in str(refused_health.detail)
        assert (recovered.outcome, recovered.reason) == ("refused", "stale_configuration")
        assert gateway.submissions == []
    finally:
        stack.close()


def test_the_advertisement_converges_after_a_lost_publication_and_a_crash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    policy = _rotating(tmp_path)
    old_seed, new_seed, third_seed = (
        _operator_seed(tmp_path),
        _seed(tmp_path / "new.seed", 9),
        _seed(tmp_path / "third.seed", 10),
    )
    old, new, third = _key(old_seed), _key(new_seed), _key(third_seed)
    stack, broker, ledger = _open(tmp_path, policy)
    try:
        broker.process_once(threading.Event())  # the first poll installs daemon.json
        assert _advertised(policy)["accepted_keys"] == [_fingerprint(old)]
        exchange = broker.exchange
        assert exchange is not None
        install = exchange.publish_daemon_document
        failing = [True]
        monkeypatch.setattr(exchange, "publish_daemon_document", lambda data: not failing[0] and install(data))
        [rotated] = _process(broker, _rotation(1, old_seed, new_seed))
        assert rotated.outcome == "rotated" and _advertised(policy)["accepted_keys"] == [_fingerprint(old)]
        failing[0] = False
        broker.process_once(threading.Event())  # the next poll repairs it
        assert _advertised(policy)["accepted_keys"] == [_fingerprint(new)]
        # A crash between the recording of a rotation and anything after it: admitted, recorded, unanswered.
        crashed = _rotation(2, new_seed, third_seed)
        ledger.admit(crashed)
        record_succession(policy.broker, Succession(new, third, (policy.listings[old],), crashed.rotation))
    finally:
        stack.close()
    stack, broker, _ledger = _open(tmp_path, policy, initialize=False)
    try:
        # A restarted instance advertises the keys accepted now, and replays the rotation's retry.
        [replayed] = _process(broker, crashed)
        assert replayed.outcome == "rotated" and _advertised(policy)["accepted_keys"] == [_fingerprint(third)]
    finally:
        stack.close()


def test_a_rotation_a_concurrent_one_turns_into_a_cycle_is_withdrawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    policy = _rotating(tmp_path)
    a_seed, b_seed = _operator_seed(tmp_path), _seed(tmp_path / "b.seed", 9)
    a, b = _key(a_seed), _key(b_seed)
    epoch = policy.listings[a]
    record = service_module.record_succession

    def racing(state: Path, succession: Succession) -> tuple[bool, Succession]:
        record(state, Succession(b, a, (epoch,)))  # another instance or the operator, a moment earlier
        return record(state, succession)

    monkeypatch.setattr(service_module, "record_succession", racing)
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        [refused] = _process(broker, _rotation(1, a_seed, b_seed))
        assert (refused.outcome, refused.reason) == ("refused", "invalid_rotation")
        assert "withdrawn" in str(refused.detail)
        # Its own record is cleared again; the other one is inert, and a signs as before.
        successions = read_successions(policy.broker)
        assert list(successions.records) == [Succession(b, a, (epoch,)).name]
        assert successions.accepted(policy.listings) == (a,)
    finally:
        stack.close()


def test_the_daemon_document_refuses_an_accepted_key_its_interpreter_cannot_verify(tmp_path: Path) -> None:
    policy = _rotating(tmp_path)
    with pytest.raises(ValueError, match="keys that successions made acceptable"):
        daemon_document(
            policy,
            public_key=policy.authorized_keys[0],
            configuration_digest="0" * 64,
            algorithms=["ed25519"],
            accepted_keys=[f"{MLDSA87_ED448_SHAKE256}:AAAA"],
        )


def test_the_unfinished_managers_of_successors_are_found(tmp_path: Path) -> None:
    policy = _rotating(tmp_path)
    old_seed, new_seed = _operator_seed(tmp_path), _seed(tmp_path / "new.seed", 9)
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        [by_old] = _process(broker, _request(tmp_path, 1, "start_manager", profile="cpu"))
        assert _process(broker, _rotation(2, old_seed, new_seed))[0].outcome == "rotated"
        [by_new] = _process(broker, _request(tmp_path, 3, "start_manager", profile="cpu", seed=new_seed))
    finally:
        stack.close()
    assert by_old.handle is not None and by_new.handle is not None
    assert _unfinished_starts(policy, {_key(new_seed)}) == [f"{by_new.handle} (Slurm job 42)"]
    assert _unfinished_starts(policy, set()) == []


# -- the client commands --------------------------------------------------------------------------------------------


def _client_daemon(tmp_path: Path) -> tuple[Path, Policy, Path, Path]:
    """An identity whose ring holds an authorized key and a new default key, a project whose mount-daemon remote
    ``cluster`` pins a daemon accepting the old key, and that daemon's policy."""

    from httk.core.cli import CLIContext

    from httk.workflow.adapters import add_remote
    from httk.workflow.projects import initialize_project
    from httk.workflow.workflow_cli import command

    add_identity("alice", "Alice", "alice@example.test", algorithm="ed25519")
    old_seed = resolve_operator_identity("alice").seed_path
    assert old_seed is not None
    rekey_identity("alice", algorithm="ed25519")
    new_seed = resolve_operator_identity("alice").seed_path
    assert new_seed is not None
    policy = replace(_rotating(tmp_path), authorized_keys=(_key(old_seed),), key_epochs=(_epoch(1),))
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        broker.process_once(threading.Event())  # installs daemon.json
    finally:
        stack.close()
    for name in ("inbox", "outbox", "launchers"):
        (policy.exchange / name).mkdir(exist_ok=True)
    (policy.exchange / "exchange.json").write_text(
        json.dumps({"format": "httk-workspace-exchange", "format_version": 1, "workspace_id": WORKSPACE_ID}),
        encoding="utf-8",
    )
    project = tmp_path / "project"
    initialize_project(project, name="rotation")
    add_remote("cluster", template="mount-daemon", project=project)
    assert command(["remote", "set", "cluster", f"exchange={policy.exchange}"], CLIContext("httk", project)) == 0
    return project, policy, old_seed, new_seed


def _cli(project: Path, *args: str) -> tuple[int, str, str]:
    from contextlib import redirect_stderr, redirect_stdout
    from io import StringIO

    from httk.core.cli import CLIContext

    from httk.workflow.workflow_cli import command

    stdout, stderr = StringIO(), StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        code = command(list(args), CLIContext("httk", project))
    return code, stdout.getvalue(), stderr.getvalue()


def _forward(monkeypatch: pytest.MonkeyPatch, broker: Broker, lost: list[bool]) -> None:
    """Serve the mount-daemon adapter of the client commands with *broker*; a ``True`` popped from *lost* loses
    that response after the daemon answered."""

    from httk.workflow._daemon_protocol import decode_request, decode_response
    from httk.workflow.workflow_cli import _daemon_jobs, _daemon_remote

    def run_adapter(_bundle: Path, _operation: str, payload: dict[str, object], **_options: object) -> object:
        request = decode_request(json.dumps(payload["daemon_request"]).encode("utf-8"))
        _publish(broker, request)
        broker.process_once(threading.Event())
        name = f"{request.request_id}.json"
        data = broker.responses.read(name)
        broker.responses.remove(name)
        if lost and lost.pop(0):
            raise TimeoutError("the response was lost")
        outcome = decode_response(data).outcome
        code = 0 if outcome in {"ready", "submitted", "status", "cancel_requested", "rotated"} else 2
        return {"returncode": code, "stdout": data.decode("ascii"), "stderr": ""}

    monkeypatch.setattr(_daemon_jobs, "run_adapter", run_adapter)
    monkeypatch.setattr(_daemon_remote, "run_adapter", run_adapter)


def test_rotate_key_retried_by_request_id_after_a_lost_response_resolves_its_cached_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project, policy, _old_seed, new_seed = _client_daemon(tmp_path)
    stack, broker, _ledger = _open(tmp_path, policy, initialize=False)
    try:
        _forward(monkeypatch, broker, [True])
        request_id = "c" * 32
        code, _stdout, stderr = _cli(
            project, "manager", "rotate-key", "-w", "cluster:station", "--request-id", request_id
        )
        assert code == 2 and f"--request-id {request_id}" in stderr
        # The daemon rotated the key and advertises the new one only: the retry resends the cached request.
        assert _advertised(policy)["accepted_keys"] == [_fingerprint(_key(new_seed))]
        code, stdout, _stderr = _cli(
            project, "manager", "rotate-key", "-w", "cluster:station", "--request-id", request_id
        )
        assert code == 0 and json.loads(stdout)["outcome"] == "rotated"
        # A fresh rotation is refused before anything is sent: there is nothing left to rotate.
        code, stdout, stderr = _cli(project, "manager", "rotate-key", "-w", "cluster:station")
        assert code != 0 and stdout == "" and "nothing to rotate" in stderr
    finally:
        stack.close()


def test_a_lost_advertisement_does_not_stop_the_client_and_the_daemon_repairs_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project, policy, old_seed, new_seed = _client_daemon(tmp_path)
    old_fp, new_fp = _fingerprint(_key(old_seed)), _fingerprint(_key(new_seed))
    stack, broker, _ledger = _open(tmp_path, policy, initialize=False)
    try:
        _forward(monkeypatch, broker, [])
        exchange = broker.exchange
        assert exchange is not None
        install = exchange.publish_daemon_document
        failing = [True]
        monkeypatch.setattr(exchange, "publish_daemon_document", lambda data: not failing[0] and install(data))
        code, stdout, _stderr = _cli(project, "manager", "rotate-key", "-w", "cluster:station")
        assert code == 0 and json.loads(stdout)["outcome"] == "rotated"
        assert _advertised(policy)["accepted_keys"] == [old_fp]  # stale
        # A signed command rotates again from the stale advertisement: refused as rotated to the intended key,
        # which is success, and the command is then signed by the new key.
        code, stdout, stderr = _cli(project, "manager", "status", "cluster", "--handle", "2" * 32)
        assert (code, json.loads(stdout)["reason"]) == (2, "unknown_manager")
        assert f"the daemon rotated {old_fp} to {new_fp}" in stderr
        failing[0] = False
        broker.process_once(threading.Event())
        assert _advertised(policy)["accepted_keys"] == [new_fp]
    finally:
        stack.close()


def test_automatic_rotation_fails_fast_when_the_selected_key_was_rotated_further(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Codex m3: after a -> b -> c, a client with the stale advertisement of a and the local default b is refused
    with successor b and tip c: it names c and signs nothing with the retired b."""

    project, policy, old_seed, new_seed = _client_daemon(tmp_path)
    third = _key(_seed(tmp_path / "third.seed", 12))
    old_fp, new_fp = _fingerprint(_key(old_seed)), _fingerprint(_key(new_seed))
    stack, broker, _ledger = _open(tmp_path, policy, initialize=False)
    try:
        _forward(monkeypatch, broker, [])
        exchange = broker.exchange
        assert exchange is not None
        monkeypatch.setattr(exchange, "publish_daemon_document", lambda _data: False)  # the advertisement stays a
        code, _stdout, _stderr = _cli(project, "manager", "rotate-key", "-w", "cluster:station")
        assert code == 0
        record_succession(policy.broker, Succession(_key(new_seed), third, (policy.listings[_key(old_seed)],)))
        assert _advertised(policy)["accepted_keys"] == [old_fp]
        from httk.workflow.workflow_cli import _daemon_jobs

        sent: list[object] = []
        forward = _daemon_jobs.run_adapter

        def counting(bundle: Path, operation: str, payload: dict[str, object], **options: Any) -> object:
            sent.append(cast(dict[str, object], payload["daemon_request"])["operation"])
            return forward(bundle, operation, payload, **options)

        monkeypatch.setattr(_daemon_jobs, "run_adapter", counting)
        code, stdout, stderr = _cli(project, "manager", "status", "cluster", "--handle", "2" * 32)
        assert code != 0 and stdout == ""
        assert f"but {new_fp} was rotated further since" in stderr and _fingerprint(third) in stderr
        assert sent == ["rotate_key"]  # nothing was signed with the retired key
    finally:
        stack.close()


# -- fix round 2: structured results, whole-chain validation, conflicts, advertisement --------------------------------


def test_rotation_responses_name_the_successor_and_the_chain_tip_in_structured_fields(tmp_path: Path) -> None:
    policy = _rotating(tmp_path)
    a_seed, b_seed, c_seed = _operator_seed(tmp_path), _seed(tmp_path / "b.seed", 9), _seed(tmp_path / "c.seed", 10)
    b_fp, c_fp = _fingerprint(_key(b_seed)), _fingerprint(_key(c_seed))
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        [rotated] = _process(broker, _rotation(1, a_seed, b_seed))
        assert (rotated.outcome, rotated.successor, rotated.chain_tip) == ("rotated", b_fp, b_fp)
        assert rotated_as_intended(rotated, _key(b_seed)) and not rotated_as_intended(rotated, _key(c_seed))
        assert _process(broker, _rotation(2, b_seed, c_seed))[0].chain_tip == c_fp
        # A retry of a -> b in a new request after b -> c: refused as rotated, which is what the client intended.
        retry, health = _process(broker, _rotation(3, a_seed, b_seed), _request(tmp_path, 4))
        assert (retry.outcome, retry.reason, retry.successor, retry.chain_tip) == ("refused", "key_rotated", b_fp, c_fp)
        assert rotated_as_intended(retry, _key(b_seed)) and not rotated_as_intended(retry, _key(c_seed))
        # Any request of a rotated key is refused with the same fields; the detail is for people only.
        assert (health.reason, health.successor, health.chain_tip) == ("key_rotated", b_fp, c_fp)
        assert not rotated_as_intended(replace(health, successor=None, chain_tip=None), _key(b_seed))
    finally:
        stack.close()


def test_the_rotation_fields_are_validated_by_the_protocol() -> None:
    fingerprint = "sha256:" + "a" * 64
    base = Response("1" * 32, WORKSPACE_ID, ENROLLMENT_ID, "2" * 64, "rotated", successor=fingerprint)
    assert decode_response(encode_response(base)) == base
    refused = Response(
        "1" * 32,
        WORKSPACE_ID,
        ENROLLMENT_ID,
        "2" * 64,
        "refused",
        reason="key_rotated",
        successor=fingerprint,
        chain_tip=fingerprint,
    )
    assert decode_response(encode_response(refused)) == refused
    for invalid in (
        {"outcome": "rotated", "successor": None},  # a rotation always names the successor
        {"outcome": "ready", "successor": fingerprint},
        {"outcome": "refused", "reason": "not_owner", "successor": fingerprint},
        {"outcome": "rotated", "successor": fingerprint.upper()},
        {"outcome": "rotated", "successor": "a" * 64},
        {"outcome": "refused", "reason": "key_rotated", "chain_tip": fingerprint},
    ):
        with pytest.raises(ValueError):
            Response("1" * 32, WORKSPACE_ID, ENROLLMENT_ID, "2" * 64, **invalid)


def test_reconnecting_an_inert_tail_is_refused_and_a_racing_one_withdrawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    policy = _rotating(tmp_path)
    a_seed = _operator_seed(tmp_path)
    a = _key(a_seed)
    epoch = policy.listings[a]
    tail = [_seed(tmp_path / f"k{index}.seed", 20 + index) for index in range(1, MAX_CHAIN + 1)]
    x1, x2, y = (_seed(tmp_path / f"{name}.seed", number) for name, number in (("x1", 40), ("x2", 41), ("y", 42)))
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        # An eight-succession chain a -> k1 -> ... -> k8, whose first succession the operator clears.
        for number, (old, new) in enumerate(pairwise([a_seed, *tail]), 1):
            assert _process(broker, _rotation(number, old, new))[0].outcome == "rotated"
        assert clear_succession(policy.broker, a) == 1
        assert _advertised(policy)["accepted_keys"] != [_fingerprint(a)]
        broker.process_once(threading.Event())
        assert _advertised(policy)["accepted_keys"] == [_fingerprint(a)]
        assert _process(broker, _rotation(20, a_seed, x1))[0].outcome == "rotated"
        assert _process(broker, _rotation(21, x1, x2))[0].outcome == "rotated"
        # The seven-succession tail k1 -> ... -> k8 is still live: k1 is retired, and nothing reconnects it.
        [refused] = _process(broker, _rotation(22, x2, tail[0]))
        assert (refused.outcome, refused.reason) == ("refused", "invalid_rotation")
        assert "was rotated already" in str(refused.detail)

        # A concurrent writer reconnects the tail to y just before x2 -> y is recorded: the chain from a would be
        # eleven successions long, so x2 -> y is withdrawn.
        record = service_module.record_succession

        def racing(state: Path, succession: Succession) -> tuple[bool, Succession]:
            record(state, Succession(_key(y), _key(tail[0]), (epoch,)))
            return record(state, succession)

        monkeypatch.setattr(service_module, "record_succession", racing)
        [withdrawn] = _process(broker, _rotation(23, x2, y))
        assert (withdrawn.outcome, withdrawn.reason) == ("refused", "chain_too_long")
        assert "withdrawn" in str(withdrawn.detail)
        successions = read_successions(policy.broker)
        assert successions.accepted(policy.listings) == (_key(x2),)
        assert successions.successor(_key(x2), policy.listings) is None
    finally:
        stack.close()


def test_a_concurrent_rotation_to_another_successor_is_a_conflict_and_is_withdrawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    r_seed = _seed(tmp_path / "r.seed", 11)
    policy = _rotating(tmp_path, extra=(_key(r_seed),))
    a_seed, b_seed, c_seed = _operator_seed(tmp_path), _seed(tmp_path / "b.seed", 9), _seed(tmp_path / "c.seed", 10)
    a, b, c, r = (_key(seed) for seed in (a_seed, b_seed, c_seed, r_seed))
    record = service_module.record_succession

    def racing(state: Path, succession: Succession) -> tuple[bool, Succession]:
        # Recorded under another set of epochs, so under another name: both are published.
        record(state, Succession(a, c, (policy.listings[r],)))
        return record(state, succession)

    monkeypatch.setattr(service_module, "record_succession", racing)
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        [refused] = _process(broker, _rotation(1, a_seed, b_seed))
        assert (refused.outcome, refused.reason) == ("refused", "key_rotated")
        assert "withdrawn" in str(refused.detail)
        successions = read_successions(policy.broker)
        assert successions.conflicts(policy.listings) == {} and successions.accepted(policy.listings) == (r, c)
        # A conflict a crash left (both recorded, neither withdrawn) honours neither, and is logged once.
        record(policy.broker, Succession(a, b, (policy.listings[a],)))
        with caplog.at_level("WARNING", logger="httk.workflow._daemon_service"):
            broker.process_once(threading.Event())
            broker.process_once(threading.Event())
        assert caplog.text.count("daemon_succession_conflict") == 1
        assert _advertised(policy)["accepted_keys"] == [_fingerprint(r)]
        # The conflicted key's successors are unknown: their requests are discarded unanswered.
        unknown = _request(tmp_path, 2, seed=c_seed)
        _publish(broker, unknown)
        broker.process_once(threading.Event())
        assert _unanswered(broker, unknown)
    finally:
        stack.close()


def test_the_advertisement_is_compared_with_what_the_exchange_holds_and_a_stale_instance_retires(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    policy = _rotating(tmp_path)
    old_seed, new_seed = _operator_seed(tmp_path), _seed(tmp_path / "new.seed", 9)
    document = policy.exchange / "daemon.json"
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        broker.process_once(threading.Event())
        stale = document.read_bytes()
        rotation = _rotation(1, old_seed, new_seed)
        assert _process(broker, rotation)[0].outcome == "rotated"
        current = document.read_bytes()
        # Another instance, still serving older records, installs its stale document: the next poll repairs it.
        document.write_bytes(stale)
        broker.process_once(threading.Event())
        assert document.read_bytes() == current
        # The replay of a completed rotation installs it again, whatever this instance believes is installed.
        exchange = broker.exchange
        assert exchange is not None
        monkeypatch.setattr(exchange, "daemon_document_installed", lambda _data: True)
        document.write_bytes(stale)
        [replayed] = _process(broker, rotation)
        assert replayed.outcome == "rotated" and document.read_bytes() == current
        monkeypatch.undo()
        # A document that cannot be built is logged once until its reason changes.
        monkeypatch.setattr(service_module, "daemon_document", _unbuildable)
        with caplog.at_level("WARNING", logger="httk.workflow._daemon_service"):
            for _ in range(3):
                broker.process_once(threading.Event())
        assert caplog.text.count("daemon_document_unpublishable") == 1
        monkeypatch.undo()

        # An instance whose policy is no longer active installs nothing over the active one's document.
        def superseded() -> None:
            raise ValueError("the active snapshot changed")

        document.write_bytes(stale)
        broker.activation = superseded
        assert not broker._advertise() and broker.retired and document.read_bytes() == stale
    finally:
        stack.close()


def _unbuildable(*_args: object, **_kwargs: object) -> bytes:
    raise ValueError("the document cannot be built")


def test_rotate_key_reports_a_local_preparation_failure_without_retry_advice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from httk.workflow.workflow_cli import _daemon_remote

    project, _policy, _old_seed, _new_seed = _client_daemon(tmp_path)

    def failing(*_args: object, **_kwargs: object) -> Request:
        raise ValueError("the daemon cannot verify the requests of a test key")

    monkeypatch.setattr(_daemon_remote, "prepare_rotation", failing)
    code, stdout, stderr = _cli(project, "manager", "rotate-key", "-w", "cluster:station", "--request-id", "d" * 32)
    assert code == 2 and stdout == ""
    assert "cannot prepare the rotation request here" in stderr and "nothing was sent" in stderr
    assert "--request-id" not in stderr and "no acknowledged result" not in stderr


def _interrupted_clear(state: Path, key: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Clear *key*'s successions, crashing after the records were removed and before the ``cleared`` marker."""

    mark = succession_module._mark

    def crashing(directory: Path, kind: str, digits: str, nonce: str) -> None:
        if kind == "cleared":
            raise OSError("crashed before the cleared marker")
        mark(directory, kind, digits, nonce)

    with monkeypatch.context() as patch:
        patch.setattr(succession_module, "_mark", crashing)
        with pytest.raises(OSError, match="crashed before the cleared marker"):
            clear_succession(state, key)


def test_an_interrupted_clear_blocks_rotations_of_its_key_until_it_is_rerun(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Codex round-4 probe: a listed, a -> b -> c, and the operator's clear of b crashes after removing b's records
    and before its ``cleared`` marker. While that clearing is pending no healing carries a succession of b, so a
    rotation b -> d is refused (one recorded would be lost at the next reload); rerunning the clear by b's
    fingerprint, which no record names any more, completes it; then b -> d is recorded and carried across a
    reload that lists b instead of a."""

    policy = _rotating(tmp_path)
    a_seed, b_seed, c_seed = _operator_seed(tmp_path), _seed(tmp_path / "b.seed", 9), _seed(tmp_path / "c.seed", 10)
    d_seed = _seed(tmp_path / "d.seed", 12)
    b, d = _key(b_seed), _key(d_seed)
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        assert [response.outcome for response in _process(broker, _rotation(1, a_seed, b_seed))] == ["rotated"]
        assert [response.outcome for response in _process(broker, _rotation(2, b_seed, c_seed))] == ["rotated"]
        _interrupted_clear(policy.broker, b, monkeypatch)
        assert succession_module.pending_clearings(policy.broker) == (_fingerprint(b),)
        assert read_successions(policy.broker).accepted(policy.listings) == (b,)
        with caplog.at_level("WARNING", logger="httk.workflow._daemon_service"):
            service_module._report_successions(policy.broker, policy, read_successions(policy.broker))
        assert f"daemon_succession_clearing_pending old={_fingerprint(b)}" in caplog.text

        [refused] = _process(broker, _rotation(3, b_seed, d_seed))
        assert (refused.outcome, refused.reason) == ("refused", "rotation_unavailable")
        assert (
            f"a clearing of this key is under way; rerun httk daemon succession clear {_fingerprint(b)} WORKSPACE"
            == refused.detail
        )
        assert read_successions(policy.broker).successor(b, policy.listings) is None

        # Rerunning the clear by the fingerprint completes it (no record is left to remove).
        assert clear_succession(policy.broker, _fingerprint(b)) == 0
        assert succession_module.pending_clearings(policy.broker) == ()
        [rotated] = _process(broker, _rotation(4, b_seed, d_seed))
        assert rotated.outcome == "rotated" and rotated_as_intended(rotated, d)
    finally:
        stack.close()

    # The reload lists b instead of a: the activation carries b -> d into b's listing, before and after publishing.
    new = _relisted(policy, (b,))
    _daemon_setup._carry_successions(policy, new)
    _daemon_setup._carry_successions(policy, new, published=True)
    successions = read_successions(policy.broker)
    assert successions.accepted(new.listings) == (d,) and successions.retired(b, new.listings)


def test_a_clearing_started_while_a_rotation_is_recorded_withdraws_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The operator's clearing of the old key wins over a rotation recorded while it started: the broker reads the
    key's clearing markers before recording and again after, and withdraws its record when a clearing started."""

    policy = _rotating(tmp_path)
    a_seed, b_seed = _operator_seed(tmp_path), _seed(tmp_path / "b.seed", 9)
    a = _key(a_seed)
    record = service_module.record_succession

    def cleared_meanwhile(state: Path, succession: Succession) -> tuple[bool, Succession]:
        recorded = record(state, succession)
        _interrupted_clear(state, a, monkeypatch)  # started (and here interrupted) after the record was published
        record(state, succession)  # a record the clearing's passes missed, published again
        return recorded

    monkeypatch.setattr(service_module, "record_succession", cleared_meanwhile)
    stack, broker, _ledger = _open(tmp_path, policy)
    try:
        [refused] = _process(broker, _rotation(1, a_seed, b_seed))
    finally:
        stack.close()
    assert (refused.outcome, refused.reason) == ("refused", "rotation_unavailable")
    assert "a clearing of this key is under way" in str(refused.detail) and "withdrawn" in str(refused.detail)
    assert read_successions(policy.broker).records == {}
    # A clearing that started and was done meanwhile withdraws it too.
    clear_succession(policy.broker, a)

    def completed_meanwhile(state: Path, succession: Succession) -> tuple[bool, Succession]:
        recorded = record(state, succession)
        clear_succession(state, a)
        record(state, succession)
        return recorded

    monkeypatch.setattr(service_module, "record_succession", completed_meanwhile)
    stack, broker, _ledger = _open(tmp_path, policy, initialize=False)
    try:
        [refused] = _process(broker, _rotation(2, a_seed, b_seed))
    finally:
        stack.close()
    assert (refused.outcome, refused.reason) == ("refused", "rotation_unavailable")
    assert "cleared the successions of this key while it was recorded" in str(refused.detail)
    assert read_successions(policy.broker).records == {}

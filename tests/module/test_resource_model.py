"""Declared requirements with alternatives and domains: grammar, protocol validation, authoring and resolution."""

import random
from types import MappingProxyType, SimpleNamespace
from typing import Any

import pytest

from conftest import TestProfile as _TestProfile
from httk.workflow._durations import TIME_RESOURCES
from httk.workflow._resource_model import (
    Alternative,
    Declared,
    RequirementError,
    Value,
    declared_key,
    format_domain,
    normalize_requirement,
    parse_domain,
    requirement_json,
    resolve_levels,
    validate_requirement,
    validate_stored_requirement,
)
from httk.workflow.errors import FormatError
from httk.workflow.models import validate_resources


@pytest.mark.parametrize(
    ("text", "expected", "display"),
    [
        ("16", 16, 16),
        ("0", 0, 0),
        ("0-0", 0, 0),
        (" 007 ", 7, 7),
        ("\t5-6\n", ((5, 6),), "5-6"),
        ("16-16", 16, 16),
        ("16-64", ((16, 64),), "16-64"),
        ("16,32,64", ((16, 16), (32, 32), (64, 64)), "16,32,64"),
        ("8-16,32-64", ((8, 16), (32, 64)), "8-16,32-64"),
        ("16-", ((16, None),), "16-"),
        (" 8-16 , 32- ", ((8, 16), (32, None)), "8-16,32-"),
        ("32-,8-16", ((8, 16), (32, None)), "8-16,32-"),
        ("64,16,32", ((16, 16), (32, 32), (64, 64)), "16,32,64"),
        ("1-3,4-6", ((1, 6),), "1-6"),
        ("1,2,3", ((1, 3),), "1-3"),
        ("1,2", ((1, 2),), "1-2"),
        ("4-5,6-", ((4, None),), "4-"),
        (",".join(str(2 * value) for value in range(1, 33)), tuple((2 * v, 2 * v) for v in range(1, 33)), None),
    ],
)
def test_domain_text_accepted(text: str, expected: Value, display: int | str | None) -> None:
    value = parse_domain(text, "r.procs")
    assert value == expected
    shown = format_domain(value)
    assert shown == (text if display is None else display)
    assert parse_domain(str(shown), "r.procs") == value


@pytest.mark.parametrize(
    "text",
    [
        "",
        " ",
        "1,,2",
        "1,",
        ",1",
        "-5",
        "5--3",
        "1-2-3",
        "5-3",
        "0-4",
        "1,0",
        "0,1",
        "9" * 19,
        "9" * 5000,
        "1-" + "9" * 19,
        "\u00a016",
        "\u0663",
        "+5",
        "-",
        "1.5",
        "1e3",
        "1_0",
        "1 - 3",
        "one",
        "1-5,3",
        "1-5,5-8",
        "1,1",
        "4-,8",
        "4-,2-",
        "1-,1-",
        ",".join(str(2 * value) for value in range(1, 34)),
    ],
)
def test_domain_text_refused(text: str) -> None:
    with pytest.raises(FormatError, match=r"^r\.procs"):
        parse_domain(text, "r.procs")


@pytest.mark.parametrize(
    "value",
    [
        "procs",
        None,
        [],
        [{"procs": 1}],
        [{"procs": 1}] * 17,
        [{"procs": 1}, {"procs": 1}],
        [{"procs": [[1, 2]]}, {"procs": [[1, 2]]}],
        {"Bad Label": 1},
        {"procs": True},
        {"procs": 1.0},
        {"procs": -1},
        {"procs": "4"},
        {"procs": []},
        {"procs": [[1]]},
        {"procs": [[1, 2, 3]]},
        {"procs": [1, 2]},
        {"procs": [[4, 4]]},
        {"procs": [[2, 1]]},
        {"procs": [[0, 2]]},
        {"procs": [[-1, 2]]},
        {"procs": [[1, 2], [3, 4]]},
        {"procs": [[3, 4], [1, 1]]},
        {"procs": [[1, 3], [2, 4]]},
        {"procs": [[1, None], [3, 4]]},
        {"procs": [[True, 2]]},
        {"procs": [[1, 2.0]]},
        {"procs": [[1, False]]},
        {"procs": [[2 * v, 2 * v] for v in range(1, 34)]},
        {"nodes": [[1, 2]]},
        {"gpu_share": [[1, 2]]},
        {"maxtime": [[1, 2]]},
        {"mintime": [[1, 2]]},
        {"warntime": [[1, 2]]},
        {"maxtime": 0},
        {"maxtime": 5, "mintime": 6},
        {"gpu_share": 101},
        {"gpu_share": 50, "gpus": 1},
        {"gpu_share": 50, "nodes": 1},
        {"gpu_share": 50, "gpus": [[1, 2]]},
        [{"procs": 1}, {"maxtime": 0}],
    ],
)
def test_protocol_refusals(value: object) -> None:
    with pytest.raises(FormatError, match=r"^resources"):
        validate_requirement(value, "resources")


@pytest.mark.parametrize(
    "value",
    [
        {},
        {"procs": 4},
        {"procs": 0, "mem": 2000, "gpus": 0},
        {"procs": 4, "maxtime": 3600, "mintime": 600, "warntime": 60},
        {"mintime": 600},
        {"gpu_share": 50, "procs": 2, "gpus": 0, "nodes": 0},
        {"nodes": 2, "procs": 64, "licenses": 3},
    ],
)
def test_scalar_mappings_keep_their_bytes(value: dict[str, int]) -> None:
    validate_resources(value)
    declared = validate_requirement(value, "resources")
    assert len(declared) == 1 and dict(declared[0]) == value
    assert requirement_json(declared) == value
    assert type(requirement_json(declared)) is dict


@pytest.mark.parametrize(
    "value",
    [
        {"procs": [[16, 64]]},
        {"procs": [[8, 16], [32, None]], "mem": [[1000, None]], "maxtime": 3600},
        {"gpus": [[1, 2]], "licenses": [[1, 1], [3, 3]]},
        [{"procs": [[1, 4]], "maxtime": 60}, {"gpus": 1, "procs": 1, "maxtime": 30}],
        [{}, {"procs": 2}],
        [{"gpu_share": 25, "procs": [[1, 2]]}, {"gpus": [[1, 4]]}],
        [{"procs": n} for n in range(16)],
    ],
)
def test_protocol_round_trip(value: object) -> None:
    declared = validate_requirement(value, "resources")
    assert requirement_json(declared) == value
    assert validate_requirement(requirement_json(declared), "resources") == declared


def test_frozen_input_is_accepted() -> None:
    frozen = (MappingProxyType({"procs": ((1, 2),)}), MappingProxyType({"gpus": 1}))
    declared = validate_requirement(frozen, "resources")
    assert requirement_json(declared) == [{"procs": [[1, 2]]}, {"gpus": 1}]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ({}, {}),
        ({"procs": 4}, {"procs": 4}),
        (
            {"procs": 4, "mem": 2000, "maxtime": "01:30:00", "mintime": "10", "warntime": "0:30"},
            {"procs": 4, "mem": 2000, "maxtime": 5400, "mintime": 600, "warntime": 30},
        ),
        ({"maxtime": "1-00:00:00"}, {"maxtime": 86400}),
        ({"gpu_share": 0, "gpus": 2}, {"gpu_share": 0, "gpus": 2}),
        ({"gpu_share": 40, "procs": 1}, {"gpu_share": 40, "procs": 1}),
        ({"nodes": 2, "procs": 0}, {"nodes": 2, "procs": 0}),
        ({"licenses": 3}, {"licenses": 3}),
    ],
)
def test_normalize_matches_today_for_mappings(value: dict[str, object], expected: dict[str, int]) -> None:
    # The protocol forms the former mapping-only normalize_resources gave.
    declared = normalize_requirement(value, "resources")
    assert requirement_json(declared) == expected
    assert normalize_requirement([value], "resources") == declared


@pytest.mark.parametrize(
    "value",
    [
        {"maxtime": 3600},
        {"maxtime": "bogus"},
        {"procs": True},
        {"procs": "1-x"},
        {"nodes": "1-2"},
        {"gpu_share": "1-2"},
        {"procs": "0,1"},
        {"gpu_share": 50, "gpus": "1-2"},
        {"procs": [[1, 2], [2, 4]]},
        [],
        "16",
        b"16",
        [{"procs": "1-2"}, {"procs": [[1, 2]]}],
        [{"procs": 1}] * 17,
        [{"procs": 1}, "x"],
    ],
)
def test_normalize_refusals(value: object) -> None:
    with pytest.raises(FormatError, match=r"^resources"):
        normalize_requirement(value, "resources")


def test_normalize_takes_one_value_text_on_scalar_labels() -> None:
    declared = normalize_requirement({"nodes": "2", "gpu_share": "0", "procs": "0", "mem": "16-16"}, "r")
    assert requirement_json(declared) == {"nodes": 2, "gpu_share": 0, "procs": 0, "mem": 16}
    with pytest.raises(RequirementError, match="takes no domain"):
        normalize_requirement({"nodes": "1-2"}, "r")


@pytest.mark.parametrize(
    ("value", "kind"),
    [
        ({"gpu_share": 150}, "gpu_sharing"),
        ({"gpu_share": -5}, "gpu_sharing"),
        ({"gpu_share": "25"}, "gpu_sharing"),
        ({"gpu_share": True}, "gpu_sharing"),
        ({"gpu_share": [[1, 2]]}, "gpu_sharing"),
        ({"gpu_share": 50, "gpus": 1}, "gpu_sharing"),
        ({"gpu_share": 50, "nodes": 2}, "gpu_sharing"),
        ([{"procs": 1}, {"gpu_share": 50, "gpus": [[1, 2]]}], "gpu_sharing"),
        ({"procs": -1}, "resources"),
        ({"procs": "x"}, "resources"),
        ({"procs": [[2, 1]]}, "resources"),
        ({"maxtime": 0}, "resources"),
        ({"Bad Label": 1}, "resources"),
        ({3: 1}, "resources"),
        ("x", "resources"),
        ([{"procs": 1}], "resources"),
        ([{"procs": 1}, {"procs": 1}], "resources"),
        ([{"procs": 1}, 5], "resources"),
    ],
)
def test_stored_requirement_errors_say_what_they_block(value: object, kind: str) -> None:
    with pytest.raises(RequirementError, match=r"^resources") as caught:
        validate_stored_requirement(value, "resources")
    assert caught.value.kind == kind
    with pytest.raises(RequirementError) as caught:
        validate_requirement(value, "resources")
    assert caught.value.kind == kind


def test_stored_requirement_keeps_a_mintime_above_maxtime() -> None:
    stored = validate_stored_requirement({"procs": 1, "mintime": 9, "maxtime": 5}, "resources")
    with pytest.raises(RequirementError, match="mintime must not exceed"):
        validate_requirement({"procs": 1, "mintime": 9, "maxtime": 5}, "resources")
    (alternative,) = resolve_levels([stored, None, None], {}, 1)
    assert dict(alternative.times) == {"maxtime": 5, "mintime": 5}


def test_keys_are_hashable_and_structural() -> None:
    raw = [{"procs": [[1, 2]], "mem": 5}, {"gpus": 1}]
    frozen = (MappingProxyType({"mem": 5, "procs": ((1, 2),)}), MappingProxyType({"gpus": 1}))
    assert declared_key(validate_requirement(raw, "r")) == declared_key(validate_requirement(frozen, "r"))
    assert declared_key(validate_requirement(raw, "r")) != declared_key(validate_requirement(raw[::-1], "r"))
    first, second = (
        Alternative(0, {"procs": ((1, 2),)}, {"maxtime": 5}),
        Alternative(3, {"procs": ((1, 2),)}, {"maxtime": 5}),
    )
    assert first.key == second.key and len({first.key, second.key, Alternative(0, {}, {}).key}) == 2


def test_normalize_canonicalizes_arrays_and_text() -> None:
    declared = normalize_requirement(
        [{"procs": [[3, 4], [1, 2]], "maxtime": "1:00"}, {"procs": "16", "mem": [[5, 5]], "gpus": "1,2"}], "r"
    )
    assert requirement_json(declared) == [{"procs": [[1, 4]], "maxtime": 60}, {"procs": 16, "mem": 5, "gpus": [[1, 2]]}]


def _random_mapping(rng: random.Random, kind: str) -> dict[str, int] | None:
    if kind == "none":
        return None
    result: dict[str, int] = {}
    if kind == "empty":
        return result
    if rng.random() < 0.6:
        result["maxtime"] = rng.randint(1, 100)
    if rng.random() < 0.5:
        result["mintime"] = rng.randint(0, result.get("maxtime", 150))
    if rng.random() < 0.3:
        result["warntime"] = rng.randint(0, 50)
    if kind == "time":
        return result or {"warntime": 5}
    share = rng.choice([None, 0, rng.randint(1, 100)])
    if share is not None:
        result["gpu_share"] = share
    for label, top in (("procs", 16), ("mem", 4000), ("licenses", 3)):
        if rng.random() < 0.5:
            result[label] = rng.randint(0, top)
    for label in ("gpus", "nodes"):
        if rng.random() < 0.3:
            result[label] = 0 if share else rng.randint(0, 3)
    if not result.keys() - {"maxtime", "mintime", "warntime"}:
        result["procs"] = rng.randint(0, 16)
    return result


def _effective_requirement(
    job: Any, doc: Any, capacity: dict[str, int], maximum_workers: int, *, whole_nodes: bool, keep_gpu_share: bool
) -> dict[str, int]:
    # The mapping-only resolution the manager used before alternatives (verbatim but for the frozen-value reads).
    candidates: list[object] = [None if doc is None else doc.resources, job.step_resources.get("run"), job.resources]
    levels = [mapping for mapping in candidates if isinstance(mapping, dict)]
    selected = next(mapping for mapping in (*levels, {}) if not mapping or mapping.keys() - TIME_RESOURCES)
    requirement = {name: value for name, value in selected.items() if name not in TIME_RESOURCES}
    if not keep_gpu_share or requirement.get("gpu_share") == 0:
        requirement.pop("gpu_share", None)
    for name in ("procs", "mem"):
        if whole_nodes and requirement.get("nodes", 0) >= 1:
            break
        if name in capacity and name not in requirement:
            share = capacity[name] // maximum_workers
            if share == 0 and capacity[name] > 0:
                share = capacity[name]
            requirement[name] = share
    times: dict[str, int] = {}
    for name in sorted(TIME_RESOURCES):
        found = next((mapping[name] for mapping in levels if name in mapping), None)
        if found is not None:
            times[name] = found
    if "maxtime" in times and times.get("mintime", 0) > times["maxtime"]:
        times["mintime"] = times["maxtime"]
    return requirement | times


def test_resolution_matches_effective_requirement(test_profile: _TestProfile) -> None:
    rng = random.Random(20261221)
    kinds = ("none", "empty", "time", "consumable")
    for _ in range(test_profile.scale(normal=5000, extended=50000)):
        frame, step = (_random_mapping(rng, rng.choice(kinds)) for _ in range(2))
        job_level = _random_mapping(rng, rng.choice(kinds[1:]))
        capacity = {label: rng.randint(0, 64) for label in ("procs", "mem", "gpus") if rng.random() < 0.7}
        workers = rng.randint(1, 80)
        whole_nodes, keep_gpu_share = rng.random() < 0.5, rng.random() < 0.5
        job = SimpleNamespace(
            resources=job_level, step_resources={} if step is None else {"run": step}, initial_step="run"
        )
        doc = None if frame is None and rng.random() < 0.5 else SimpleNamespace(activation=None, resources=frame)
        expected = _effective_requirement(
            job, doc, capacity, workers, whole_nodes=whole_nodes, keep_gpu_share=keep_gpu_share
        )
        levels = [
            None if frame is None else validate_stored_requirement(frame, "frame"),
            *(None if level is None else validate_requirement(level, "level") for level in (step, job_level)),
        ]
        (alternative,) = resolve_levels(
            levels, capacity, workers, whole_nodes=whole_nodes, keep_gpu_share=keep_gpu_share
        )
        assert alternative.index == 0 and alternative.fixed
        assert alternative.minimum | dict(alternative.times) == expected, (frame, step, job_level, capacity, workers)


def _validated(levels: list[object]) -> list[Declared | None]:
    return [None if level is None else validate_requirement(level, "level") for level in levels]


def _only(levels: list[object], **options: Any) -> list[tuple[int, dict[str, int], dict[str, int]]]:
    return [
        (alternative.index, alternative.minimum, dict(alternative.times))
        for alternative in resolve_levels(_validated(levels), options.pop("capacity", {}), 1, **options)
    ]


def test_resolution_of_lists_and_times() -> None:
    job_list = [{"procs": 4, "maxtime": 100, "mintime": 10, "warntime": 5}, {"gpus": 1, "maxtime": 300, "mintime": 20}]
    # The selected list gives every alternative its own times; the levels below fill the gaps.
    assert _only([None, None, job_list]) == [
        (0, {"procs": 4}, {"maxtime": 100, "mintime": 10, "warntime": 5}),
        (1, {"gpus": 1}, {"maxtime": 300, "mintime": 20}),
    ]
    assert _only([None, {"warntime": 7}, job_list]) == [
        (0, {"procs": 4}, {"maxtime": 100, "mintime": 10, "warntime": 7}),
        (1, {"gpus": 1}, {"maxtime": 300, "mintime": 20, "warntime": 7}),
    ]
    # An unselected list: a disagreeing maxtime contributes its largest, disagreeing mintime/warntime nothing.
    assert _only([{"procs": 2}, None, job_list]) == [(0, {"procs": 2}, {"maxtime": 300})]
    assert _only([{"procs": 2}, [{"procs": 1, "mintime": 3}, {"procs": 2, "mintime": 4}], {"mintime": 9}]) == [
        (0, {"procs": 2}, {"mintime": 9})
    ]
    # Agreeing values are inherited; a maxtime declared by one alternative only is still the largest.
    agreeing = [
        {"procs": 1, "maxtime": 50, "mintime": 5, "warntime": 2},
        {"gpus": 1, "maxtime": 50, "mintime": 5, "warntime": 2},
    ]
    assert _only([{"procs": 2}, None, agreeing]) == [(0, {"procs": 2}, {"maxtime": 50, "mintime": 5, "warntime": 2})]
    assert _only([{"procs": 2}, None, [{"procs": 1}, {"procs": 2, "maxtime": 40}]]) == [
        (0, {"procs": 2}, {"maxtime": 40})
    ]
    # Clamping: an inherited mintime above the alternative's maxtime becomes that maxtime.
    assert _only([[{"procs": 1, "maxtime": 30}, {"procs": 2}], None, {"mintime": 60, "maxtime": 90}]) == [
        (0, {"procs": 1}, {"maxtime": 30, "mintime": 30}),
        (1, {"procs": 2}, {"maxtime": 90, "mintime": 60}),
    ]
    # A time-only mapping is skipped for selection; an empty one resets to the fair share.
    assert _only([{"maxtime": 10}, [{"procs": 1}, {"procs": 2}], None], capacity={"procs": 8}) == [
        (0, {"procs": 1}, {"maxtime": 10}),
        (1, {"procs": 2}, {"maxtime": 10}),
    ]
    assert _only([{}, [{"procs": 1}, {"procs": 2}], None], capacity={"procs": 8}) == [(0, {"procs": 8}, {})]
    assert _only([None, None, None]) == [(0, {}, {})]


def test_resolution_keeps_domains_and_shares_per_alternative() -> None:
    alternatives = resolve_levels(
        _validated([None, None, [{"procs": [[2, 8]]}, {"nodes": 1}, {"gpu_share": 0, "gpus": [[1, 2]]}]]),
        {"procs": 16, "mem": 100},
        4,
        whole_nodes=True,
    )
    assert [dict(alternative.allowed) for alternative in alternatives] == [
        {"procs": ((2, 8),), "mem": ((25, 25),)},
        {"nodes": ((1, 1),)},
        {"gpus": ((1, 2),), "procs": ((4, 4),), "mem": ((25, 25),)},
    ]
    assert [alternative.fixed for alternative in alternatives] == [False, True, False]
    assert alternatives[2].minimum == {"gpus": 1, "procs": 4, "mem": 25}
    assert Alternative(0, {}, {}).fixed

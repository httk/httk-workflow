"""Declared resource requirements with alternatives and value domains: validation, authoring, display, resolution.

A declared requirement is one mapping (one alternative, today's form) or a list of 2 to 16 mappings in preference
order. A label's value is an integer ``>= 0`` or, for labels outside :data:`SCALAR_LABELS`, a *domain*: ascending,
disjoint, non-adjacent ``[min, max]`` pairs of integers ``>= 1``, only the last open (``max`` null), at most
:data:`MAXIMUM_DOMAIN_PAIRS`, never exactly one value. Authoring spells a domain as text such as ``"16-64"``,
``"16,32,64"`` or ``"8-16,32-"``.
"""

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Literal

from ._durations import TIME_RESOURCES, parse_slurm_duration
from .errors import FormatError
from .models import validate_label

#: The upper end of a domain pair, ``None`` when open.
type Bound = int | None
#: A canonical domain: ``(min, max)`` pairs as the module docstring describes.
type Domain = tuple[tuple[int, Bound], ...]
#: One label's declared value: an integer or a domain.
type Value = int | Domain
#: A declared requirement as its read-only alternatives: one for the mapping form, 2 to 16 for the list form.
type Declared = tuple[Mapping[str, Value], ...]
#: What an invalid requirement blocks on: its ``gpu_share`` (value or exclusion), else its resources.
type RequirementProblem = Literal["gpu_sharing", "resources"]

#: The most alternatives one requirement lists.
MAXIMUM_ALTERNATIVES = 16
#: The most pairs one domain holds.
MAXIMUM_DOMAIN_PAIRS = 32
#: The labels that never carry a domain.
SCALAR_LABELS: frozenset[str] = frozenset({"nodes", "gpu_share"}) | TIME_RESOURCES

_ITEM = re.compile(r"([0-9]{1,18})(?:(-)([0-9]{0,18}))?")
_BLANKS = " \t\n\r\f\v"


class RequirementError(FormatError):
    """An invalid declared requirement.

    :param message: The problem.
    :param kind: ``gpu_sharing`` when the problem is the ``gpu_share`` value or its exclusion, else ``resources``.
    """

    def __init__(self, message: str, kind: RequirementProblem = "resources") -> None:
        super().__init__(message)
        self.kind: RequirementProblem = kind


def parse_domain(text: str, name: str) -> Value:
    """Return the protocol value of one authored domain text.

    Items are ``N``, ``MIN-MAX`` or, for the item with the largest minimum, ``MIN-``, separated by commas with
    optional ASCII blanks around them. They are sorted and adjacent ones merged; a text holding one value (also 0)
    is that integer.

    :param text: The domain text.
    :param name: The field name used in validation errors.
    :return: The integer or the canonical domain.
    :raises RequirementError: If the text is malformed, overlapping, holds 0 among other values, or has too many pairs.
    """

    items: list[tuple[int, Bound]] = []
    for item in text.split(","):
        match = _ITEM.fullmatch(item.strip(_BLANKS))
        if match is None:
            raise RequirementError(f"{name}: {item.strip(_BLANKS)[:40]!r} is not N, MIN-MAX or MIN- (up to 18 digits)")
        low, dash, high = match.groups()
        items.append((int(low), int(low) if dash is None else int(high) if high else None))
    if len(items) == 1 and items[0][0] == items[0][1]:
        return items[0][0]
    return _canonical(items, name)


def format_domain(value: Value) -> int | str:
    """Return a value for display: an integer as is, a domain as canonical text.

    :param value: The integer or domain.
    :return: The integer, or the domain text such as ``"8-16,32-"``.
    """

    if isinstance(value, int):
        return value
    return ",".join(str(low) if low == high else f"{low}-" if high is None else f"{low}-{high}" for low, high in value)


def validate_requirement(value: object, name: str) -> Declared:
    """Validate one declared requirement in protocol form.

    :param value: A mapping, or a list of 2 to 16 mappings, of labels to integers or canonical domains.
    :param name: The field name used in validation errors.
    :return: The requirement's alternatives.
    :raises RequirementError: If the shape, a label, a value or a per-alternative rule is invalid.
    """

    return _protocol(value, name, ordered_times=True)


def validate_stored_requirement(value: object, name: str) -> Declared:
    """Validate one stored, opaque requirement (a state frame's): :func:`validate_requirement`, except that a
    ``mintime`` above the ``maxtime`` of one mapping is kept (resolution clamps it).

    :param value: A mapping, or a list of 2 to 16 mappings, of labels to integers or canonical domains.
    :param name: The field name used in validation errors.
    :return: The requirement's alternatives.
    :raises RequirementError: If the shape, a label, a value or a per-alternative rule is invalid.
    """

    return _protocol(value, name, ordered_times=False)


def _protocol(value: object, name: str, *, ordered_times: bool) -> Declared:
    # A protocol requirement. An error blocks on gpu_sharing whenever any gpu_share is invalid or excluded, whatever
    # else is wrong and in whichever key order.
    try:
        if isinstance(value, Mapping):
            return _declared([_alternative(value, name, ordered_times=ordered_times)], name)
        if not isinstance(value, (list, tuple)) or not 2 <= len(value) <= MAXIMUM_ALTERNATIVES:
            raise RequirementError(f"{name} must be an object or a list of 2 to {MAXIMUM_ALTERNATIVES} objects")
        return _declared(
            [_alternative(item, f"{name}[{i}]", ordered_times=ordered_times) for i, item in enumerate(value)], name
        )
    except RequirementError as exc:
        exc.kind = "gpu_sharing" if _share_problem(value) else "resources"
        raise


def _share_problem(value: object) -> bool:
    # Whether an alternative's gpu_share is not an integer from 0 to 100, or is positive beside a gpus or nodes
    # other than 0.
    items = (value,) if isinstance(value, Mapping) else value if isinstance(value, (list, tuple)) else ()
    for item in items:
        if not isinstance(item, Mapping) or "gpu_share" not in item:
            continue
        share = item["gpu_share"]
        if isinstance(share, bool) or not isinstance(share, int) or not 0 <= share <= 100:
            return True
        if share and any(item.get(name, 0) != 0 for name in ("gpus", "nodes")):
            return True
    return False


def normalize_requirement(value: object, name: str) -> Declared:
    """Convert one authored requirement to protocol form.

    Time labels must be Slurm ``--time`` strings; other labels take an integer, domain text (:func:`parse_domain`)
    or a protocol domain array, which is canonicalized; ``nodes`` and ``gpu_share`` take an integer or one-value
    text. A one-element sequence is the mapping form.

    :param value: A mapping or a non-string sequence of 1 to 16 mappings.
    :param name: The field name used in validation errors.
    :return: The requirement's alternatives.
    :raises RequirementError: If the shape, a label, a value or a per-alternative rule is invalid.
    """

    if isinstance(value, Mapping):
        items: Sequence[object] = (value,)
    elif isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        items = value
    else:
        raise RequirementError(f"{name} must be a mapping or a sequence of mappings")
    if not 1 <= len(items) <= MAXIMUM_ALTERNATIVES:
        raise RequirementError(f"{name} must hold 1 to {MAXIMUM_ALTERNATIVES} alternatives")
    if len(items) == 1:
        return _declared([_alternative(items[0], name, authored=True)], name)
    return _declared([_alternative(item, f"{name}[{i}]", authored=True) for i, item in enumerate(items)], name)


def requirement_json(declared: Declared) -> dict[str, object] | list[dict[str, object]]:
    """Return the JSON form of a declared requirement: a mapping for one alternative, else a list.

    :param declared: The requirement's alternatives.
    :return: The JSON value; domains are lists of ``[min, max]`` lists.
    """

    alternatives: list[dict[str, object]] = [
        {label: value if isinstance(value, int) else [list(pair) for pair in value] for label, value in item.items()}
        for item in declared
    ]
    return alternatives[0] if len(alternatives) == 1 else alternatives


def declared_key(declared: Declared) -> tuple[tuple[tuple[str, Value], ...], ...]:
    """Return a hashable key of a declared requirement: equal for structurally equal requirements.

    :param declared: The requirement's alternatives.
    :return: Each alternative's sorted items, in declared order.
    """

    return tuple(tuple(sorted(item.items())) for item in declared)


@dataclass(frozen=True)
class Alternative:
    """One resolved alternative of a job's requirement.

    Unlike the protocol, every consumable label's allowed values are pairs: a fixed (or fair-share) value ``v`` is
    the one pair ``((v, v),)``.

    :param index: The alternative's index in the selected level's declared list, 0 for a mapping or none.
    :param allowed: The allowed values of each consumable label.
    :param times: The resolved time labels in seconds.
    """

    index: int
    allowed: Mapping[str, Domain]
    times: Mapping[str, int]

    @property
    def minimum(self) -> dict[str, int]:
        """Each consumable label's smallest allowed value."""

        return {label: pairs[0][0] for label, pairs in self.allowed.items()}

    @property
    def fixed(self) -> bool:
        """Whether every consumable label has one allowed value."""

        return all(len(pairs) == 1 and pairs[0][0] == pairs[0][1] for pairs in self.allowed.values())

    @property
    def key(self) -> tuple[tuple[tuple[str, Domain], ...], tuple[tuple[str, int], ...]]:
        """A hashable key of the allowed values and times, without the index: equal alternatives share it."""

        return tuple(sorted(self.allowed.items())), tuple(sorted(self.times.items()))


def resolve_levels(
    levels: Sequence[Declared | None],
    capacity: Mapping[str, int],
    maximum_workers: int,
    *,
    whole_nodes: bool = False,
    keep_gpu_share: bool = True,
) -> tuple[Alternative, ...]:
    """Return the alternatives a job's next attempt chooses from.

    The selected level is the first that is a list, an empty mapping, or a mapping naming a non-time label; its
    alternatives give the consumable labels, each gaining this manager's fair share of omitted ``procs`` and ``mem``
    (none with *whole_nodes* and ``nodes >= 1``); a ``gpu_share`` of 0 is left out. Each time label resolves through
    the levels with the selected level replaced by the alternative: an unselected list contributes a value every one
    of its alternatives declares, else for ``maxtime`` only the largest one declared. A ``mintime`` above the
    ``maxtime`` is clamped to it. For mapping-only levels this is the single requirement of the mapping form.

    :param levels: The validated frame, step and job requirements, each ``None`` when absent.
    :param capacity: The manager's capacity.
    :param maximum_workers: The manager's worker count.
    :param whole_nodes: Whether nodes are given whole.
    :param keep_gpu_share: Whether a ``gpu_share`` is kept.
    :return: The alternatives, in declared order.
    """

    present = [level for level in levels if level is not None]
    selected = next(
        (
            level
            for level in present
            if len(level) > 1 or any(not item or item.keys() - TIME_RESOURCES for item in level)
        ),
        (MappingProxyType[str, Value]({}),),
    )
    result: list[Alternative] = []
    for index, alternative in enumerate(selected):
        requirement = {label: value for label, value in alternative.items() if label not in TIME_RESOURCES}
        if not keep_gpu_share or requirement.get("gpu_share") == 0:
            requirement.pop("gpu_share", None)
        for name in ("procs", "mem"):
            if whole_nodes and _scalar(requirement, "nodes") >= 1:
                break
            if name in capacity and name not in requirement:
                share = capacity[name] // maximum_workers
                if share == 0 and capacity[name] > 0:
                    share = capacity[name]
                requirement[name] = share
        allowed = {
            label: ((value, value),) if isinstance(value, int) else value for label, value in requirement.items()
        }
        times: dict[str, int] = {}
        for name in sorted(TIME_RESOURCES):
            found = next(
                (
                    value
                    for level in present
                    if (value := _time(alternative if level is selected else level, name)) is not None
                ),
                None,
            )
            if found is not None:
                times[name] = found
        if "maxtime" in times and times.get("mintime", 0) > times["maxtime"]:
            times["mintime"] = times["maxtime"]
        result.append(Alternative(index, MappingProxyType(allowed), MappingProxyType(times)))
    return tuple(result)


def _time(level: Mapping[str, Value] | Declared, name: str) -> int | None:
    # One alternative, or an unselected level: a value all its alternatives agree on, else the largest maxtime.
    if isinstance(level, Mapping):
        value = level.get(name)
        return value if isinstance(value, int) else None
    values = {item.get(name) for item in level}
    if len(values) == 1 and isinstance(agreed := next(iter(values)), int):
        return agreed
    declared = [value for value in values if isinstance(value, int)]
    return max(declared) if name == "maxtime" and declared else None


def _canonical(items: list[tuple[int, Bound]], name: str) -> Value:
    # Sort by minimum, refuse zero, descending and overlapping items, merge adjacent ones.
    pairs: list[tuple[int, Bound]] = []
    for low, high in sorted(items, key=lambda item: item[0]):
        if low < 1:
            raise RequirementError(f"{name}: domain values must be at least 1")
        if high is not None and high < low:
            raise RequirementError(f"{name}: {low}-{high} is descending")
        if pairs:
            top = pairs[-1][1]
            if top is None or low <= top:
                raise RequirementError(f"{name}: domain items overlap")
            if low == top + 1:
                pairs[-1] = (pairs[-1][0], high)
                continue
        pairs.append((low, high))
    if len(pairs) > MAXIMUM_DOMAIN_PAIRS:
        raise RequirementError(f"{name}: a domain holds at most {MAXIMUM_DOMAIN_PAIRS} pairs")
    if len(pairs) == 1 and pairs[0][0] == pairs[0][1]:
        return pairs[0][0]
    return tuple(pairs)


def _domain(raw: object, name: str, *, authored: bool) -> Value:
    # A protocol array of [min, max] pairs; authoring canonicalizes it, the protocol requires it canonical.
    if not isinstance(raw, (list, tuple)) or not raw:
        raise RequirementError(f"{name} must be an integer or a domain")
    items: list[tuple[int, Bound]] = []
    for pair in raw:
        if not isinstance(pair, (list, tuple)) or len(pair) != 2:
            raise RequirementError(f"{name} must be a list of [min, max] pairs")
        low, high = pair
        if isinstance(low, bool) or not isinstance(low, int):
            raise RequirementError(f"{name} pair minimums must be integers")
        if high is not None and (isinstance(high, bool) or not isinstance(high, int)):
            raise RequirementError(f"{name} pair maximums must be integers or null")
        items.append((low, high))
    value = _canonical(items, name)
    if not authored and value != tuple(items):
        raise RequirementError(
            f"{name} must be a canonical domain: ascending, disjoint, non-adjacent pairs of more than one value"
        )
    return value


def _alternative(value: object, name: str, *, authored: bool = False, ordered_times: bool = True) -> dict[str, Value]:
    # The per-label rules, then validate_resources' per-mapping rules (a domain on gpus counts as positive).
    if not isinstance(value, Mapping):
        raise RequirementError(f"{name} must be an object")
    result: dict[str, Value] = {}
    for key, raw in value.items():
        if authored and key in TIME_RESOURCES:
            if not isinstance(raw, str):
                raise RequirementError(f"{name}.{key} must be a Slurm duration such as 01:30:00")
            try:
                raw = parse_slurm_duration(raw)
            except ValueError as exc:
                raise RequirementError(f"{name}.{key}: {exc}") from exc
        try:
            label = validate_label(key, f"{name} key")
        except FormatError as exc:
            raise RequirementError(str(exc)) from exc
        try:
            result[label] = _value(raw, label, f"{name}.{label}", authored=authored)
        except RequirementError as exc:
            if label == "gpu_share":
                exc.kind = "gpu_sharing"
            raise
    if result.get("maxtime") == 0:
        raise RequirementError(f"{name}.maxtime must be at least 1 second")
    if ordered_times and "maxtime" in result and _scalar(result, "mintime") > _scalar(result, "maxtime"):
        raise RequirementError(f"{name}.mintime must not exceed {name}.maxtime")
    share = _scalar(result, "gpu_share")
    if share > 100:
        raise RequirementError(f"{name}.gpu_share must be a percentage from 0 to 100", "gpu_sharing")
    if share and (result.get("gpus", 0) or result.get("nodes", 0)):
        raise RequirementError(f"{name}: gpu_share is a share of one GPU; it excludes gpus and nodes", "gpu_sharing")
    return result


def _value(raw: object, label: str, name: str, *, authored: bool) -> Value:
    # One label's value: an integer, authored text, or a domain array (never for SCALAR_LABELS).
    if isinstance(raw, int) and not isinstance(raw, bool):
        if raw < 0:
            raise RequirementError(f"{name} must be non-negative")
        return raw
    if authored and isinstance(raw, str):
        value = parse_domain(raw, name)
        if label in SCALAR_LABELS and not isinstance(value, int):
            raise RequirementError(f"{name} takes no domain: give one integer")
        return value
    if label in SCALAR_LABELS or isinstance(raw, bool):
        raise RequirementError(f"{name} must be an integer")
    return _domain(raw, name, authored=authored)


def _scalar(alternative: Mapping[str, Value], label: str) -> int:
    # A label of SCALAR_LABELS in a validated alternative, 0 when absent.
    value = alternative.get(label, 0)
    return value if isinstance(value, int) else 0


def _declared(alternatives: list[dict[str, Value]], name: str) -> Declared:
    if len({frozenset(item.items()) for item in alternatives}) < len(alternatives):
        raise RequirementError(f"{name} lists two equal alternatives")
    return tuple(MappingProxyType(item) for item in alternatives)

"""Select a manager's scheduling algorithm: by instance, by name, or by the setting ``manager.scheduling``.

Built-in algorithms resolve without the httk-core registry, so a manager still starts on an httk-core without
the ``scheduling`` registry tier; every other name resolves through
:func:`httk.core.register.scheduling_algorithm`.
"""

import re
from collections.abc import Callable, Mapping
from types import MappingProxyType

from .scheduling import SchedulingAlgorithm
from .scheduling_algorithms import AgingScheduling, GreedyScheduling

#: The setting naming the algorithm; its options are ``manager.scheduling.<name>.<option>``.
SCHEDULING_SETTING = "manager.scheduling"
SCHEDULING_OPTION_PREFIX = SCHEDULING_SETTING + "."
DEFAULT_SCHEDULING = GreedyScheduling.name

#: The algorithms httk-workflow ships and the options each declares.
BUILTIN_SCHEDULING: Mapping[str, tuple[type[SchedulingAlgorithm], tuple[str, ...]]] = MappingProxyType(
    {
        GreedyScheduling.name: (GreedyScheduling, ()),
        AgingScheduling.name: (AgingScheduling, ("interval", "reserve_after")),
    }
)
_TOO_OLD = "the installed httk-core is too old for third-party scheduling algorithms"
_NAME = re.compile(r"[a-z][a-z0-9_]*")


def known_algorithms() -> tuple[str, ...]:
    """Return the built-in and registered algorithm names, sorted.

    :return: The names.
    """

    try:
        from httk.core.register import known_scheduling_algorithms
    except ImportError:
        return tuple(sorted(BUILTIN_SCHEDULING))
    return tuple(sorted({*BUILTIN_SCHEDULING, *known_scheduling_algorithms()}))


def declared_options(name: str) -> tuple[str, ...] | None:
    """Return the options algorithm *name* declares, or ``None`` when no such algorithm is known.

    :param name: The algorithm name.
    :return: The bare option names.
    """

    if name in BUILTIN_SCHEDULING:
        return BUILTIN_SCHEDULING[name][1]
    try:
        from httk.core.register import scheduling_algorithm
    except ImportError:
        return None
    try:
        return scheduling_algorithm(name).options
    except KeyError:
        return None


def _unknown(name: str) -> str:
    return f"scheduling algorithm {name!r}; known: {', '.join(known_algorithms())}"


def scheduling_options(name: str, declared: tuple[str, ...], settings: Mapping[str, object]) -> dict[str, str]:
    """Collect algorithm *name*'s options from *settings*, normalized to strings.

    Numbers are stringified, booleans become ``true``/``false``, ``None`` drops the option; the options of
    other algorithms are ignored.

    :param name: The algorithm name.
    :param declared: The options it declares.
    :param settings: The effective settings.
    :return: The options by bare name.
    :raises ValueError: If an option is not declared or its value is not a scalar.
    """

    prefix = f"{SCHEDULING_OPTION_PREFIX}{name}."
    options: dict[str, str] = {}
    for key, value in settings.items():
        if not key.startswith(prefix) or value is None:
            continue
        option = key.removeprefix(prefix)
        if option not in declared:
            accepted = ", ".join(declared) or "none"
            raise ValueError(
                f"scheduling algorithm {name!r} declares no option {option!r} (setting {key}); it declares: {accepted}"
            )
        if isinstance(value, bool):
            options[option] = "true" if value else "false"
        elif isinstance(value, str | int | float):
            options[option] = str(value)
        else:
            raise ValueError(f"setting {key} must be a string or number, not {type(value).__name__}")
    return options


def resolve_scheduling(
    scheduling: SchedulingAlgorithm | str | None, settings: Mapping[str, object]
) -> tuple[str, Mapping[str, str], SchedulingAlgorithm]:
    """Resolve the algorithm a manager uses, once, before it registers.

    :param scheduling: An instance, used as is; a name; or ``None`` for the setting ``manager.scheduling``
        (default ``greedy``).
    :param settings: The manager's effective settings, from which a named algorithm's options are read.
    :return: The algorithm's name, its options and the instance.
    :raises ValueError: If the name is unknown, an option is undeclared or malformed, or the algorithm cannot be
        imported or constructed.
    """

    if isinstance(scheduling, SchedulingAlgorithm):
        return _identity(scheduling), scheduling.options, scheduling
    raw = settings.get(SCHEDULING_SETTING, DEFAULT_SCHEDULING) if scheduling is None else scheduling
    if not isinstance(raw, str):
        raise ValueError(f"setting {SCHEDULING_SETTING} must name a scheduling algorithm: {raw!r}")
    name = raw
    factory: Callable[..., object]
    builtin = BUILTIN_SCHEDULING.get(name)
    if builtin is not None:
        factory, declared = builtin
        options = scheduling_options(name, declared, settings)
    else:
        try:
            from httk.core.register import scheduling_algorithm
        except ImportError as exc:
            raise ValueError(f"unknown scheduling algorithm {name!r}: {_TOO_OLD}") from exc
        try:
            support = scheduling_algorithm(name)
        except KeyError as exc:
            raise ValueError(f"unknown {_unknown(name)}") from exc
        options = scheduling_options(name, support.options, settings)
        try:
            factory = support.resolve()
        except Exception as exc:  # A broken plugin module may raise anything at import.
            raise ValueError(f"cannot import {_unknown(name)}: {exc}") from exc
    frozen = MappingProxyType(options)
    try:
        algorithm = factory(frozen)
    except Exception as exc:
        raise ValueError(f"cannot construct {_unknown(name)}: {exc}") from exc
    if not isinstance(algorithm, SchedulingAlgorithm):
        raise ValueError(
            f"the factory of {_unknown(name)} returned {type(algorithm).__name__}, not a SchedulingAlgorithm"
        )
    if (constructed := _identity(algorithm)) != name:
        raise ValueError(f"the factory of {_unknown(name)} returned an algorithm named {constructed!r}")
    return name, frozen, algorithm


def _identity(algorithm: SchedulingAlgorithm) -> str:
    """Return the name of a constructed algorithm, refusing one without a valid ``name`` or ``options``."""

    name = getattr(type(algorithm), "name", None)
    if not isinstance(name, str) or _NAME.fullmatch(name) is None:
        raise ValueError(
            f"scheduling algorithm {type(algorithm).__name__} needs a class name matching [a-z][a-z0-9_]*: {name!r}"
        )
    if not isinstance(getattr(algorithm, "options", None), Mapping):
        raise ValueError(f"scheduling algorithm {name!r} has no options mapping; does its __init__ call super()?")
    return name

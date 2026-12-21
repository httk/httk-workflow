"""Measure the resource choice rule: placement-plan calls and wall time per ``choose``.

This is a script, not a test, and asserts nothing. It builds idle node inventories (``--sizes``, each
``NODESxPROCSxGPUS`` with 512000 MB per node) and reports, per case, the ``fits_free`` calls, the ``_plan`` calls
(each ``fits_free`` with an inventory plans once, unless a counted label already fails) and the wall time of one
``choose``:

- ``fixed``: ``{procs: 4, mem: 2000}``, one fixed alternative;
- ``ranged fits``: ``{gpus: "1-", procs: "1-", mem: "1-"}``;
- ``ranged does not fit``: the same with ``mem`` one above the inventory's total;
- ``whole node ranged``: ``{nodes: 1, gpus: "1-", procs: "1-"}``;
- ``feasible 4096 jobs``: a scheduling pass over 4096 jobs of 16 mixed alternatives each (fixed and ranged, most
  too large to fit) on a half-reserved inventory, testing each job's alternatives with ``feasible`` until one fits;
- ``choose 64 starts``: 64 of those jobs started one after another on a fresh idle inventory, each taking
  ``choose`` of its first fitting alternative and reserving it with ``assign`` before the next.

Run it with::

    PYTHONPATH=src python benchmarks/resource_choice.py [--sizes 16x64x4,64x128x4] [--json FILE]
"""

import argparse
import functools
import json
import random
import time
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

from httk.workflow import _manager_binding, _resource_choice
from httk.workflow._allocation import Allocation, Node
from httk.workflow._manager_binding import Inventory, assign
from httk.workflow._resource_choice import choose, feasible
from httk.workflow._resource_model import Alternative, Domain, parse_domain

_MEM = 512000
_CALLS: Counter[str] = Counter()


def _counted(name: str, function: Callable[..., Any]) -> Callable[..., Any]:
    def wrapper(*arguments: Any, **options: Any) -> Any:
        _CALLS[name] += 1
        return function(*arguments, **options)

    return wrapper


def _alternative(**values: int | str) -> Alternative:
    allowed: dict[str, Domain] = {}
    for label, value in values.items():
        parsed = parse_domain(value, label) if isinstance(value, str) else value
        allowed[label] = ((parsed, parsed),) if isinstance(parsed, int) else parsed
    return Alternative(0, allowed, {})


def _inventory(nodes: int, procs: int, gpus: int) -> Inventory:
    allocation = Allocation("bench", None, tuple(Node(f"n{i}", procs, _MEM, gpus) for i in range(nodes)), {})
    inventory = Inventory.from_allocation(allocation, allocation.capacity())
    if inventory is None:
        raise SystemExit("no inventory")
    return inventory


def _measure(name: str, size: str, run: Callable[[], object]) -> dict[str, object]:
    _CALLS.clear()
    started = time.perf_counter()
    result = run()
    seconds = time.perf_counter() - started
    print(
        f"{size:>10} {name:<22} fits_free={_CALLS['fits_free']:>9} plans={_CALLS['plan']:>9} "
        f"{seconds * 1000:>10.1f} ms  {str(result)[:60]}"
    )
    return {
        "case": name,
        "size": size,
        "fits_free": _CALLS["fits_free"],
        "plans": _CALLS["plan"],
        "seconds": seconds,
        "result": str(result),
    }


def _jobs(rng: random.Random, nodes: int, procs: int, gpus: int) -> list[list[Alternative]]:
    menu: list[Callable[[], Alternative]] = [
        lambda: _alternative(procs=rng.randint(1, 4 * procs), mem=rng.randint(1000, 4 * _MEM)),
        lambda: _alternative(procs=f"{rng.randint(1, procs)}-", mem=f"{rng.randint(1000, _MEM)}-"),
        lambda: _alternative(gpus=f"1-{gpus}", procs=f"{rng.randint(1, procs)}-{2 * procs}"),
        lambda: _alternative(gpus=rng.randint(1, 2 * gpus), procs=rng.randint(1, procs)),
        lambda: _alternative(nodes=rng.randint(1, max(1, nodes // 2)), procs="1-"),
        lambda: _alternative(procs=rng.randint(nodes * procs, 2 * nodes * procs)),
    ]
    return [[rng.choice(menu)() for _ in range(16)] for _ in range(4096)]


def _eligible(inventory: Inventory, jobs: list[list[Alternative]]) -> int:
    return sum(any(feasible(alternative, {}, inventory) for alternative in alternatives) for alternatives in jobs)


def _starts(inventory: Inventory, jobs: list[list[Alternative]]) -> int:
    started = 0
    for alternatives in jobs:
        choice = next((c for a in alternatives if (c := choose(a, {}, inventory)) is not None), None)
        if choice is not None and assign(inventory, choice) is not None:
            started += 1
    return started


def main() -> None:
    """Run the cases and print one line per measurement."""

    parser = argparse.ArgumentParser(description="Measure the resource choice rule.")
    parser.add_argument("--sizes", default="16x64x4,64x128x4")
    parser.add_argument("--json", type=Path)
    options = parser.parse_args()
    _manager_binding._plan = _counted("plan", _manager_binding._plan)
    _resource_choice.fits_free = _counted("fits_free", _resource_choice.fits_free)
    results = []
    for size in options.sizes.split(","):
        nodes, procs, gpus = (int(part) for part in size.split("x"))
        idle = _inventory(nodes, procs, gpus)
        cases: list[tuple[str, Alternative]] = [
            ("fixed", _alternative(procs=4, mem=2000)),
            ("ranged fits", _alternative(gpus="1-", procs="1-", mem="1-")),
            ("ranged does not fit", _alternative(gpus="1-", procs="1-", mem=nodes * _MEM + 1)),
            ("whole node ranged", _alternative(nodes=1, gpus="1-", procs="1-")),
        ]
        for name, alternative in cases:
            results.append(_measure(name, size, functools.partial(choose, alternative, {}, idle)))
        busy = _inventory(nodes, procs, gpus)
        for _ in range(nodes // 2):
            assign(busy, {"nodes": 1})
        jobs = _jobs(random.Random(20261221), nodes, procs, gpus)
        results.append(_measure("feasible 4096 jobs", size, functools.partial(_eligible, busy, jobs)))
        fresh = _inventory(nodes, procs, gpus)
        results.append(_measure("choose 64 starts", size, functools.partial(_starts, fresh, jobs[:64])))
    if options.json is not None:
        options.json.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()

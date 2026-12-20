"""Comparing what the two twins answer.

A twin is one actor name in one pool on the one local engine. The Python host serves `twin-py`
in the default pool and the TypeScript host serves `twin-ts` in a pool of its own, so neither
host ever gets the other's actor. Every scenario sends the same thing to both and compares what
comes back, once the parts that must differ are made equal.
"""

from __future__ import annotations

import json
import pprint
from dataclasses import dataclass
from typing import Any

import cbor2
from expected import EXPECTED


@dataclass(frozen=True)
class Twin:
    sdk: str
    actor: str
    pool: str


PYTHON = Twin("python", "twin-py", "default")
TYPESCRIPT = Twin("typescript", "twin-ts", "parity-ts")
TWINS = (PYTHON, TYPESCRIPT)

# What changes from one request to the next whichever SDK answers.
VOLATILE_HEADERS = {"date", "x-rivet-actor", "x-rivet-ray-id"}


def observe(
    status: int, headers: dict[str, str], body: bytes, twin: Twin, encoding: str | None = None
) -> dict[str, Any]:
    """What a user sees of one HTTP answer, with the actor's ID, the ray ID and the actor name
    made the same for both twins. The body of an action's answer is decoded in `encoding`,
    `json` or `cbor`, and of its headers only the content type counts, since two encoders may
    write one value in bytes of another length. Any other body is decoded by its content type,
    and all its headers but the volatile ones count."""
    content_type = headers.get("content-type", "")
    shown = {k: v for k, v in headers.items() if k not in VOLATILE_HEADERS}
    decoded: Any = body
    if encoding is not None:
        shown = {"content-type": content_type}
    if encoding == "cbor":
        decoded = cbor2.loads(body)
    elif encoding == "json" or content_type.startswith("application/json"):
        decoded = json.loads(body)
    elif content_type.startswith("text/"):
        decoded = body.decode()
    replacements = {
        headers.get("x-rivet-actor", "<none>"): "<actor-id>",
        headers.get("x-rivet-ray-id", "<none>"): "<ray-id>",
        twin.actor: "<twin>",
    }
    return normalize(
        {
            "status": status,
            "headers": shown,
            "body": decoded,
        },
        replacements,
    )


def normalize(value: Any, replacements: dict[str, str]) -> Any:
    if isinstance(value, str):
        for old, new in replacements.items():
            value = value.replace(old, new)
        return value
    if isinstance(value, dict):
        return {normalize(k, replacements): normalize(v, replacements) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [normalize(item, replacements) for item in value]
    return value


def differences(python: Any, typescript: Any, path: str = "") -> dict[str, tuple[Any, Any]]:
    """Each place where the two values differ, by its path, with the value on each side."""
    if type(python) is type(typescript) and isinstance(python, dict):
        found: dict[str, tuple[Any, Any]] = {}
        for key in [*python, *(k for k in typescript if k not in python)]:
            found.update(
                differences(
                    python.get(key, "<absent>"), typescript.get(key, "<absent>"), f"{path}.{key}"
                )
            )
        return found
    if (
        type(python) is type(typescript)
        and isinstance(python, list)
        and len(python) == len(typescript)
    ):
        found = {}
        for index, (left, right) in enumerate(zip(python, typescript)):
            found.update(differences(left, right, f"{path}[{index}]"))
        return found
    # NaN is the one value unequal to itself.
    both_nan = python != python and typescript != typescript
    if type(python) is type(typescript) and (python == typescript or both_nan):
        return {}
    return {path or ".": (python, typescript)}


def assert_alike(scenario: str, python: Any, typescript: Any) -> None:
    """Fails unless the twins differ exactly where `expected.EXPECTED` lists for `scenario`:
    nowhere for a scenario it does not list."""
    found = differences(python, typescript)
    paths = set(EXPECTED.get(scenario, {}))
    if set(found) == paths:
        return
    report = "\n".join(
        f"  {path}\n    python:     {pprint.pformat(left, width=80)}\n"
        f"    typescript: {pprint.pformat(right, width=80)}"
        for path, (left, right) in sorted(found.items())
    )
    raise AssertionError(
        f"{scenario}: the twins differ at {sorted(found)}, and expected.py lists "
        f"{sorted(paths)}.\n{report or '  (no difference)'}"
    )

"""Each SDK's client against both twins: the Python client calls the TypeScript actor as well as
the Python one, and the TypeScript client (ts_host/client.ts) calls the Python actor as well as
the TypeScript one. For each client, what the two twins give back must match."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from typing import Any

import pytest
from differential import TWINS, Twin, assert_alike, normalize
from gateway import BASE_URL
from hosts import node

from rivetkit import RivetError
from rivetkit.client import Client

CLIENT_ENCODINGS = {"python": ["json", "cbor"], "typescript": ["json", "cbor", "bare"]}
SCENARIOS = [
    "values",
    "dollar-array",
    "returns-nothing",
    "user-error",
    "unknown-action",
    "internal-error",
    "conn-params",
    "conn-refused",
    "action-timeout",
    "connection",
    "connection-refused",
]

VALUES: list[Any] = [
    b"\x00\x01\xff",
    2**70,
    -(2**64),
    {1, 2, 3},
    {"a": [{"b": [1, 2]}], "$key": "v"},
    2**40,
    1.5,
    3.0,
    "text",
    True,
    None,
]
# JSON carries neither a map with keys that are not str nor a date.
BINARY_ONLY: list[Any] = [
    {1: "one", "two": [2]},
    datetime(2023, 11, 14, 22, 13, 20, 123000, timezone.utc),
]


def describe(value: Any) -> Any:
    """`value` as JSON that keeps its Python type."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, bool):
        return {"bool": value}
    if isinstance(value, int):
        return {"int": str(value)}
    if isinstance(value, float):
        return {"float": repr(value)}
    if isinstance(value, bytes):
        return {"bytes": value.hex()}
    if isinstance(value, (list, tuple)):
        return [describe(item) for item in value]
    if isinstance(value, (set, frozenset)):
        return {"set": sorted((describe(item) for item in value), key=json.dumps)}
    if isinstance(value, dict):
        return {"dict": [[describe(k), describe(v)] for k, v in value.items()]}
    if isinstance(value, datetime):
        return {"datetime": value.isoformat()}
    if isinstance(value, RivetError):
        return {
            "error": type(value).__name__,
            "group": value.group,
            "code": value.code,
            "message": value.message,
            "metadata": describe(value.metadata),
        }
    if isinstance(value, Exception):
        return {"error": type(value).__name__, "message": str(value)}
    return {"other": repr(value)}


async def attempt(run: Callable[[], Awaitable[Any]]) -> Any:
    try:
        return {"returned": describe(await asyncio.wait_for(run(), 10))}
    except Exception as error:
        return {"raised": describe(error)}


async def python_client(twin: Twin, encoding: str) -> dict[str, Any]:
    values = VALUES if encoding == "json" else VALUES + BINARY_ONLY
    async with Client(BASE_URL, encoding=encoding) as client:  # type: ignore[arg-type]

        def handle(params: Any = None) -> Any:
            return client.get_or_create(
                twin.actor, uuid.uuid4().hex, params=params, pool_name=twin.pool
            )

        async def connection() -> Any:
            async with handle({"who": "conn"}).connect() as conn:
                event: asyncio.Future[list[Any]] = asyncio.get_running_loop().create_future()
                conn.on("news", lambda *args: event.done() or event.set_result(list(args)))
                return {
                    "echo": await conn.echo(*values),
                    "params": await conn.params(),
                    "shout": await conn.shout("news", 1, b"\x07"),
                    "event": await asyncio.wait_for(event, 10),
                }

        async def refused_connection() -> Any:
            async with handle({"reject": "no entry"}).connect() as conn:
                return await conn.params()

        runs: dict[str, Callable[[], Awaitable[Any]]] = {
            "values": lambda: handle().echo(*values),
            "dollar-array": lambda: handle().echo(["$USD", 5]),
            "returns-nothing": lambda: handle().nothing(),
            "user-error": lambda: handle().refuse(-3),
            "unknown-action": lambda: handle().missing(),
            "internal-error": lambda: handle().explode(),
            "conn-params": lambda: handle({"token": "abc", "n": 1}).params(),
            "conn-refused": lambda: handle({"reject": "no entry"}).params(),
            "action-timeout": lambda: handle().slow(),
            "connection": connection,
            "connection-refused": refused_connection,
        }
        assert list(runs) == SCENARIOS
        return {name: await attempt(run) for name, run in runs.items()}


def typescript_client(twin: Twin, encoding: str) -> dict[str, Any]:
    process = node("client.ts", twin.actor, twin.pool, encoding)
    output, _ = process.communicate(timeout=300)
    assert process.returncode == 0, output
    results = json.loads(output.split("RESULT ", 1)[1])
    assert list(results) == SCENARIOS
    return results


RESULTS: dict[tuple[str, str, Twin], dict[str, Any]] = {}


def results(client: str, encoding: str, twin: Twin) -> dict[str, Any]:
    """What `client` got from `twin` in each scenario, computed once per test session."""
    if (client, encoding, twin) not in RESULTS:
        if client == "python":
            found = asyncio.run(python_client(twin, encoding))
        else:
            found = typescript_client(twin, encoding)
        RESULTS[client, encoding, twin] = normalize(found, {twin.actor: "<twin>"})
    return RESULTS[client, encoding, twin]


@pytest.mark.parametrize("scenario", SCENARIOS)
@pytest.mark.parametrize(
    ("client", "encoding"),
    [
        (client, encoding)
        for client, encodings in CLIENT_ENCODINGS.items()
        for encoding in encodings
    ],
)
def test_a_client_gets_alike_from_both_twins(twins, client, encoding, scenario):
    python, typescript = (results(client, encoding, twin)[scenario] for twin in TWINS)
    assert_alike(f"{client}-client:{scenario}:{encoding}", python, typescript)

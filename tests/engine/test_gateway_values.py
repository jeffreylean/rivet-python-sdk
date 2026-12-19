"""Values beyond JSON between the Python client and a Python actor, through core's CBOR and
JSON routes for HTTP actions and connections."""

import asyncio
from datetime import datetime, timezone

import pytest
from gateway import BASE_URL

from rivetkit.client import Client

HOST_SCRIPT = "values_host.py"
ENCODINGS = ["cbor", "json"]

PARAMS = {"token": b"\x01\x02", "big": 2**64, "roles": {"admin"}}
# Bytes, a whole number that cbor-x writes as a float, ints beyond 64 bits, a set, and a list
# that the `$$` escape keeps from reading as a tag.
BOTH = [b"\x00\x01\xff", 2**40, 2**70, -(2**64), {1, "a", b"x"}, ["$USD", 5]]
BOTH_TYPES = ["bytes", "int", "int", "int", "set", "list"]
# JSON carries neither a map with keys that are not str nor a date.
CBOR_ONLY = [{1: "one", (2, 3): b"z"}, datetime(2023, 11, 14, 22, 13, 20, 123000, timezone.utc)]
CBOR_ONLY_TYPES = ["dict", "datetime"]


def sent(encoding):
    """The arguments a test sends in `encoding`, and the types the actor must see."""
    if encoding == "cbor":
        return BOTH + CBOR_ONLY, BOTH_TYPES + CBOR_ONLY_TYPES
    return BOTH, BOTH_TYPES


def run(body, encoding):
    """Runs `body(client)` on a client of the test engine and returns its result."""

    async def main():
        async with Client(BASE_URL, encoding=encoding) as client:
            return await body(client)

    return asyncio.run(main())


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_an_http_action_carries_values_beyond_json_both_ways(host, key, encoding):
    values, types = sent(encoding)

    async def body(client):
        return await client.get_or_create("mirror", key, params=PARAMS).reflect(*values)

    assert run(body, encoding) == {"types": types, "values": values, "params": PARAMS}


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_a_connection_carries_values_beyond_json_both_ways(host, key, encoding):
    values, types = sent(encoding)

    async def body(client):
        async with client.get_or_create("mirror", key, params=PARAMS).connect() as conn:
            return await conn.reflect(*values)

    assert run(body, encoding) == {"types": types, "values": values, "params": PARAMS}

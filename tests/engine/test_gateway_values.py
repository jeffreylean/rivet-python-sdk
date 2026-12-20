import asyncio
import time
import urllib.request
from datetime import datetime, timezone

import cbor2
import pytest
from gateway import BASE_URL, TOKEN, call, query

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
    if encoding == "cbor":
        return BOTH + CBOR_ONLY, BOTH_TYPES + CBOR_ONLY_TYPES
    return BOTH, BOTH_TYPES


def run(body, encoding):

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


def test_shared_cbor_references_in_action_args_decode_at_once(host, key):
    value: list = [0]
    for _ in range(40):
        value = [value, value]
    args = cbor2.dumps([value], value_sharing=True)
    assert len(args) < 500
    request = urllib.request.Request(
        f"{BASE_URL}/gateway/mirror/action/count?{query(key)}",
        data=b"\xa1\x64args" + args,
        headers={"x-rivet-token": TOKEN, "x-rivet-encoding": "cbor"},
        method="POST",
    )
    started = time.monotonic()
    with urllib.request.urlopen(request, timeout=30) as response:
        assert cbor2.loads(response.read()) == {"output": 1}
    assert time.monotonic() - started < 5


def test_connection_params_that_do_not_decode_fail_the_call_at_once(host, key):
    started = time.monotonic()
    status, body = call("mirror", "reflect", key, params=["$Foo", 1])
    assert time.monotonic() - started < 5
    assert status == 500
    assert (body["group"], body["code"]) == ("rivetkit", "internal_error")

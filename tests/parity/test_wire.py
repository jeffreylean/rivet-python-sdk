"""The same HTTP requests to both twins, compared at the wire: the status, the headers and the
decoded body of actions in the JSON and the CBOR encodings, and of plain requests."""

from __future__ import annotations

import json
import uuid
from typing import Any

import cbor2
import pytest
from connection import Connection, RawSocket
from differential import TWINS, Twin, assert_alike, normalize, observe
from gateway import fetch, post_action
from websockets.exceptions import ConnectionClosed

ENCODINGS = ["json", "cbor"]

# Values beyond JSON, written as each encoding carries them: tagged arrays in JSON, and in
# CBOR native bytes, big integers, maps with keys that are not strings, and dates beside the
# tagged arrays. Arrays and keys that start with `$` test the escape. The set holds small ints
# only: Python iterates a set in hash order, which for a str changes with each process, so a
# Python actor sends `{1, "a"}` back in either order.
COMMON = [
    ["$Set", [1, 2, 3]],
    {"a": [{"b": [1, 2]}], "$key": "v", "$$": 1},
    ["$$USD", 5],
    ["$Undefined", 0],
    2**40,
    1.5,
    3.0,
    "text",
    True,
    None,
]
VALUES = {
    "json": [
        ["$Uint8Array", "AAH/"],
        ["$BigInt", str(2**70)],
        ["$BigInt", str(-(2**64))],
        *COMMON,
    ],
    "cbor": [
        b"\x00\x01\xff",
        ["$Uint8Array", "AAH/"],
        2**70,
        -(2**64),
        ["$BigInt", str(2**70)],
        {1: "one", "two": [2]},
        cbor2.CBORTag(1, 1700000000.123),
        *COMMON,
    ],
}

# Each scenario: the action, the value of `args`, and the connection params.
ACTIONS: dict[str, tuple[str, Any, Any]] = {
    "echo-values": ("echo", VALUES, None),
    "echo-unknown-tag": ("echo", [["$Nope", 1]], None),
    "args-not-an-array": ("echo", 5, None),
    "returns-nothing": ("nothing", [], None),
    "extra-args": ("params", [1], None),
    "missing-args": ("refuse", [], None),
    "user-error": ("refuse", [-3], None),
    "unknown-action": ("missing", [], None),
    "internal-error": ("explode", [], None),
    "conn-params": ("params", [], {"token": "abc", "n": 1}),
    "conn-refused": ("params", [], {"reject": "no entry"}),
    "conn-crash": ("params", [], {"crash": True}),
    "action-timeout": ("slow", [], None),
}

# Each scenario: the path, and the options of `gateway.fetch`.
REQUESTS: dict[str, tuple[str, dict[str, Any]]] = {
    "get": ("/echo?q=1&r=two", {"headers": {"x-test": "seen"}}),
    "post": ("/echo", {"method": "POST", "body": b"hello", "headers": {"x-test": "posted"}}),
    "put-json": (
        "/echo",
        {"method": "PUT", "body": b'{"a":1}', "headers": {"content-type": "application/json"}},
    ),
    "params": ("/echo", {"params": {"token": "abc"}}),
    "refused": ("/echo", {"params": {"reject": "no entry"}}),
    "conn-crash": ("/echo", {"params": {"crash": True}}),
    "text": ("/text", {}),
    "json": ("/json", {}),
    "bytes": ("/bytes", {}),
    "status-and-headers": ("/teapot", {}),
    "empty": ("/empty", {}),
    "stream": ("/stream", {}),
    "user-error": ("/user-error", {}),
    "crash": ("/crash", {}),
    "timeout": ("/slow", {}),
}


def send_action(twin: Twin, key: str, encoding: str, action: str, args: Any, params: Any) -> Any:
    if isinstance(args, dict):
        args = args[encoding]
    body = {"args": args}
    status, headers, answer = post_action(
        twin.actor,
        action,
        key,
        cbor2.dumps(body) if encoding == "cbor" else json.dumps(body).encode(),
        params=params,
        headers={"x-rivet-encoding": encoding, "content-type": f"application/{encoding}"},
        pool=twin.pool,
    )
    return observe(status, headers, answer, twin, encoding)


@pytest.mark.parametrize("encoding", ENCODINGS)
@pytest.mark.parametrize("scenario", ACTIONS)
def test_an_action_answers_alike(twins, scenario, encoding):
    key = uuid.uuid4().hex
    python, typescript = (send_action(twin, key, encoding, *ACTIONS[scenario]) for twin in TWINS)
    assert_alike(f"action:{scenario}:{encoding}", python, typescript)


@pytest.mark.parametrize("scenario", REQUESTS)
def test_a_plain_request_answers_alike(twins, scenario):
    key = uuid.uuid4().hex
    path, options = REQUESTS[scenario]
    python, typescript = (
        observe(*fetch(twin.actor, key, path, pool=twin.pool, **options), twin) for twin in TWINS
    )
    assert_alike(f"request:{scenario}", python, typescript)


def connection(twin: Twin, key: str, params: Any = None) -> Any:
    """A connection over the gateway's JSON protocol: its first message, the answers to a few
    actions, and an event that an HTTP action broadcasts while it is subscribed, or how the
    socket closed."""
    seen: dict[str, Any] = {}
    ids: dict[str, str] = {}
    try:
        with Connection(twin.actor, key, params=params, pool=twin.pool) as conn:
            seen["first"] = tag, init = conn.receive()
            if tag != "Init":
                seen["then"] = conn.receive()
                raise AssertionError(f"the socket stayed open after {seen}")
            ids = {init["actorId"]: "<actor-id>", init["connectionId"]: "<conn-id>"}
            conn.subscribe("news")
            for action, args in [
                ("echo", VALUES["json"]),
                ("params", []),
                ("refuse", [-3]),
                ("missing", []),
                ("explode", []),
            ]:
                seen[action] = conn.call(action, *args)
            body = json.dumps({"args": ["news", 1, ["$Uint8Array", "Bw=="]]}).encode()
            post_action(twin.actor, "shout", key, body, pool=twin.pool)
            seen["event"] = conn.receive()
    except ConnectionClosed as closed:
        seen["closed"] = (closed.rcvd.code, closed.rcvd.reason) if closed.rcvd else None
    return normalize(seen, {**ids, twin.actor: "<twin>"})


def websocket_without_handler(twin: Twin, key: str) -> Any:
    with RawSocket(twin.actor, key, pool=twin.pool) as socket:
        try:
            return {"closed": socket.closed(timeout=3)}
        except TimeoutError:
            return {"open after 3 s": True}


SOCKETS = {
    "connection": lambda twin, key: connection(twin, key, {"who": "conn"}),
    "connection-refused": lambda twin, key: connection(twin, key, {"reject": "no entry"}),
    "connection-crash": lambda twin, key: connection(twin, key, {"crash": True}),
    "websocket-without-handler": websocket_without_handler,
}


@pytest.mark.parametrize("scenario", SOCKETS)
def test_a_websocket_answers_alike(twins, scenario):
    key = uuid.uuid4().hex
    python, typescript = (SOCKETS[scenario](twin, key) for twin in TWINS)
    assert_alike(f"websocket:{scenario}", python, typescript)

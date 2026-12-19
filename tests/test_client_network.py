"""The client's network transport, against gateway stand-ins on the loopback interface."""

from __future__ import annotations

import asyncio
import json
import socket
import time

import cbor2
import pytest
from loopback import http_gateway
from websockets.asyncio.server import serve

from rivetkit import RivetError, UserError, WebSocketClosed
from rivetkit.client import Client, ConnectionStatus, HttpRequestError


@pytest.fixture
def gateway():
    with http_gateway() as served:
        yield served


def call(endpoint: str, action: str, *args, encoding: str = "cbor"):
    async def main():
        async with Client(endpoint, encoding=encoding, disable_metadata_lookup=True) as client:
            return await client.get_or_create("echo", "k").action(action, *args)

    return asyncio.run(main())


@pytest.mark.parametrize("encoding", ["cbor", "json"])
def test_an_action_crosses_the_network(gateway, encoding):
    endpoint, seen = gateway
    assert call(endpoint, "echo", {"a": [1, 2]}, "x", encoding=encoding) == [{"a": [1, 2]}, "x"]
    headers = seen[-1].headers
    assert headers["x-rivet-token"] == "default"
    assert headers["x-rivet-encoding"] == encoding


def test_a_user_error_crosses_the_network(gateway):
    endpoint, _ = gateway
    with pytest.raises(UserError) as caught:
        call(endpoint, "refuse", 7)
    assert (caught.value.code, caught.value.message, caught.value.metadata) == (
        "nope",
        "refused",
        [7],
    )


def test_no_answer_raises_http_request_error_with_the_network_error_as_cause():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    with pytest.raises(HttpRequestError, match="Request failed") as caught:
        call(f"http://127.0.0.1:{port}", "echo")
    assert caught.value.__cause__ is not None


async def _connect_gateway(ws, seen):
    """Serves a connection the way core does: `Init`, then answers and events."""
    protocols = [p.strip() for p in ws.request.headers["Sec-WebSocket-Protocol"].split(",")]
    seen.append((ws.request.path, protocols))
    cbor = "rivet_encoding.cbor" in protocols
    loads, dumps = (cbor2.loads, cbor2.dumps) if cbor else (json.loads, json.dumps)

    async def push(tag, val):
        await ws.send(dumps({"body": {"tag": tag, "val": val}}))

    await push("Init", {"actorId": "a1", "connectionId": "c1"})
    async for frame in ws:
        val = loads(frame)["body"]["val"]
        if "eventName" in val:
            await push("Event", {"name": val["eventName"], "args": ["subscribed"]})
        elif val["name"] == "destroy":
            await ws.close(1000, "actor.destroyed#r1")
        else:
            action_id = val["id"] if cbor else ["$BigInt", str(val["id"])]
            await push("ActionResponse", {"id": action_id, "output": val["args"]})


@pytest.mark.parametrize("encoding", ["cbor", "json"])
def test_a_connection_crosses_the_network(encoding):
    seen = []

    async def main():
        async with serve(
            lambda ws: _connect_gateway(ws, seen), "127.0.0.1", 0, subprotocols=["rivet"]
        ) as server:
            port = server.sockets[0].getsockname()[1]
            endpoint = f"http://127.0.0.1:{port}"
            async with Client(endpoint, encoding=encoding, disable_metadata_lookup=True) as client:
                conn = client.get_or_create("room", "k", params={"user": "ann"}).connect()
                events = asyncio.Queue()
                conn.on("message", events.put_nowait)
                echoed = await conn.echo({"a": [1, 2]})
                event = await asyncio.wait_for(events.get(), 5)
                with pytest.raises(RivetError) as stopped:
                    await conn.destroy()
                return echoed, event, stopped.value, conn.status

    echoed, event, stopped, status = asyncio.run(main())
    assert echoed == [{"a": [1, 2]}]
    assert event == "subscribed"
    assert (stopped.group, stopped.code) == ("actor", "destroyed")
    assert status is ConnectionStatus.IDLE
    ((path, protocols),) = seen
    assert path.startswith("/gateway/room/connect?")
    assert protocols == [
        "rivet",
        f"rivet_encoding.{encoding}",
        "rivet_token.default",
        "rivet_conn_params.%7B%22user%22%3A%22ann%22%7D",
    ]


def test_fetch_crosses_the_network_and_returns_an_error_status(gateway):
    endpoint, seen = gateway

    async def main():
        async with Client(endpoint, disable_metadata_lookup=True) as client:
            handle = client.get_or_create("echo", "k", params={"user": "ann"})
            return await handle.fetch("/hello?x=1", method="POST", body=b"hi")

    response = asyncio.run(main())
    assert response.status == 418
    assert response.headers["x-many"] == "a, b"
    sent = response.json()
    assert (sent["method"], sent["body"]) == ("POST", "hi")
    assert sent["path"].startswith("/gateway/echo/request/hello?x=1&rvt-namespace=default&")
    assert seen[-1].headers["x-rivet-conn-params"] == '{"user":"ann"}'


def test_a_streamed_body_arrives_as_the_actor_sends_it(gateway):
    endpoint, _ = gateway

    async def main():
        async with Client(endpoint, disable_metadata_lookup=True) as client:
            handle = client.get_for_id("echo", "a1")
            async with handle.stream("/slow") as response:
                started = time.monotonic()
                chunks = []
                async for chunk in response.body:
                    chunks.append((chunk, time.monotonic() - started))
            return response.status, chunks

    status, chunks = asyncio.run(main())
    assert status == 200
    assert b"".join(chunk for chunk, _ in chunks) == b"onetwo"
    assert chunks[0] == (b"one", pytest.approx(0, abs=0.3))
    assert chunks[-1][1] >= 0.4


async def _raw_gateway(ws, seen):
    """Serves a plain WebSocket as an `on_websocket` that echoes until it gets `close`."""
    protocols = [p.strip() for p in ws.request.headers["Sec-WebSocket-Protocol"].split(",")]
    seen.append((ws.request.path, protocols))
    async for frame in ws:
        if frame == "close":
            await ws.close(4000, "bye")
        else:
            await ws.send(frame)


def test_a_plain_websocket_crosses_the_network():
    seen = []

    async def main():
        async with serve(
            lambda ws: _raw_gateway(ws, seen), "127.0.0.1", 0, subprotocols=["rivet"]
        ) as server:
            port = server.sockets[0].getsockname()[1]
            endpoint = f"http://127.0.0.1:{port}"
            async with Client(endpoint, disable_metadata_lookup=True) as client:
                handle = client.get_or_create("echo", "k")
                async with await handle.websocket("/chat", protocols=["chat.v1"]) as socket:
                    await socket.send("hi")
                    await socket.send(b"\x00")
                    echoed = [await socket.recv(), await socket.recv()]
                    await socket.send("close")
                    with pytest.raises(WebSocketClosed) as closed:
                        await socket.recv()
                return echoed, closed.value

    echoed, closed = asyncio.run(main())
    assert echoed == ["hi", b"\x00"]
    assert (closed.code, closed.reason) == (4000, "bye")
    ((path, protocols),) = seen
    assert path.startswith("/gateway/echo/websocket/chat?rvt-namespace=default&")
    assert protocols == ["rivet", "rivet_token.default", "chat.v1"]

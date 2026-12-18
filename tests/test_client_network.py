"""The client's network transport, against gateway stand-ins on the loopback interface."""

from __future__ import annotations

import asyncio
import json
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import cbor2
import pytest
from websockets.asyncio.server import serve

from rivetkit import RivetError, UserError
from rivetkit.client import Client, ConnectionStatus, HttpRequestError


class _Gateway(BaseHTTPRequestHandler):
    """Answers `echo` with its arguments and `refuse` with a user error, in the request's
    encoding."""

    seen: list[dict[str, str]]

    def do_POST(self) -> None:  # noqa: N802 - the name http.server dispatches to
        self.seen.append(dict(self.headers))
        cbor = self.headers["x-rivet-encoding"] == "cbor"
        loads, dumps = (cbor2.loads, cbor2.dumps) if cbor else (json.loads, _json_bytes)
        args = loads(self.rfile.read(int(self.headers["content-length"])))["args"]
        if self.path.startswith("/gateway/echo/action/echo?"):
            status, body = 200, {"output": args}
        else:
            status = 400
            body = {"group": "user", "code": "nope", "message": "refused", "metadata": args}
        payload = dumps(body)
        self.send_response(status)
        self.send_header("content-type", "application/octet-stream" if cbor else "application/json")
        self.send_header("content-length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format, *args) -> None:
        pass


def _json_bytes(value) -> bytes:
    return json.dumps(value).encode()


@pytest.fixture
def gateway():
    seen: list[dict[str, str]] = []
    handler = type("Gateway", (_Gateway,), {"seen": seen})
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
    )
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}", seen
    server.shutdown()
    server.server_close()
    thread.join()


def call(endpoint: str, action: str, *args, encoding: str = "cbor"):
    async def main():
        async with Client(endpoint, encoding=encoding, disable_metadata_lookup=True) as client:
            return await client.get_or_create("echo", "k").action(action, *args)

    return asyncio.run(main())


@pytest.mark.parametrize("encoding", ["cbor", "json"])
def test_an_action_crosses_the_network(gateway, encoding):
    endpoint, seen = gateway
    assert call(endpoint, "echo", {"a": [1, 2]}, "x", encoding=encoding) == [{"a": [1, 2]}, "x"]
    headers = {name.lower(): value for name, value in seen[-1].items()}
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

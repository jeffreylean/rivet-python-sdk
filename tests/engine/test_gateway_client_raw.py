"""The Python client's `fetch`, `websocket` and `gateway_url` against a real engine."""

import asyncio
import json
import urllib.parse
import urllib.request

import pytest
from gateway import BASE_URL

from rivetkit import WebSocketClosed
from rivetkit.client import Client

HOST_SCRIPT = "client_raw_host.py"


def run(body, **options):
    """Runs `body(client)` on a client of the test engine, made with `options`, and returns its
    result."""

    async def main():
        async with Client(BASE_URL, **options) as client:
            return await body(client)

    return asyncio.run(main())


def test_fetch_sends_the_method_header_body_and_query(host, key):
    async def body(client):
        return await client.get_or_create("echo", key).fetch(
            "/hello?x=1", method="POST", headers={"x-test": "yes"}, body="payload"
        )

    response = run(body)
    assert response.status == 200, response.body
    assert response.headers["x-echo"] == "yes"
    assert response.json() == {
        "method": "POST",
        "path": "/hello",
        "query": {"x": "1"},
        "header": "yes",
        "body": "payload",
    }


def test_fetch_sends_the_handles_params_to_on_before_connect(host, key):
    async def body(client):
        handle = client.get_or_create("echo", key, params={"user": "ann"})
        response = await handle.fetch("/hello")
        return response.status, await client.get_or_create("echo", key).params_seen()

    status, seen = run(body)
    assert status == 200
    assert seen == [{"user": "ann"}]


def test_fetch_returns_an_error_status_as_a_response(host, key):
    async def body(client):
        handle = client.get_or_create("echo", key)
        return await handle.fetch("/refuse"), await handle.fetch("/fail")

    refused, failed = run(body)
    assert (refused.status, refused.json()) == (400, {"error": "refused"})
    assert failed.status == 400
    assert (failed.json()["group"], failed.json()["code"]) == ("user", "nope")


def test_websocket_echoes_and_reports_the_actors_close(host, key):
    async def body(client):
        handle = client.get_or_create("echo", key, params={"user": "bob"})
        async with await handle.websocket("/chat") as socket:
            await socket.send("hi")
            await socket.send(b"\x00\x01")
            echoed = [await socket.recv(), await socket.recv()]
            await socket.send("close")
            with pytest.raises(WebSocketClosed) as closed:
                await socket.recv()
        return echoed, closed.value, await handle.params_seen()

    echoed, closed, seen = run(body)
    assert echoed == ["hi", b"\x00\x01"]
    assert (closed.code, closed.reason) == (4000, "bye")
    assert {"user": "bob"} in seen


def with_route(url, route):
    """`url` with `route` added to its path, before its query."""
    parts = urllib.parse.urlsplit(url)
    return urllib.parse.urlunsplit(parts._replace(path=parts.path + route))


@pytest.mark.parametrize("by_id", [False, True])
def test_gateway_url_reaches_on_request_without_the_client(host, key, by_id):
    async def body(client):
        handle = client.get_or_create("echo", key)
        if by_id:
            handle = client.get_for_id("echo", await handle.resolve())
        return await handle.gateway_url()

    url = with_route(run(body), "/request/hello")
    with urllib.request.urlopen(url, timeout=60) as response:
        assert response.status == 200
        assert json.loads(response.read())["path"] == "/hello"


@pytest.mark.parametrize("by_id", [False, True])
def test_every_kind_of_call_that_skips_the_ready_wait_reaches_the_actor(host, key, by_id):
    # Rivet engine 3.1.4 accepts the flag in each place the client sends it and serves the call.
    async def body(client):
        handle = client.get_or_create("echo", key, params={"user": "ann"})
        if by_id:
            handle = client.get_for_id("echo", await handle.resolve(), params={"user": "ann"})
        response = await handle.fetch("/hello")
        async with await handle.websocket("/chat") as socket:
            await socket.send("hi")
            echoed = await socket.recv()
        async with handle.connect() as conn:
            seen = await conn.params_seen()
        return response.status, echoed, seen, await handle.action("params_seen")

    status, echoed, over_connection, over_http = run(body, skip_ready_wait=True)
    assert (status, echoed) == (200, "hi")
    assert {"user": "ann"} in over_connection
    assert {"user": "ann"} in over_http

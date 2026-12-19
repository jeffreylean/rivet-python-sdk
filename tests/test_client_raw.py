"""The client's plain HTTP and WebSocket calls, `fetch` and `websocket`, and `gateway_url`,
against the in-memory engine of `fake_engine`."""

from __future__ import annotations

import asyncio
import json
from urllib.parse import unquote

import pytest
from fake_engine import FakeEngine

from rivetkit import Response, WebSocketClosed
from rivetkit.client import ActorClientError, Client, HttpRequestError
from rivetkit.client._transport import Closed

LOCAL = "http://127.0.0.1:6420"


async def ticks(count):
    for n in range(count):
        yield f"tick {n}\n"


def echo(actor, request):
    """Answers with the request as JSON, and status 400 for path `/bad`."""
    body = {
        "method": request.method,
        "url": request.url,
        "headers": request.headers,
        "body": (request.body or b"").decode(),
    }
    if request.path.endswith("/ticks"):
        return Response(ticks(3), headers={"content-type": "text/plain"})
    status = 400 if request.path.endswith("/bad") else 200
    return Response(json=body, status=status, headers={"x-echo": "yes"})


@pytest.fixture(autouse=True)
def no_rivet_environment(monkeypatch):
    for name in ("RIVET_TOKEN", "RIVET_NAMESPACE", "RIVET_POOL"):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def engine():
    return FakeEngine(on_request={"room": echo})


def run(engine, body, endpoint=LOCAL, **options):
    """Runs `body(client)` on a client of `engine` and returns its result."""

    async def main():
        async with Client(endpoint, _transport=engine, **options) as client:
            return await body(client)

    return asyncio.run(main())


# fetch and stream


def test_fetch_sends_the_method_headers_body_and_params_and_returns_the_response(engine):
    async def body(client):
        handle = client.get_or_create("room", "k", params={"user": "ann"})
        return await handle.fetch("/hello?x=1", method="POST", headers={"X-Test": "yes"}, body="hi")

    response = run(engine, body)
    assert response.status == 200
    assert response.headers["X-Echo"] == "yes"
    sent = response.json()
    assert (sent["method"], sent["body"]) == ("POST", "hi")
    assert sent["headers"]["X-Test"] == "yes"
    assert sent["headers"]["x-rivet-conn-params"] == '{"user":"ann"}'
    assert sent["headers"]["x-rivet-token"] == "default"
    # The path's query goes before the routing query.
    assert sent["url"].startswith(f"{LOCAL}/gateway/room/request/hello?x=1&rvt-namespace=")


def test_stream_yields_the_body_as_the_actor_sends_it_and_releases_it(engine):
    async def body(client):
        handle = client.get_or_create("room", "k")
        async with handle.stream("/ticks") as response:
            assert engine.streams_open == 1
            chunks = [chunk async for chunk in response.body]
        return response, chunks

    response, chunks = run(engine, body)
    assert response.status == 200
    assert response.headers["content-type"] == "text/plain"
    assert chunks == [b"tick 0\n", b"tick 1\n", b"tick 2\n"]
    assert engine.streams_open == 0


def test_leaving_stream_early_releases_the_response(engine):
    async def body(client):
        async with client.get_or_create("room", "k").stream("/ticks") as response:
            async for _ in response.body:
                break

    run(engine, body)
    assert engine.streams_open == 0


def test_stream_returns_an_error_status_with_its_body(engine):
    async def body(client):
        async with client.get_or_create("room", "k").stream("/bad", method="PUT") as response:
            return response.status, b"".join([chunk async for chunk in response.body])

    status, content = run(engine, body)
    assert status == 400
    assert json.loads(content)["method"] == "PUT"
    assert engine.streams_open == 0


def test_fetch_returns_an_error_status_instead_of_raising(engine):
    async def body(client):
        return await client.get_or_create("room", "k").fetch("/bad")

    response = run(engine, body)
    assert response.status == 400
    assert "x-rivet-conn-params" not in response.json()["headers"]


def test_fetch_answers_404_from_an_actor_without_on_request():
    async def body(client):
        return await client.get_or_create("lobby", "k").fetch()

    response = run(FakeEngine(), body)
    assert (response.status, response.body) == (404, b"")


@pytest.mark.parametrize(
    ("path", "sent"),
    [
        ("/", "/request/"),
        ("", "/request/"),
        ("hello", "/request/hello"),
        ("/a/b?x=1&y=2", "/request/a/b?x=1&y=2"),
        ("?x=1", "/request/?x=1"),
    ],
)
def test_fetch_puts_the_path_after_request(engine, path, sent):
    async def body(client):
        actor_id = await client.get_or_create("room", "k").resolve()
        response = await client.get_for_id("room", actor_id).fetch(path)
        return actor_id, response.json()["url"]

    actor_id, url = run(engine, body)
    # A handle by ID names only its namespace.
    separator = "&" if "?" in sent else "?"
    assert url == f"{LOCAL}/gateway/{actor_id}{sent}{separator}rvt-namespace=default"


def test_fetch_on_a_closed_client_raises(engine):
    async def body(client):
        handle = client.get_or_create("room", "k")
        await client.close()
        with pytest.raises(ActorClientError):
            await handle.fetch()

    run(engine, body)


# websocket


def test_websocket_dials_the_path_with_rivets_subprotocols_then_the_callers(engine):
    async def body(client):
        handle = client.get_or_create("room", "k", params={"user": "ann"})
        async with await handle.websocket("/chat?x=1", protocols=["chat.v1"]):
            pass

    run(engine, body)
    [dial] = engine.dials
    assert dial.url.startswith("ws://127.0.0.1:6420/gateway/room/websocket/chat?x=1&rvt-")
    rivet, token, params, *theirs = dial.protocols
    assert (rivet, token, theirs) == ("rivet", "rivet_token.default", ["chat.v1"])
    assert params.startswith("rivet_conn_params.")
    assert json.loads(unquote(dial.protocol("rivet_conn_params"))) == {"user": "ann"}


def test_websocket_without_params_or_token_sends_only_rivet(engine):
    async def body(client):
        await (await client.get_or_create("room", "k").websocket()).close()

    run(engine, body, endpoint="https://example.com")
    [dial] = engine.dials
    assert dial.url.startswith("wss://example.com/gateway/room/websocket/?")
    assert dial.protocols == ["rivet"]


def test_websocket_sends_and_receives_text_and_binary(engine):
    async def body(client):
        async with await client.get_or_create("room", "k").websocket() as socket:
            await socket.send("hi")
            await socket.send(b"\x00\x01")
            return [await socket.recv(), await socket.recv()]

    assert run(engine, body) == ["hi", b"\x00\x01"]
    [socket] = engine.raw_sockets
    assert socket.closed == Closed(1000, "") and socket.closed_by_client


def test_recv_raises_the_actors_close_and_async_for_ends(engine):
    async def body(client):
        socket = await client.get_or_create("room", "k").websocket()
        await socket.send("last")
        engine.raw_sockets[0].close_from_server(4000, "bye")
        messages = [message async for message in socket]
        with pytest.raises(WebSocketClosed) as closed:
            await socket.recv()
        await socket.send("ignored")
        await socket.close()
        return messages, closed.value, (socket.close_code, socket.close_reason)

    messages, closed, close = run(engine, body)
    assert messages == ["last"]
    assert (closed.code, closed.reason) == (4000, "bye")
    assert close == (4000, "bye")
    # The actor closed first, so the client sends nothing more.
    assert engine.raw_sockets[0].received == ["last"]
    assert not engine.raw_sockets[0].closed_by_client


def test_close_sends_its_code_and_reason_once(engine):
    async def body(client):
        socket = await client.get_or_create("room", "k").websocket()
        await socket.close(4001, "done")
        await socket.close(4002, "again")
        with pytest.raises(WebSocketClosed) as closed:
            await socket.recv()
        return closed.value

    closed = run(engine, body)
    assert (closed.code, closed.reason) == (4001, "done")
    assert engine.raw_sockets[0].closed == Closed(4001, "done")


def test_websocket_that_does_not_open_raises_http_request_error(engine):
    engine.unreachable = True

    async def body(client):
        with pytest.raises(HttpRequestError):
            await client.get_or_create("room", "k").websocket()

    run(engine, body)


def test_every_call_by_id_reaches_the_actor_in_the_clients_namespace(engine):
    # With an admin token, the gateway resolves an ID in `default` unless the request names
    # its namespace, as `rvt-namespace` or, for a WebSocket, a subprotocol.
    async def body(client):
        handle = await client.create("room", "k")
        response = await handle.fetch("/")
        async with await handle.websocket() as socket:
            await socket.send("hi")
            echoed = await socket.recv()
        return await handle.resolve(), response.status, echoed

    actor_id, status, echoed = run(engine, body, namespace="prod")
    assert (status, echoed) == (200, "hi")
    assert engine.actors[actor_id].namespace == "prod"
    [raw] = engine.raw_sockets
    assert raw.actor is engine.actors[actor_id]


# gateway_url


def test_gateway_url_by_key_carries_the_routing_and_the_token(engine):
    async def body(client):
        return await client.get_or_create("room", ["a", "b"]).gateway_url()

    assert run(engine, body) == (
        f"{LOCAL}/gateway/room?rvt-namespace=default&rvt-method=getOrCreate"
        "&rvt-pool=default&rvt-key=a%2Cb&rvt-token=default"
    )


def test_gateway_url_by_id_puts_the_token_in_the_path(engine):
    async def body(client):
        return await client.get_for_id("room", "actor 1").gateway_url()

    url = run(engine, body, token="se/cret", namespace="team")
    assert url == f"{LOCAL}/gateway/actor%201@se%2Fcret?rvt-namespace=team"


def test_gateway_url_without_a_token_has_none(engine):
    async def body(client):
        return [
            await client.get("room", "k").gateway_url(),
            await client.get_for_id("room", "a1").gateway_url(),
        ]

    by_key, by_id = run(engine, body, endpoint="https://example.com")
    assert "rvt-token" not in by_key
    assert by_id == "https://example.com/gateway/a1?rvt-namespace=default"

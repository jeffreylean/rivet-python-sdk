"""Connections: actions and events over a WebSocket, the lifecycle callbacks, reconnection and
`close`, against the in-memory engine of `fake_engine`."""

from __future__ import annotations

import asyncio
import logging

import pytest
from fake_engine import NO_REPLY, FakeEngine
from fakes import until

from rivetkit import RivetError, UserError
from rivetkit.client import (
    ActorClientError,
    ActorConnDisposed,
    Client,
    ConnectionStatus,
    HttpRequestError,
)
from rivetkit.client import _connection

LOCAL = "http://127.0.0.1:6420"
ENCODINGS = ["cbor", "json"]
CONNECTED = ConnectionStatus.CONNECTED


def whoami(actor):
    return {"id": actor.actor_id, "params": actor.params}


def refuse(actor, amount):
    raise UserError("amount must be positive", code="bad_amount", metadata={"amount": amount})


ACTIONS = {
    "room": {
        "whoami": whoami,
        "refuse": refuse,
        "overload": lambda actor: (_ for _ in ()).throw(
            RivetError("actor", "overloaded", "The actor is at capacity.")
        ),
        "echo": lambda actor, *args: list(args),
        "hang": lambda actor: NO_REPLY,
    }
}


def closed_room(actor, params):
    if isinstance(params, dict) and params.get("reject"):
        raise UserError("this room is closed", code="room_closed", metadata=params)


@pytest.fixture(autouse=True)
def fast_retries(monkeypatch):
    # The backoff starts at 1 s; tests wait milliseconds instead.
    monkeypatch.setattr(_connection, "_RETRY_FIRST", 0.01)
    monkeypatch.setattr(_connection, "_RETRY_MAX", 0.04)


@pytest.fixture
def engine():
    return FakeEngine(ACTIONS, on_before_connect={"room": closed_room})


def run(engine, body, **options):
    """Runs `body(client)` on a client of `engine` and returns its result."""

    async def main():
        async with Client(LOCAL, _transport=engine, **options) as client:
            return await body(client)

    return asyncio.run(main())


def record(conn):
    """The lifecycle callbacks of `conn`, in order."""
    seen = []
    conn.on_open(lambda: seen.append("open"))
    conn.on_close(lambda: seen.append("close"))
    conn.on_error(lambda error: seen.append(error))
    conn.on_status_change(lambda status: seen.append(status))
    return seen


# Actions


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_an_action_over_a_connection_returns_its_output(engine, encoding):
    async def body(client):
        async with client.get_or_create("room", "k", params={"user": "ann"}).connect() as conn:
            return await conn.whoami(), await conn.action("echo", {"a": [1, 2]}, None)

    me, echoed = run(engine, body, encoding=encoding)
    assert me["params"] == {"user": "ann"}
    assert echoed == [{"a": [1, 2]}, None]


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_an_action_error_raises_with_its_fields(engine, encoding):
    async def body(client):
        async with client.get_or_create("room", "k").connect() as conn:
            with pytest.raises(UserError) as user:
                await conn.refuse(-3)
            with pytest.raises(RivetError) as other:
                await conn.overload()
            return user.value, other.value

    user, other = run(engine, body, encoding=encoding)
    assert (user.code, user.message, user.metadata) == (
        "bad_amount",
        "amount must be positive",
        {"amount": -3},
    )
    assert not isinstance(other, UserError)
    assert (other.group, other.code) == ("actor", "overloaded")


def test_concurrent_actions_each_get_their_own_answer(engine):
    async def body(client):
        async with client.get_or_create("room", "k").connect() as conn:
            return await asyncio.gather(*(conn.echo(n) for n in range(10)))

    assert run(engine, body) == [[n] for n in range(10)]


def test_the_connection_carries_token_encoding_and_params(engine):
    async def body(client):
        async with client.get_or_create("room", "k", params={"user": "ann"}).connect() as conn:
            await conn.whoami()

    run(engine, body, encoding="json", headers={"x-team": "blue"})
    (dial,) = engine.dials
    assert dial.url.startswith("ws://127.0.0.1:6420/gateway/room/connect?")
    assert dial.protocols[0] == "rivet"
    assert dial.protocol("rivet_encoding") == "json"
    assert dial.protocol("rivet_token") == "default"
    assert dial.headers == {"x-team": "blue"}


def test_a_connection_by_id_reaches_that_actor(engine):
    async def body(client):
        actor_id = await client.get_or_create("room", "k").resolve()
        async with client.get_for_id("room", actor_id).connect() as conn:
            return actor_id, await conn.whoami()

    actor_id, me = run(engine, body)
    assert me["id"] == actor_id


def test_a_connection_by_id_reaches_the_actor_in_the_clients_namespace(engine):
    # With an admin token, the gateway resolves an ID in `default` unless the WebSocket names
    # its namespace.
    async def body(client):
        handle = await client.create("room", "k")
        async with handle.connect() as conn:
            return await handle.resolve(), await conn.whoami(), await handle.whoami()

    actor_id, over_connection, over_http = run(engine, body, namespace="prod")
    assert over_connection["id"] == over_http["id"] == actor_id


def test_an_action_waits_while_the_connection_opens(engine):
    async def body(client):
        engine.unreachable = True
        conn = client.get_or_create("room", "k").connect()
        pending = asyncio.ensure_future(conn.echo("queued"))
        await until(lambda: len(engine.dials) >= 2)
        assert not pending.done()
        engine.unreachable = False
        return await pending

    assert run(engine, body) == ["queued"]


def test_a_cancelled_action_that_was_never_sent_never_reaches_the_actor(engine):
    async def body(client):
        engine.unreachable = True
        conn = client.get_or_create("room", "k").connect()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(conn.echo("abandoned"), 0.02)
        engine.unreachable = False
        assert await conn.echo("kept") == ["kept"]

    run(engine, body)
    assert [socket.sent_actions() for socket in engine.sockets] == [["echo"]]


def test_arguments_outside_the_value_model_raise_type_error(engine):
    async def body(client):
        async with client.get_or_create("room", "k").connect() as conn:
            with pytest.raises(TypeError):
                await conn.echo({object()})
            return await conn.echo(1)

    assert run(engine, body) == [1]


# Events


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_on_receives_events_with_their_arguments_until_turned_off(engine, encoding):
    async def body(client):
        got = []
        async with client.get_or_create("room", "k").connect() as conn:
            off = conn.on("message", lambda name, text: got.append((name, text)))
            await until(lambda: engine.open_sockets() and engine.open_sockets()[0].subscriptions)
            (socket,) = engine.open_sockets()
            engine.broadcast(socket.actor_id, "message", "ann", "hi")
            engine.broadcast(socket.actor_id, "other", "ignored")
            await until(lambda: got)
            off()
            await until(lambda: not socket.subscriptions)
            engine.broadcast(socket.actor_id, "message", "bob", "gone")
            await conn.whoami()
        return got

    assert run(engine, body, encoding=encoding) == [("ann", "hi")]


def test_once_fires_for_one_event(engine):
    async def body(client):
        got = []
        async with client.get_or_create("room", "k").connect() as conn:
            conn.once("message", lambda text: got.append(text))
            await until(lambda: engine.open_sockets() and engine.open_sockets()[0].subscriptions)
            (socket,) = engine.open_sockets()
            engine.broadcast(socket.actor_id, "message", "first")
            engine.broadcast(socket.actor_id, "message", "second")
            await until(lambda: got)
            await until(lambda: not socket.subscriptions)
            await conn.whoami()
        return got

    assert run(engine, body) == ["first"]


def test_two_listeners_of_one_event_both_receive_it_and_leave_separately(engine):
    async def body(client):
        got = []
        async with client.get_or_create("room", "k").connect() as conn:
            off_a = conn.on("message", lambda text: got.append(("a", text)))
            conn.on("message", lambda text: got.append(("b", text)))
            await until(lambda: conn.status is CONNECTED)
            (socket,) = engine.open_sockets()
            await until(lambda: socket.subscriptions)
            off_a()
            off_a()
            engine.broadcast(socket.actor_id, "message", "hi")
            await until(lambda: got)
            await conn.whoami()
            return got, socket.subscriptions

    got, subscriptions = run(engine, body)
    assert got == [("b", "hi")]
    assert subscriptions == {"message"}


def test_a_callback_may_be_a_coroutine_function(engine):
    async def body(client):
        got = []

        async def on_message(text):
            await asyncio.sleep(0)
            got.append(text)

        async with client.get_or_create("room", "k").connect() as conn:
            conn.on("message", on_message)
            await until(lambda: engine.open_sockets() and engine.open_sockets()[0].subscriptions)
            engine.broadcast(engine.open_sockets()[0].actor_id, "message", "hi")
            await until(lambda: got)
        return got

    assert run(engine, body) == ["hi"]


def test_a_callback_that_raises_is_logged_and_the_connection_goes_on(engine, caplog):
    async def body(client):
        got = []
        async with client.get_or_create("room", "k").connect() as conn:
            conn.on("message", lambda text: 1 / 0)
            conn.on("message", lambda text: got.append(text))
            await until(lambda: engine.open_sockets() and engine.open_sockets()[0].subscriptions)
            engine.broadcast(engine.open_sockets()[0].actor_id, "message", "hi")
            await until(lambda: got)
            return got, await conn.echo(1)

    with caplog.at_level(logging.ERROR, logger="rivetkit.client"):
        assert run(engine, body) == (["hi"], [1])
    assert "ZeroDivisionError" in caplog.text


# Lifecycle and reconnection


def test_the_lifecycle_callbacks_follow_the_connection(engine):
    async def body(client):
        conn = client.get_or_create("room", "k").connect()
        seen = record(conn)
        assert conn.status is ConnectionStatus.IDLE
        await until(lambda: conn.status is CONNECTED)
        await conn.close()
        return seen, conn.status

    seen, status = run(engine, body)
    assert seen == [
        ConnectionStatus.CONNECTING,
        CONNECTED,
        "open",
        ConnectionStatus.DISCONNECTED,
        "close",
    ]
    assert status is ConnectionStatus.DISCONNECTED


def test_a_dropped_connection_reopens_and_its_subscriptions_still_deliver(engine):
    async def body(client):
        got = []
        conn = client.get_or_create("room", "k").connect()
        conn.on("message", lambda text: got.append(text))
        seen = record(conn)
        await until(lambda: engine.open_sockets() and engine.open_sockets()[0].subscriptions)
        actor_id = engine.open_sockets()[0].actor_id
        engine.drop(actor_id)
        await until(lambda: len(engine.sockets) == 2 and engine.open_sockets())
        await until(lambda: engine.open_sockets()[0].subscriptions == {"message"})
        engine.broadcast(actor_id, "message", "after")
        await until(lambda: got)
        await conn.close()
        return got, seen

    got, seen = run(engine, body)
    assert got == ["after"]
    assert seen == [
        ConnectionStatus.CONNECTING,
        CONNECTED,
        "open",
        ConnectionStatus.DISCONNECTED,
        "close",
        ConnectionStatus.CONNECTING,
        CONNECTED,
        "open",
        ConnectionStatus.DISCONNECTED,
        "close",
    ]


@pytest.mark.parametrize(
    ("reason", "error_type", "message"),
    [
        ("", ActorClientError, "Connection closed (code: 1000, reason: )"),
        (
            "guard.service_unavailable#r1",
            RivetError,
            "Connection closed: guard.service_unavailable#r1",
        ),
    ],
)
def test_an_action_sent_before_the_connection_drops_fails(engine, reason, error_type, message):
    async def body(client):
        conn = client.get_or_create("room", "k").connect()
        hanging = asyncio.ensure_future(conn.hang())
        await until(lambda: engine.open_sockets() and engine.open_sockets()[0].received)
        engine.drop(engine.open_sockets()[0].actor_id, 1000, reason)
        with pytest.raises(error_type) as caught:
            await hanging
        after = await conn.echo("after")
        await conn.close()
        return caught.value, after

    error, after = run(engine, body)
    assert str(error) == message
    assert after == ["after"]


def test_an_action_queued_while_the_connection_is_down_is_sent_when_it_reopens(engine):
    async def body(client):
        conn = client.get_or_create("room", "k").connect()
        await until(lambda: conn.status is CONNECTED)
        engine.unreachable = True
        engine.drop(engine.open_sockets()[0].actor_id)
        await until(lambda: len(engine.dials) >= 3)
        queued = asyncio.ensure_future(conn.echo("queued"))
        await asyncio.sleep(0.01)
        engine.unreachable = False
        result = await queued
        await conn.close()
        return result

    assert run(engine, body) == ["queued"]


def test_a_failed_open_reports_its_error_and_is_retried(engine):
    async def body(client):
        engine.unreachable = True
        conn = client.get_or_create("room", "k").connect()
        errors = []
        conn.on_error(errors.append)
        await until(lambda: len(errors) >= 2)
        engine.unreachable = False
        await until(lambda: conn.status is CONNECTED)
        await conn.close()
        return errors

    errors = run(engine, body)
    assert all(isinstance(error, HttpRequestError) for error in errors)


def test_a_connection_on_before_connect_rejects_reports_that_error(engine):
    async def body(client):
        conn = client.get_or_create("room", "k", params={"reject": True}).connect()
        errors = []
        conn.on_error(errors.append)
        await until(lambda: errors)
        await conn.close()
        return errors[0], conn

    error, conn = run(engine, body)
    assert isinstance(error, UserError)
    assert (error.code, error.message, error.metadata) == (
        "room_closed",
        "this room is closed",
        {"reject": True},
    )


# Ending the connection


def test_close_closes_the_socket_fails_pending_actions_and_stops(engine):
    async def body(client):
        conn = client.get_or_create("room", "k").connect()
        hanging = asyncio.ensure_future(conn.hang())
        await until(lambda: engine.open_sockets() and engine.open_sockets()[0].received)
        await conn.close()
        with pytest.raises(ActorConnDisposed):
            await hanging
        with pytest.raises(ActorConnDisposed):
            await conn.echo(1)
        await asyncio.sleep(0.05)
        return conn.status

    assert run(engine, body) is ConnectionStatus.DISCONNECTED
    (socket,) = engine.sockets
    assert socket.closed_by_client
    assert len(engine.dials) == 1


def test_closing_the_client_disconnects_its_connections(engine):
    async def body(client):
        conn = client.get_or_create("room", "k").connect()
        await until(lambda: conn.status is CONNECTED)
        return conn

    conn = run(engine, body)
    assert conn.status is ConnectionStatus.DISCONNECTED
    assert all(socket.closed_by_client for socket in engine.sockets)


def test_a_destroyed_actor_stops_the_connection_for_good(engine):
    async def body(client):
        conn = client.get_or_create("room", "k").connect()
        seen = record(conn)
        hanging = asyncio.ensure_future(conn.hang())
        await until(lambda: engine.open_sockets() and engine.open_sockets()[0].received)
        engine.destroy(engine.open_sockets()[0].actor_id)
        with pytest.raises(RivetError) as pending:
            await hanging
        with pytest.raises(RivetError) as later:
            await conn.echo(1)
        await asyncio.sleep(0.05)
        return conn.status, list(seen), pending.value, later.value

    status, seen, pending, later = run(engine, body)
    assert status is ConnectionStatus.IDLE
    assert len(engine.dials) == 1
    assert (pending.group, pending.code) == (later.group, later.code) == ("actor", "destroyed")
    error = seen[-1]
    assert isinstance(error, RivetError) and error.code == "destroyed"
    assert seen[-2] is ConnectionStatus.IDLE


@pytest.mark.parametrize(
    ("reason", "stops"),
    [
        ("auth.invalid_token#r", True),
        ("auth.token_expired#r", True),
        ("auth.insufficient_permissions#r", True),
        ("auth.forbidden#r", False),
        ("kicked", False),
    ],
)
def test_a_refused_token_stops_the_connection(engine, reason, stops):
    async def body(client):
        conn = client.get_or_create("room", "k").connect()
        await until(lambda: conn.status is CONNECTED)
        engine.drop(engine.open_sockets()[0].actor_id, 1008, reason)
        await asyncio.sleep(0.05)
        status = conn.status
        await conn.close()
        return status

    status = run(engine, body)
    assert (status is ConnectionStatus.IDLE) is stops


def test_not_found_stops_a_connection_by_id_or_get_but_not_get_or_create(engine):
    async def body(client):
        by_id = client.get_for_id("room", "missing").connect()
        by_key = client.get("room", "missing").connect()
        created = client.get_or_create("room", "new").connect()
        await until(lambda: by_id.status is ConnectionStatus.IDLE)
        await until(lambda: by_key.status is ConnectionStatus.IDLE)
        await until(lambda: created.status is CONNECTED)
        with pytest.raises(RivetError) as caught:
            await by_key.echo(1)
        return caught.value

    error = run(engine, body)
    assert (error.group, error.code) == ("actor", "not_found")

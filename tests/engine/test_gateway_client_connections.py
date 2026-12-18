"""The Python client's connections against a real engine."""

import asyncio
import inspect

import pytest
from gateway import BASE_URL

from rivetkit import RivetError, UserError
from rivetkit.client import Client, ConnectionStatus

HOST_SCRIPT = "client_connections_host.py"
CONNECTED = ConnectionStatus.CONNECTED


def run(body, encoding="cbor"):
    """Runs `body(client)` on a client of the test engine and returns its result."""

    async def main():
        async with Client(BASE_URL, encoding=encoding) as client:
            return await body(client)

    return asyncio.run(main())


async def until(check, timeout=30):
    """Waits until `check()`, or the coroutine it returns, gives a truthy value, and returns
    that value."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not (result := await _value(check())):
        if loop.time() > deadline:
            raise AssertionError(f"no truthy result within {timeout} s; the last was {result!r}")
        await asyncio.sleep(0.1)
    return result


async def received(queue, timeout=30):
    return await asyncio.wait_for(queue.get(), timeout)


@pytest.mark.parametrize("encoding", ["cbor", "json"])
def test_on_receives_a_broadcast_until_turned_off(host, key, encoding):
    async def body(client):
        room = client.get_or_create("room", key)
        async with room.connect() as conn:
            events = asyncio.Queue()
            off = conn.on("message", lambda *args: events.put_nowait(args))
            # An action over the connection runs after the subscription it follows.
            await conn.say("ann", "hi", {"n": 1})
            first = await received(events)
            off()
            await conn.say("bob", "gone")
            await room.say("bob", "gone")
            await asyncio.sleep(1)
            return first, events.empty()

    first, nothing_more = run(body, encoding)
    assert first == ("ann", "hi", {"n": 1})
    assert nothing_more


def test_once_fires_for_one_broadcast(host, key):
    async def body(client):
        async with client.get_or_create("room", key).connect() as conn:
            events = asyncio.Queue()
            conn.once("message", events.put_nowait)
            await conn.say("first")
            await conn.say("second")
            first = await received(events)
            await asyncio.sleep(1)
            return first, events.empty()

    assert run(body) == ("first", True)


@pytest.mark.parametrize("encoding", ["cbor", "json"])
def test_an_action_over_a_connection_returns_and_its_error_raises(host, key, encoding):
    async def body(client):
        async with client.get_or_create("room", key).connect() as conn:
            conn_id = await conn.whoami()
            with pytest.raises(UserError) as caught:
                await conn.refuse(-3)
            return conn_id, await conn.conn_ids(), caught.value

    conn_id, conn_ids, error = run(body, encoding)
    assert conn_ids == [conn_id]
    assert (error.code, error.message, error.metadata) == (
        "bad_amount",
        "amount must be positive",
        {"amount": -3},
    )


def test_a_connection_on_before_connect_rejects_reports_that_error(host, key):
    async def body(client):
        conn = client.get_or_create("room", key, params={"reject": True}).connect()
        errors = asyncio.Queue()
        conn.on_error(errors.put_nowait)
        error = await received(errors)
        await conn.disconnect()
        return error

    error = run(body)
    assert isinstance(error, UserError)
    assert error.code == "room_closed"
    assert error.metadata == {"reject": True}


def test_after_the_actor_sleeps_the_connection_comes_back_and_still_delivers(host, key):
    async def body(client):
        room = client.get_or_create("room", key)
        async with room.connect() as conn:
            statuses = []
            conn.on_status_change(statuses.append)
            events = asyncio.Queue()
            conn.on("message", events.put_nowait)
            first_id = await conn.whoami()
            await room.request_sleep()
            await until(lambda: room.disconnected(first_id))
            # Connected after a disconnect is the next socket, whose subscriptions go first.
            await until(
                lambda: ConnectionStatus.DISCONNECTED in statuses and conn.status is CONNECTED
            )
            second_id = await conn.whoami()
            await room.say("after sleep")
            # A copy, because leaving the block disconnects and adds one more status.
            return first_id, second_id, list(statuses), await received(events)

    first_id, second_id, statuses, event = run(body)
    assert second_id != first_id
    assert statuses[-2:] == [ConnectionStatus.CONNECTING, CONNECTED]
    assert ConnectionStatus.DISCONNECTED in statuses
    assert event == "after sleep"


def test_disconnect_ends_the_connection_and_nothing_reconnects(host, key):
    async def body(client):
        room = client.get_or_create("room", key)
        async with room.connect() as observer:
            observer_id = await observer.whoami()
            conn = room.connect()
            conn_id = await conn.whoami()
            await conn.disconnect()
            await until(lambda: room.disconnected(conn_id))
            await asyncio.sleep(2)
            return observer_id, await observer.conn_ids(), conn.status

    observer_id, conn_ids, status = run(body)
    assert conn_ids == [observer_id]
    assert status is ConnectionStatus.DISCONNECTED


def test_a_connection_to_a_destroyed_actor_stops_reconnecting(host, key):
    async def body(client):
        room = client.get_or_create("room", key)
        conn = room.connect()
        errors = asyncio.Queue()
        conn.on_error(errors.put_nowait)
        await conn.whoami()
        await room.request_destroy()
        error = await received(errors)
        await asyncio.sleep(2)
        with pytest.raises(RivetError) as later:
            await conn.whoami()
        return error, conn.status, later.value

    error, status, later = run(body)
    assert (error.group, error.code) == ("actor", "destroyed")
    assert status is ConnectionStatus.IDLE
    assert (later.group, later.code) == ("actor", "destroyed")


async def _value(result):
    return await result if inspect.isawaitable(result) else result

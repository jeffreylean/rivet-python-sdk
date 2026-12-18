"""`can_hibernate_websocket` against a real engine.

Rivet engine 3.1.4 keeps no WebSocket open when its actor stops: it closes each one with code
1012 and reason `actor.stopped`, and starts an actor with no socket to restore. So the first
two tests pin what the option does on that engine, and the last two, of sockets that stay open,
are expected to fail on it. Once an engine keeps the sockets open, the second test fails:
update it, drop the `xfail` marks and correct README.md.

Core keeps an actor with an open connection awake, so each test puts the actor to sleep with
`ctx.sleep()`.
"""

import asyncio
import json
import time

import pytest
from connection import RawSocket
from gateway import BASE_URL, call, eventually
from websockets.exceptions import ConnectionClosed

from rivetkit.client import Client, ConnectionStatus

HOST_SCRIPT = "hibernation_host.py"
STOPPED = 4
"""Seconds to wait for the actor to finish going to sleep."""
ENGINE_CLOSES = "Rivet engine 3.1.4 closes every WebSocket when its actor stops"


def events(key):
    status, body = call("sleeper", "events", key)
    assert status == 200, body
    return body["output"]


def lifecycle(rows):
    return [kind for kind, _ in rows if kind in ("wake", "sleep")]


def test_the_option_makes_websocket_connections_hibernatable(host, key):
    with RawSocket("sleeper", key) as socket:
        socket.send("hello")
        assert json.loads(socket.recv())["hibernatable"] is True
    # One HTTP action call is a connection with no socket to keep open.
    assert call("sleeper", "hibernatable", key) == (200, {"output": False})

    async def main():
        async with Client(BASE_URL) as client:
            async with client.get_or_create("sleeper", key).connect() as conn:
                return await conn.hibernatable()

    assert asyncio.run(main()) is True


def test_engine_3_1_4_closes_a_hibernatable_socket_at_sleep(host, key):
    with RawSocket("sleeper", key) as socket:
        socket.send("before")
        conn = json.loads(socket.recv())["conn"]
        assert call("sleeper", "request_sleep", key) == (200, {"output": None})
        assert socket.closed() == (1012, "actor.stopped")

    # Reading the events wakes the actor. The runtime did not disconnect the connection at
    # sleep, so core restores it, finds its socket gone and disconnects it now.
    def woken():
        rows = events(key)
        return rows if ["on_disconnect", conn] in rows else None

    rows = eventually(woken)
    assert lifecycle(rows)[:3] == ["wake", "sleep", "wake"]
    assert rows.index(["on_disconnect", conn]) > rows.index(["sleep", None])
    assert [json.loads(value) for kind, value in rows if kind == "on_websocket"] == [
        [conn, False]
    ]


@pytest.mark.xfail(strict=True, raises=ConnectionClosed, reason=ENGINE_CLOSES)
def test_a_plain_websocket_stays_open_across_sleep_and_its_handler_runs_again(host, key):
    with RawSocket("sleeper", key) as socket:
        socket.send("before")
        before = json.loads(socket.recv())
        conn = before["conn"]
        assert before["restored"] is False

        assert call("sleeper", "request_sleep", key) == (200, {"output": None})
        time.sleep(STOPPED)
        # The message wakes the actor, and the restored handler answers it.
        socket.send("after")
        after = json.loads(socket.recv(timeout=60))
        rows = events(key)

    assert (after["echo"], after["conn"], after["restored"]) == ("after", conn, True)
    assert conn in after["conns"]
    assert lifecycle(rows)[:3] == ["wake", "sleep", "wake"]
    assert [json.loads(value) for kind, value in rows if kind == "on_websocket"] == [
        [conn, False],
        [conn, True],
    ]
    assert [value for kind, value in rows if kind == "on_connect"].count(conn) == 1
    assert conn not in [value for kind, value in rows if kind == "on_disconnect"]


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=ENGINE_CLOSES)
def test_a_client_connection_stays_connected_across_sleep(host, key):
    async def main():
        async with Client(BASE_URL) as client:
            handle = client.get_or_create("sleeper", key)
            async with handle.connect() as conn:
                statuses = []
                conn.on_status_change(statuses.append)
                first = await conn.whoami()
                await handle.request_sleep()
                await asyncio.sleep(STOPPED)
                second = await asyncio.wait_for(conn.whoami(), 60)
                return first, second, statuses, conn.status, await handle.events()

    first, second, statuses, status, rows = asyncio.run(main())
    assert first == second
    assert status is ConnectionStatus.CONNECTED
    assert ConnectionStatus.DISCONNECTED not in statuses
    assert lifecycle(rows)[:3] == ["wake", "sleep", "wake"]
    assert [value for kind, value in rows if kind == "on_connect"].count(first) == 1

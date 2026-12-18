"""Hibernating WebSockets against a real engine: sockets and client connections that stay open
while the actor sleeps.

Core keeps an actor with an open connection awake, so each test puts the actor to sleep with
`ctx.sleep()` and waits for it to stop before the next message wakes it.
"""

import asyncio
import json
import time

from connection import RawSocket
from gateway import BASE_URL, call

from rivetkit.client import Client, ConnectionStatus

HOST_SCRIPT = "hibernation_host.py"
STOPPED = 4
"""Seconds to wait for the actor to finish going to sleep."""


def events(key):
    status, body = call("sleeper", "events", key)
    assert status == 200, body
    return body["output"]


def lifecycle(rows):
    return [kind for kind, _ in rows if kind in ("wake", "sleep")]


def test_a_plain_websocket_stays_open_across_sleep_and_its_handler_runs_again(host, key):
    with RawSocket("sleeper", key) as socket:
        socket.send("before")
        before = json.loads(socket.recv())
        conn = before["conn"]
        assert (before["restored"], before["hibernatable"]) == (False, True)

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

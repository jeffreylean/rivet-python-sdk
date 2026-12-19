"""Plain WebSockets: `on_websocket`, its socket, its connection and the work it holds the actor
awake for, driven through the fakes."""

from __future__ import annotations

import asyncio
import logging

import pytest
from fakes import (
    FakeConn,
    FakeDisconnectEvent,
    FakeStart,
    FakeWebSocketEvent,
    running,
    until,
)

from rivetkit import Actor, RivetError, UserError, WebSocketClosed


async def open_socket(start, url="/websocket", headers=None, *, conn=None):
    """Opens a plain WebSocket to the actor `start` runs, or reopens the socket of `conn`, and
    waits until it is answered."""
    event = start.events.push(FakeWebSocketEvent(start, url, headers, conn=conn))
    await event.answered()
    return event


def test_an_actor_without_on_websocket_fails_the_open():
    async def main():
        async with running(Actor) as start:
            return await open_socket(start)

    kind, exc = asyncio.run(main()).outcome
    assert kind == "fail"
    assert (exc.group, exc.code) == ("actor", "not_configured")
    assert exc.message == "Actor capability 'websocket handler' is not configured."


class Echo(Actor):
    async def on_websocket(self, websocket):
        async for message in websocket:
            await websocket.send(message)


def test_on_websocket_echoes_text_and_binary_until_the_client_closes():
    async def main():
        async with running(Echo) as start:
            event = await open_socket(start)
            event.socket.client_send("hi")
            event.socket.client_send(b"\x00\x01")
            await until(lambda: len(event.socket.sent) == 2)
            await event.client_close(4001, "done")
        return event

    event = asyncio.run(main())
    assert event.outcome == ("done", None)
    assert event.socket.sent == ["hi", b"\x00\x01"]
    # The client closed first, so the actor sends no close of its own.
    assert event.socket.closes == []


def test_the_socket_has_the_request_after_websocket_and_its_connection():
    seen = []

    class Looker(Actor):
        def on_websocket(self, websocket):
            request = websocket.request
            seen.append((request.path, dict(request.query), request.headers["X-In"]))
            seen.append((request.signal, websocket.restored))
            seen.append((self.ctx.conn.id, sorted(self.ctx.conns)))

    async def main():
        async with running(Looker) as start:
            event = await open_socket(start, "/websocket/room/1?x=2", {"x-in": "in"})
            await until(lambda: event.socket.closes)
        return event

    event = asyncio.run(main())
    assert seen == [
        ("/room/1", {"x": "2"}, "in"),
        (None, False),
        (event.conn.id, [event.conn.id]),
    ]


@pytest.mark.parametrize(
    ("url", "path", "query"),
    [
        ("/websocket", "/", {}),
        ("/websocket/", "/", {}),
        ("/websocket?x=1", "/", {"x": "1"}),
        ("/websocket/a/b?x=1", "/a/b", {"x": "1"}),
        ("/websocketish", "/websocketish", {}),
    ],
)
def test_the_request_path_drops_only_a_whole_websocket_segment(url, path, query):
    seen = []

    class Looker(Actor):
        def on_websocket(self, websocket):
            seen.append((websocket.request.path, dict(websocket.request.query)))

    async def main():
        async with running(Looker) as start:
            event = await open_socket(start, url)
            await until(lambda: event.socket.closes)

    asyncio.run(main())
    assert seen == [(path, query)]


@pytest.mark.parametrize("sync", [True, False])
def test_a_handler_that_returns_closes_the_socket_with_1000(sync):
    class Brief(Actor):
        pass

    if sync:
        Brief.on_websocket = lambda self, websocket: None
    else:

        async def on_websocket(self, websocket):
            await websocket.send("bye")

        Brief.on_websocket = on_websocket

    async def main():
        async with running(Brief) as start:
            event = await open_socket(start)
            await until(lambda: event.socket.closes)
        return event

    assert asyncio.run(main()).socket.closes == [(1000, "")]


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (ValueError("boom"), "core.internal_error"),
        (UserError("no", code="denied"), "user.denied"),
        (RivetError("chat", "full", "full"), "chat.full"),
    ],
)
def test_a_handler_that_raises_is_logged_and_closes_the_socket_with_1011(error, reason, caplog):
    class Broken(Actor):
        async def on_websocket(self, websocket):
            raise error

    async def main():
        async with running(Broken) as start:
            event = await open_socket(start)
            await until(lambda: event.socket.closes)
        return event

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        event = asyncio.run(main())
    assert event.socket.closes == [(1011, reason)]
    assert [record.exc_info[1] for record in caplog.records] == [error]


def test_close_sends_its_code_once_and_ends_the_socket():
    seen = []

    class Closer(Actor):
        async def on_websocket(self, websocket):
            await websocket.close(4000, "bye")
            await websocket.close(4001, "again")
            with pytest.raises(WebSocketClosed):
                await websocket.send("refused")
            seen.append((websocket.close_code, websocket.close_reason))
            with pytest.raises(WebSocketClosed) as raised:
                await websocket.recv()
            seen.append((raised.value.code, raised.value.reason))
            seen.append([message async for message in websocket])

    async def main():
        async with running(Closer) as start:
            event = await open_socket(start)
            await until(lambda: len(seen) == 3)
        return event

    event = asyncio.run(main())
    assert event.socket.closes == [(4000, "bye")]
    assert event.socket.sent == []
    assert seen == [(4000, "bye"), (4000, "bye"), []]


def test_recv_raises_the_clients_close_every_time_after_the_messages_before_it():
    seen = []

    class Reader(Actor):
        async def on_websocket(self, websocket):
            seen.append(await websocket.recv())
            for _ in range(2):
                try:
                    await websocket.recv()
                except WebSocketClosed as exc:
                    seen.append((exc.code, exc.reason))
            seen.append((websocket.close_code, websocket.close_reason))

    async def main():
        async with running(Reader) as start:
            event = await open_socket(start)
            event.socket.client_send("last")
            await event.client_close(4001, "gone")
            await until(lambda: len(seen) == 4)

    asyncio.run(main())
    assert seen == ["last", (4001, "gone"), (4001, "gone"), (4001, "gone")]


def test_send_takes_only_str_or_bytes():
    errors = []

    class Sender(Actor):
        async def on_websocket(self, websocket):
            try:
                await websocket.send(1)
            except TypeError as exc:
                errors.append(exc)

    async def main():
        async with running(Sender) as start:
            event = await open_socket(start)
            await until(lambda: event.socket.closes)

    asyncio.run(main())
    assert len(errors) == 1


@pytest.mark.parametrize("reason", [None, "actor.destroyed"])
def test_a_disconnect_closes_the_socket_before_on_disconnect_runs(reason):
    seen = []

    class Watched(Actor):
        async def on_websocket(self, websocket):
            try:
                await websocket.recv()
            except WebSocketClosed as exc:
                seen.append(("closed", exc.code, exc.reason))

        def on_disconnect(self, conn):
            seen.append(("on_disconnect", conn.id))

    async def main():
        async with running(Watched) as start:
            event = await open_socket(start)
            await asyncio.sleep(0.01)
            del start.ctx.connections[event.conn.id]
            disconnect = start.events.push(
                FakeDisconnectEvent(event.conn, at_shutdown=True, reason=reason)
            )
            await disconnect.answered()
            await until(lambda: len(seen) == 2)
        return event

    event = asyncio.run(main())
    assert event.socket.closes == [(1000, reason or "")]
    assert sorted(seen) == [("closed", 1000, reason or ""), ("on_disconnect", event.conn.id)]


def test_the_handler_holds_the_actor_awake_from_each_recv_until_the_next():
    start = FakeStart()
    held = []

    def busy():
        return sum(region.releases == 0 for region in start.ctx.regions)

    class Worker(Actor):
        async def on_websocket(self, websocket):
            held.append(busy())
            async for _ in websocket:
                held.append(busy())
            held.append(busy())

    async def main():
        async with running(Worker, start=start):
            event = await open_socket(start)
            await until(lambda: held == [0])
            await asyncio.sleep(0.01)
            waiting = busy()
            event.socket.client_send("work")
            await until(lambda: held == [0, 1])
            await event.client_close()
            await until(lambda: len(held) == 3)
        return waiting

    assert asyncio.run(main()) == 0
    # The close also returned from `recv`, so it held the actor until the handler ended.
    assert held == [0, 1, 1]
    assert busy() == 0
    assert {region.kind for region in start.ctx.regions} == {"websocket"}


def test_a_push_loop_holds_nothing_and_ends_when_a_send_finds_the_socket_closed(caplog):
    start = FakeStart()
    held = []

    ended = []

    class Pusher(Actor):
        async def on_websocket(self, websocket):
            try:
                while True:
                    await websocket.send("tick")
                    held.append(sum(region.releases == 0 for region in start.ctx.regions))
                    await asyncio.sleep(0.001)
            finally:
                ended.append(True)

    async def main():
        async with running(Pusher, start=start):
            event = await open_socket(start)
            await until(lambda: len(held) >= 3)
            await event.client_close(4001, "gone")
            await until(lambda: ended)
            await asyncio.sleep(0.01)
        return event

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        event = asyncio.run(main())
    assert set(held) == {0}
    # The client closed first, so the actor sends no close of its own.
    assert event.socket.closes == []
    assert caplog.records == []


def test_a_socket_of_a_connection_that_slept_is_restored():
    seen = []

    class Looker(Actor):
        def on_websocket(self, websocket):
            seen.append((self.ctx.conn.id, websocket.restored, self.ctx.conn.hibernatable))

    async def main():
        start = FakeStart(hibernated=["kept"])
        kept = FakeConn("kept", start=start, hibernatable=True)
        async with running(Looker, start=start):
            for conn in (kept, None):
                event = await open_socket(start, conn=conn)
                await until(lambda: event.socket.closes)
        return event.conn.id

    fresh = asyncio.run(main())
    assert seen == [("kept", True, True), (fresh, False, False)]


def test_a_handler_still_running_at_the_end_is_cancelled_and_leaves_the_socket_open(caplog):
    stopped = []

    class Waiter(Actor):
        async def on_websocket(self, websocket):
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                stopped.append(True)
                raise

    async def main():
        start = FakeStart()
        async with running(Waiter, start=start):
            event = await open_socket(start)
            await asyncio.sleep(0.01)
        return event, start

    with caplog.at_level(logging.INFO, logger="rivetkit"):
        event, start = asyncio.run(main())
    assert stopped == [True]
    assert event.socket.closes == []
    assert all(region.releases for region in start.ctx.regions)
    # A socket kept open across sleep leaves its handler waiting, so nothing is logged.
    assert caplog.records == []

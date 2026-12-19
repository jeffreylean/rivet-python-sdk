"""Plain HTTP requests: `on_request`, its connection, its time limit and streamed bodies, driven
through the fakes."""

from __future__ import annotations

import asyncio
import json
import logging

import pytest
from fakes import FakeRequestEvent, FakeStart, running

from rivetkit import Actor, ActorOptions, ClientDisconnect, Response, RivetError, UserError


async def answer(cls, *, method="GET", url="/", headers=None, body=b"", options=ActorOptions()):
    """Runs one request through an actor start of `cls`. Returns the event and the start."""
    start = FakeStart()
    async with running(cls, start=start, options=options):
        event = start.events.push(FakeRequestEvent(start, method, url, headers, body))
        await event.answered()
    return event, start


def test_an_actor_without_on_request_answers_404_with_an_empty_body():
    event, start = asyncio.run(answer(Actor))
    assert event.outcome == ("reply", (404, {}, b""))
    assert start.ctx.connections == {}


def test_on_request_gets_the_request_and_its_response_is_sent():
    seen = []

    class Echo(Actor):
        async def on_request(self, request):
            seen.append(request)
            return Response(
                json={"path": request.path, "x": request.query["x"], "body": await request.text()},
                status=201,
                headers={"X-Echo": request.headers["X-In"]},
            )

    event, _ = asyncio.run(
        answer(Echo, method="POST", url="/hello?x=1", headers={"x-in": "in"}, body=b"hi")
    )
    kind, (status, headers, body) = event.outcome
    assert (kind, status) == ("reply", 201)
    assert headers == {"x-echo": "in", "content-type": "application/json"}
    assert json.loads(body) == {"path": "/hello", "x": "1", "body": "hi"}
    [request] = seen
    assert (request.method, request.url) == ("POST", "/hello?x=1")


def test_a_sync_on_request_works_too():
    class Plain(Actor):
        def on_request(self, request):
            return Response("ok")

    event, _ = asyncio.run(answer(Plain))
    assert event.outcome == ("reply", (200, {"content-type": "text/plain; charset=utf-8"}, b"ok"))


def recorder(order):
    """A class that records the connection hooks and `on_request` in `order`."""

    class Recorder(Actor):
        def on_before_connect(self, params):
            order.append(("on_before_connect", params))

        def on_connect(self, conn):
            order.append(("on_connect", conn.id in self.ctx.conns))

        def on_disconnect(self, conn):
            order.append(("on_disconnect", conn.id))

        async def on_request(self, request):
            conn = self.ctx.conn
            order.append(("on_request", conn.id, conn.params, sorted(self.ctx.conns)))
            return Response()

    return Recorder


def test_a_request_is_a_connection_from_params_to_disconnect():
    order = []

    async def main():
        start = FakeStart()
        async with running(recorder(order), start=start):
            headers = {"x-rivet-conn-params": json.dumps({"user": "ann"})}
            event = start.events.push(FakeRequestEvent(start, headers=headers))
            await event.answered()
            # The disconnect event follows the reply; it settles as the actor keeps serving.
            while len(order) < 4:
                await asyncio.sleep(0)
            assert event.outcome[0] == "reply"
            assert event.conn.disconnects == [None]
            assert start.ctx.connections == {}
            return event.conn.id

    conn_id = asyncio.run(main())
    assert order == [
        ("on_before_connect", {"user": "ann"}),
        ("on_connect", True),
        ("on_request", conn_id, {"user": "ann"}, [conn_id]),
        ("on_disconnect", conn_id),
    ]


def test_a_request_without_the_params_header_connects_with_none():
    order = []
    asyncio.run(answer(recorder(order)))
    assert order[0] == ("on_before_connect", None)


def test_a_params_header_that_is_not_json_fails_the_request(caplog):
    order = []
    headers = {"x-rivet-conn-params": "{not json"}
    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        event, _ = asyncio.run(answer(recorder(order), headers=headers))
    kind, exc = event.outcome
    assert kind == "fail" and isinstance(exc, ValueError)
    assert order == []
    assert len(caplog.records) == 1


@pytest.mark.parametrize("hook", ["on_before_connect", "on_connect"])
def test_a_hook_that_refuses_fails_the_request_with_its_error(hook):
    ran = []

    class Closed(Actor):
        async def on_request(self, request):
            ran.append(request)
            return Response()

    def refuse(self, arg):
        raise UserError("closed", code="room_closed")

    setattr(Closed, hook, refuse)
    event, start = asyncio.run(answer(Closed))
    kind, exc = event.outcome
    assert kind == "fail"
    assert (exc.group, exc.code) == ("user", "room_closed")
    assert ran == []
    assert start.ctx.connections == {}


def test_on_request_past_the_action_timeout_fails_like_an_action():
    class Slow(Actor):
        async def on_request(self, request):
            await asyncio.sleep(5)
            return Response()

    event, _ = asyncio.run(answer(Slow, options=ActorOptions(action_timeout=0.05)))
    kind, exc = event.outcome
    assert kind == "fail"
    assert (exc.group, exc.code) == ("actor", "action_timed_out")


@pytest.mark.parametrize("result", [None, "text", {"json": 1}])
def test_a_result_that_is_not_a_response_is_a_type_error_and_logged(result, caplog):
    class Wrong(Actor):
        def on_request(self, request):
            return result

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        event, _ = asyncio.run(answer(Wrong))
    kind, exc = event.outcome
    assert kind == "fail" and isinstance(exc, TypeError)
    assert len(caplog.records) == 1


def test_a_user_error_from_on_request_fails_the_request_without_a_log(caplog):
    class Refuses(Actor):
        def on_request(self, request):
            raise UserError("no", code="nope")

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        event, _ = asyncio.run(answer(Refuses))
    assert event.outcome[0] == "fail"
    assert event.outcome[1].code == "nope"
    assert caplog.records == []


def test_request_signal_fires_when_the_request_aborts():
    states = []

    class Watcher(Actor):
        async def on_request(self, request):
            states.append(request.signal.aborted)
            await request.signal.wait()
            states.append(request.signal.aborted)
            return Response()

    async def main():
        start = FakeStart()
        async with running(Watcher, start=start):
            event = start.events.push(FakeRequestEvent(start))
            while not states:
                await asyncio.sleep(0)
            event.abort.set()
            await event.answered()

    asyncio.run(main())
    assert states == [False, True]


def test_the_body_streams_to_on_request_as_the_client_sends_it():
    seen = []

    class Upload(Actor):
        async def on_request(self, request):
            async for chunk in request.stream():
                seen.append(chunk)
            return Response(str(len(seen)))

    async def main():
        start = FakeStart()
        async with running(Upload, start=start):
            event = start.events.push(FakeRequestEvent(start, "PUT", body=[b"one"], more_body=True))
            while seen != [b"one"]:
                await asyncio.sleep(0)
            assert event.outcome is None
            event.send_body(b"two")
            event.send_body(None)
            await event.answered()
            return event

    event = asyncio.run(main())
    assert seen == [b"one", b"two"]
    assert event.outcome == ("reply", (200, {"content-type": "text/plain; charset=utf-8"}, b"2"))


@pytest.mark.parametrize("method", ["GET", "HEAD"])
def test_a_get_or_head_request_has_no_body(method):
    bodies = []

    class Reader(Actor):
        async def on_request(self, request):
            bodies.append(await request.body())
            return Response()

    event, _ = asyncio.run(answer(Reader, method=method, body=b"ignored"))
    assert bodies == [b""]
    assert event.outcome[0] == "reply"


def test_a_body_cut_off_by_an_abort_raises_client_disconnect_after_the_signal():
    seen = []

    class Upload(Actor):
        async def on_request(self, request):
            try:
                async for chunk in request.stream():
                    seen.append(chunk)
            except ClientDisconnect:
                seen.append(("disconnect", request.signal.aborted))
            return Response()

    async def main():
        start = FakeStart()
        async with running(Upload, start=start):
            event = start.events.push(
                FakeRequestEvent(start, "POST", body=[b"part"], more_body=True)
            )
            while not seen:
                await asyncio.sleep(0)
            event.abort.set()
            await event.answered()

    asyncio.run(main())
    assert seen == [b"part", ("disconnect", True)]


def test_a_client_disconnect_that_escapes_on_request_fails_it_and_is_logged(caplog):
    class Upload(Actor):
        async def on_request(self, request):
            await request.body()
            return Response()

    async def main():
        start = FakeStart()
        async with running(Upload, start=start):
            event = start.events.push(FakeRequestEvent(start, "POST", more_body=True))
            while event.conn is None:
                await asyncio.sleep(0)
            event.abort.set()
            await event.answered()
            return event

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        event = asyncio.run(main())
    kind, exc = event.outcome
    assert kind == "fail" and isinstance(exc, ClientDisconnect)
    assert len(caplog.records) == 1


def test_the_upload_ends_when_on_request_returns_so_a_later_read_raises():
    reads = []

    class Early(Actor):
        def on_request(self, request):
            async def body():
                try:
                    await request.body()
                except RuntimeError as error:
                    reads.append(str(error))
                yield b"done"

            return Response(body())

    async def main():
        start = FakeStart()
        async with running(Early, start=start):
            event = start.events.push(FakeRequestEvent(start, "POST", more_body=True))
            await event.answered()
            assert event.body_closed.is_set()
            await asyncio.wait_for(event.writer.ended.wait(), 5)
            return event

    event = asyncio.run(main())
    assert event.writer.chunks == [b"done"]
    assert reads == ["the request body ends when on_request returns"]


def test_the_upload_ends_when_on_request_fails_too():
    class Fails(Actor):
        def on_request(self, request):
            raise UserError("no", code="nope")

    event, _ = asyncio.run(answer(Fails, method="POST"))
    assert event.outcome[0] == "fail"
    assert event.body_closed.is_set()


async def stream_through(cls, until=None):
    """Runs one request of `cls`, whose response is streamed, until `until(event)` returns or,
    without it, until the stream ends. Returns the event and the start."""
    start = FakeStart()
    async with running(cls, start=start):
        event = start.events.push(FakeRequestEvent(start))
        await event.answered()
        assert event.outcome[0] == "stream", event.outcome
        if until is None:
            await asyncio.wait_for(event.writer.ended.wait(), 5)
        else:
            await until(event)
    return event, start


def test_a_streamed_body_is_written_in_order_and_then_ended():
    class Ticks(Actor):
        def on_request(self, request):
            async def ticks():
                yield "data: 1\n\n"
                await asyncio.sleep(0)
                yield b"data: 2\n\n"
                yield bytearray(b"data: 3\n\n")

            return Response(ticks(), headers={"content-type": "text/event-stream"})

    event, _ = asyncio.run(stream_through(Ticks))
    assert event.outcome == ("stream", (200, {"content-type": "text/event-stream"}))
    assert event.writer.chunks == [b"data: 1\n\n", b"data: 2\n\n", b"data: 3\n\n"]
    assert event.writer.ending == ("end",)


def test_the_connection_stays_until_the_stream_ends_and_the_body_sees_ctx_conn():
    gate = asyncio.Event()
    seen = []

    class Slow(Actor):
        def on_disconnect(self, conn):
            seen.append(("on_disconnect", conn.id))

        def on_request(self, request):
            async def body():
                seen.append(("body", self.ctx.conn.id))
                yield b"first"
                await gate.wait()
                yield b"last"

            return Response(body())

    async def until(event):
        while event.writer.chunks != [b"first"]:
            await asyncio.sleep(0)
        assert event.conn.id in event.start.ctx.connections
        assert event.conn.disconnects == []
        gate.set()
        await asyncio.wait_for(event.writer.ended.wait(), 5)
        while len(seen) < 2:
            await asyncio.sleep(0)

    event, start = asyncio.run(stream_through(Slow, until))
    assert event.writer.chunks == [b"first", b"last"]
    assert seen == [("body", event.conn.id), ("on_disconnect", event.conn.id)]
    assert start.ctx.connections == {}


def test_when_the_client_leaves_the_body_is_closed_even_while_it_waits():
    closed = []

    class Forever(Actor):
        def on_request(self, request):
            async def forever():
                try:
                    yield b"first"
                    await asyncio.Event().wait()
                    yield b"never"
                finally:
                    closed.append(True)

            return Response(forever())

    async def until(event):
        while event.writer.chunks != [b"first"]:
            await asyncio.sleep(0)
        event.writer.left.set()
        while not closed:
            await asyncio.sleep(0)
        while event.conn.disconnects == []:
            await asyncio.sleep(0)

    event, _ = asyncio.run(stream_through(Forever, until))
    assert closed == [True]
    assert event.writer.ending is None
    assert event.conn.disconnects == [None]


def test_a_body_that_raises_fails_the_stream_and_is_logged(caplog):
    class Broken(Actor):
        def on_request(self, request):
            async def broken():
                yield b"first"
                raise RuntimeError("boom")

            return Response(broken())

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        event, _ = asyncio.run(stream_through(Broken))
    assert event.writer.chunks == [b"first"]
    assert event.writer.ending[0] == "error"
    [record] = caplog.records
    assert isinstance(record.exc_info[1], RuntimeError)


def test_a_body_that_yields_something_else_fails_the_stream(caplog):
    class Numbers(Actor):
        def on_request(self, request):
            async def numbers():
                yield 1

            return Response(numbers())

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        event, _ = asyncio.run(stream_through(Numbers))
    assert event.writer.ending[0] == "error"
    assert isinstance(caplog.records[0].exc_info[1], TypeError)


def test_a_request_still_running_when_serving_ends_fails_with_stopping():
    class Hangs(Actor):
        async def on_request(self, request):
            await asyncio.Event().wait()

    async def main():
        start = FakeStart()
        async with running(Hangs, start=start):
            event = start.events.push(FakeRequestEvent(start))
            while event.conn is None:
                await asyncio.sleep(0)
        return event

    event = asyncio.run(main())
    kind, exc = event.outcome
    assert kind == "fail"
    assert isinstance(exc, RivetError)
    assert (exc.group, exc.code) == ("actor", "stopping")

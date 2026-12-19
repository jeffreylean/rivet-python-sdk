"""Connections and events: the connection hooks, `on_subscribe`, `ctx.conn`, `ctx.conns`,
`ctx.broadcast` and `Conn`, driven through the fakes."""

from __future__ import annotations

import asyncio
import logging

import cbor2
import pytest
from fakes import (
    FakeActionEvent,
    FakeBeforeConnectEvent,
    FakeConn,
    FakeConnectEvent,
    FakeDisconnectEvent,
    FakeStart,
    FakeSubscribeEvent,
    running,
    serve,
)

from rivetkit import Actor, ActorOptions, RivetError, UserError, action


def recorder(order):
    """An actor class that records each connection hook and `whoami` in `order`."""

    class Room(Actor):
        def on_before_connect(self, params):
            order.append(("on_before_connect", params, sorted(self.ctx.conns)))

        async def on_connect(self, conn):
            order.append(("on_connect", conn.id, conn.params, sorted(self.ctx.conns)))

        async def on_disconnect(self, conn):
            order.append(("on_disconnect", conn.id))

        @action
        def whoami(self):
            order.append(("whoami", self.ctx.conn.id))

    return Room


def test_connection_hooks_run_in_order_with_their_arguments():
    order = []
    ann = FakeConn("ann", {"user": "ann"})

    async def main():
        async with running(recorder(order)) as start:
            # Core inserts the connection between the preflight and the open.
            preflight = start.events.push(FakeBeforeConnectEvent({"user": "ann"}))
            await preflight.answered()
            start.ctx.connections["ann"] = ann
            for event in [
                FakeConnectEvent(ann),
                FakeActionEvent("whoami", conn=ann),
                FakeDisconnectEvent(ann),
            ]:
                await start.events.push(event).answered()
                assert event.outcome[0] in ("done", "reply"), event.outcome

    asyncio.run(main())
    assert order == [
        ("on_before_connect", {"user": "ann"}, []),
        ("on_connect", "ann", {"user": "ann"}, ["ann"]),
        ("whoami", "ann"),
        ("on_disconnect", "ann"),
    ]


@pytest.mark.parametrize("raw_params", [b"", b"\xf6"])
def test_on_before_connect_gets_none_when_the_client_sent_no_params(raw_params):
    order = []

    async def main():
        await serve(recorder(order), FakeBeforeConnectEvent(raw_params=raw_params))

    asyncio.run(main())
    assert order == [("on_before_connect", None, [])]


def test_params_that_do_not_decode_fail_the_connection_at_once_and_are_logged(caplog):
    event = FakeBeforeConnectEvent(raw_params=cbor2.dumps(["$Foo", 1]))
    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        asyncio.run(asyncio.wait_for(serve(Actor, event), 2))
    kind, error = event.outcome
    assert kind == "fail"
    assert isinstance(error, ValueError)
    assert "unknown tagged value '$Foo'" in str(error)
    assert "decoding connection params" in caplog.text


def test_connection_events_are_done_when_the_hooks_are_not_overridden():
    conn = FakeConn()
    events = [
        FakeBeforeConnectEvent(),
        FakeConnectEvent(conn),
        FakeSubscribeEvent(conn, "chat"),
        FakeDisconnectEvent(conn),
    ]
    asyncio.run(serve(Actor, *events))
    assert [event.outcome for event in events] == [("done", None)] * 4


def test_on_subscribe_gets_the_connection_and_the_event_name():
    asked = []

    class Picky(Actor):
        def on_subscribe(self, conn, event_name):
            asked.append((conn.id, conn.params, event_name))

    event = FakeSubscribeEvent(FakeConn("ann", {"user": "ann"}), "chat")
    asyncio.run(serve(Picky, event))
    assert event.outcome == ("done", None)
    assert asked == [("ann", {"user": "ann"}, "chat")]


# The hooks that can refuse what their event asks for, with the option that limits each one.
GUARDS = [
    ("on_before_connect", "on_before_connect_timeout", lambda: FakeBeforeConnectEvent()),
    ("on_connect", "on_connect_timeout", lambda: FakeConnectEvent(FakeConn())),
    ("on_subscribe", "on_before_connect_timeout", lambda: FakeSubscribeEvent(FakeConn(), "chat")),
]
guards = pytest.mark.parametrize("hook, option, event", GUARDS)


@guards
def test_a_user_error_from_a_guard_hook_refuses_its_event_without_a_log(
    hook, option, event, caplog
):
    async def refuse(self, *args):
        raise UserError("not on the list", code="forbidden", metadata={"hook": hook})

    async def main():
        rejected = event()
        await serve(type("Guarded", (Actor,), {hook: refuse}), rejected)
        return rejected.outcome

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        kind, exc = asyncio.run(main())
    assert kind == "fail"
    assert (exc.group, exc.code, exc.metadata) == ("user", "forbidden", {"hook": hook})
    assert caplog.records == []


@guards
def test_any_other_error_from_a_guard_hook_refuses_its_event_and_is_logged(
    hook, option, event, caplog
):
    def broken(self, *args):
        raise KeyError("missing")

    async def main():
        rejected = event()
        await serve(type("Guarded", (Actor,), {hook: broken}), rejected)
        return rejected.outcome

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        kind, exc = asyncio.run(main())
    assert kind == "fail" and isinstance(exc, KeyError)
    [record] = caplog.records
    assert record.exc_info is not None and record.exc_info[0] is KeyError


def hangs(hook, cancelled):
    """An actor class whose `hook` waits forever and records its cancellation."""

    async def wait(self, *args):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(hook)
            raise

    return type("Hangs", (Actor,), {hook: wait})


@guards
def test_a_guard_hook_past_its_limit_is_cancelled_and_fails_with_callback_timed_out(
    hook, option, event
):
    cancelled = []

    async def main():
        late = event()
        options = ActorOptions(**{option: 0.01})
        await serve(hangs(hook, cancelled), late, options=options)
        return late.outcome

    kind, exc = asyncio.run(main())
    assert kind == "fail"
    assert (exc.group, exc.code) == ("actor", "callback_timed_out")
    assert exc.message == f"callback `{hook}` timed out after 10 ms"
    assert exc.metadata == {"callback_name": hook, "duration_ms": 10}
    assert cancelled == [hook]


def test_on_disconnect_past_on_connect_timeout_is_cancelled_logged_and_done(caplog):
    cancelled = []

    async def main():
        event = FakeDisconnectEvent(FakeConn())
        options = ActorOptions(on_connect_timeout=0.01)
        await serve(hangs("on_disconnect", cancelled), event, options=options)
        return event.outcome

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        outcome = asyncio.run(main())
    assert outcome == ("done", None)
    assert cancelled == ["on_disconnect"]
    [record] = caplog.records
    assert record.exc_info[0] is RivetError
    assert record.exc_info[1].code == "callback_timed_out"


def test_on_disconnect_at_shutdown_runs_past_on_connect_timeout(caplog):
    finished = []

    class Slow(Actor):
        async def on_disconnect(self, conn):
            await asyncio.sleep(0.05)
            finished.append(conn.id)

    async def main():
        event = FakeDisconnectEvent(FakeConn("ann"), at_shutdown=True)
        await serve(Slow, event, options=ActorOptions(on_connect_timeout=0.01))
        return event.outcome

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        outcome = asyncio.run(main())
    assert outcome == ("done", None)
    assert finished == ["ann"]
    assert caplog.records == []


@pytest.mark.parametrize("at_shutdown, closed", [(True, ["close"]), (False, [])])
def test_the_transport_of_a_connection_closed_at_shutdown_closes_before_on_disconnect(
    at_shutdown, closed
):
    order = []

    class Recorder(Actor):
        async def on_disconnect(self, conn):
            order.append("on_disconnect")

    async def main():
        event = FakeDisconnectEvent(FakeConn(), at_shutdown=at_shutdown, log=order)
        await serve(Recorder, event)
        return event.outcome

    assert asyncio.run(main()) == ("done", None)
    assert order == [*closed, "on_disconnect"]


def test_a_transport_that_fails_to_close_skips_on_disconnect_and_is_still_done(caplog):
    ran = []

    class Recorder(Actor):
        async def on_disconnect(self, conn):
            ran.append("on_disconnect")

    async def main():
        error = RuntimeError("the transport broke")
        event = FakeDisconnectEvent(FakeConn(), at_shutdown=True, close_error=error)
        await serve(Recorder, event)
        return event.outcome

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        outcome = asyncio.run(main())
    assert outcome == ("done", None)
    assert ran == []
    [record] = caplog.records
    assert str(record.exc_info[1]) == "the transport broke"


@pytest.mark.parametrize("error", [RuntimeError("cleanup broke"), UserError("still logged")])
def test_a_failing_on_disconnect_is_logged_and_the_event_is_still_done(error, caplog):
    class Broken(Actor):
        async def on_disconnect(self, conn):
            raise error

    async def main():
        event = FakeDisconnectEvent(FakeConn())
        await serve(Broken, event)
        return event.outcome

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        outcome = asyncio.run(main())
    assert outcome == ("done", None)
    [record] = caplog.records
    assert record.exc_info[1] is error


@guards
def test_a_slow_guard_hook_does_not_delay_an_action(hook, option, event):
    class Slow(Actor):
        def __init__(self, ctx):
            super().__init__(ctx)
            self.release = asyncio.Event()

        async def on_before_connect(self, params):
            await self.release.wait()

        async def on_connect(self, conn):
            await self.release.wait()

        async def on_subscribe(self, conn, event_name):
            await self.release.wait()

        @action
        def ping(self):
            self.release.set()
            return "pong"

    async def main():
        async with running(Slow) as start:
            slow = start.events.push(event())
            await asyncio.sleep(0.01)
            ping = start.events.push(FakeActionEvent("ping"))
            assert await ping.result() == "pong"
            await slow.answered()
            return slow.outcome

    assert asyncio.run(main()) == ("done", None)


class Who(Actor):
    def __init__(self, ctx):
        super().__init__(ctx)
        self.arrived = 0
        self.both = asyncio.Event()

    @action
    async def who(self):
        self.arrived += 1
        if self.arrived == 2:
            self.both.set()
        await self.both.wait()
        return None if self.ctx.conn is None else self.ctx.conn.id


def test_two_actions_running_at_once_each_see_their_own_caller():
    async def main():
        ann = FakeActionEvent("who", conn=FakeConn("ann"))
        bob = FakeActionEvent("who", conn=FakeConn("bob"))
        await serve(Who, ann, bob)
        return [await ann.result(), await bob.result()]

    assert asyncio.run(main()) == ["ann", "bob"]


def test_each_connection_hook_sees_its_connection_and_request_as_in_the_node_adapter():
    seen = {}

    class Watcher(Actor):
        def _see(self, hook):
            conn, request = self.ctx.conn, self.ctx.request
            seen[hook] = (
                None if conn is None else conn.id,
                None
                if request is None
                else (request.method, request.url, request.headers["x-test"]),
            )

        def on_before_connect(self, params):
            self._see("on_before_connect")

        def on_connect(self, conn):
            self._see("on_connect")

        def on_subscribe(self, conn, event_name):
            self._see("on_subscribe")

        def on_disconnect(self, conn):
            self._see("on_disconnect")

        @action
        def act(self):
            self._see("action")

    async def main():
        ann = FakeConn("ann")
        await serve(
            Watcher,
            FakeBeforeConnectEvent(),
            FakeConnectEvent(ann),
            FakeSubscribeEvent(ann, "news"),
            FakeActionEvent("act", conn=ann),
            FakeDisconnectEvent(ann),
        )

    asyncio.run(main())
    request = ("GET", "/connect?room=1", "yes")
    assert seen == {
        "on_before_connect": (None, request),
        "on_connect": ("ann", request),
        "on_subscribe": ("ann", None),
        "action": ("ann", None),
        "on_disconnect": ("ann", None),
    }


def test_ctx_request_is_none_for_a_connection_without_a_request():
    seen = []

    class Watcher(Actor):
        def on_before_connect(self, params):
            seen.append(self.ctx.request)

        def on_connect(self, conn):
            seen.append(self.ctx.request)

    async def main():
        await serve(
            Watcher,
            FakeBeforeConnectEvent(request=None),
            FakeConnectEvent(FakeConn(), request=None),
        )

    asyncio.run(main())
    assert seen == [None, None]


def test_ctx_conn_and_ctx_request_are_none_in_an_action_without_a_connection():
    class Who(Actor):
        @action
        def who(self):
            return [self.ctx.conn, self.ctx.request]

    async def main():
        event = FakeActionEvent("who")
        await serve(Who, event)
        return await event.result()

    assert asyncio.run(main()) == [None, None]


def test_ctx_conns_reads_the_native_list_on_each_access():
    class Lister(Actor):
        @action
        def conns(self):
            return {id: conn.params for id, conn in self.ctx.conns.items()}

    async def main():
        start = FakeStart()
        start.ctx.connections = {"ann": FakeConn("ann", {"user": "ann"}), "bob": FakeConn("bob")}
        async with running(Lister, start=start):
            both = await start.events.push(FakeActionEvent("conns")).result()
            del start.ctx.connections["bob"]
            one = await start.events.push(FakeActionEvent("conns")).result()
        return both, one

    assert asyncio.run(main()) == ({"ann": {"user": "ann"}, "bob": None}, {"ann": {"user": "ann"}})


def test_ctx_conns_is_read_only_and_conns_of_one_connection_are_equal():
    class Checks(Actor):
        @action
        def check(self):
            with pytest.raises(TypeError):
                self.ctx.conns["eve"] = self.ctx.conn
            same = self.ctx.conns[self.ctx.conn.id]
            other = self.ctx.conns["bob"]
            return [same == self.ctx.conn, same in {self.ctx.conn}, other != self.ctx.conn]

    async def main():
        start = FakeStart()
        start.ctx.connections = {"ann": FakeConn("ann"), "bob": FakeConn("bob")}
        event = FakeActionEvent("check", conn=FakeConn("ann"))
        await serve(Checks, event, start=start)
        return await event.result()

    assert asyncio.run(main()) == [True, True, True]


def test_conn_disconnect_reaches_the_connection_with_its_reason():
    class Kicker(Actor):
        @action
        async def kick(self, id):
            await self.ctx.conns[id].disconnect("kicked")

    async def main():
        start = FakeStart()
        bob = start.ctx.connections["bob"] = FakeConn("bob")
        await serve(Kicker, FakeActionEvent("kick", "bob"), start=start)
        return bob.disconnects

    assert asyncio.run(main()) == ["kicked"]


def test_hooks_still_running_when_the_channel_closes_are_cancelled_and_answered():
    async def main():
        class Stuck(Actor):
            async def on_before_connect(self, params):
                await asyncio.Event().wait()

            async def on_subscribe(self, conn, event_name):
                await asyncio.Event().wait()

            async def on_disconnect(self, conn):
                await asyncio.Event().wait()

        async with running(Stuck) as start:
            preflight = start.events.push(FakeBeforeConnectEvent())
            subscribe = start.events.push(FakeSubscribeEvent(FakeConn(), "chat"))
            closed = start.events.push(FakeDisconnectEvent(FakeConn()))
            await asyncio.sleep(0.01)
        return [preflight.outcome, subscribe.outcome], closed.outcome

    refused, closed = asyncio.run(main())
    for kind, exc in refused:
        assert kind == "fail"
        assert (exc.group, exc.code) == ("actor", "stopping")
    assert closed == ("done", None)


class Chat(Actor):
    @action
    def say(self, *args):
        self.ctx.broadcast("message", *args)

    @action
    def whisper(self, id, text):
        self.ctx.conns[id].send("whisper", self.ctx.conn.id, text)


def test_broadcast_sends_the_positional_args_as_one_list():
    async def main():
        start = FakeStart()
        await serve(
            Chat,
            FakeActionEvent("say", "ann", {"text": "hi"}),
            FakeActionEvent("say"),
            start=start,
        )
        return start.ctx.broadcasts

    assert asyncio.run(main()) == [("message", ["ann", {"text": "hi"}]), ("message", [])]


def test_an_event_arg_outside_the_value_model_fails_the_action_and_sends_nothing():
    async def main():
        start = FakeStart()
        # [tag 27], as cbor-x writes a RegExp, which Python has no type for.
        event = FakeActionEvent("say", raw_args=b"\x81\xd8\x1b\x80")
        await serve(Chat, event, start=start)
        return event.outcome, start.ctx.broadcasts

    (kind, exc), broadcasts = asyncio.run(main())
    assert kind == "fail" and isinstance(exc, TypeError)
    assert broadcasts == []


def test_conn_send_reaches_only_that_connection():
    async def main():
        start = FakeStart()
        ann, bob = FakeConn("ann"), FakeConn("bob")
        start.ctx.connections = {"ann": ann, "bob": bob}
        await serve(Chat, FakeActionEvent("whisper", "bob", "psst", conn=ann), start=start)
        return ann.sent, bob.sent, start.ctx.broadcasts

    assert asyncio.run(main()) == ([], [("whisper", ["ann", "psst"])], [])

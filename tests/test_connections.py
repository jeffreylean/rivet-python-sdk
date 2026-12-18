"""Connections: the connection hooks, `ctx.conn`, `ctx.conns` and `Conn`, driven through the
fakes."""

from __future__ import annotations

import asyncio
import logging

import pytest
from fakes import (
    FakeActionEvent,
    FakeBeforeConnectEvent,
    FakeConn,
    FakeConnectEvent,
    FakeDisconnectEvent,
    FakeStart,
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


def test_connection_events_are_done_when_the_hooks_are_not_overridden():
    conn = FakeConn()
    events = [FakeBeforeConnectEvent(), FakeConnectEvent(conn), FakeDisconnectEvent(conn)]
    asyncio.run(serve(Actor, *events))
    assert [event.outcome for event in events] == [("done", None)] * 3


@pytest.mark.parametrize(
    "hook, event",
    [
        ("on_before_connect", lambda: FakeBeforeConnectEvent()),
        ("on_connect", lambda: FakeConnectEvent(FakeConn())),
    ],
)
def test_a_user_error_from_a_guard_hook_rejects_the_connection_without_a_log(hook, event, caplog):
    async def refuse(self, arg):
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


@pytest.mark.parametrize(
    "hook, event",
    [
        ("on_before_connect", lambda: FakeBeforeConnectEvent()),
        ("on_connect", lambda: FakeConnectEvent(FakeConn())),
    ],
)
def test_any_other_error_from_a_guard_hook_rejects_the_connection_and_is_logged(
    hook, event, caplog
):
    def broken(self, arg):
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

    async def wait(self, arg):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(hook)
            raise

    return type("Hangs", (Actor,), {hook: wait})


@pytest.mark.parametrize(
    "hook, option, event",
    [
        ("on_before_connect", "on_before_connect_timeout", lambda: FakeBeforeConnectEvent()),
        ("on_connect", "on_connect_timeout", lambda: FakeConnectEvent(FakeConn())),
    ],
)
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


@pytest.mark.parametrize(
    "event", [lambda: FakeBeforeConnectEvent(), lambda: FakeConnectEvent(FakeConn())]
)
def test_a_slow_connection_hook_does_not_delay_an_action(event):
    class Slow(Actor):
        def __init__(self, ctx):
            super().__init__(ctx)
            self.release = asyncio.Event()

        async def on_before_connect(self, params):
            await self.release.wait()

        async def on_connect(self, conn):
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

    async def on_connect(self, conn):
        self.seen_in_hook = self.ctx.conn

    @action
    async def who(self):
        self.arrived += 1
        if self.arrived == 2:
            self.both.set()
        await self.both.wait()
        return None if self.ctx.conn is None else self.ctx.conn.id

    @action
    def seen_in_hook_and_outside(self):
        return [self.seen_in_hook, self.ctx.conn]


def test_two_actions_running_at_once_each_see_their_own_caller():
    async def main():
        ann = FakeActionEvent("who", conn=FakeConn("ann"))
        bob = FakeActionEvent("who", conn=FakeConn("bob"))
        await serve(Who, ann, bob)
        return [await ann.result(), await bob.result()]

    assert asyncio.run(main()) == ["ann", "bob"]


def test_ctx_conn_is_none_outside_an_action_and_in_an_action_without_a_connection():
    async def main():
        async with running(Who) as start:
            await start.events.push(FakeConnectEvent(FakeConn("ann"))).answered()
            return await start.events.push(FakeActionEvent("seen_in_hook_and_outside")).result()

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


def test_revocation_leaves_connection_hooks_running():
    async def main():
        entered, release = asyncio.Event(), asyncio.Event()

        class Gate(Actor):
            async def on_connect(self, conn):
                entered.set()
                await release.wait()

        async with running(Gate) as start:
            connect = start.events.push(FakeConnectEvent(FakeConn()))
            await entered.wait()
            start.ctx.revoked.set()
            await asyncio.sleep(0.01)
            assert connect.outcome is None
            release.set()
            await connect.answered()
        return connect.outcome

    assert asyncio.run(main()) == ("done", None)


def test_hooks_still_running_when_the_channel_closes_are_cancelled_and_answered():
    async def main():
        class Stuck(Actor):
            async def on_before_connect(self, params):
                await asyncio.Event().wait()

            async def on_disconnect(self, conn):
                await asyncio.Event().wait()

        async with running(Stuck) as start:
            preflight = start.events.push(FakeBeforeConnectEvent())
            closed = start.events.push(FakeDisconnectEvent(FakeConn()))
            await asyncio.sleep(0.01)
        return preflight.outcome, closed.outcome

    (kind, exc), closed = asyncio.run(main())
    assert kind == "fail"
    assert (exc.group, exc.code) == ("actor", "stopping")
    assert closed == ("done", None)

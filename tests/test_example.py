"""The examples in examples/, driven through the fakes."""

from __future__ import annotations

import asyncio
import runpy
from pathlib import Path

import cbor2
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

from rivetkit import UserError

EXAMPLES = Path(__file__).parent.parent / "examples"


def example(file, name):
    # Any run name but "__main__" defines and registers the actor without serving it.
    return runpy.run_path(str(EXAMPLES / file), run_name="example")[name]


@pytest.fixture(scope="module")
def counter():
    return example("counter.py", "Counter")


@pytest.fixture(scope="module")
def chat_room():
    return example("chat_room.py", "ChatRoom")


def test_the_counter_starts_from_its_create_input_and_counts_up(counter):
    async def main():
        first, second = FakeActionEvent("increment", 5), FakeActionEvent("increment")
        start = FakeStart(input=cbor2.dumps({"start": 10}))
        await serve(counter, first, second, start=start)
        return [await first.result(), await second.result()]

    assert asyncio.run(main()) == [15, 16]


def test_the_counter_refuses_an_amount_that_is_not_positive(counter):
    async def main():
        event = FakeActionEvent("increment", 0)
        await serve(counter, event)
        return await event.result()

    with pytest.raises(UserError) as raised:
        asyncio.run(main())
    assert (raised.value.code, raised.value.metadata) == ("bad_amount", {"amount": 0})


@pytest.mark.parametrize("params", [None, {}, {"name": ""}, {"name": 7}, {"name": "x" * 33}])
def test_the_chat_room_refuses_a_connection_without_a_name(chat_room, params):
    event = FakeBeforeConnectEvent(params)
    asyncio.run(serve(chat_room, event))
    kind, exc = event.outcome
    assert kind == "fail"
    assert (exc.group, exc.code) == ("user", "name_required")


async def join(start, *conns):
    """Connects each of `conns` as core does: preflight, insert, open."""
    for conn in conns:
        await start.events.push(FakeBeforeConnectEvent(raw_params=conn.params)).answered()
        start.ctx.connections[conn.id] = conn
        await start.events.push(FakeConnectEvent(conn)).answered()


def test_a_post_is_broadcast_with_its_author_and_kept_in_history(chat_room):
    ann, bob = FakeConn("c1", {"name": "ann"}), FakeConn("c2", {"name": "bob"})

    async def main():
        async with running(chat_room) as start:
            await join(start, ann, bob)
            await start.events.push(FakeActionEvent("post", "hi", conn=bob)).result()
            members = await start.events.push(FakeActionEvent("members", conn=ann)).result()
            history = await start.events.push(FakeActionEvent("history", conn=ann)).result()
        return start.ctx.broadcasts, members, history

    broadcasts, members, history = asyncio.run(main())
    assert broadcasts == [("message", ["bob", "hi"])]
    assert members == ["ann", "bob"]
    assert history == [["bob", "hi"]]


def test_a_member_kicks_another_who_then_leaves_the_room(chat_room):
    ann, bob = FakeConn("c1", {"name": "ann"}), FakeConn("c2", {"name": "bob"})

    async def main():
        async with running(chat_room) as start:
            await join(start, ann, bob)
            kicked = await start.events.push(FakeActionEvent("kick", "bob", conn=ann)).result()
            # Core removes the connection it closed and sends its disconnect.
            del start.ctx.connections[bob.id]
            await start.events.push(FakeDisconnectEvent(bob)).answered()
            members = await start.events.push(FakeActionEvent("members", conn=ann)).result()
        return kicked, bob.disconnects, start.ctx.broadcasts, members

    assert asyncio.run(main()) == (1, ["kicked"], [("kicked", ["bob"])], ["ann"])


def test_a_member_cannot_kick_themselves(chat_room):
    ann = FakeConn("c1", {"name": "ann"})

    async def main():
        async with running(chat_room) as start:
            await join(start, ann)
            return await start.events.push(FakeActionEvent("kick", "ann", conn=ann)).result()

    with pytest.raises(UserError) as raised:
        asyncio.run(main())
    assert raised.value.code == "cannot_kick_self"
    assert ann.disconnects == []

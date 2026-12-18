"""The examples in examples/, driven through the fakes."""

from __future__ import annotations

import asyncio
import json
import runpy
import urllib.error
import urllib.request
from pathlib import Path

import cbor2
import pytest
from fakes import (
    NOW_MS,
    FakeActionEvent,
    FakeBeforeConnectEvent,
    FakeConn,
    FakeConnectEvent,
    FakeDisconnectEvent,
    FakeFireInfo,
    FakeRequestEvent,
    FakeStart,
    FakeWebSocketEvent,
    running,
    serve,
    until,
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


@pytest.fixture(scope="module")
def reminders():
    return example("reminders.py", "Reminders")


@pytest.fixture(scope="module")
def echo():
    return example("echo.py", "Echo")


@pytest.fixture(scope="module")
def document():
    return example("document.py", "Document")


@pytest.fixture
def health_routes():
    """The base URL of the health example's routes, served on a free port. Its registry never
    serves."""
    server = example("health.py", "serve_routes")(("127.0.0.1", 0))
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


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


def test_a_new_reminders_actor_sets_its_daily_cleanup_job(reminders):
    start = asyncio.run(serve(reminders))
    job = start.ctx.cron.jobs["forget_old"]
    assert (job.kind, job.action, job.interval_ms) == ("every", "forget_old", 86_400_000)


def test_a_reminder_is_pending_until_cancelled(reminders):
    async def main():
        async with running(reminders) as start:
            id = await start.events.push(FakeActionEvent("remind", 90, "stretch")).result()
            pending = await start.events.push(FakeActionEvent("pending")).result()
            cancelled = await start.events.push(FakeActionEvent("cancel", id)).result()
            left = await start.events.push(FakeActionEvent("pending")).result()
        return id, pending, cancelled, left

    id, pending, cancelled, left = asyncio.run(main())
    # The fakes' clock is 1_700_000_000 s.
    assert pending == [{"id": id, "text": "stretch", "due_at": 1_700_000_090.0}]
    assert (cancelled, left) == (True, [])


def test_a_due_reminder_is_kept_with_its_schedule_id_and_broadcast(reminders):
    fire = FakeFireInfo("at", "s-1", None, 1_700_000_090_000, 1_700_000_090_002)

    async def main():
        async with running(reminders) as start:
            due = FakeActionEvent("send_reminder", "stretch", scheduled_fire=fire)
            await start.events.push(due).result()
            await start.events.push(FakeActionEvent("send_reminder", "by hand")).result()
            sent = await start.events.push(FakeActionEvent("sent")).result()
        return start.ctx.broadcasts, sent

    broadcasts, sent = asyncio.run(main())
    assert broadcasts == [("reminder", ["stretch"]), ("reminder", ["by hand"])]
    assert [(entry["id"], entry["text"]) for entry in sent] == [
        ("s-1", "stretch"),
        (None, "by hand"),
    ]


@pytest.mark.parametrize(
    "delay, text, code",
    [(-1, "stretch", "bad_delay"), ("soon", "stretch", "bad_delay"), (60, "", "empty_reminder")],
)
def test_a_reminder_needs_a_delay_and_a_text(reminders, delay, text, code):
    async def main():
        event = FakeActionEvent("remind", delay, text)
        start = await serve(reminders, event)
        return start, event

    start, event = asyncio.run(main())
    kind, exc = event.outcome
    assert (kind, exc.code) == ("fail", code)
    assert start.ctx.schedule.events == {}


def test_the_daily_job_forgets_reminders_sent_more_than_a_week_ago(reminders):
    async def main():
        async with running(reminders) as start:
            for text in ["old", "new"]:
                await start.events.push(FakeActionEvent("send_reminder", text)).result()
            start.ctx.sql.run(
                "UPDATE sent SET sent_at = sent_at - 8 * 86400 WHERE text = 'old'", []
            )
            await start.events.push(FakeActionEvent("forget_old")).result()
            return await start.events.push(FakeActionEvent("sent")).result()

    assert [entry["text"] for entry in asyncio.run(main())] == ["new"]


def test_echo_answers_a_request_with_its_method_and_path(echo):
    async def main():
        async with running(echo) as start:
            event = start.events.push(FakeRequestEvent(start, "POST", "/hello?x=1"))
            await event.answered()
        return event.outcome

    kind, (status, headers, body) = asyncio.run(main())
    assert (kind, status, headers["content-type"]) == ("reply", 200, "application/json")
    assert json.loads(body) == {"method": "POST", "path": "/hello"}


def test_echo_streams_three_ticks_as_server_sent_events(echo):
    class Quick(echo):
        tick_interval = 0

    async def main():
        async with running(Quick) as start:
            event = start.events.push(FakeRequestEvent(start, url="/ticks"))
            await event.answered()
            await asyncio.wait_for(event.writer.ended.wait(), 5)
        return event

    event = asyncio.run(main())
    kind, (status, headers) = event.outcome
    assert (kind, status, headers["content-type"]) == ("stream", 200, "text/event-stream")
    assert event.writer.chunks == [f"data: tick {n}\n\n".encode() for n in (1, 2, 3)]
    assert event.writer.ending == ("end",)


def test_echo_sends_each_websocket_message_back(echo):
    async def main():
        async with running(echo) as start:
            event = start.events.push(FakeWebSocketEvent(start))
            await event.answered()
            event.socket.client_send("hi")
            event.socket.client_send(b"\x01")
            await until(lambda: len(event.socket.sent) == 2)
            await event.client_close()
        return event.socket.sent

    assert asyncio.run(main()) == ["hi", b"\x01"]


@pytest.mark.parametrize(
    "input, title", [({"title": "Copy of doc-1"}, "Copy of doc-1"), ({"title": 7}, "Untitled")]
)
def test_a_fork_of_the_document_keeps_its_body_and_takes_the_title_of_the_fork_input(
    document, input, title
):
    async def main():
        original = FakeStart()
        written = FakeActionEvent("write", "First draft")
        await serve(document, written, start=original)
        await written.result()
        # The fork starts on a copy of the original's database.
        fork = FakeStart(is_new=False, fork=(("doc-1-id", ("doc-1",), NOW_MS), cbor2.dumps(input)))
        fork.ctx.sql = original.ctx.sql
        read = FakeActionEvent("read")
        await serve(document, read, start=fork)
        return await read.result()

    assert asyncio.run(main()) == {"title": title, "body": "First draft", "forked_from": "doc-1-id"}


def test_a_document_that_was_never_forked_reads_back_what_was_written(document):
    async def main():
        async with running(document) as start:
            await start.events.push(FakeActionEvent("write", "First draft")).result()
            return await start.events.push(FakeActionEvent("read")).result()

    assert asyncio.run(main()) == {"title": "Untitled", "body": "First draft", "forked_from": None}


def get(url):
    """`(status, content type, body)` of a GET request."""
    try:
        response = urllib.request.urlopen(url, timeout=10)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        return response.status, response.headers["content-type"], response.read()


def test_the_health_example_serves_health_and_metrics(health_routes):
    status, content_type, body = get(health_routes + "/health")
    assert (status, content_type) == (503, "application/json")
    assert json.loads(body)["status"] == "not_started"
    status, content_type, body = get(health_routes + "/metrics")
    assert status == 200
    assert content_type.startswith("text/plain")
    assert b"rivetkit_info" in body
    assert get(health_routes + "/elsewhere")[0] == 404

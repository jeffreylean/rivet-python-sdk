"""Forking actors through the Python client against a real engine."""

import asyncio
import time

import pytest
from gateway import BASE_URL, eventually

from rivetkit import RivetError
from rivetkit.client import ActorClientError, Client

HOST_SCRIPT = "fork_host.py"


def run(body):
    """Runs `body(client)` on a client of the test engine and returns its result."""

    async def main():
        async with Client(BASE_URL) as client:
            return await body(client)

    return asyncio.run(main())


def call(actor_id, action, *args):
    """Calls an action of the document with ID `actor_id`."""
    return run(lambda client: client.get_for_id("document", actor_id).action(action, *args))


def served(actor_id, action, *args):
    """The action's output, or None while the actor cannot serve it."""
    try:
        return call(actor_id, action, *args)
    except (RivetError, ActorClientError):
        return None


async def started(client, key):
    """The ID of a document that has started. `resolve()` alone creates the actor without
    starting it, and the engine refuses to fork an actor that never started."""
    source = client.get_or_create("document", [key])
    await source.notes()
    return await source.resolve()


def test_a_fork_starts_with_the_sources_rows_runs_on_fork_and_then_diverges(host, key):
    async def body(client):
        source = client.get_or_create("document", [key])
        await source.add("first")
        source_id = await source.resolve()
        copy = await client.fork("document", source_id, key=[key, "copy"], input={"n": 1})
        return source_id, await copy.resolve()

    forked_at = time.time()
    source_id, copy_id = run(body)
    assert copy_id != source_id
    assert call(copy_id, "notes") == ["first"]
    hooks = call(copy_id, "hooks")
    assert [hook for hook, _ in hooks] == ["on_migrate", "on_fork", "on_wake"]
    fork = hooks[1][1]
    assert (fork["input"], fork["actor_id"], fork["key"]) == ({"n": 1}, source_id, [key])
    assert abs(fork["forked_at"] - forked_at) < 60

    call(source_id, "add", "source only")
    call(copy_id, "add", "copy only")
    assert call(source_id, "notes") == ["first", "source only"]
    assert call(copy_id, "notes") == ["first", "copy only"]


def test_on_fork_runs_once_even_after_the_fork_sleeps_and_wakes(host, key):
    async def body(client):
        source_id = await started(client, key)
        return await (await client.fork("document", source_id, key=[key, "copy"])).resolve()

    copy_id = run(body)
    call(copy_id, "request_sleep")

    def woken_again():
        hooks = served(copy_id, "hooks")
        names = [hook for hook, _ in hooks or []]
        return names if names.count("on_wake") == 2 else None

    names = eventually(woken_again)
    assert (names.count("on_fork"), names.count("on_create")) == (1, 0)


def test_a_fork_without_a_key_is_reached_through_its_handle(host, key):
    async def body(client):
        source = client.get_or_create("document", [key])
        await source.add("first")
        copy = await client.fork("document", await source.resolve())
        await copy.add("copy only")
        return await copy.notes()

    assert run(body) == ["first", "copy only"]


def test_a_fork_to_a_key_that_is_taken_raises_duplicate_key(host, key):
    async def body(client):
        source_id = await started(client, key)
        with pytest.raises(RivetError) as caught:
            await client.fork("document", source_id, key=[key])
        return caught.value

    assert run(body).code == "duplicate_key"


@pytest.mark.parametrize("made_by", ["create", "get_or_create"])
def test_a_fork_of_an_actor_that_never_started_raises_fork_failed(host, key, made_by):
    async def body(client):
        if made_by == "create":
            source = await client.create("document", [key])
        else:
            source = client.get_or_create("document", [key])
        source_id = await source.resolve()
        with pytest.raises(RivetError) as caught:
            await client.fork("document", source_id, key=[key, "copy"])
        with pytest.raises(RivetError) as missing:
            await client.get("document", [key, "copy"]).resolve()
        return caught.value, missing.value

    refused, missing = run(body)
    assert (refused.group, refused.code) == ("actor", "fork_failed")
    assert (missing.group, missing.code) == ("actor", "not_found")


def test_fork_chain_lists_each_fork_behind_the_actor_oldest_first(host, key):
    async def body(client):
        source_id = await started(client, key)
        copy = await client.fork("document", source_id, key=[key, "1"])
        copy_id = await copy.resolve()
        again = await client.fork("document", copy_id, key=[key, "2"])
        return source_id, copy_id, await again.resolve()

    source_id, copy_id, again_id = run(body)
    assert call(source_id, "fork_chain") == []
    [link] = call(copy_id, "fork_chain")
    assert link[:2] == [source_id, [key]]
    chain = call(again_id, "fork_chain")
    assert [link[:2] for link in chain] == [[source_id, [key]], [copy_id, [key, "1"]]]


def test_a_fork_copies_the_schedules_unless_on_fork_cancels_them(host, key):
    async def body(client):
        source = client.get_or_create("document", [key])
        schedule_id = await source.schedule_later()
        source_id = await source.resolve()
        kept = await client.fork("document", source_id, key=[key, "kept"])
        cancelled = await client.fork(
            "document", source_id, key=[key, "cancelled"], input={"cancel_schedules": True}
        )
        return (
            schedule_id,
            await kept.schedules(),
            await cancelled.schedules(),
            await source.schedules(),
        )

    schedule_id, kept, cancelled, source = run(body)
    assert kept == [schedule_id]
    assert cancelled == []
    assert source == [schedule_id]


def test_an_actor_forks_itself_through_ctx_client(host, key):
    async def body(client):
        source = client.get_or_create("document", [key])
        await source.add("first")
        return await source.resolve(), await source.fork_self([key, "self"])

    source_id, copy_id = run(body)
    assert copy_id != source_id
    assert call(copy_id, "notes") == ["first"]
    assert [link[0] for link in call(copy_id, "fork_chain")] == [source_id]


def test_an_on_fork_that_raises_runs_again_at_the_next_start(host, key):
    async def body(client):
        source_id = await started(client, key)
        copy = await client.fork(
            "document", source_id, key=[key, "retry"], input={"fail_once": True}
        )
        return await copy.resolve()

    copy_id = run(body)
    # The first start fails; a later one runs `on_fork` again and serves the call.
    assert eventually(lambda: served(copy_id, "fork_attempts"), timeout=60) == 2

"""Registry settings given in code, against a real engine. No host script: each registry runs
inside the test."""

import asyncio
import dataclasses
import re

import pytest
from gateway import BASE_URL

from rivetkit import (
    Actor,
    ActorOptions,
    Registry,
    RivetError,
    SqliteProfiling,
    SqliteProfilingMetrics,
    action,
)
from rivetkit.client import Client
from rivetkit.testing import serve


class Echo(Actor):
    @action
    def echo(self, value):
        return value

    @action
    def text(self, size):
        return "x" * size


def call(registry, key, body):
    registry.register("echo", Echo)

    async def main():
        async with serve(registry) as client:
            return await body(client.get_or_create("echo", key))

    return asyncio.run(main())


def test_raised_message_sizes_let_larger_messages_through(key):
    registry = Registry(max_incoming_message_size=256 * 1024, max_outgoing_message_size=4 << 20)

    async def body(echo):
        return len(await echo.echo("x" * 100_000)), len(await echo.text(2_000_000))

    assert call(registry, key, body) == (100_000, 2_000_000)


@pytest.mark.parametrize(
    "send, code",
    [
        (lambda echo: echo.echo("x" * 100_000), "incoming_too_long"),
        (lambda echo: echo.text(2_000_000), "outgoing_too_long"),
    ],
)
def test_the_default_message_sizes_refuse_larger_messages(key, send, code):
    async def body(echo):
        with pytest.raises(RivetError) as raised:
            await send(echo)
        return raised.value.group, raised.value.code

    assert call(Registry(), key, body) == ("message", code)


def test_wait_ready_then_the_count_follows_the_actors(key):
    async def main():
        # A pool of its own, which the local engine creates, set in code.
        registry = Registry(pool_name=f"py-count-{key}")
        registry.register("echo", Echo)
        counts = []
        registry.on_active_actor_count_change(counts.append)
        serving = asyncio.ensure_future(registry.serve())
        await registry.wait_ready()
        before = registry.active_actor_count()
        async with Client(BASE_URL, pool_name=f"py-count-{key}") as client:
            await client.get_or_create("echo", key).echo(1)
            await client.get_or_create("echo", key + "-2").echo(2)
        during = registry.active_actor_count()
        registry.shutdown()
        await serving
        return before, during, registry.active_actor_count(), counts

    before, during, after, counts = asyncio.run(main())
    assert (before, during, after) == (0, 2, 0)
    # Changes may coalesce, but the counts start and end at zero and reach two.
    assert counts[0] == 0 and counts[-1] == 0 and 2 in counts


class Notes(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute("CREATE TABLE IF NOT EXISTS notes (body TEXT)")

    @action
    async def add(self, body):
        await self.ctx.sql.execute("INSERT INTO notes (body) VALUES (?)", body)
        rows = await self.ctx.sql.execute("SELECT body FROM notes")
        return [row["body"] for row in rows]

    @action
    def native_metrics(self):
        metrics = self.ctx.sql.native_metrics()
        return None if metrics is None else dataclasses.asdict(metrics)


def add_a_note(registry, key):
    """Adds a note to a `Notes` actor of `registry`. Returns the notes and the actor's native
    SQLite metrics."""
    registry.register("notes", Notes)

    async def main():
        async with serve(registry) as client:
            notes = client.get_or_create("notes", key)
            return await notes.add("first"), await notes.native_metrics()

    return asyncio.run(main())


def test_local_sqlite_reports_the_native_metrics_of_its_engine(key):
    notes, metrics = add_a_note(Registry(), key)
    assert notes == ["first"]
    assert metrics["commit_count"] >= 1
    assert metrics["db_size_pages"] >= 1


def test_remote_sqlite_runs_the_sql_in_the_engine_so_there_are_no_native_metrics(key):
    assert add_a_note(Registry(sqlite="remote"), key) == (["first"], None)


def test_sqlite_profiling_without_the_histogram_counts_each_query(key):
    # Not other buckets: the process keeps the first buckets an actor sets.
    profiling = SqliteProfiling(metrics=SqliteProfilingMetrics(duration_histogram=False))
    registry = Registry()
    registry.register("counted_notes", Notes, options=ActorOptions(sqlite_profiling=profiling))
    registry.register("timed_notes", Notes)

    async def main():
        async with serve(registry) as client:
            await client.get_or_create("counted_notes", key).add("first")
            await client.get_or_create("timed_notes", key).add("first")
        return registry.prometheus_metrics().text()

    text = asyncio.run(main())

    def series(name, actor):
        return re.search(rf'^rivet_rivetkit_sqlite_{name}\{{[^}}]*actor_name="{actor}"', text, re.M)

    assert series("operations_total", "counted_notes")
    assert not series("duration_seconds_bucket", "counted_notes")
    assert series("duration_seconds_bucket", "timed_notes")
    assert not series("operations_total", "timed_notes")

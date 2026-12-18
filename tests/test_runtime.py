from __future__ import annotations

import asyncio
import logging

import pytest
from fakes import FakeActionEvent, FakeCleanupEvent, FakeStart

from rivetkit import Actor, RivetError, UserError, action
from rivetkit._runtime import run_actor
from rivetkit.actor import define_actor


class Counter(Actor):
    def __init__(self, ctx):
        super().__init__(ctx)
        self.count = 0

    @action
    def add(self, amount=1):
        self.count += amount
        return self.count

    @action
    async def add_later(self, amount):
        await asyncio.sleep(0)
        self.count += amount
        return self.count

    @action(name="getCount")
    def get_count(self):
        return self.count

    def helper(self):
        return "not an action"

    @action
    def explode(self):
        raise ValueError("secret detail")

    @action
    def refuse(self, amount):
        raise UserError("amount must be positive", code="bad_amount", metadata={"amount": amount})

    @action
    def unencodable(self):
        return {1, 2}


async def serve(cls, *events, start=None):
    """Runs one actor start over `events`. Once every event is answered, closes the channel, as
    core does after the actor stops, and waits for the receive loop to end."""
    start = start or FakeStart()
    for event in events:
        start.events.push(event)
    loop = asyncio.create_task(run_actor(define_actor("counter", cls), start))
    for event in events:
        await event.settled.wait()
    start.events.close()
    await loop
    return start


def call(cls, name, *args):
    """The result of one action call, or the exception it failed with, raised."""

    async def main():
        event = FakeActionEvent(name, *args)
        await serve(cls, event)
        return await event.result()

    return asyncio.run(main())


def test_sync_and_async_actions_reply_with_their_values():
    assert call(Counter, "add", 2) == 2
    assert call(Counter, "add_later", 3) == 3


@pytest.mark.parametrize("raw_args", [b"", b"\xf6", b"\x80"])
def test_empty_null_or_empty_array_arguments_mean_no_arguments(raw_args):
    async def main():
        event = FakeActionEvent("add", raw_args=raw_args)
        await serve(Counter, event)
        return await event.result()

    assert asyncio.run(main()) == 1


def test_wire_name_override():
    assert call(Counter, "getCount") == 0
    with pytest.raises(RivetError) as raised:
        call(Counter, "get_count")
    assert raised.value.code == "action_not_found"


@pytest.mark.parametrize("name", ["missing", "helper", "__init__", "on_migrate"])
def test_unknown_or_unmarked_action_is_not_found(name, caplog):
    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        with pytest.raises(RivetError) as raised:
            call(Counter, name)
    assert caplog.records == []
    assert (raised.value.group, raised.value.code) == ("actor", "action_not_found")
    assert raised.value.message == f"Action `{name}` was not found."


def test_user_error_reaches_the_reply_untouched(caplog):
    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        with pytest.raises(UserError) as raised:
            call(Counter, "refuse", -1)
    assert (raised.value.group, raised.value.code) == ("user", "bad_amount")
    assert raised.value.metadata == {"amount": -1}
    assert caplog.records == []


def test_plain_exception_fails_the_reply_and_logs_its_traceback(caplog):
    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        with pytest.raises(ValueError, match="secret detail"):
            call(Counter, "explode")
    [record] = caplog.records
    assert record.exc_info is not None and record.exc_info[0] is ValueError


def test_structured_error_other_than_user_error_logs_its_traceback(caplog):
    class Broken(Actor):
        @action
        def query(self):
            raise RivetError("core", "internal_error", "no such table: missing")

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        with pytest.raises(RivetError, match="no such table"):
            call(Broken, "query")
    [record] = caplog.records
    assert record.exc_info is not None and record.exc_info[0] is RivetError


def test_output_outside_the_value_model_fails(caplog):
    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        with pytest.raises(TypeError):
            call(Counter, "unencodable")
    assert len(caplog.records) == 1


def test_wrong_argument_count_fails():
    with pytest.raises(TypeError):
        call(Counter, "add", 1, 2, 3)


def test_start_order_is_construct_then_ready_then_events():
    order = []

    class Recorder(Actor):
        def __init__(self, ctx):
            super().__init__(ctx)
            order.append("init")

        @action
        def ping(self):
            order.append("ping")

    async def main():
        start = FakeStart()
        start.log = order
        await serve(Recorder, FakeActionEvent("ping"), start=start)

    asyncio.run(main())
    assert order == ["init", "ready", "ping"]


def test_context_identity_reaches_the_actor():
    class Who(Actor):
        @action
        def who(self):
            ctx = self.ctx
            return [ctx.actor_id, ctx.name, list(ctx.key), ctx.region]

    assert call(Who, "who") == ["actor-1", "counter", ["key-1"], "local"]


def test_actions_interleave_at_each_await():
    class Gate(Actor):
        def __init__(self, ctx):
            super().__init__(ctx)
            self.opened = asyncio.Event()

        @action
        async def wait(self):
            await self.opened.wait()
            return "passed"

        @action
        def open(self):
            self.opened.set()
            return "opened"

    async def main():
        waiting, opening = FakeActionEvent("wait"), FakeActionEvent("open")
        await serve(Gate, waiting, opening)
        return [await waiting.result(), await opening.result()]

    assert asyncio.run(main()) == ["passed", "opened"]


def test_cleanup_is_answered_and_the_loop_runs_until_the_channel_closes():
    async def main():
        cleanup, late = FakeCleanupEvent("sleep"), FakeActionEvent("add", 4)
        await serve(Counter, cleanup, late)
        return cleanup.outcome, await late.result()

    assert asyncio.run(main()) == (("done", None), 4)


def test_unfinished_actions_are_cancelled_with_an_error_reply_when_the_channel_closes():
    class Slow(Actor):
        @action
        async def hang(self):
            await asyncio.Event().wait()

    async def main():
        started, queued = FakeActionEvent("hang"), FakeActionEvent("hang")
        start = FakeStart()
        start.events.push(started)
        loop = asyncio.create_task(run_actor(define_actor("slow", Slow), start))
        await asyncio.sleep(0.01)
        # The second action is cancelled before its task ever runs.
        start.events.push(queued)
        start.events.close()
        await loop
        return started.outcome, queued.outcome

    outcomes = asyncio.run(main())
    for kind, exc in outcomes:
        assert kind == "fail"
        assert (exc.group, exc.code) == ("actor", "shutdown_timeout")


def test_constructor_failure_reaches_fail_with_its_cause_and_is_logged(caplog):
    class Broken(Actor):
        def __init__(self, ctx):
            raise RuntimeError("bad config")

    async def main():
        start = FakeStart()
        with pytest.raises(RuntimeError, match="bad config"):
            await run_actor(define_actor("broken", Broken), start)
        return start

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        start = asyncio.run(main())
    assert start.log == ["fail"]
    kind, exc = start.startup.outcome
    assert kind == "fail" and str(exc) == "bad config"
    [record] = caplog.records
    assert record.exc_info is not None


class Migrated(Actor):
    async def on_migrate(self):
        await self.ctx.sql.execute("CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY, count INTEGER)")
        await self.ctx.sql.execute("INSERT OR IGNORE INTO counter VALUES (1, 0)")

    @action
    async def increment(self, amount=1):
        result = await self.ctx.sql.execute(
            "UPDATE counter SET count = count + ? WHERE id = 1 RETURNING count", amount
        )
        return result.one()["count"]


def test_on_migrate_runs_in_the_migration_transaction_before_ready():
    async def main():
        start = FakeStart()
        event = FakeActionEvent("increment", 5)
        await serve(Migrated, event, start=start)
        return start, await event.result()

    start, output = asyncio.run(main())
    assert output == 5
    log = start.ctx.sql.log
    assert log[0] == ("begin", "rivetkit-migration", 300_000)
    assert [entry[0] for entry in log[1:4]] == ["tx", "tx", "commit"]
    assert log[4][0] == "db"
    assert start.log == ["ready"]


def test_on_migrate_is_skipped_when_not_overridden():
    async def main():
        start = FakeStart()
        await serve(Counter, FakeActionEvent("add"), start=start)
        return start

    assert asyncio.run(main()).ctx.sql.log == []


def test_on_migrate_failure_rolls_back_and_fails_the_start(caplog):
    class BadMigration(Actor):
        async def on_migrate(self):
            await self.ctx.sql.execute("CREATE TABLE half (id INTEGER)")
            raise RuntimeError("migration broke")

    async def main():
        start = FakeStart()
        with pytest.raises(RuntimeError, match="migration broke"):
            await run_actor(define_actor("bad", BadMigration), start)
        return start

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        start = asyncio.run(main())
    assert start.log == ["fail"]
    assert str(start.startup.outcome[1]) == "migration broke"
    assert start.ctx.sql.log[-1] == ("rollback",)
    assert start.ctx.sql.rows("SELECT name FROM sqlite_master WHERE name = 'half'") == []
    [record] = caplog.records
    assert record.exc_info is not None


def test_on_migrate_that_overruns_its_timeout_fails_the_start(monkeypatch):
    import rivetkit._runtime as runtime

    monkeypatch.setattr(runtime, "MIGRATION_HOOK_TIMEOUT", 0.01)

    class Hangs(Actor):
        async def on_migrate(self):
            await asyncio.Event().wait()

    async def main():
        start = FakeStart()
        with pytest.raises(asyncio.TimeoutError):
            await run_actor(define_actor("hangs", Hangs), start)
        return start

    start = asyncio.run(main())
    assert start.log == ["fail"]
    assert start.ctx.sql.log[-1] == ("rollback",)

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta

import cbor2
import pytest
from fakes import (
    FakeActionEvent,
    FakeCleanupEvent,
    FakeConn,
    FakeContext,
    FakeFireInfo,
    FakeStart,
    on_context,
    running,
    serve,
)

from rivetkit import Actor, ActorOptions, Fork, ForkLink, RivetError, UserError, action
from rivetkit import _runtime, context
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
        return object()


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


def recorder(order):
    """An actor class that records its construction, each start hook and `ping` in `order`."""

    class Room(Actor):
        def __init__(self, ctx):
            super().__init__(ctx)
            order.append("init")

        async def on_migrate(self, is_new):
            order.append(("on_migrate", is_new))

        async def on_create(self, input):
            order.append(("on_create", input))

        async def on_fork(self, fork):
            order.append(("on_fork", fork))

        async def on_wake(self):
            order.append("on_wake")

        @action
        def ping(self):
            order.append("ping")

    return Room


FORK = (("source-1", ("doc", "2"), 1_700_000_000_250), cbor2.dumps({"title": "Copy"}))
"""A native fork start: the source's ID and key, when it was forked and the CBOR input."""


@pytest.mark.parametrize(
    "raw_input, decoded", [(cbor2.dumps({"topic": "rust"}), {"topic": "rust"}), (None, None)]
)
def test_a_new_actor_runs_every_start_hook_in_order_then_ready_then_events(raw_input, decoded):
    order = []

    async def main():
        start = FakeStart(input=raw_input, log=order)
        await serve(recorder(order), FakeActionEvent("ping"), start=start)

    asyncio.run(main())
    assert order == [
        "init",
        ("on_migrate", True),
        ("on_create", decoded),
        "on_wake",
        "ready",
        "ping",
    ]


def test_an_existing_actor_skips_on_create():
    order = []

    async def main():
        start = FakeStart(input=cbor2.dumps(7), is_new=False, log=order)
        await serve(recorder(order), FakeActionEvent("ping"), start=start)

    asyncio.run(main())
    assert order == ["init", ("on_migrate", False), "on_wake", "ready", "ping"]


@pytest.mark.parametrize("is_new, marked", [(True, ["initialized"]), (False, [])])
def test_a_new_actor_is_marked_initialized_after_on_create_even_when_on_wake_fails(is_new, marked):
    order = []

    class WakeFails(Actor):
        async def on_create(self, input):
            order.append("on_create")

        async def on_wake(self):
            order.append("on_wake")
            raise RuntimeError("on_wake broke")

    async def main():
        start = FakeStart(is_new=is_new, ctx=FakeContext(log=order))
        with pytest.raises(RuntimeError, match="on_wake broke"):
            await run_actor(define_actor("wake_fails", WakeFails), start)

    asyncio.run(main())
    created = ["on_create"] if is_new else []
    assert order == [*created, *marked, "on_wake"]


@pytest.mark.parametrize("is_new", [True, False])
@pytest.mark.parametrize(
    "raw_input, decoded", [(cbor2.dumps({"title": "Copy"}), {"title": "Copy"}), (None, None)]
)
def test_a_fork_runs_on_fork_after_on_create_if_new_and_before_on_wake(is_new, raw_input, decoded):
    order = []

    async def main():
        start = FakeStart(input=None, is_new=is_new, fork=(FORK[0], raw_input), log=order)
        await serve(recorder(order), FakeActionEvent("ping"), start=start)

    asyncio.run(main())
    fork = Fork(actor_id="source-1", key=("doc", "2"), forked_at=1_700_000_000.25, input=decoded)
    created = [("on_create", None)] if is_new else []
    assert order == [
        "init",
        ("on_migrate", is_new),
        *created,
        ("on_fork", fork),
        "on_wake",
        "ready",
        "ping",
    ]


def test_an_actor_without_on_fork_starts_as_usual_on_a_fork():
    async def main():
        start = FakeStart(fork=FORK)
        event = FakeActionEvent("add", 2)
        await serve(Counter, event, start=start)
        return start.log, await event.result()

    assert asyncio.run(main()) == (["ready"], 2)


def test_start_hooks_have_the_node_binding_limits():
    assert (_runtime.ON_CREATE_TIMEOUT, _runtime.ON_WAKE_TIMEOUT) == (5.0, 30.0)


@pytest.mark.parametrize(
    "hook, limit",
    [
        ("on_create", "ON_CREATE_TIMEOUT"),
        ("on_fork", "ON_CREATE_TIMEOUT"),
        ("on_wake", "ON_WAKE_TIMEOUT"),
    ],
)
def test_a_start_hook_past_its_limit_fails_the_start_with_callback_timed_out(
    monkeypatch, hook, limit
):
    monkeypatch.setattr(_runtime, limit, 0.01)

    async def hang(self, *args):
        await asyncio.Event().wait()

    Hangs = type("Hangs", (Actor,), {hook: hang})

    async def main():
        start = FakeStart(fork=FORK)
        with pytest.raises(RivetError):
            await asyncio.wait_for(run_actor(define_actor("hangs", Hangs), start), 5)
        return start

    start = asyncio.run(main())
    assert start.log == ["fail"]
    exc = start.startup.outcome[1]
    assert (exc.group, exc.code) == ("actor", "callback_timed_out")
    assert exc.message == f"callback `{hook}` timed out after 10 ms"
    assert exc.metadata == {"callback_name": hook, "duration_ms": 10}


def test_fork_chain_is_the_forks_behind_the_actor_oldest_first():
    async def body(ctx, native):
        never_forked = ctx.fork_chain
        native.fork_chain = [("first", ("doc", "1"), 1_000), ("second", (), 2_500)]
        return never_forked, ctx.fork_chain

    assert on_context(body) == (
        (),
        (ForkLink("first", ("doc", "1"), 1.0), ForkLink("second", (), 2.5)),
    )


@pytest.mark.parametrize("hook", ["on_create", "on_fork", "on_wake"])
def test_a_failing_start_hook_fails_the_start_with_its_cause_and_is_logged(hook, caplog):
    async def broken(self, *args):
        raise RuntimeError(f"{hook} broke")

    cls = type("Broken", (Actor,), {hook: broken})

    async def main():
        start = FakeStart(fork=FORK)
        with pytest.raises(RuntimeError):
            await run_actor(define_actor("broken", cls), start)
        return start

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        start = asyncio.run(main())
    assert start.log == ["fail"]
    assert str(start.startup.outcome[1]) == f"{hook} broke"
    [record] = caplog.records
    assert record.exc_info is not None


def test_context_identity_reaches_the_actor():
    class Who(Actor):
        @action
        def who(self):
            ctx = self.ctx
            return [ctx.actor_id, ctx.name, list(ctx.key), ctx.namespace, ctx.region]

    assert call(Who, "who") == ["actor-1", "counter", ["key-1"], "default", "local"]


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


def test_a_running_cleanup_hook_does_not_hold_up_actions():
    async def main():
        entered, release = asyncio.Event(), asyncio.Event()

        class Sleepy(Counter):
            async def on_sleep(self):
                entered.set()
                await release.wait()

        async with running(Sleepy) as start:
            cleanup = start.events.push(FakeCleanupEvent("sleep"))
            await entered.wait()
            during = await start.events.push(FakeActionEvent("add", 2)).result()
            assert cleanup.outcome is None
            release.set()
            await cleanup.answered()
        return during, cleanup.outcome

    assert asyncio.run(main()) == (2, ("done", None))


def test_unfinished_actions_fail_with_actor_stopping_when_the_channel_closes():
    class Slow(Actor):
        @action
        async def hang(self):
            await asyncio.Event().wait()

    async def main():
        async with running(Slow) as start:
            started = start.events.push(FakeActionEvent("hang"))
            await asyncio.sleep(0.01)
            # The second action is cancelled before its task ever runs.
            queued = start.events.push(FakeActionEvent("hang"))
        return started.outcome, queued.outcome

    outcomes = asyncio.run(main())
    for kind, exc in outcomes:
        assert kind == "fail"
        assert (exc.group, exc.code, exc.message) == ("actor", "stopping", "Actor is stopping.")


def test_a_task_that_swallows_its_cancellation_does_not_hold_the_actor_end(monkeypatch, caplog):
    monkeypatch.setattr(context, "STOP_WAIT", 0.05)

    async def main():
        entered, release = asyncio.Event(), asyncio.Event()
        cancelled = []

        class Stubborn(Actor):
            @action
            async def stubborn(self):
                self.ctx.wait_until(self._background())
                entered.set()
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    pass
                await release.wait()

            async def _background(self):
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    cancelled.append("background")
                    raise

        async with running(Stubborn) as start:
            event = start.events.push(FakeActionEvent("stubborn"))
            await entered.wait()
        # The receive loop ended and the background task was still cancelled.
        stuck = event.outcome
        release.set()
        await asyncio.sleep(0)
        return stuck, cancelled

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        stuck, cancelled = asyncio.run(main())
    assert stuck is None
    assert cancelled == ["background"]
    [record] = caplog.records
    assert "an event task of actor 'counter' (actor-1) ignored its cancellation" in record.message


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
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY, count INTEGER)"
        )
        await self.ctx.sql.execute("INSERT OR IGNORE INTO counter VALUES (1, 0)")

    @action
    async def increment(self, amount=1):
        result = await self.ctx.sql.execute(
            "UPDATE counter SET count = count + ? WHERE id = 1 RETURNING count", amount
        )
        return result.one()["count"]


def test_on_migrate_runs_outside_any_transaction_before_ready():
    async def main():
        start = FakeStart()
        event = FakeActionEvent("increment", 5)
        await serve(Migrated, event, start=start)
        return start, await event.result()

    start, output = asyncio.run(main())
    assert output == 5
    assert [entry[0] for entry in start.ctx.sql.log] == ["db", "db", "db"]
    assert start.log == ["ready"]


def test_on_migrate_is_skipped_when_not_overridden():
    async def main():
        start = FakeStart()
        await serve(Counter, FakeActionEvent("add"), start=start)
        return start

    assert asyncio.run(main()).ctx.sql.log == []


def test_on_migrate_failure_keeps_its_writes_and_fails_the_start_without_on_destroy(caplog):
    destroyed = []

    class BadMigration(Actor):
        async def on_migrate(self, is_new):
            await self.ctx.sql.execute("CREATE TABLE half (id INTEGER)")
            raise RuntimeError("migration broke")

        async def on_destroy(self):
            destroyed.append(True)

    async def main():
        start = FakeStart()
        with pytest.raises(RuntimeError, match="migration broke"):
            await run_actor(define_actor("bad", BadMigration), start)
        return start

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        start = asyncio.run(main())
    assert start.log == ["fail"]
    assert str(start.startup.outcome[1]) == "migration broke"
    assert start.ctx.sql.rows("SELECT name FROM sqlite_master WHERE name = 'half'") != []
    assert destroyed == []
    [record] = caplog.records
    assert record.exc_info is not None


@pytest.mark.parametrize("reason, destroyed", [("destroy", [True]), ("sleep", [])])
def test_a_stop_during_on_migrate_cancels_it_and_a_destroy_runs_on_destroy(
    caplog, reason, destroyed
):
    order = []
    ctx = FakeContext()

    class Hangs(Actor):
        async def on_migrate(self, is_new):
            ctx.stop_start(reason)
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                order.append("on_migrate cancelled")
                raise

        async def on_wake(self):
            order.append("on_wake")

        async def on_destroy(self):
            order.append(("on_destroy", self.ctx.aborted))

    async def main():
        start = FakeStart(ctx=ctx)
        with pytest.raises(RivetError):
            await run_actor(define_actor("hangs", Hangs), start)
        return start

    with caplog.at_level(logging.INFO, logger="rivetkit"):
        start = asyncio.run(main())
    assert order == ["on_migrate cancelled", *[("on_destroy", True) for _ in destroyed]]
    assert start.log == ["fail"]
    exc = start.startup.outcome[1]
    assert (exc.group, exc.code) == ("actor", "stopping")
    # A stop is no failure, so the start is logged without a traceback.
    [record] = caplog.records
    assert (record.levelno, record.exc_info) == (logging.INFO, None)


def test_on_migrate_past_on_migrate_timeout_fails_the_start_with_callback_timed_out():
    class Hangs(Actor):
        async def on_migrate(self, is_new):
            await asyncio.Event().wait()

    async def main():
        start = FakeStart()
        with pytest.raises(RivetError):
            options = ActorOptions(on_migrate_timeout=0.01)
            # Bounded, so a runtime that ignored the option fails here instead of passing late.
            await asyncio.wait_for(run_actor(define_actor("hangs", Hangs, options), start), 5)
        return start

    start = asyncio.run(main())
    assert start.log == ["fail"]
    exc = start.startup.outcome[1]
    assert (exc.group, exc.code) == ("actor", "callback_timed_out")
    assert exc.message == "callback `on_migrate` timed out after 10 ms"
    assert exc.metadata == {"callback_name": "on_migrate", "duration_ms": 10}


def test_a_timedelta_limit_times_out_a_hook_as_the_same_number_of_seconds_does():
    class Hangs(Actor):
        async def on_migrate(self, is_new):
            await asyncio.Event().wait()

    async def main():
        start = FakeStart()
        with pytest.raises(RivetError):
            options = ActorOptions(on_migrate_timeout=timedelta(milliseconds=10))
            await asyncio.wait_for(run_actor(define_actor("hangs", Hangs, options), start), 5)
        return start

    exc = asyncio.run(main()).startup.outcome[1]
    assert exc.message == "callback `on_migrate` timed out after 10 ms"


def test_on_migrate_that_raises_timeout_error_itself_keeps_its_own_error():
    class Raises(Actor):
        async def on_migrate(self, is_new):
            raise asyncio.TimeoutError("the hook's own timeout")

    async def main():
        start = FakeStart()
        with pytest.raises(asyncio.TimeoutError, match="the hook's own timeout"):
            await run_actor(define_actor("raises", Raises), start)
        return start

    assert asyncio.run(main()).log == ["fail"]


def test_an_action_past_action_timeout_is_cancelled_and_fails_with_action_timed_out(caplog):
    cancelled = []

    class Slow(Actor):
        @action
        async def hang(self):
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.append("hang")
                raise

        @action
        def ping(self):
            return "pong"

    async def main():
        async with running(Slow, options=ActorOptions(action_timeout=0.01)) as start:
            slow = start.events.push(FakeActionEvent("hang"))
            await slow.answered()
            after = start.events.push(FakeActionEvent("ping"))
            await after.answered()
        return slow.outcome, await after.result()

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        (kind, exc), after = asyncio.run(main())
    assert kind == "fail"
    assert (exc.group, exc.code, exc.message) == ("actor", "action_timed_out", "Action timed out")
    assert cancelled == ["hang"]
    assert after == "pong"
    [record] = caplog.records
    assert record.exc_info is not None


@pytest.mark.parametrize("reason, hook", [("sleep", "on_sleep"), ("destroy", "on_destroy")])
def test_cleanup_runs_the_hook_of_its_reason_and_answers_done(reason, hook):
    ran = []

    class Room(Actor):
        async def on_sleep(self):
            ran.append("on_sleep")

        async def on_destroy(self):
            ran.append("on_destroy")

    async def main():
        cleanup = FakeCleanupEvent(reason)
        await serve(Room, cleanup)
        return cleanup.outcome

    assert asyncio.run(main()) == ("done", None)
    assert ran == [hook]


def test_a_failing_cleanup_hook_fails_the_event_with_its_cause_and_is_logged(caplog):
    class Broken(Actor):
        async def on_destroy(self):
            raise RuntimeError("cleanup broke")

    async def main():
        cleanup, late = FakeCleanupEvent("destroy"), FakeActionEvent("ping")
        await serve(Broken, cleanup, late)
        return cleanup.outcome, late.outcome

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        (kind, exc), (late_kind, _) = asyncio.run(main())
    assert kind == "fail" and str(exc) == "cleanup broke"
    assert late_kind == "fail"  # the loop kept serving: `ping` is not an action of `Broken`
    [record] = caplog.records
    assert record.exc_info is not None and record.exc_info[0] is RuntimeError


def test_the_shutdown_deadline_cancels_a_running_cleanup_hook_and_answers_done(caplog):
    async def main():
        entered = asyncio.Event()
        cancelled = []

        class Stuck(Actor):
            async def on_sleep(self):
                entered.set()
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    cancelled.append("on_sleep")
                    raise

        async with running(Stuck) as start:
            cleanup = start.events.push(FakeCleanupEvent("sleep"))
            await entered.wait()
            start.ctx.deadline.set()
            await cleanup.answered()
        return cleanup.outcome, cancelled

    with caplog.at_level(logging.WARNING, logger="rivetkit"):
        outcome, cancelled = asyncio.run(main())
    assert outcome == ("done", None)
    assert cancelled == ["on_sleep"]
    [record] = caplog.records
    assert record.levelno == logging.WARNING


def test_actions_run_on_through_the_shutdown_grace_period():
    async def main():
        entered, release = asyncio.Event(), asyncio.Event()

        class Slow(Actor):
            @action
            async def finish(self):
                entered.set()
                await release.wait()
                return self.ctx.aborted

        async with running(Slow) as start:
            running_action = start.events.push(FakeActionEvent("finish"))
            await entered.wait()
            start.ctx.abort.set()
            start.ctx.deadline.set()
            late = start.events.push(FakeActionEvent("finish"))
            release.set()
            outcomes = [await running_action.result(), await late.result()]
        return outcomes

    assert asyncio.run(main()) == [True, True]


def test_actions_read_aborted_and_ask_for_sleep_destroy_or_a_stop_with_an_error():
    class Room(Actor):
        @action
        def close(self):
            self.ctx.sleep()
            self.ctx.destroy()
            self.ctx.stop_with_error("boom")
            return self.ctx.aborted

    async def main():
        start = FakeStart()
        start.ctx.abort.set()
        event = FakeActionEvent("close")
        await serve(Room, event, start=start)
        return start.ctx.requests, await event.result()

    assert asyncio.run(main()) == (["sleep", "destroy", ("stop_with_error", "boom")], True)


class Wrapped(Counter):
    """A counter whose responses carry the action's name and arguments. `seen` records what
    the hook saw: the name, the args, the output, `ctx.conn` and `ctx.scheduled_fire`."""

    seen: list = []

    async def on_before_action_response(self, name, args, output):
        await asyncio.sleep(0)
        conn, fire = self.ctx.conn, self.ctx.scheduled_fire
        self.seen.append((name, args, output, conn and conn.id, fire and fire.id))
        if name == "add" and args == (13,):
            raise UserError("unlucky", code="unlucky")
        return {"name": name, "args": list(args), "output": output}


def test_on_before_action_response_replaces_the_output_and_sees_the_actions_invocation():
    fire = FakeFireInfo("at", "s-1", None, 1_700_000_000_000, 1_700_000_000_002)
    Wrapped.seen = []

    async def main():
        by_client = FakeActionEvent("add", 2, conn=FakeConn("c1"))
        scheduled = FakeActionEvent("add", 3, scheduled_fire=fire)
        async with running(Wrapped) as start:
            first = await start.events.push(by_client).result()
            second = await start.events.push(scheduled).result()
        return first, second

    first, second = asyncio.run(main())
    assert first == {"name": "add", "args": [2], "output": 2}
    assert second == {"name": "add", "args": [3], "output": 5}
    assert Wrapped.seen == [("add", (2,), 2, "c1", None), ("add", (3,), 5, None, "s-1")]


def test_an_error_from_on_before_action_response_fails_the_action():
    with pytest.raises(UserError) as raised:
        call(Wrapped, "add", 13)
    assert raised.value.code == "unlucky"


def test_on_before_action_response_does_not_run_after_an_action_that_raised():
    Wrapped.seen = []
    with pytest.raises(UserError):
        call(Wrapped, "refuse", -1)
    assert Wrapped.seen == []


def test_on_before_action_response_past_action_timeout_fails_with_action_timed_out():
    class Stuck(Counter):
        async def on_before_action_response(self, name, args, output):
            await asyncio.Event().wait()

    async def main():
        event = FakeActionEvent("add", 1)
        await serve(Stuck, event, options=ActorOptions(action_timeout=0.01))
        return event.outcome

    kind, exc = asyncio.run(main())
    assert kind == "fail"
    assert (exc.group, exc.code) == ("actor", "action_timed_out")

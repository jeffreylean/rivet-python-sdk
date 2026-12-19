"""Tracing: the work of an action or a plain request goes through the handle core bound to its
invocation, so it belongs to that invocation in traces. Driven through the fakes."""

from __future__ import annotations

import asyncio

from fakes import (
    FakeActionEvent,
    FakeCron,
    FakeDatabase,
    FakeRequestEvent,
    FakeSchedule,
    FakeStart,
    running,
    serve,
)

from rivetkit import Actor, Response, action


class Worker(Actor):
    """Does SQL, a schedule and a cron job in an action, in a transaction, and in `on_request`."""

    async def work(self):
        await self.ctx.sql.execute("SELECT 1")
        async with self.ctx.sql.transaction():
            await self.ctx.sql.execute("SELECT 2")
        await self.ctx.schedule.after(1, "later")
        await self.ctx.cron.every("tick", 60, "later")

    @action
    async def run(self):
        await self.work()

    async def on_request(self, request):
        await self.work()
        return Response(b"done")


def invocation_handle(start):
    """A handle core bound to one invocation of `start`'s actor, with a database, schedules and
    cron jobs of its own, so a test sees what went through it."""
    return start.ctx.bound(sql=FakeDatabase(), schedule=FakeSchedule(), cron=FakeCron())


def went_through(handle):
    return (
        [entry[0] for entry in handle.sql.log],
        [event.action for event in handle.schedule.events.values()],
        list(handle.cron.jobs),
    )


NOTHING = ([], [], [])
ALL_OF_IT = (["db", "begin", "tx", "commit"], ["later"], ["tick"])


def test_an_actions_sql_schedules_and_cron_jobs_go_through_its_invocation_handle():
    start = FakeStart()
    handle = invocation_handle(start)
    asyncio.run(serve(Worker, FakeActionEvent("run", ctx=handle), start=start))
    assert went_through(handle) == ALL_OF_IT
    assert went_through(start.ctx) == NOTHING


def test_a_plain_requests_sql_schedules_and_cron_jobs_go_through_its_invocation_handle():
    async def main():
        start = FakeStart()
        handle = invocation_handle(start)
        async with running(Worker, start=start):
            await start.events.push(FakeRequestEvent(start, ctx=handle)).answered()
        return start, handle

    start, handle = asyncio.run(main())
    assert went_through(handle) == ALL_OF_IT
    assert went_through(start.ctx) == NOTHING


def test_work_outside_an_invocation_goes_through_the_actors_own_handle():
    class Waking(Worker):
        async def on_wake(self):
            await self.work()

    start = asyncio.run(serve(Waking, start=FakeStart()))
    assert went_through(start.ctx) == ALL_OF_IT


def test_another_actors_context_used_in_an_action_keeps_its_own_handle():
    contexts = {}

    class Holder(Actor):
        def on_wake(self):
            contexts["holder"] = self.ctx

    class Borrower(Actor):
        @action
        async def borrow(self):
            await contexts["holder"].sql.execute("SELECT 1")

    async def main():
        holder, borrower = FakeStart(), FakeStart()
        handle = invocation_handle(borrower)
        async with running(Holder, start=holder):
            await holder.startup.answered()
            await serve(Borrower, FakeActionEvent("borrow", ctx=handle), start=borrower)
        return holder, handle

    holder, handle = asyncio.run(main())
    assert holder.ctx.sql.log == [("db", "SELECT 1")]
    assert handle.sql.log == []

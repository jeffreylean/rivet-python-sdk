"""Schedules: `ctx.schedule` and `ctx.scheduled_fire`, driven through the fakes."""

from __future__ import annotations

import asyncio
import math

import cbor2
import pytest
from fakes import FakeActionEvent, FakeConn, FakeContext, FakeFireInfo, serve

from rivetkit import Actor, ScheduledEventInfo, ScheduledFireInfo, action
from rivetkit.context import ActorContext


def run(body):
    """Runs `body(ctx, native)` on a context over a fresh fake and returns its result."""

    async def main():
        native = FakeContext()
        return await body(ActorContext(native), native)

    return asyncio.run(main())


def test_after_schedules_the_action_with_its_args_delay_seconds_from_core_now():
    async def body(ctx, native):
        id = await ctx.schedule.after(1.5, "remind", "tea", {"cups": 2})
        return id, await ctx.schedule.get(id), native.schedule.events[id]

    id, info, stored = run(body)
    # The fakes' clock is 1_700_000_000_000 ms.
    assert stored.run_at == 1_700_000_001_500
    assert cbor2.loads(stored.args) == ["tea", {"cups": 2}]
    assert info == ScheduledEventInfo(
        id=id, action="remind", args=["tea", {"cups": 2}], run_at=1_700_000_001.5
    )


def test_at_schedules_the_action_at_a_unix_time_in_seconds():
    async def body(ctx, native):
        id = await ctx.schedule.at(1_800_000_000.25, "remind")
        return await ctx.schedule.get(id), native.schedule.events[id]

    info, stored = run(body)
    assert stored.run_at == 1_800_000_000_250
    assert cbor2.loads(stored.args) == []
    assert (info.action, info.args, info.run_at) == ("remind", [], 1_800_000_000.25)


def test_list_gives_every_pending_schedule_and_cancel_removes_one():
    async def body(ctx, native):
        first = await ctx.schedule.after(10, "remind", "a")
        await ctx.schedule.at(1_800_000_000, "remind", "b")
        listed = await ctx.schedule.list()
        cancelled = await ctx.schedule.cancel(first)
        again = await ctx.schedule.cancel(first)
        return listed, cancelled, again, await ctx.schedule.get(first), await ctx.schedule.list()

    listed, cancelled, again, gone, left = run(body)
    assert [(info.action, info.args) for info in listed] == [("remind", ["a"]), ("remind", ["b"])]
    assert (cancelled, again, gone) == (True, False, None)
    assert [info.args for info in left] == [["b"]]


@pytest.mark.parametrize(
    "method, value",
    [
        ("after", -1),
        ("after", math.nan),
        ("after", math.inf),
        ("at", math.nan),
        ("at", math.inf),
        ("at", -math.inf),
    ],
)
def test_a_delay_or_time_that_cannot_be_scheduled_raises_value_error_and_schedules_nothing(
    method, value
):
    async def body(ctx, native):
        with pytest.raises(ValueError):
            await getattr(ctx.schedule, method)(value, "remind")
        return await ctx.schedule.list()

    assert run(body) == []


def test_after_zero_seconds_is_allowed():
    async def body(ctx, native):
        id = await ctx.schedule.after(0, "remind")
        return native.schedule.events[id].run_at

    assert run(body) == 1_700_000_000_000


def reporter(seen):
    """An actor class that records `ctx.scheduled_fire` and the caller's ID in `seen`: in
    `on_wake`, and in each `report`. Two calls of `report` wait for each other, so they run at
    once."""

    class Reporter(Actor):
        def __init__(self, ctx):
            super().__init__(ctx)
            self.arrived = 0
            self.both = asyncio.Event()

        async def on_wake(self):
            seen["on_wake"] = self.ctx.scheduled_fire

        @action
        async def report(self, label):
            self.arrived += 1
            if self.arrived == 2:
                self.both.set()
            await self.both.wait()
            conn = self.ctx.conn
            seen[label] = (self.ctx.scheduled_fire, None if conn is None else conn.id)

    return Reporter


def test_actions_running_at_once_each_see_the_schedule_that_runs_them():
    seen = {}
    daily = FakeFireInfo("cron", "cron:daily", "daily", 1_700_000_000_000, 1_700_000_000_250)
    once = FakeFireInfo("at", "a1b2", None, 1_700_000_005_000, 1_700_000_005_001)
    asyncio.run(
        serve(
            reporter(seen),
            FakeActionEvent("report", "daily", scheduled_fire=daily),
            FakeActionEvent("report", "once", scheduled_fire=once),
        )
    )
    assert seen == {
        "on_wake": None,
        "daily": (
            ScheduledFireInfo("cron", "cron:daily", "daily", 1_700_000_000.0, 1_700_000_000.25),
            None,
        ),
        "once": (ScheduledFireInfo("at", "a1b2", None, 1_700_000_005.0, 1_700_000_005.001), None),
    }


def test_a_client_call_running_beside_a_scheduled_one_sees_no_fire_info_and_its_caller():
    seen = {}
    every = FakeFireInfo("every", "cron:tick", "tick", 1_700_000_000_000, 1_700_000_000_000)
    asyncio.run(
        serve(
            reporter(seen),
            FakeActionEvent("report", "scheduled", scheduled_fire=every),
            FakeActionEvent("report", "client", conn=FakeConn("ann")),
        )
    )
    assert seen["scheduled"] == (
        ScheduledFireInfo("every", "cron:tick", "tick", 1_700_000_000.0, 1_700_000_000.0),
        None,
    )
    assert seen["client"] == (None, "ann")

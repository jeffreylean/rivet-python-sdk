"""Schedules and cron jobs: `ctx.schedule`, `ctx.cron` and `ctx.scheduled_fire`, driven through
the fakes."""

from __future__ import annotations

import asyncio
import math
from datetime import datetime, timedelta, timezone

import cbor2
import pytest
from fakes import (
    FakeActionEvent,
    FakeConn,
    FakeCronFire,
    FakeCronJob,
    FakeFireInfo,
    on_context,
    serve,
)

from rivetkit import (
    Actor,
    CronJobInfo,
    RivetError,
    ScheduledEventInfo,
    ScheduledFireInfo,
    UserError,
    action,
)


def test_after_schedules_the_action_with_its_args_delay_seconds_from_core_now():
    async def body(ctx, native):
        id = await ctx.schedule.after(1.5, "remind", "tea", {"cups": 2})
        return id, await ctx.schedule.get(id), native.schedule.events[id]

    id, info, stored = on_context(body)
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

    info, stored = on_context(body)
    assert stored.run_at == 1_800_000_000_250
    assert cbor2.loads(stored.args) == []
    assert (info.action, info.args, info.run_at) == ("remind", [], 1_800_000_000.25)


def test_after_takes_a_timedelta():
    async def body(ctx, native):
        id = await ctx.schedule.after(timedelta(minutes=2, milliseconds=5), "remind")
        return native.schedule.events[id].run_at

    assert on_context(body) == 1_700_000_120_005


def test_at_takes_a_datetime_with_a_timezone():
    async def body(ctx, native):
        plus_two = timezone(timedelta(hours=2))
        id = await ctx.schedule.at(datetime(2027, 1, 15, 10, 0, 0, 250_000, plus_two), "remind")
        return await ctx.schedule.get(id), native.schedule.events[id]

    info, stored = on_context(body)
    instant = datetime(2027, 1, 15, 8, 0, 0, 250_000, timezone.utc).timestamp()
    assert stored.run_at == round(instant * 1000)
    assert info.run_at == instant


def test_at_rejects_a_datetime_without_a_timezone_and_schedules_nothing():
    async def body(ctx, native):
        with pytest.raises(ValueError, match="timezone"):
            await ctx.schedule.at(datetime(2027, 1, 15, 10, 0), "remind")
        return await ctx.schedule.list()

    assert on_context(body) == []


def test_list_gives_every_pending_schedule_and_cancel_removes_one():
    async def body(ctx, native):
        first = await ctx.schedule.after(10, "remind", "a")
        await ctx.schedule.at(1_800_000_000, "remind", "b")
        listed = await ctx.schedule.list()
        cancelled = await ctx.schedule.cancel(first)
        again = await ctx.schedule.cancel(first)
        return listed, cancelled, again, await ctx.schedule.get(first), await ctx.schedule.list()

    listed, cancelled, again, gone, left = on_context(body)
    assert [(info.action, info.args) for info in listed] == [("remind", ["a"]), ("remind", ["b"])]
    assert (cancelled, again, gone) == (True, False, None)
    assert [info.args for info in left] == [["b"]]


@pytest.mark.parametrize(
    "method, value",
    [
        ("after", -1),
        ("after", math.nan),
        ("after", math.inf),
        ("after", timedelta(seconds=-1)),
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

    assert on_context(body) == []


def test_after_zero_seconds_is_allowed():
    async def body(ctx, native):
        id = await ctx.schedule.after(0, "remind")
        return native.schedule.events[id].run_at

    assert on_context(body) == 1_700_000_000_000


def test_every_sets_a_job_with_its_interval_in_seconds():
    async def body(ctx, native):
        await ctx.cron.every("tick", 7.5, "tick", args=["fast", 1])
        return await ctx.cron.get("tick"), native.cron.jobs["tick"]

    job, stored = on_context(body)
    assert (stored.interval_ms, cbor2.loads(stored.args)) == (7_500, ["fast", 1])
    assert job == CronJobInfo(
        name="tick",
        kind="every",
        action="tick",
        args=["fast", 1],
        next_run_at=1_700_000_007.5,
        last_run_at=None,
        expression=None,
        timezone=None,
        interval=7.5,
        max_history=100,
    )


def test_every_takes_a_timedelta():
    async def body(ctx, native):
        await ctx.cron.every("tick", timedelta(minutes=1, seconds=30), "tick")
        return (await ctx.cron.get("tick")).interval, native.cron.jobs["tick"].interval_ms

    assert on_context(body) == (90.0, 90_000)


def test_set_passes_the_expression_timezone_and_history_limit():
    async def body(ctx, native):
        await ctx.cron.set(
            "daily", "0 9 * * *", "report", args=("sales",), timezone="Asia/Tokyo", max_history=5
        )
        await ctx.cron.set("weekly", "0 9 * * 1", "report")
        return await ctx.cron.get("daily"), native.cron.jobs["weekly"]

    job, weekly = on_context(body)
    assert job == CronJobInfo(
        name="daily",
        kind="cron",
        action="report",
        args=["sales"],
        next_run_at=1_700_000_060.0,
        last_run_at=None,
        expression="0 9 * * *",
        timezone="Asia/Tokyo",
        interval=None,
        max_history=5,
    )
    # None reaches core, which picks UTC, 100 and no arguments.
    assert (weekly.timezone, weekly.max_history, cbor2.loads(weekly.args)) == ("UTC", 100, [])


def test_a_job_that_ran_gives_its_last_run_in_seconds():
    async def body(ctx, native):
        native.cron.jobs["tick"] = FakeCronJob(
            "tick",
            "every",
            "tick",
            b"\x80",
            next_run_at=1_700_000_010_000,
            max_history=100,
            last_run_at=1_700_000_005_250,
            interval_ms=5_000,
        )
        return await ctx.cron.get("tick")

    job = on_context(body)
    assert (job.next_run_at, job.last_run_at, job.interval) == (
        1_700_000_010.0,
        1_700_000_005.25,
        5.0,
    )


def test_list_gives_every_job_and_delete_removes_one():
    async def body(ctx, native):
        await ctx.cron.every("tick", 5, "tick")
        await ctx.cron.set("daily", "0 9 * * *", "report")
        listed = await ctx.cron.list()
        deleted, again = await ctx.cron.delete("tick"), await ctx.cron.delete("tick")
        return listed, deleted, again, await ctx.cron.get("tick"), await ctx.cron.list()

    listed, deleted, again, gone, left = on_context(body)
    assert [(job.name, job.kind) for job in listed] == [("tick", "every"), ("daily", "cron")]
    assert (deleted, again, gone) == (True, False, None)
    assert [job.name for job in left] == ["daily"]


@pytest.mark.parametrize("interval", [0, -5, math.nan, math.inf, timedelta(0), timedelta(days=-1)])
def test_an_interval_that_is_not_positive_and_finite_raises_value_error_and_sets_nothing(
    interval,
):
    async def body(ctx, native):
        with pytest.raises(ValueError):
            await ctx.cron.every("tick", interval, "tick")
        return await ctx.cron.list()

    assert on_context(body) == []


def test_history_gives_each_run_in_seconds_and_rebuilds_the_error_it_failed_with():
    async def body(ctx, native):
        native.cron.runs["daily"] = [
            FakeCronFire(
                "report",
                1_700_000_060_000,
                1_700_000_060_005,
                1_700_000_060_500,
                "error",
                ("user", "no_sales", "no sales today", '{"day": "monday"}'),
            ),
            FakeCronFire(
                "report",
                1_700_000_000_000,
                1_700_000_000_005,
                None,
                "error",
                ("actor", "internal_error", "An internal error occurred", None),
            ),
            FakeCronFire("report", 1_699_999_940_000, 1_699_999_940_001, 1_699_999_940_100, "ok"),
        ]
        return await ctx.cron.history("daily"), await ctx.cron.history("daily", limit=1)

    fires, limited = on_context(body)
    assert len(fires) == 3 and len(limited) == 1
    user, internal, ok = fires
    assert (user.action, user.scheduled_at, user.fired_at, user.finished_at, user.result) == (
        "report",
        1_700_000_060.0,
        1_700_000_060.005,
        1_700_000_060.5,
        "error",
    )
    assert isinstance(user.error, UserError)
    assert (user.error.code, user.error.message, user.error.metadata) == (
        "no_sales",
        "no sales today",
        {"day": "monday"},
    )
    assert isinstance(internal.error, RivetError) and not isinstance(internal.error, UserError)
    assert (internal.error.group, internal.error.code, internal.error.metadata) == (
        "actor",
        "internal_error",
        None,
    )
    assert (internal.finished_at, ok.result, ok.error) == (None, "ok", None)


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

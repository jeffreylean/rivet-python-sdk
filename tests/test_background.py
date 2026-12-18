"""Background work: `ctx.keep_awake`, `ctx.wait_until` and `ctx.abort_signal`, driven through the
fakes."""

from __future__ import annotations

import asyncio
import logging

import pytest
from fakes import FakeActionEvent, FakeStart, on_context, running

from rivetkit import Actor, action
from rivetkit._runtime import run_actor
from rivetkit.actor import define_actor


def test_keep_awake_holds_its_region_until_the_task_ends_and_the_task_gives_the_result():
    async def body(ctx, native):
        gate = asyncio.Event()

        async def work():
            await gate.wait()
            return "done"

        task = ctx.keep_awake(work())
        await asyncio.sleep(0.01)
        [region] = native.regions
        during = (region.kind, region.releases, task.done())
        gate.set()
        return during, await task, region.releases

    assert on_context(body) == (("keep_awake", 0, False), "done", 1)


def test_a_failing_keep_awake_task_releases_its_region_once_and_is_logged(caplog):
    async def body(ctx, native):
        async def work():
            raise ValueError("upload failed")

        task = ctx.keep_awake(work())
        await asyncio.wait([task])
        return native.regions

    with caplog.at_level(logging.WARNING, logger="rivetkit"):
        [region] = on_context(body)
    assert region.releases == 1
    [record] = caplog.records
    assert record.levelno == logging.WARNING
    assert record.exc_info is not None and record.exc_info[0] is ValueError


def test_a_cancelled_keep_awake_task_releases_its_region_once_without_a_log(caplog):
    async def body(ctx, native):
        task = ctx.keep_awake(asyncio.Event().wait())
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.wait([task])
        return native.regions

    with caplog.at_level(logging.WARNING, logger="rivetkit"):
        [region] = on_context(body)
    assert region.releases == 1
    assert caplog.records == []


def test_keep_awake_returns_a_future_it_is_given_as_it_is():
    async def body(ctx, native):
        future = asyncio.get_running_loop().create_future()
        same = ctx.keep_awake(future) is future
        future.set_result(7)
        await asyncio.sleep(0)
        return same, [(region.kind, region.releases) for region in native.regions]

    assert on_context(body) == (True, [("keep_awake", 1)])


@pytest.mark.parametrize("method", ["keep_awake", "wait_until"])
def test_an_argument_that_is_not_awaitable_raises_and_begins_no_region(method):
    async def body(ctx, native):
        with pytest.raises(TypeError):
            getattr(ctx, method)(42)
        return native.regions

    assert on_context(body) == []


def test_wait_until_returns_none_and_holds_a_wait_until_region_until_the_work_ends():
    async def body(ctx, native):
        gate, ran = asyncio.Event(), []

        async def work():
            await gate.wait()
            ran.append("work")

        returned = ctx.wait_until(work())
        await asyncio.sleep(0.01)
        [region] = native.regions
        during = (region.kind, region.releases)
        gate.set()
        await asyncio.sleep(0.01)
        return returned, during, ran, region.releases

    assert on_context(body) == (None, ("wait_until", 0), ["work"], 1)


def background(cleaned):
    """Work that runs until it is cancelled, then takes one more step before it records
    `label` in `cleaned`, so a recorded label shows the cancellation was awaited."""

    async def forever(label):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await asyncio.sleep(0)
            cleaned.append(label)
            raise

    return forever


def test_background_tasks_still_running_when_serving_ends_are_cancelled_and_awaited():
    cleaned = []
    forever = background(cleaned)

    class Busy(Actor):
        @action
        def start(self):
            self.ctx.keep_awake(forever("keep_awake"))
            self.ctx.wait_until(forever("wait_until"))

    async def main():
        async with running(Busy) as start:
            await start.events.push(FakeActionEvent("start")).answered()
            await asyncio.sleep(0.01)
            held = [region.releases for region in start.ctx.regions]
        # Read before `asyncio.run` cancels whatever is left.
        regions = [(region.kind, region.releases) for region in start.ctx.regions]
        return held, sorted(cleaned), regions

    assert asyncio.run(main()) == (
        [0, 0],
        ["keep_awake", "wait_until"],
        [("keep_awake", 1), ("wait_until", 1)],
    )


def test_background_tasks_are_cancelled_and_awaited_when_the_start_fails(caplog):
    cleaned = []
    forever = background(cleaned)

    class Broken(Actor):
        async def on_wake(self):
            self.ctx.keep_awake(forever("on_wake"))
            await asyncio.sleep(0.01)  # the task starts and waits
            raise RuntimeError("wake broke")

    async def main():
        start = FakeStart()
        with pytest.raises(RuntimeError, match="wake broke"):
            await run_actor(define_actor("broken", Broken), start)
        # Read before `asyncio.run` cancels whatever is left.
        return start.log, list(cleaned), [region.releases for region in start.ctx.regions]

    with caplog.at_level(logging.ERROR, logger="rivetkit"):
        assert asyncio.run(main()) == (["fail"], ["on_wake"], [1])


def test_abort_signal_wait_returns_once_the_actor_starts_to_shut_down():
    async def body(ctx, native):
        waiter = asyncio.ensure_future(ctx.abort_signal.wait())
        await asyncio.sleep(0.01)
        before = (waiter.done(), ctx.abort_signal.aborted, ctx.aborted)
        native.abort.set()
        await asyncio.wait_for(waiter, 5)
        return before, (ctx.abort_signal.aborted, ctx.aborted)

    assert on_context(body) == ((False, False, False), (True, True))

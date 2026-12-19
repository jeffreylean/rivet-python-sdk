from __future__ import annotations

import asyncio
import logging

import pytest
from fakes import (
    FakeActionEvent,
    FakeCall,
    FakeContext,
    FakeCron,
    FakeDatabase,
    FakeRequestEvent,
    FakeSchedule,
    FakeStart,
    running,
    serve,
    until,
)
from loopback import http_gateway
from opentelemetry import baggage, context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from rivetkit import Actor, Response, UserError, _codec, action
from rivetkit._runtime import run_actor
from rivetkit.actor import define_actor
from rivetkit.client import Client


class Worker(Actor):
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


def invocation_handle(start, **fields):
    return start.ctx.bound(sql=FakeDatabase(), schedule=FakeSchedule(), cron=FakeCron(), **fields)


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


TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
SPAN_ID = "00f067aa0ba902b7"
TRACED = ("ray-1", (TRACE_ID, SPAN_ID, 1, None))
"""A native trace context: a ray ID, and a span that tracing records."""
TRACE_FIELDS = ("ray_id", "trace_id", "span_id")


def trace_fields(record):
    return {name: getattr(record, name) for name in TRACE_FIELDS if hasattr(record, name)}


class Logger(Actor):
    def on_wake(self):
        self.ctx.log.info("woke")

    @action
    async def say(self, message, gate=None):
        if gate is not None:
            await gates[gate].wait()
        self.ctx.log.info(message)


gates: dict[str, asyncio.Event] = {}


def test_ctx_log_adds_the_ray_trace_and_span_ids_of_the_action_that_logs(caplog):
    async def main():
        start = FakeStart()
        handle = start.ctx.bound(trace=TRACED)
        bare = start.ctx.bound(trace=("ray-2", None))
        await serve(
            Logger,
            FakeActionEvent("say", "traced", ctx=handle),
            FakeActionEvent("say", "not recorded", ctx=bare),
            start=start,
        )

    with caplog.at_level(logging.INFO, logger="rivetkit.actor"):
        asyncio.run(main())
    assert {record.getMessage(): trace_fields(record) for record in caplog.records} == {
        "woke": {},
        "traced": {"ray_id": "ray-1", "trace_id": TRACE_ID, "span_id": SPAN_ID},
        "not recorded": {"ray_id": "ray-2"},
    }


def test_actions_that_run_at_once_each_log_their_own_ids(caplog):
    async def main():
        start = FakeStart()
        gates["open"] = asyncio.Event()
        first = FakeActionEvent("say", "first", "open", ctx=start.ctx.bound(trace=("ray-a", None)))
        second = FakeActionEvent(
            "say", "second", "open", ctx=start.ctx.bound(trace=("ray-b", None))
        )
        async with running(Logger, start=start):
            start.events.push(first)
            start.events.push(second)
            await asyncio.sleep(0.01)
            gates["open"].set()
            await first.answered()
            await second.answered()

    with caplog.at_level(logging.INFO, logger="rivetkit.actor"):
        asyncio.run(main())
    assert {record.getMessage(): trace_fields(record) for record in caplog.records} == {
        "woke": {},
        "first": {"ray_id": "ray-a"},
        "second": {"ray_id": "ray-b"},
    }


def test_the_callers_extra_wins_over_the_trace_fields(caplog):
    class Overriding(Actor):
        @action
        def say(self):
            self.ctx.log.info("mine", extra={"ray_id": "own"})

    async def main():
        start = FakeStart()
        await serve(
            Overriding, FakeActionEvent("say", ctx=start.ctx.bound(trace=TRACED)), start=start
        )

    with caplog.at_level(logging.INFO, logger="rivetkit.actor"):
        asyncio.run(main())
    [record] = caplog.records
    assert trace_fields(record) == {"ray_id": "own", "trace_id": TRACE_ID, "span_id": SPAN_ID}


CALL_SPAN = (TRACE_ID, "b7ad6b7169203331", 1, "vendor=1")
"""The span core opens for a call to another actor."""


class Caller(Actor):
    calls_on_wake = False

    @action
    async def call(self, name, *args):
        return await self.ctx.client().get_or_create("echo", ["k"]).action(name, *args)

    @action
    async def fetch(self, headers=None):
        response = await self.ctx.client().get_or_create("echo", ["k"]).fetch(headers=headers)
        return response.status

    @action
    async def call_with_baggage(self, ray_id):
        token = context.attach(baggage.set_baggage("rivet.ray.id", ray_id))
        try:
            return await self.call("echo")
        finally:
            context.detach(token)

    def on_wake(self):
        if Caller.calls_on_wake:
            self.ctx.wait_until(self.call("echo"))


def calls_through_the_gateway(event_of=None, *, on_wake=False, cls=Caller):

    async def main(endpoint, seen):
        start = FakeStart(ctx=FakeContext(client_endpoint=endpoint))
        event = None if event_of is None else event_of(start)
        async with running(cls, start=start):
            if event is not None:
                await start.events.push(event).answered()
            await until(lambda: seen)
        return start, None if event is None else event.outcome

    Caller.calls_on_wake = on_wake
    with http_gateway() as (endpoint, seen):
        start, outcome = asyncio.run(main(endpoint, seen))
    [request] = seen
    return start, outcome, request


def telemetry(request):
    names = ("x-rivet-ray-id", "traceparent", "tracestate")
    return {name: request.headers[name] for name in names if name in request.headers}


def test_an_action_call_carries_the_ray_id_and_the_trace_context_of_its_call_span():
    def event(start):
        handle = start.ctx.bound(trace=TRACED, call_span=CALL_SPAN)
        return FakeActionEvent("call", "echo", 1, ctx=handle)

    start, outcome, request = calls_through_the_gateway(event)
    assert outcome == ("reply", _codec.encode([1]))
    assert telemetry(request) == {
        "x-rivet-ray-id": "ray-1",
        "traceparent": f"00-{TRACE_ID}-b7ad6b7169203331-01",
        "tracestate": "vendor=1",
    }
    assert start.ctx.calls == [FakeCall("echo", "echo", CALL_SPAN, outcome=None)]


def test_a_call_that_fails_finishes_its_span_with_the_error():
    def event(start):
        handle = start.ctx.bound(trace=TRACED, call_span=CALL_SPAN)
        return FakeActionEvent("call", "refuse", ctx=handle)

    start, (kind, error), _ = calls_through_the_gateway(event)
    assert kind == "fail" and isinstance(error, UserError)
    assert [call.outcome for call in start.ctx.calls] == [error]


def test_a_call_without_a_span_of_its_own_carries_the_invocations_span():
    def event(start):
        return FakeActionEvent("call", "echo", ctx=start.ctx.bound(trace=TRACED))

    _, _, request = calls_through_the_gateway(event)
    assert telemetry(request) == {
        "x-rivet-ray-id": "ray-1",
        "traceparent": f"00-{TRACE_ID}-{SPAN_ID}-01",
    }


def test_a_call_outside_an_invocation_carries_no_trace():
    _, _, request = calls_through_the_gateway(on_wake=True)
    assert telemetry(request) == {}


@pytest.mark.parametrize(
    ("trace", "sent"),
    [
        (TRACED, {"x-rivet-ray-id": "ray-1", "traceparent": f"00-{TRACE_ID}-{SPAN_ID}-01"}),
        (None, {"x-rivet-ray-id": "ray-9"}),
    ],
)
def test_an_actions_call_sends_the_ray_id_in_baggage_only_when_its_invocation_has_none(trace, sent):
    def event(start):
        return FakeActionEvent("call_with_baggage", "ray-9", ctx=start.ctx.bound(trace=trace))

    _, _, request = calls_through_the_gateway(event)
    assert telemetry(request) == sent


provider = TracerProvider()
exported = InMemorySpanExporter()
provider.add_span_processor(SimpleSpanProcessor(exported))
tracer = provider.get_tracer("tests")
"""A tracer of the OpenTelemetry SDK, as an application installs one. Its spans end up in
`exported`."""

UPSTREAM = {
    "traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
    "tracestate": "vendor=1",
}
"""The trace context of a request the program received."""


def outside_an_actor(send, ray_id="ray-9", upstream=UPSTREAM):
    """Runs `send(handle)` on a client of no actor, in a span the program started for a
    request that came with the trace context `upstream` and `ray_id` in its baggage. Returns
    the request the gateway saw and the span."""

    async def main(endpoint):
        upstream_context = TraceContextTextMapPropagator().extract(upstream)
        token = context.attach(baggage.set_baggage("rivet.ray.id", ray_id, upstream_context))
        try:
            async with Client(endpoint, disable_metadata_lookup=True) as client:
                with tracer.start_as_current_span("handle request") as span:
                    await send(client.get_or_create("echo", "k"))
        finally:
            context.detach(token)
        return span.get_span_context()

    with http_gateway() as (endpoint, seen):
        span = asyncio.run(main(endpoint))
    [request] = seen
    return request, span


@pytest.mark.parametrize(
    "send", [lambda handle: handle.action("echo"), lambda handle: handle.fetch("/")]
)
def test_a_call_outside_an_actor_sends_the_ray_id_in_baggage_and_the_active_span(send):
    request, span = outside_an_actor(send)
    assert telemetry(request) == {
        "x-rivet-ray-id": "ray-9",
        "traceparent": f"00-{span.trace_id:032x}-{span.span_id:016x}-01",
        "tracestate": "vendor=1",
    }
    assert f"{span.trace_id:032x}" == UPSTREAM["traceparent"].split("-")[1]


def test_a_call_from_a_root_span_sends_its_sampled_flag_alone():
    request, span = outside_an_actor(lambda handle: handle.action("echo"), upstream={})
    assert span.trace_flags == 0x03
    assert request.headers["traceparent"] == f"00-{span.trace_id:032x}-{span.span_id:016x}-01"


@pytest.mark.parametrize(
    ("ray_id", "sent"),
    [("a" * 30, True), ("A-z_09", True), ("a" * 31, False), ("ray 9", False), ("", False)],
)
def test_a_ray_id_in_baggage_is_sent_only_as_core_accepts_it(ray_id, sent):
    request, _ = outside_an_actor(lambda handle: handle.action("echo"), ray_id)
    assert request.headers.get("x-rivet-ray-id") == (ray_id if sent else None)


class Spanning(Actor):
    @action
    def start_span(self):
        with tracer.start_as_current_span("app"):
            pass

    async def on_request(self, request):
        with tracer.start_as_current_span("app"):
            return Response(b"")


EVENTS = {
    "action": lambda start, handle: FakeActionEvent("start_span", ctx=handle),
    "request": lambda start, handle: FakeRequestEvent(start, ctx=handle),
}


def span_started_in(kind, trace):
    async def main():
        start = FakeStart()
        async with running(Spanning, start=start):
            await start.events.push(EVENTS[kind](start, start.ctx.bound(trace=trace))).answered()

    exported.clear()
    asyncio.run(main())
    [span] = exported.get_finished_spans()
    return span


@pytest.mark.parametrize("kind", EVENTS)
def test_a_span_the_application_starts_nests_under_the_span_of_its_action_or_request(kind):
    span = span_started_in(kind, ("ray-1", (TRACE_ID, SPAN_ID, 1, "vendor=1")))
    assert span.parent is not None
    assert (f"{span.context.trace_id:032x}", f"{span.parent.span_id:016x}") == (TRACE_ID, SPAN_ID)
    assert span.context.trace_state.to_header() == "vendor=1"


@pytest.mark.parametrize("kind", EVENTS)
def test_a_span_the_application_starts_is_a_root_while_tracing_records_no_span(kind):
    assert span_started_in(kind, ("ray-1", None)).parent is None


class Nesting(Worker):
    @action
    async def nest(self):
        with tracer.start_as_current_span("app"):
            await self.work()
            await self.ctx.client().get_or_create("echo", ["k"]).action("echo")
        await self.ctx.sql.execute("SELECT 3")


def test_work_under_an_application_span_goes_through_a_handle_bound_to_it():
    handles = []

    def event(start):
        handles.append(invocation_handle(start, trace=TRACED, call_span=CALL_SPAN))
        return FakeActionEvent("nest", ctx=handles[0])

    exported.clear()
    _, outcome, _ = calls_through_the_gateway(event, cls=Nesting)
    [app] = exported.get_finished_spans()
    traceparent = f"00-{app.context.trace_id:032x}-{app.context.span_id:016x}-01"
    [handle] = handles
    assert outcome == ("reply", _codec.encode(None))
    assert list(handle.under) == [traceparent]
    under_app = handle.under[traceparent]
    assert went_through(under_app) == ALL_OF_IT
    assert under_app.calls == [FakeCall("echo", "echo", CALL_SPAN, outcome=None)]
    assert went_through(handle) == (["db"], [], [])
    assert handle.calls == []


@pytest.mark.parametrize(
    ("own", "sent"),
    [
        ({}, {"x-rivet-ray-id": "ray-1", "traceparent": f"00-{TRACE_ID}-{SPAN_ID}-01"}),
        ({"TraceState": "mine=1"}, {"x-rivet-ray-id": "ray-1", "tracestate": "mine=1"}),
        (
            {"X-Rivet-Ray-Id": "own"},
            {"x-rivet-ray-id": "own", "traceparent": f"00-{TRACE_ID}-{SPAN_ID}-01"},
        ),
    ],
)
def test_a_plain_request_carries_the_trace_unless_its_own_headers_set_it(own, sent):
    def event(start):
        handle = start.ctx.bound(trace=TRACED, call_span=CALL_SPAN)
        return FakeActionEvent("fetch", own, ctx=handle)

    start, outcome, request = calls_through_the_gateway(event)
    assert outcome == ("reply", _codec.encode(418))
    assert telemetry(request) == sent
    assert start.ctx.calls == []


class Starter(Actor):
    async def on_migrate(self, is_new):
        pass

    async def on_create(self, input):
        pass

    async def on_fork(self, fork):
        pass

    async def on_wake(self):
        pass


FORK = (("source-1", ("doc", "2"), 1_700_000_000_250), None)


@pytest.mark.parametrize(
    ("cls", "fork", "timed"),
    [
        (Starter, None, ["on_migrate", "on_create", "on_wake"]),
        (Starter, FORK, ["on_migrate", "on_create", "on_fork", "on_wake"]),
        (type("Plain", (Actor,), {}), FORK, []),
    ],
)
def test_core_times_each_startup_hook_the_actor_overrides(cls, fork, timed):
    start = FakeStart(fork=fork)
    asyncio.run(serve(cls, start=start))
    assert start.ctx.timed == timed


def test_a_startup_hook_that_fails_is_timed_too():
    class Broken(Actor):
        async def on_wake(self):
            raise RuntimeError("on_wake broke")

    async def main():
        start = FakeStart()
        with pytest.raises(RuntimeError):
            await run_actor(define_actor("broken", Broken), start)
        return start

    assert asyncio.run(main()).ctx.timed == ["on_wake"]

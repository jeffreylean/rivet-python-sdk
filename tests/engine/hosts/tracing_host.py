import asyncio
import logging
import os
import re
import signal

from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import format_span_id, format_trace_id

from rivetkit import Actor, ActorOptions, Registry, Response, action, shutdown_telemetry

TRACE_FIELDS = ("ray_id", "trace_id", "span_id")

tracer = TracerProvider().get_tracer("tracing-host")
"""The application's own tracer. It exports nothing, so `nested` returns its span's IDs."""


class Kept(logging.Handler):
    record: logging.LogRecord | None = None

    def emit(self, record):
        Kept.record = record


class Traced(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute("CREATE TABLE IF NOT EXISTS notes (body TEXT)")

    async def on_wake(self): ...

    @action
    def first(self):
        return "first"

    @action
    def second(self):
        return "second"

    @action
    async def write(self):
        await self.ctx.sql.execute("INSERT INTO notes (body) VALUES (?)", "written")
        await self.ctx.schedule.after(0, "scheduled")
        return "write"

    @action
    def scheduled(self):
        return "scheduled"

    @action
    async def nested(self):
        with tracer.start_as_current_span("app") as span:
            await self.ctx.sql.execute("INSERT INTO notes (body) VALUES (?)", "nested")
        app, parent = span.get_span_context(), span.parent
        return {
            "trace_id": format_trace_id(app.trace_id),
            "span_id": format_span_id(app.span_id),
            "parent_id": None if parent is None else format_span_id(parent.span_id),
        }

    @action
    def logged(self):
        self.ctx.log.warning("logged")
        return {name: getattr(Kept.record, name, None) for name in TRACE_FIELDS}

    @action
    async def relay(self, key):
        return await self.ctx.client().get_or_create("traced", [key]).first()

    @action
    def timed_callbacks(self):
        timed = re.findall(
            r"^rivet_rivetkit_actor_runtime_callback_duration_seconds_count"
            r'\{actor_name="traced",callback="(\w+)"\}',
            registry.prometheus_metrics().text(),
            re.MULTILINE,
        )
        return sorted(timed)

    async def on_request(self, request):
        await self.ctx.sql.execute("SELECT count(*) FROM notes")
        return Response(b"counted")


class Sampled(Actor):
    @action
    def kept(self):
        return "kept"

    @action
    def dropped(self):
        return "dropped"


logging.getLogger("rivetkit.actor").addHandler(Kept())
registry = Registry()
registry.register("traced", Traced)
registry.register(
    "sampled",
    Sampled,
    options=ActorOptions(trace_sample_rate=0, action_trace_sample_rates={"kept": 1}),
)


async def serve_then_flush() -> None:
    asyncio.get_running_loop().add_signal_handler(signal.SIGINT, registry.shutdown)
    await registry.serve()
    await shutdown_telemetry()


if os.environ.get("TRACING_HOST_SERVES") == "1":
    asyncio.run(serve_then_flush())
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    signal.raise_signal(signal.SIGINT)
else:
    registry.start()

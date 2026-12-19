"""Host for test_gateway_tracing.py: actions, each with a span of its own, an action and a plain
request that run SQL and make a schedule, an action that logs, one that calls another actor,
one that reads which startup hooks core timed, and an actor whose sample rates drop an action. The test sets the OTel variables that turn
trace export on. With `TRACING_HOST_SERVES=1` the host awaits `serve()` itself and flushes the
spans with `shutdown_telemetry()`."""

import asyncio
import logging
import os
import re
import signal

from rivetkit import Actor, ActorOptions, Registry, Response, action, shutdown_telemetry

TRACE_FIELDS = ("ray_id", "trace_id", "span_id")


class Kept(logging.Handler):
    """Keeps the last record of `ctx.log`."""

    record: logging.LogRecord | None = None

    def emit(self, record):
        Kept.record = record


class Traced(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute("CREATE TABLE IF NOT EXISTS notes (body TEXT)")

    async def on_wake(self):
        """Does nothing, but core times it."""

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
    def logged(self):
        # Above the default level of `RIVET_LOG_LEVEL`, so the record is made.
        self.ctx.log.warning("logged")
        return {name: getattr(Kept.record, name, None) for name in TRACE_FIELDS}

    @action
    async def relay(self, key):
        return await self.ctx.client().get_or_create("traced", [key]).first()

    @action
    def timed_callbacks(self):
        """The startup hooks of `traced` actors that core timed in this host, by name."""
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
    """Registered with sample rates that keep only the traces of `kept`."""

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
    # End with the signal, as `start()` does, which is what `Host.stop()` expects.
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    signal.raise_signal(signal.SIGINT)
else:
    registry.start()

"""Host for test_gateway_tracing.py: actions, each with a span of its own, an action and a plain
request that run SQL and make a schedule, an action that logs, and one that calls another actor.
The test sets the OTel variables that turn trace export on."""

import logging

from rivetkit import Actor, Registry, Response, action

TRACE_FIELDS = ("ray_id", "trace_id", "span_id")


class Kept(logging.Handler):
    """Keeps the last record of `ctx.log`."""

    record: logging.LogRecord | None = None

    def emit(self, record):
        Kept.record = record


class Traced(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute("CREATE TABLE IF NOT EXISTS notes (body TEXT)")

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

    async def on_request(self, request):
        await self.ctx.sql.execute("SELECT count(*) FROM notes")
        return Response(b"counted")


logging.getLogger("rivetkit.actor").addHandler(Kept())
registry = Registry()
registry.register("traced", Traced)
registry.start()

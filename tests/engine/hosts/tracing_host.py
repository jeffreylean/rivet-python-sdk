"""Host for test_gateway_tracing.py: actions, each with a span of its own, and an action and a
plain request that run SQL and make a schedule. The test sets the OTel variables that turn trace
export on."""

from rivetkit import Actor, Registry, Response, action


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

    async def on_request(self, request):
        await self.ctx.sql.execute("SELECT count(*) FROM notes")
        return Response(b"counted")


registry = Registry()
registry.register("traced", Traced)
registry.start()

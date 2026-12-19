"""Host for test_gateway_appearance.py: an actor with a display name and an icon, whose
`on_request` records each path it sees."""

import os

from rivetkit import Actor, ActorOptions, Registry, Response, action

# The inspector token test_gateway_appearance.py sends. Core reads it in place of each actor's
# stored token, so it must be set before the registry starts.
os.environ["_RIVET_TEST_INSPECTOR_TOKEN"] = "python-sdk-inspector-token"


class Showcase(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS requests (seq INTEGER PRIMARY KEY AUTOINCREMENT, "
            "path TEXT NOT NULL)"
        )

    async def on_request(self, request):
        await self.ctx.sql.execute("INSERT INTO requests (path) VALUES (?)", request.path)
        return Response(json={"path": request.path})

    @action
    def ping(self):
        return "pong"

    @action(name="getCount")
    def get_count(self):
        return 0

    @action
    async def requests(self):
        """The paths `on_request` saw, oldest first."""
        rows = await self.ctx.sql.execute("SELECT path FROM requests ORDER BY seq")
        return [row["path"] for row in rows]


registry = Registry()
registry.register("showcase", Showcase, options=ActorOptions(name="Show Case", icon="🎪"))
registry.start()

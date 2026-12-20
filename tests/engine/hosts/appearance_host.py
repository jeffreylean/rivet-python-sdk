import json
import os
from pathlib import Path

from rivetkit import Actor, ActorOptions, InspectorTab, Registry, Response, UserError, action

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


class Guarded(Actor):
    """Lets in only connections with the params `{"token": "member"}`."""

    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS seen (seq INTEGER PRIMARY KEY AUTOINCREMENT, "
            "params TEXT NOT NULL)"
        )

    async def on_before_connect(self, params):
        await self.ctx.sql.execute("INSERT INTO seen (params) VALUES (?)", json.dumps(params))
        if params != {"token": "member"}:
            raise UserError("members only", code="members_only")

    @action
    async def seen(self):
        """The params `on_before_connect` saw, oldest first."""
        rows = await self.ctx.sql.execute("SELECT params FROM seen ORDER BY seq")
        return [json.loads(row["params"]) for row in rows]


registry = Registry()
registry.register("guarded", Guarded)
registry.register(
    "showcase",
    Showcase,
    options=ActorOptions(
        name="Show Case",
        icon="🎪",
        inspector_tabs=[InspectorTab("notes", "Notes", Path(__file__).parent / "notes_tab")],
        hidden_inspector_tabs={"console"},
    ),
)
registry.start()

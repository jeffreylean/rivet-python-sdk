"""Host for test_gateway_hibernation.py: an actor with `can_hibernate_websocket` on, which
records its wakes, sleeps and connection hooks."""

import json

from rivetkit import Actor, ActorOptions, Registry, action


class Sleeper(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS events "
            "(seq INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, value TEXT)"
        )

    async def on_wake(self):
        await self._record("wake")

    async def on_sleep(self):
        await self._record("sleep")

    async def on_connect(self, conn):
        await self._record("on_connect", conn.id)

    async def on_disconnect(self, conn):
        await self._record("on_disconnect", conn.id)

    async def on_websocket(self, websocket):
        conn = self.ctx.conn
        await self._record("on_websocket", json.dumps([conn.id, websocket.restored]))
        async for message in websocket:
            reply = {
                "echo": message,
                "conn": conn.id,
                "restored": websocket.restored,
                "hibernatable": conn.hibernatable,
                "conns": sorted(self.ctx.conns),
            }
            await websocket.send(json.dumps(reply))

    async def _record(self, kind, value=None):
        await self.ctx.sql.execute("INSERT INTO events (kind, value) VALUES (?, ?)", kind, value)

    @action
    async def events(self):
        rows = await self.ctx.sql.execute("SELECT kind, value FROM events ORDER BY seq")
        return [[row["kind"], row["value"]] for row in rows]

    @action
    def whoami(self):
        return self.ctx.conn.id

    @action
    def hibernatable(self):
        return self.ctx.conn.hibernatable

    @action
    def request_sleep(self):
        self.ctx.sleep()


registry = Registry()
registry.register(
    "sleeper", Sleeper, options=ActorOptions(can_hibernate_websocket=True, sleep_timeout=1)
)
registry.start()

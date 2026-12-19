"""Host for test_gateway_connections.py: a room that records its connections."""

import asyncio

from rivetkit import Actor, ActorOptions, Registry, UserError, action

# What the connection hooks of this process saw, as `[key, hook, [method, path] or None,
# connection id or None]`.
REQUESTS: list[list] = []


class Room(Actor):
    def __init__(self, ctx):
        super().__init__(ctx)
        self.connected = set()

    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS disconnects (conn_id TEXT PRIMARY KEY)"
        )

    def on_before_connect(self, params):
        if isinstance(params, dict) and params.get("reject"):
            raise UserError("this room is closed", code="room_closed", metadata=params)
        self._saw("on_before_connect")

    def on_connect(self, conn):
        self.connected.add(conn.id)
        self._saw("on_connect")

    def _saw(self, hook):
        request, conn = self.ctx.request, self.ctx.conn
        REQUESTS.append(
            [
                self.ctx.key[0],
                hook,
                None if request is None else [request.method, request.path],
                None if conn is None else conn.id,
            ]
        )

    @action
    def requests(self):
        """What the connection hooks of this actor saw, as `[hook, [method, path], conn id]`."""
        return [seen[1:] for seen in REQUESTS if seen[0] == self.ctx.key[0]]

    async def on_disconnect(self, conn):
        # SQL, so a disconnect at shutdown is still on record after the actor wakes.
        await self.ctx.sql.execute(
            "INSERT OR IGNORE INTO disconnects (conn_id) VALUES (?)", conn.id
        )

    @action
    def whoami(self):
        conn = self.ctx.conn
        return {"id": conn.id, "params": conn.params, "connected": conn.id in self.connected}

    @action
    def conn_ids(self):
        return sorted(self.ctx.conns)

    @action
    async def disconnected(self, conn_id):
        rows = await self.ctx.sql.execute("SELECT 1 FROM disconnects WHERE conn_id = ?", conn_id)
        return len(rows) == 1

    @action
    async def kick(self, conn_id):
        await self.ctx.conns[conn_id].disconnect("kicked")

    @action
    def request_sleep(self):
        self.ctx.sleep()


class SlowGate(Room):
    async def on_before_connect(self, params):
        await asyncio.sleep(10)


registry = Registry()
registry.register("room", Room)
registry.register("slow_gate", SlowGate, options=ActorOptions(on_before_connect_timeout=0.5))
registry.start()

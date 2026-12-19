"""Host for test_gateway_client_connections.py: a room for the Python client's connections."""

from rivetkit import Actor, Registry, UserError, action


class Room(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS disconnects (conn_id TEXT PRIMARY KEY)"
        )

    def on_before_connect(self, params):
        if isinstance(params, dict) and params.get("reject"):
            raise UserError("this room is closed", code="room_closed", metadata=params)

    async def on_disconnect(self, conn):
        # SQL, so a disconnect at shutdown is still on record after the actor wakes.
        await self.ctx.sql.execute(
            "INSERT OR IGNORE INTO disconnects (conn_id) VALUES (?)", conn.id
        )

    @action
    def whoami(self):
        return self.ctx.conn.id

    @action
    def conn_ids(self):
        return sorted(self.ctx.conns)

    @action
    async def disconnected(self, conn_id):
        rows = await self.ctx.sql.execute("SELECT 1 FROM disconnects WHERE conn_id = ?", conn_id)
        return len(rows) == 1

    @action
    def say(self, *args):
        self.ctx.broadcast("message", *args)

    @action
    def refuse(self, amount):
        raise UserError("amount must be positive", code="bad_amount", metadata={"amount": amount})

    @action
    def request_sleep(self):
        self.ctx.sleep()

    @action
    def request_destroy(self):
        self.ctx.destroy()


registry = Registry()
registry.register("room", Room)
registry.start()

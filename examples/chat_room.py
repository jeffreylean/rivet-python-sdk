"""A chat room. Members connect with a name, post messages to everyone who subscribed to
`message`, and can kick each other out. Messages are kept in the actor's SQLite database.

Run it with `python examples/chat_room.py`; README.md shows how to connect to it.
"""

from rivetkit import Actor, Registry, UserError, action

MAX_NAME_LENGTH = 32


class ChatRoom(Actor):
    def __init__(self, ctx):
        super().__init__(ctx)
        # The member name behind each open connection, by connection id. Rivet 3 keeps no
        # state per connection, and no connection outlives the actor's memory.
        self.names = {}

    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS messages "
            "(id INTEGER PRIMARY KEY, name TEXT NOT NULL, text TEXT NOT NULL)"
        )

    def on_before_connect(self, params):
        # Runs for every WebSocket and every HTTP action call, before the connection exists.
        name = params.get("name") if isinstance(params, dict) else None
        if not isinstance(name, str) or not 0 < len(name) <= MAX_NAME_LENGTH:
            raise UserError(
                f'connect with params {{"name": ...}} of 1 to {MAX_NAME_LENGTH} characters',
                code="name_required",
            )

    def on_connect(self, conn):
        self.names[conn.id] = conn.params["name"]

    def on_disconnect(self, conn):
        self.names.pop(conn.id, None)

    @action
    async def post(self, text):
        if not isinstance(text, str) or not text:
            raise UserError("a message is a non-empty string", code="empty_message")
        name = self.names[self.ctx.conn.id]
        await self.ctx.sql.execute("INSERT INTO messages (name, text) VALUES (?, ?)", name, text)
        self.ctx.broadcast("message", name, text)

    @action
    async def history(self, limit=50):
        """The last `limit` messages, oldest first, as `[name, text]`."""
        rows = await self.ctx.sql.execute(
            "SELECT name, text FROM messages ORDER BY id DESC LIMIT ?", limit
        )
        return [[row["name"], row["text"]] for row in reversed(rows)]

    @action
    def members(self):
        """The names of the open connections. The caller is one of them."""
        return sorted(set(self.names.values()))

    @action
    async def kick(self, name):
        """Disconnects every connection of member `name`. Returns how many there were."""
        if name == self.names[self.ctx.conn.id]:
            raise UserError("members cannot kick themselves", code="cannot_kick_self")
        kicked = [conn for id, conn in self.ctx.conns.items() if self.names.get(id) == name]
        for conn in kicked:
            await conn.disconnect("kicked")
        if kicked:
            self.ctx.broadcast("kicked", name)
        return len(kicked)


registry = Registry()
registry.register("chat_room", ChatRoom)

if __name__ == "__main__":
    registry.start()

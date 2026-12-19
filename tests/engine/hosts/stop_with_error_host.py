"""Host for test_gateway_stop_with_error.py: an actor that keeps notes, records its wakes and
sleeps in SQLite, and stops itself with an error on request."""

from rivetkit import Actor, Registry, action


class Crashy(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS hooks (seq INTEGER PRIMARY KEY AUTOINCREMENT, "
            "hook TEXT NOT NULL)"
        )
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS notes (seq INTEGER PRIMARY KEY AUTOINCREMENT, "
            "text TEXT NOT NULL)"
        )

    async def on_wake(self):
        await self.ctx.sql.execute("INSERT INTO hooks (hook) VALUES ('on_wake')")

    async def on_sleep(self):
        await self.ctx.sql.execute("INSERT INTO hooks (hook) VALUES ('on_sleep')")

    @action
    async def hooks(self):
        rows = await self.ctx.sql.execute("SELECT hook FROM hooks ORDER BY seq")
        return [row["hook"] for row in rows]

    @action
    async def add(self, text):
        await self.ctx.sql.execute("INSERT INTO notes (text) VALUES (?)", text)

    @action
    async def notes(self):
        rows = await self.ctx.sql.execute("SELECT text FROM notes ORDER BY seq")
        return [row["text"] for row in rows]

    @action
    def crash(self, message):
        self.ctx.stop_with_error(message)


registry = Registry()
registry.register("crashy", Crashy)
registry.start()

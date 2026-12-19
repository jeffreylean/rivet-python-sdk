"""Host for test_gateway_keep_awake.py: an actor with a one-second sleep timeout that records
each wake and sleep in SQLite and starts background work on request."""

import asyncio
import time

from rivetkit import Actor, ActorOptions, Registry, action


class Napper(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS hooks "
            "(id INTEGER PRIMARY KEY, hook TEXT NOT NULL, at REAL NOT NULL)"
        )
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, text TEXT NOT NULL)"
        )

    async def on_wake(self):
        await self._record("on_wake")

    async def on_sleep(self):
        await self._record("on_sleep")

    async def _record(self, hook):
        await self.ctx.sql.execute("INSERT INTO hooks (hook, at) VALUES (?, ?)", hook, time.time())

    @action
    def now(self):
        return time.time()

    @action
    def hold(self, seconds):
        """Keeps the actor awake for `seconds` and returns at once, with the time."""
        self.ctx.keep_awake(asyncio.sleep(seconds))
        return time.time()

    @action
    async def double(self, value):
        async def work():
            await asyncio.sleep(0.1)
            return value * 2

        return await self.ctx.keep_awake(work())

    @action
    def note_at_shutdown(self, text):
        """Writes `text` to `notes` once the actor starts to shut down. Returns the time."""

        async def note():
            await self.ctx.abort_signal.wait()
            await self.ctx.sql.execute("INSERT INTO notes (text) VALUES (?)", text)

        self.ctx.wait_until(note())
        return time.time()

    @action
    def aborted(self):
        return self.ctx.abort_signal.aborted

    @action
    async def slept_after(self, since):
        """The times of the sleeps after `since`, oldest first."""
        rows = await self.ctx.sql.execute(
            "SELECT at FROM hooks WHERE hook = 'on_sleep' AND at > ? ORDER BY id", since
        )
        return [row["at"] for row in rows]

    @action
    async def notes(self):
        return [row["text"] for row in await self.ctx.sql.execute("SELECT text FROM notes")]


registry = Registry()
registry.register("napper", Napper, options=ActorOptions(sleep_timeout=1))
registry.start()

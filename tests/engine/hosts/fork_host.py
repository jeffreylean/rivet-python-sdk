"""Host for test_gateway_fork.py: a document that keeps notes and records its start hooks in
SQLite. A fork starts with its source's rows, so each hook row holds the ID of the actor that
ran it."""

import json

from rivetkit import Actor, Registry, action

# The attempts of `on_fork`, by actor ID. A failed start discards the fork's writes, so they are
# counted in this process.
FORK_ATTEMPTS: dict[str, int] = {}


class Document(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS hooks (seq INTEGER PRIMARY KEY AUTOINCREMENT, "
            "actor_id TEXT NOT NULL, hook TEXT NOT NULL, value TEXT)"
        )
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS notes (seq INTEGER PRIMARY KEY AUTOINCREMENT, "
            "text TEXT NOT NULL)"
        )
        await self._record("on_migrate")

    async def on_create(self, input):
        await self._record("on_create", input)

    async def on_fork(self, fork):
        """Records what it saw. The fork input can ask it to fail its first attempt, or to
        cancel the schedules the fork copied."""
        attempts = FORK_ATTEMPTS[self.ctx.actor_id] = FORK_ATTEMPTS.get(self.ctx.actor_id, 0) + 1
        options = fork.input if isinstance(fork.input, dict) else {}
        if options.get("fail_once") and attempts == 1:
            raise RuntimeError("the first attempt of on_fork fails")
        if options.get("cancel_schedules"):
            for event in await self.ctx.schedule.list():
                await self.ctx.schedule.cancel(event.id)
        await self._record(
            "on_fork",
            {
                "input": fork.input,
                "actor_id": fork.actor_id,
                "key": list(fork.key),
                "forked_at": fork.forked_at,
            },
        )

    async def on_wake(self):
        await self._record("on_wake")

    async def _record(self, hook, value=None):
        await self.ctx.sql.execute(
            "INSERT INTO hooks (actor_id, hook, value) VALUES (?, ?, ?)",
            self.ctx.actor_id,
            hook,
            json.dumps(value),
        )

    @action
    async def hooks(self):
        """The hooks this actor ran, oldest first, as `[hook, value]`."""
        rows = await self.ctx.sql.execute(
            "SELECT hook, value FROM hooks WHERE actor_id = ? ORDER BY seq", self.ctx.actor_id
        )
        return [[row["hook"], json.loads(row["value"])] for row in rows]

    @action
    async def add(self, text):
        await self.ctx.sql.execute("INSERT INTO notes (text) VALUES (?)", text)

    @action
    async def notes(self):
        rows = await self.ctx.sql.execute("SELECT text FROM notes ORDER BY seq")
        return [row["text"] for row in rows]

    @action
    def fork_chain(self):
        return [[link.actor_id, list(link.key), link.forked_at] for link in self.ctx.fork_chain]

    @action
    async def schedule_later(self):
        """Schedules `add` an hour from now and returns the schedule ID."""
        return await self.ctx.schedule.after(3600, "add", "scheduled")

    @action
    async def schedules(self):
        return [event.id for event in await self.ctx.schedule.list()]

    @action
    async def fork_self(self, key):
        """Forks this actor through `ctx.client()` and returns the new actor's ID."""
        copy = await self.ctx.client().fork(self.ctx.name, self.ctx.actor_id, key=key)
        return await copy.resolve()

    @action
    def fork_attempts(self):
        return FORK_ATTEMPTS.get(self.ctx.actor_id, 0)

    @action
    def request_sleep(self):
        self.ctx.sleep()


registry = Registry()
registry.register("document", Document)
registry.start()

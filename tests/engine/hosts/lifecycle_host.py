"""Host for test_gateway_lifecycle.py: an actor that records its lifecycle hooks, registered
under one name per set of options."""

import asyncio
import json

from rivetkit import Actor, ActorOptions, Registry, action

# Cleanup hooks seen by this process, as `[key, hook, ctx.aborted]`. Every actor of this host
# runs in this process, so one actor can report what another recorded, even a destroyed one.
CLEANUPS: list[list] = []

# The IDs of the actors whose first `on_wake` failed.
FAILED_WAKES: set[str] = set()


class Lifecycle(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute_script(
            "CREATE TABLE IF NOT EXISTS hooks "
            "(name TEXT PRIMARY KEY, count INTEGER NOT NULL, input TEXT);"
            "CREATE TABLE IF NOT EXISTS migrations "
            "(start INTEGER PRIMARY KEY, is_new INTEGER NOT NULL);"
        )
        await self.ctx.sql.execute("INSERT INTO migrations (is_new) VALUES (?)", is_new)

    async def on_create(self, input):
        await self.ctx.sql.execute(
            "INSERT INTO hooks (name, count, input) VALUES ('on_create', 1, ?)", json.dumps(input)
        )

    async def on_wake(self):
        await self._count("on_wake")

    async def on_sleep(self):
        CLEANUPS.append([self.ctx.key[0], "on_sleep", self.ctx.aborted])
        await self._count("on_sleep")

    async def on_destroy(self):
        CLEANUPS.append([self.ctx.key[0], "on_destroy", self.ctx.aborted])

    async def _count(self, hook):
        await self.ctx.sql.execute(
            "INSERT INTO hooks (name, count) VALUES (?, 1) "
            "ON CONFLICT (name) DO UPDATE SET count = count + 1",
            hook,
        )

    @action
    async def hooks(self):
        """How many times each hook ran, and the input `on_create` received."""
        rows = await self.ctx.sql.execute("SELECT name, count, input FROM hooks")
        created = [row["input"] for row in rows if row["name"] == "on_create"]
        return {
            "counts": {row["name"]: row["count"] for row in rows},
            "input": json.loads(created[0]) if created else None,
        }

    @action
    def identity(self):
        return {"namespace": self.ctx.namespace, "key": list(self.ctx.key)}

    @action
    def aborted(self):
        return self.ctx.aborted

    @action
    async def wait(self, seconds):
        await asyncio.sleep(seconds)
        return "waited"

    @action
    def request_sleep(self):
        self.ctx.sleep()

    @action
    def request_destroy(self):
        self.ctx.destroy()

    @action
    async def migrations(self):
        """The `is_new` that `on_migrate` got at each start, oldest first."""
        rows = await self.ctx.sql.execute("SELECT is_new FROM migrations ORDER BY start")
        return [bool(row["is_new"]) for row in rows]

    @action
    def cleanups(self, key):
        """The cleanup hooks the actor with `key` ran, as `[hook, aborted]`."""
        return [[hook, aborted] for seen, hook, aborted in CLEANUPS if seen == key]


class FailsFirstWake(Actor):
    """Inserts its one row in `on_create` with a plain INSERT, which fails if `on_create` runs
    again, and fails its first `on_wake`."""

    async def on_migrate(self, is_new):
        await self.ctx.sql.execute("CREATE TABLE IF NOT EXISTS created (id INTEGER PRIMARY KEY)")

    async def on_create(self, input):
        await self.ctx.sql.execute("INSERT INTO created (id) VALUES (1)")

    async def on_wake(self):
        if self.ctx.actor_id not in FAILED_WAKES:
            FAILED_WAKES.add(self.ctx.actor_id)
            raise RuntimeError("the first on_wake fails")

    @action
    async def created(self):
        """How many rows `on_create` inserted."""
        return (await self.ctx.sql.execute("SELECT COUNT(*) AS n FROM created")).one()["n"]


registry = Registry()
registry.register("lifecycle", Lifecycle)
registry.register("sleepy", Lifecycle, options=ActorOptions(sleep_timeout=1))
registry.register("impatient", Lifecycle, options=ActorOptions(action_timeout=0.5))
registry.register("fails_first_wake", FailsFirstWake)
registry.start()

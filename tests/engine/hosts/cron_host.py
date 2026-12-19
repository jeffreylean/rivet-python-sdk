"""Host for test_gateway_cron.py: an actor that sets recurring jobs on its own actions and keeps
each run in SQLite."""

import json
import time
from dataclasses import asdict

from rivetkit import Actor, Registry, RivetError, UserError, action


class Jobs(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS runs "
            "(id INTEGER PRIMARY KEY, args TEXT NOT NULL, fire TEXT, at REAL NOT NULL)"
        )

    @action
    async def record(self, *args):
        """The action the jobs run: it keeps its args, the fire info and its time."""
        fire = self.ctx.scheduled_fire
        await self.ctx.sql.execute(
            "INSERT INTO runs (args, fire, at) VALUES (?, ?, ?)",
            json.dumps(args),
            None if fire is None else json.dumps(asdict(fire)),
            time.time(),
        )

    @action
    def fail(self):
        raise UserError("this run fails", code="run_failed")

    @action
    async def every(self, name, interval, action, *args):
        await self.ctx.cron.every(name, interval, action, args=args)

    @action
    async def try_every(self, name, interval):
        """The group and code of the error `every` raises, which core may hide from a client."""
        try:
            await self.ctx.cron.every(name, interval, "record")
        except RivetError as error:
            return [error.group, error.code]

    @action
    async def set(self, name, expression, timezone, action):
        await self.ctx.cron.set(name, expression, action, timezone=timezone)

    @action
    async def get(self, name):
        job = await self.ctx.cron.get(name)
        return None if job is None else asdict(job)

    @action
    async def list(self):
        return [asdict(job) for job in await self.ctx.cron.list()]

    @action
    async def delete(self, name):
        return await self.ctx.cron.delete(name)

    @action
    async def history(self, name):
        return [
            {
                "action": fire.action,
                "result": fire.result,
                "error": None if fire.error is None else [fire.error.code, fire.error.message],
            }
            for fire in await self.ctx.cron.history(name)
        ]

    @action
    async def runs(self):
        """Every run, oldest first, as `{args, fire}`."""
        rows = await self.ctx.sql.execute("SELECT args, fire FROM runs ORDER BY id")
        return [
            {
                "args": json.loads(row["args"]),
                "fire": None if row["fire"] is None else json.loads(row["fire"]),
            }
            for row in rows
        ]


registry = Registry()
registry.register("jobs", Jobs)
registry.start()

"""Host for test_gateway_schedule.py: a planner that schedules its own actions and keeps each
run, and each wake, in SQLite."""

import json
import time
from dataclasses import asdict

from rivetkit import Actor, ActorOptions, Registry, RivetError, UserError, action


class Planner(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS runs "
            "(id INTEGER PRIMARY KEY, action TEXT NOT NULL, args TEXT NOT NULL, fire TEXT, "
            "at REAL NOT NULL)"
        )
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS wakes (id INTEGER PRIMARY KEY, at REAL NOT NULL)"
        )

    async def on_wake(self):
        await self.ctx.sql.execute("INSERT INTO wakes (at) VALUES (?)", time.time())

    async def _run(self, action, args):
        fire = self.ctx.scheduled_fire
        await self.ctx.sql.execute(
            "INSERT INTO runs (action, args, fire, at) VALUES (?, ?, ?, ?)",
            action,
            json.dumps(args),
            None if fire is None else json.dumps(asdict(fire)),
            time.time(),
        )

    @action
    async def record(self, *args):
        """The action the tests schedule: it keeps its args, the fire info and its time."""
        await self._run("record", args)

    @action
    async def fail(self, *args):
        await self._run("fail", args)
        raise UserError("this run fails", code="run_failed")

    @action
    async def schedule_after(self, delay, name, *args):
        return await self.ctx.schedule.after(delay, name, *args)

    @action
    async def try_schedule_after(self, delay):
        """The schedule ID, or the group and code of the error `after` raises, which core may
        hide from a client."""
        try:
            return await self.ctx.schedule.after(delay, "record")
        except RivetError as error:
            return [error.group, error.code]

    @action
    async def schedule_at(self, when, name, *args):
        return await self.ctx.schedule.at(when, name, *args)

    @action
    async def get_schedule(self, id):
        info = await self.ctx.schedule.get(id)
        return None if info is None else asdict(info)

    @action
    async def list_schedules(self):
        return [asdict(info) for info in await self.ctx.schedule.list()]

    @action
    async def cancel_schedule(self, id):
        return await self.ctx.schedule.cancel(id)

    @action
    async def runs(self):
        """Every run, oldest first, as `{action, args, fire, at}`."""
        rows = await self.ctx.sql.execute("SELECT action, args, fire, at FROM runs ORDER BY id")
        return [
            {
                "action": row["action"],
                "args": json.loads(row["args"]),
                "fire": None if row["fire"] is None else json.loads(row["fire"]),
                "at": row["at"],
            }
            for row in rows
        ]

    @action
    async def wakes(self):
        rows = await self.ctx.sql.execute("SELECT at FROM wakes ORDER BY id")
        return [row["at"] for row in rows]

    @action
    def request_sleep(self):
        self.ctx.sleep()


registry = Registry()
registry.register("planner", Planner)
registry.register("sleepy_planner", Planner, options=ActorOptions(sleep_timeout=1))
registry.register("capped_planner", Planner, options=ActorOptions(max_schedules=2))
registry.start()

"""Host for test_gateway_action_response.py: an actor whose `on_before_action_response` wraps
each output with the action's name and args, and records in SQLite what it saw."""

import asyncio
import json

from rivetkit import Actor, ActorOptions, Registry, UserError, action


class Wrapper(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS seen (seq INTEGER PRIMARY KEY AUTOINCREMENT, "
            "name TEXT NOT NULL, args TEXT NOT NULL, fire TEXT)"
        )

    async def on_before_action_response(self, name, args, output):
        fire = self.ctx.scheduled_fire
        await self.ctx.sql.execute(
            "INSERT INTO seen (name, args, fire) VALUES (?, ?, ?)",
            name,
            json.dumps(list(args)),
            None if fire is None else fire.kind,
        )
        if name == "refused_by_hook":
            raise UserError("the hook refused", code="hook_refused")
        if name == "slow_hook":
            await asyncio.sleep(3)
        return {"name": name, "args": list(args), "output": output}

    @action
    def echo(self, *args):
        return list(args)

    @action
    async def schedule_echo(self, *args):
        return await self.ctx.schedule.after(0, "echo", *args)

    @action
    async def seen(self):
        """What the hook saw, oldest first, as `{name, args, fire}`."""
        rows = await self.ctx.sql.execute("SELECT name, args, fire FROM seen ORDER BY seq")
        return [
            {"name": row["name"], "args": json.loads(row["args"]), "fire": row["fire"]}
            for row in rows
        ]

    @action
    def refused_by_hook(self):
        return "the action ran"

    @action
    def slow_hook(self):
        return "the action ran"


registry = Registry()
registry.register("wrapper", Wrapper)
registry.register("impatient_wrapper", Wrapper, options=ActorOptions(action_timeout=1))
registry.start()

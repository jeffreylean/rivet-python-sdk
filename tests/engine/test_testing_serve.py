"""`rivetkit.testing.serve` against a real engine. No host script: each registry runs inside
the test."""

import asyncio

from rivetkit import Actor, Registry, action
from rivetkit.testing import serve


class Counter(Actor):
    step = 1

    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY, count INTEGER NOT NULL)"
        )

    async def on_create(self, input):
        start = input.get("start", 0) if isinstance(input, dict) else 0
        await self.ctx.sql.execute("INSERT INTO counter (id, count) VALUES (1, ?)", start)

    @action
    async def increment(self):
        result = await self.ctx.sql.execute(
            "UPDATE counter SET count = count + ? WHERE id = 1 RETURNING count", self.step
        )
        return result.one()["count"]


class BigStepCounter(Counter):
    step = 100


def registry_of(cls):
    registry = Registry()
    registry.register("counter", cls)
    return registry


def test_serve_runs_the_registry_for_the_block(key):
    async def main():
        async with serve(registry_of(Counter)) as client:
            counter = client.get_or_create("counter", key, create_with_input={"start": 10})
            return await counter.increment(), await counter.increment()

    assert asyncio.run(main()) == (11, 12)


def test_two_registries_serve_one_after_another(key):
    async def main():
        async with serve(registry_of(Counter)) as client:
            first = await client.get_or_create("counter", key + "-first").increment()
        async with serve(registry_of(BigStepCounter)) as client:
            second = await client.get_or_create("counter", key + "-second").increment()
        return first, second

    # The second block's actor runs the second registry's class.
    assert asyncio.run(main()) == (1, 100)

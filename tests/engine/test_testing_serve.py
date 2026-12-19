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


def test_registries_served_at_once_each_get_their_own_actors(key):
    async def block(cls, actor_key):
        async with serve(registry_of(cls)) as client:
            return await client.get_or_create("counter", actor_key).increment()

    async def main():
        # Both register "counter". In one pool, the engine could start either one's actor on
        # the other's registry.
        return await asyncio.gather(
            block(Counter, key + "-small"), block(BigStepCounter, key + "-big")
        )

    assert asyncio.run(main()) == [1, 100]


def test_serve_uses_a_local_engine_whatever_the_endpoint_variables_say(key, monkeypatch):
    monkeypatch.setenv("RIVET_ENDPOINT", "https://ns:token@rivet.invalid")
    monkeypatch.setenv("RIVET_POOL", "production-pool")
    monkeypatch.setenv("NODE_ENV", "production")
    registry = Registry(endpoint="https://rivet.invalid", namespace="prod")
    registry.register("counter", Counter)

    async def main():
        async with serve(registry) as client:
            return await client.get_or_create("counter", key).increment()

    assert asyncio.run(main()) == 1


class Inspected(Actor):
    @action
    def ping(self):
        return "pong"


def test_the_inspector_accepts_the_test_token(key, monkeypatch):
    monkeypatch.delenv("_RIVET_TEST_INSPECTOR_TOKEN", raising=False)
    registry = Registry()
    registry.register("inspected", Inspected)

    async def main():
        async with serve(registry) as client:
            handle = client.get_or_create("inspected", key)
            denied = await handle.fetch("/inspector/rpcs")
            allowed = await handle.fetch(
                "/inspector/rpcs", headers={"authorization": "Bearer token"}
            )
            return denied.status, allowed.status, allowed.json()["rpcs"]

    assert asyncio.run(main()) == (401, 200, ["ping"])

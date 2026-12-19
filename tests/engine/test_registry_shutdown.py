"""Shutting a registry down against a real engine. No host script: each registry runs inside
the test."""

import asyncio

import pytest
from gateway import BASE_URL

from rivetkit import Actor, Registry, action
from rivetkit.client import Client

SLEPT: list[str] = []


class Sleeper(Actor):
    @action
    def ping(self):
        return "pong"

    async def on_sleep(self):
        SLEPT.append(self.ctx.actor_id)


def test_cancelling_the_serve_task_lets_the_actors_sleep_first(key):
    async def main():
        pool = f"py-cancel-{key}"
        registry = Registry(pool_name=pool)
        registry.register("sleeper", Sleeper)
        serving = asyncio.ensure_future(registry.serve())
        await registry.wait_ready()
        async with Client(BASE_URL, pool_name=pool) as client:
            await client.get_or_create("sleeper", key).ping()
        serving.cancel()
        with pytest.raises(asyncio.CancelledError):
            await serving
        return registry.health().json()["status"]

    SLEPT.clear()
    assert asyncio.run(main()) == "shut_down"
    assert len(SLEPT) == 1

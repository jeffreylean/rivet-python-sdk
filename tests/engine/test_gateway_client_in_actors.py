"""An actor calling another actor through `ctx.client()`, against a real engine."""

import asyncio

import pytest
from gateway import BASE_URL

from rivetkit import UserError
from rivetkit.client import Client

HOST_SCRIPT = "client_host.py"


def run(body):
    async def main():
        async with Client(BASE_URL) as client:
            return await body(client)

    return asyncio.run(main())


def test_an_actor_calls_another_and_returns_its_output(host, key):
    async def body(client):
        teller = client.get_or_create("teller", key)
        first = await teller.deposit(key, 5)
        second = await teller.deposit(key, 3)
        return first, second, await client.get_or_create("ledger", key).add(0)

    assert run(body) == (5, 8, 8)


def test_the_other_actors_user_error_reaches_the_original_caller(host, key):
    async def body(client):
        with pytest.raises(UserError) as caught:
            await client.get_or_create("teller", key).refused(key, -3)
        return caught.value

    error = run(body)
    assert (error.code, error.message, error.metadata) == (
        "bad_amount",
        "amount must be positive",
        {"amount": -3},
    )

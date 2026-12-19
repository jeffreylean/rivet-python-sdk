"""Registry settings given in code, against a real engine. No host script: each registry runs
inside the test."""

import asyncio

import pytest

from rivetkit import Actor, Registry, RivetError, action
from rivetkit.testing import serve


class Echo(Actor):
    @action
    def echo(self, value):
        return value

    @action
    def text(self, size):
        return "x" * size


def call(registry, key, body):
    registry.register("echo", Echo)

    async def main():
        async with serve(registry) as client:
            return await body(client.get_or_create("echo", key))

    return asyncio.run(main())


def test_raised_message_sizes_let_larger_messages_through(key):
    registry = Registry(max_incoming_message_size=256 * 1024, max_outgoing_message_size=4 << 20)

    async def body(echo):
        return len(await echo.echo("x" * 100_000)), len(await echo.text(2_000_000))

    assert call(registry, key, body) == (100_000, 2_000_000)


@pytest.mark.parametrize(
    "send, code",
    [
        (lambda echo: echo.echo("x" * 100_000), "incoming_too_long"),
        (lambda echo: echo.text(2_000_000), "outgoing_too_long"),
    ],
)
def test_the_default_message_sizes_refuse_larger_messages(key, send, code):
    async def body(echo):
        with pytest.raises(RivetError) as raised:
            await send(echo)
        return raised.value.group, raised.value.code

    assert call(Registry(), key, body) == ("message", code)

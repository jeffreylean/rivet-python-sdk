"""Host for test_actions.py: actions only, no SQL."""

import asyncio

from rivetkit import Actor, Registry, UserError, action


class Echo(Actor):
    def __init__(self, ctx):
        super().__init__(ctx)
        self.calls = 0

    @action
    def double(self, value):
        return value * 2

    @action
    async def greet(self, name):
        await asyncio.sleep(0.01)
        return f"hello {name}"

    @action(name="getCalls")
    def get_calls(self):
        return self.calls

    @action
    def bump(self):
        self.calls += 1
        return self.calls

    @action
    def refuse(self, amount):
        raise UserError("amount must be positive", code="bad_amount", metadata={"amount": amount})

    @action
    def explode(self):
        raise ValueError("secret-detail-7f3a")


registry = Registry()
registry.register("echo", Echo)
registry.start()

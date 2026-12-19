"""Host for test_gateway_client.py and test_gateway_client_in_actors.py: a ledger that reports
what reached it, and a teller that calls the ledger through `ctx.client()`."""

import json

from rivetkit import Actor, Registry, UserError, action


class Ledger(Actor):
    def __init__(self, ctx):
        super().__init__(ctx)
        self.before_connect = None

    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS ledger "
            "(id INTEGER PRIMARY KEY, total INTEGER NOT NULL, input TEXT NOT NULL)"
        )

    async def on_create(self, input):
        await self.ctx.sql.execute(
            "INSERT INTO ledger (id, total, input) VALUES (1, 0, ?)", json.dumps(input)
        )

    def on_before_connect(self, params):
        self.before_connect = params

    @action
    async def add(self, amount):
        result = await self.ctx.sql.execute(
            "UPDATE ledger SET total = total + ? WHERE id = 1 RETURNING total", amount
        )
        return result.one()["total"]

    @action
    async def created_with(self):
        result = await self.ctx.sql.execute("SELECT input FROM ledger WHERE id = 1")
        return json.loads(result.one()["input"])

    @action
    def whoami(self):
        return {
            "actor_id": self.ctx.actor_id,
            "key": list(self.ctx.key),
            "params": self.ctx.conn.params,
            "before_connect": self.before_connect,
        }

    @action
    def echo(self, value):
        return value

    @action
    def refuse(self, amount):
        raise UserError("amount must be positive", code="bad_amount", metadata={"amount": amount})

    @action
    def explode(self):
        raise ValueError("secret-detail-7f3a")

    @action
    def destroy(self):
        self.ctx.destroy()
        return "destroying"


class Teller(Actor):
    @action
    async def deposit(self, ledger_key, amount):
        return await self.ctx.client().get_or_create("ledger", ledger_key).add(amount)

    @action
    async def refused(self, ledger_key, amount):
        return await self.ctx.client().get_or_create("ledger", ledger_key).refuse(amount)


registry = Registry()
registry.register("ledger", Ledger)
registry.register("teller", Teller)
registry.start()

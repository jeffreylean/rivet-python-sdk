"""A counter that keeps its count in the actor's SQLite database.

Run it with `python examples/counter.py`; README.md shows how to call it.
"""

from rivetkit import Actor, Registry, UserError, action


class Counter(Actor):
    async def on_migrate(self, is_new):
        # Runs on every start, so it must be safe to run again.
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY, count INTEGER NOT NULL)"
        )

    async def on_create(self, input):
        # Runs once, when the first call creates the actor. `input` is the decoded create
        # input, such as {"start": 10}, or None.
        start = input.get("start", 0) if isinstance(input, dict) else 0
        await self.ctx.sql.execute("INSERT INTO counter (id, count) VALUES (1, ?)", start)

    @action
    async def increment(self, amount=1):
        if not isinstance(amount, int) or amount <= 0:
            raise UserError(
                "amount must be a positive integer", code="bad_amount", metadata={"amount": amount}
            )
        result = await self.ctx.sql.execute(
            "UPDATE counter SET count = count + ? WHERE id = 1 RETURNING count", amount
        )
        return result.one()["count"]


registry = Registry()
registry.register("counter", Counter)

if __name__ == "__main__":
    registry.start()

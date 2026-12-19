"""A document that can be forked: a fork starts with the original's text and takes its title from
the fork input.

Run it with `python examples/document.py`; README.md shows how to fork it.
"""

from rivetkit import Actor, Registry, UserError, action


class Document(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS document (id INTEGER PRIMARY KEY CHECK (id = 1), "
            "title TEXT NOT NULL, body TEXT NOT NULL, forked_from TEXT)"
        )
        # A fork's database already holds the row, so this changes nothing there.
        await self.ctx.sql.execute(
            "INSERT OR IGNORE INTO document (id, title, body) VALUES (1, 'Untitled', '')"
        )

    async def on_fork(self, fork):
        # Runs once, at the first start of a fork, on a copy of the original's database. The
        # input comes from whoever called fork, so an invalid title is ignored: a raise would
        # fail the start, and the hook would run again.
        title = fork.input.get("title") if isinstance(fork.input, dict) else None
        if isinstance(title, str) and 0 < len(title) <= 200:
            await self.ctx.sql.execute("UPDATE document SET title = ? WHERE id = 1", title)
        await self.ctx.sql.execute(
            "UPDATE document SET forked_from = ? WHERE id = 1", fork.actor_id
        )

    @action
    async def write(self, body):
        if not isinstance(body, str):
            raise UserError("body must be text", code="bad_body")
        await self.ctx.sql.execute("UPDATE document SET body = ? WHERE id = 1", body)

    @action
    async def read(self):
        """The title, the body and the ID of the document this one was forked from, or None."""
        result = await self.ctx.sql.execute(
            "SELECT title, body, forked_from FROM document WHERE id = 1"
        )
        return result.one()


registry = Registry()
registry.register("document", Document)

if __name__ == "__main__":
    registry.start()

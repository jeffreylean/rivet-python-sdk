"""Host for test_sql.py: actors that keep their data in SQLite."""

from rivetkit import Actor, Registry, UserError, action


class Counter(Actor):
    def __init__(self, ctx):
        super().__init__(ctx)
        self.calls = 0

    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY, count INTEGER NOT NULL)"
        )
        await self.ctx.sql.execute("INSERT OR IGNORE INTO counter VALUES (1, 0)")

    @action
    async def increment(self, amount: int = 1) -> int:
        if amount <= 0:
            raise UserError(
                "amount must be positive", code="bad_amount", metadata={"amount": amount}
            )
        self.calls += 1
        result = await self.ctx.sql.execute(
            "UPDATE counter SET count = count + ? WHERE id = 1 RETURNING count", amount
        )
        return result.one()["count"]


class Notes(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, text TEXT NOT NULL)"
        )
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS cells (id INTEGER PRIMARY KEY, b BLOB, n TEXT, f REAL, t TEXT)"
        )

    @action
    async def add(self, text):
        result = await self.ctx.sql.execute("INSERT INTO notes (text) VALUES (?)", text)
        return [result.changes, result.last_insert_row_id]

    @action
    async def add_then_fail(self, text):
        async with self.ctx.sql.transaction():
            await self.ctx.sql.execute("INSERT INTO notes (text) VALUES (?)", text)
            raise UserError("rolled back", code="rolled_back")

    @action
    async def count(self, text):
        result = await self.ctx.sql.execute("SELECT COUNT(*) AS n FROM notes WHERE text = ?", text)
        return result.one()["n"]

    @action
    async def select_from_missing_table(self):
        return list(await self.ctx.sql.execute("SELECT * FROM table_7f3a"))

    @action
    async def two_statements(self):
        return list(await self.ctx.sql.execute("SELECT 1 AS a; SELECT 2 AS b"))

    @action
    async def round_trip(self, blob_hex, number, text):
        await self.ctx.sql.execute(
            "INSERT INTO cells (b, n, f, t) VALUES (?, ?, ?, ?)",
            bytes.fromhex(blob_hex),
            None,
            number,
            text,
        )
        row = (await self.ctx.sql.execute("SELECT b, n, f, t FROM cells")).one()
        return {
            "types": [type(row[column]).__name__ for column in ("b", "n", "f", "t")],
            "values": [row["b"].hex(), row["n"], row["f"], row["t"]],
        }

    @action
    async def named_round_trip(self, blob_hex, number, text):
        await self.ctx.sql.execute(
            "INSERT INTO cells (b, f, t, n) VALUES (:blob, @number, $text, $text)",
            {"blob": bytes.fromhex(blob_hex), "number": number, "text": text},
        )
        result = await self.ctx.sql.execute(
            "SELECT b, f, t, n FROM cells WHERE b = @blob AND t = :text",
            {"@blob": bytes.fromhex(blob_hex), "text": text},
        )
        row = result.one()
        return [row["b"].hex(), row["f"], row["t"], row["n"]]

    @action
    async def named_beside_a_literal_and_a_comment(self, text):
        result = await self.ctx.sql.execute(
            "SELECT 'mailto:joe' AS link, -- :comment\n:text AS text", {"text": text}
        )
        return result.one()

    @action
    async def has_table(self, name):
        result = await self.ctx.sql.execute(
            "SELECT COUNT(*) AS n FROM sqlite_master WHERE name = ?", name
        )
        return result.one()["n"]

    @action
    async def script_then_read(self):
        await self.ctx.sql.execute_script(
            """
            CREATE TABLE IF NOT EXISTS tags (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS note_tags (note INTEGER NOT NULL, tag INTEGER NOT NULL);
            INSERT INTO tags (name) VALUES ('first'), ('second');
            """
        )
        result = await self.ctx.sql.execute("SELECT name FROM tags ORDER BY id")
        return [row["name"] for row in result]

    @action
    async def script_that_fails_at_its_second_statement(self):
        await self.ctx.sql.execute_script(
            "INSERT INTO notes (text) VALUES ('kept'); INSERT INTO table_7f3b VALUES (1);"
        )

    @action
    async def script_then_fail(self):
        async with self.ctx.sql.transaction():
            await self.ctx.sql.execute_script(
                "CREATE TABLE ghosts (id INTEGER PRIMARY KEY);"
                "INSERT INTO notes (text) VALUES ('ghost');"
            )
            raise UserError("rolled back", code="rolled_back")


class BrokenMigration(Actor):
    async def on_migrate(self, is_new):
        raise RuntimeError("this migration always fails")

    @action
    def ping(self):
        return "pong"


registry = Registry()
registry.register("counter", Counter)
registry.register("notes", Notes)
registry.register("broken", BrokenMigration)
registry.start()

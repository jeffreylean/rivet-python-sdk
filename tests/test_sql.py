from __future__ import annotations

import asyncio

import pytest
from fakes import FakeDatabase

from rivetkit import RivetError, Sql, SqlResult


def with_table(fn):
    """Runs `fn(sql, db)` against a fresh database that holds table `t`."""

    async def main():
        db = FakeDatabase()
        db.conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, data BLOB)")
        return await fn(Sql(db), db)

    return asyncio.run(main())


def test_execute_returns_rows_as_dicts_with_counts():
    async def scenario(sql, db):
        inserted = await sql.execute("INSERT INTO t (name) VALUES (?), (?)", "a", "b")
        selected = await sql.execute("SELECT id, name FROM t ORDER BY id")
        return inserted, selected

    inserted, selected = with_table(scenario)
    assert (len(inserted), inserted.changes, inserted.last_insert_row_id) == (0, 2, 2)
    assert selected.columns == ("id", "name")
    assert list(selected) == [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
    assert selected[1] == {"id": 2, "name": "b"}
    assert selected[:1] == ({"id": 1, "name": "a"},)
    assert selected.last_insert_row_id is None


def test_one_returns_the_single_row_or_raises():
    result = SqlResult(rows=({"n": 1},), columns=("n",), changes=0, last_insert_row_id=None)
    assert result.one() == {"n": 1}
    for rows in [(), ({"n": 1}, {"n": 2})]:
        result = SqlResult(rows=rows, columns=("n",), changes=0, last_insert_row_id=None)
        with pytest.raises(ValueError):
            result.one()


def test_byte_parameters_bind_as_bytes():
    async def scenario(sql, db):
        for value in [b"raw", bytearray(b"raw"), memoryview(b"raw")]:
            await sql.execute("INSERT INTO t (data) VALUES (?)", value)
        return await sql.execute("SELECT data FROM t")

    assert [row["data"] for row in with_table(scenario)] == [b"raw"] * 3


@pytest.mark.parametrize("bad", [[1, 2], (1, 2), {"id": 1}])
def test_a_collection_parameter_is_rejected_with_a_hint_to_pass_positional_values(bad):
    with pytest.raises(TypeError, match="positional"):
        with_table(lambda sql, db: sql.execute("SELECT ?", bad))


@pytest.mark.parametrize("bad", [object(), {1, 2}, 1j])
def test_an_unsupported_parameter_type_is_rejected(bad):
    with pytest.raises(TypeError):
        with_table(lambda sql, db: sql.execute("SELECT ?", bad))


def test_calls_inside_a_transaction_run_in_it_and_commit_on_exit():
    async def scenario(sql, db):
        await sql.execute("INSERT INTO t (name) VALUES ('before')")
        async with sql.transaction(name="batch", timeout=1.5):
            await sql.execute("INSERT INTO t (name) VALUES ('inside')")
        await sql.execute("INSERT INTO t (name) VALUES ('after')")
        return db

    db = with_table(scenario)
    assert db.log == [
        ("db", "INSERT INTO t (name) VALUES ('before')"),
        ("begin", "batch", 1500),
        ("tx", "INSERT INTO t (name) VALUES ('inside')"),
        ("commit",),
        ("db", "INSERT INTO t (name) VALUES ('after')"),
    ]
    assert db.rows("SELECT name FROM t ORDER BY id") == [("before",), ("inside",), ("after",)]


def test_a_task_outside_the_transaction_does_not_run_in_it():
    async def scenario(sql, db):
        inside = asyncio.Event()

        async def outsider():
            await inside.wait()
            await sql.execute("SELECT 'outsider'")

        task = asyncio.create_task(outsider())
        async with sql.transaction():
            inside.set()
            await asyncio.sleep(0)
            await asyncio.sleep(0)
        await task
        return db

    assert ("db", "SELECT 'outsider'") in with_table(scenario).log


def test_an_exception_rolls_back_and_is_raised():
    class Boom(Exception):
        pass

    async def scenario(sql, db):
        with pytest.raises(Boom):
            async with sql.transaction():
                await sql.execute("INSERT INTO t (name) VALUES ('lost')")
                raise Boom
        # The transaction is closed: later calls run on the database again.
        await sql.execute("SELECT 1")
        return db

    db = with_table(scenario)
    assert db.rows("SELECT * FROM t") == []
    assert db.log[-2:] == [("rollback",), ("db", "SELECT 1")]


def test_a_failed_commit_rolls_back_and_raises_the_commit_error():
    async def scenario(sql, db):
        db.fail_next_commit = True
        with pytest.raises(RivetError, match="commit failed"):
            async with sql.transaction():
                await sql.execute("INSERT INTO t (name) VALUES ('lost')")
        return db

    db = with_table(scenario)
    assert db.rows("SELECT * FROM t") == []
    assert db.log[-2:] == [("commit failed",), ("rollback",)]


def test_opening_a_transaction_inside_one_raises_at_once():
    async def scenario(sql, db):
        async with sql.transaction():
            with pytest.raises(RuntimeError):
                async with sql.transaction():
                    pass
            await sql.execute("INSERT INTO t (name) VALUES ('kept')")
        return db

    db = with_table(scenario)
    assert [entry[0] for entry in db.log] == ["begin", "tx", "commit"]
    assert db.rows("SELECT name FROM t") == [("kept",)]


@pytest.mark.parametrize("timeout", [0, -1.0])
def test_a_transaction_timeout_must_be_positive(timeout):
    async def scenario(sql, db):
        async with sql.transaction(timeout=timeout):
            pass

    with pytest.raises(ValueError):
        with_table(scenario)

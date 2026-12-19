from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest
from fakes import FakeDatabase

from rivetkit import (
    RivetError,
    Sql,
    SqliteNativeMetrics,
    SqliteProfiling,
    SqliteProfilingMetrics,
    SqlResult,
)


def with_table(fn):
    """Runs `fn(sql, db)` against a fresh database that holds table `t`."""

    async def main():
        db = FakeDatabase()
        db.conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, data BLOB)")
        return await fn(Sql(lambda: db), db)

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


@pytest.mark.parametrize("bad", [[1, 2], (1, 2)])
def test_a_collection_parameter_is_rejected_with_a_hint_to_pass_positional_values(bad):
    with pytest.raises(TypeError, match="positional"):
        with_table(lambda sql, db: sql.execute("SELECT ?", bad))


@pytest.mark.parametrize("bad", [object(), {1, 2}, 1j])
def test_an_unsupported_parameter_type_is_rejected(bad):
    with pytest.raises(TypeError):
        with_table(lambda sql, db: sql.execute("SELECT ?", bad))


def sent(sql_text, *params):
    """The positional values that `execute(sql_text, *params)` sends to native, which binds by
    position. Python's sqlite3 cannot bind named SQL by position, so nothing runs the SQL; the
    engine tests run it on Rivet's SQLite."""
    calls = []

    class Native:
        async def execute(self, sql, values):
            calls.append((sql, values))
            return [], [], 0, None

    native = Native()
    asyncio.run(Sql(lambda: native).execute(sql_text, *params))
    [(sql, values)] = calls
    assert sql == sql_text
    return values


@pytest.mark.parametrize("prefix", [":", "@", "$"])
def test_a_named_parameter_reads_the_bare_key(prefix):
    assert sent(f"SELECT {prefix}title", {"title": "a"}) == ["a"]


def test_a_key_written_with_its_prefix_comes_before_the_bare_key():
    assert sent("SELECT :a, $a", {":a": 1, "a": 2}) == [1, 2]


def test_the_same_name_with_two_prefixes_is_two_parameters_that_read_one_key():
    assert sent("SELECT :a, $a, @a", {"a": 1}) == [1, 1, 1]


def test_a_repeated_name_binds_once():
    assert sent("SELECT :a, :b, :a", {"a": 1, "b": 2}) == [1, 2]


def test_values_follow_the_first_appearance_of_each_name_not_the_mapping_order():
    assert sent("SELECT :b, :a", {"a": 1, "b": 2}) == [2, 1]


@pytest.mark.parametrize(
    "text",
    [
        "SELECT 'mailto:x', :n",
        "SELECT 'it''s :x and ?', :n",
        'SELECT "a:x", :n',
        "SELECT `$x`, :n",
        "SELECT [@x], :n",
        "SELECT a$x, :n",
        "SELECT :n -- :x ?",
        "SELECT /* :x\n? */ :n",
    ],
)
def test_a_name_or_a_question_mark_outside_sql_code_is_not_a_parameter(text):
    assert sent(text, {"n": 1}) == [1]


def test_a_key_the_sql_does_not_use_is_ignored():
    assert sent("SELECT :a", {"a": 1, "unused": object()}) == [1]


def test_byte_values_in_a_mapping_bind_as_bytes():
    values = sent("SELECT :a, :b", {"a": bytearray(b"x"), "b": memoryview(b"y")})
    assert values == [b"x", b"y"]
    assert [type(value) for value in values] == [bytes, bytes]


def test_a_name_with_no_value_is_rejected_by_name():
    with pytest.raises(ValueError, match=":missing"):
        sent("SELECT :a, :missing", {"a": 1})


@pytest.mark.parametrize("text", ["SELECT ?", "SELECT :a, ?2", "SELECT 1"])
def test_a_mapping_for_sql_with_a_question_mark_or_no_name_is_rejected(text):
    with pytest.raises(ValueError):
        sent(text, {"a": 1})


@pytest.mark.parametrize("params", [({"a": 1}, 2), (1, {"a": 1})])
def test_a_mapping_with_another_argument_is_rejected(params):
    with pytest.raises(TypeError, match="one mapping"):
        sent("SELECT :a, ?", *params)


@pytest.mark.parametrize("bad", [object(), [1], {"x": 1}])
def test_an_unsupported_value_in_a_mapping_is_rejected(bad):
    with pytest.raises(TypeError):
        sent("SELECT :a", {"a": bad})


SCRIPT = """
    CREATE TABLE u (id INTEGER PRIMARY KEY, name TEXT);
    INSERT INTO u (name) VALUES ('a;b');
    INSERT INTO t (name) VALUES ('c');
"""


def test_execute_script_runs_every_statement_on_the_database_and_returns_none():
    async def scenario(sql, db):
        return await sql.execute_script(SCRIPT), db

    result, db = with_table(scenario)
    assert result is None
    assert db.log == [("db", SCRIPT)]
    assert db.rows("SELECT name FROM u") == [("a;b",)]
    assert db.rows("SELECT name FROM t") == [("c",)]


def test_execute_script_inside_a_transaction_runs_in_it_and_rolls_back_with_it():
    class Boom(Exception):
        pass

    async def scenario(sql, db):
        with pytest.raises(Boom):
            async with sql.transaction():
                await sql.execute_script(SCRIPT)
                raise Boom
        return db

    db = with_table(scenario)
    assert db.log[1:] == [("tx", SCRIPT), ("rollback",)]
    assert db.rows("SELECT name FROM sqlite_master WHERE name = 'u'") == []
    assert db.rows("SELECT * FROM t") == []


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


def test_a_transaction_timeout_can_be_a_timedelta():
    async def scenario(sql, db):
        async with sql.transaction(timeout=timedelta(minutes=2)):
            pass
        return db

    assert with_table(scenario).log[0] == ("begin", None, 120_000)


@pytest.mark.parametrize("timeout", [0, -1.0, timedelta(0), timedelta(seconds=-1)])
def test_a_transaction_timeout_must_be_positive(timeout):
    async def scenario(sql, db):
        async with sql.transaction(timeout=timeout):
            pass

    with pytest.raises(ValueError):
        with_table(scenario)


def test_native_metrics_are_none_without_a_local_engine_and_a_snapshot_with_one():
    db = FakeDatabase()
    sql = Sql(lambda: db)
    assert sql.native_metrics() is None
    db.native_metrics = {field: n for n, field in enumerate(SqliteNativeMetrics.__annotations__)}
    metrics = sql.native_metrics()
    assert isinstance(metrics, SqliteNativeMetrics)
    assert (metrics.request_build_ns, metrics.commit_count, metrics.db_size_pages) == (0, 5, 10)


@pytest.mark.parametrize(
    "setting, value, error",
    [
        ("filter_queries", "SELECT 1", TypeError),
        ("filter_query_fingerprints", [1], TypeError),
        ("duration_histogram_buckets", [], ValueError),
        ("duration_histogram_buckets", [1, 1], ValueError),
        ("duration_histogram_buckets", [0, 1], ValueError),
        ("duration_histogram_buckets", [1, float("inf")], ValueError),
        ("duration_histogram_buckets", ["1"], TypeError),
        ("duration_histogram_buckets", 1, TypeError),
        ("max_statements_per_transaction_trace", 33, ValueError),
        ("max_get_pages_requests_per_trace", 17, ValueError),
        ("max_transaction_name_bytes", 0, ValueError),
        ("max_prometheus_series", 2**32, ValueError),
        ("max_prometheus_series", 1.0, TypeError),
        ("slow_operation_threshold", -1, ValueError),
        ("slow_operation_threshold", float("inf"), ValueError),
        ("slow_operation_threshold", timedelta(milliseconds=2**32), ValueError),
        ("slow_operation_threshold", "1", TypeError),
        ("baseline_sample_rate", 1.5, ValueError),
        ("baseline_sample_rate", True, TypeError),
    ],
)
def test_profiling_settings_are_what_core_takes(setting, value, error):
    with pytest.raises(error, match=setting):
        SqliteProfiling(**{setting: value})


def test_profiling_metric_flags_are_bools():
    assert SqliteProfilingMetrics(duration=False).duration is False
    with pytest.raises(TypeError, match="metrics.duration must be a bool"):
        SqliteProfilingMetrics(duration=1)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="SqliteProfilingMetrics"):
        SqliteProfiling(metrics={"duration": False})  # type: ignore[arg-type]

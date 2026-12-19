"""The actor's SQLite database."""

from __future__ import annotations

import contextlib
import dataclasses
import math
import re
from collections.abc import AsyncIterator, Callable, Collection, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Union, overload

from . import _protocol
from .errors import RivetError

Param = Union[None, bool, int, float, str, bytes, bytearray, memoryview]

# One token of SQL that matters for parameters. The alternatives before the last two match
# text that holds no parameter, so a `?` or a name inside them is skipped.
_PARAMETERS = re.compile(
    r"""
    '(?:[^']|'')*'                            # a string literal, with '' for a quote
    | "(?:[^"]|"")*"                          # a quoted identifier, with "" for a quote
    | `(?:[^`]|``)*`                          # a backtick identifier, with `` for a backtick
    | \[[^\]]*\]                              # a bracket identifier
    | --[^\n]*                                # a line comment
    | /\*.*?(?:\*/|\Z)                        # a block comment; an unclosed one runs to the end
    | [A-Za-z_][A-Za-z0-9_$]*                 # a word; SQLite allows $ inside identifiers
    | (?P<positional>\?)                      # a positional parameter, ? or ?NNN
    | (?P<named>[:@$][A-Za-z_][A-Za-z0-9_]*)  # a named parameter
    """,
    re.VERBOSE | re.DOTALL,
)

# The transaction open in the current context, with the `Sql` it belongs to.
_active: ContextVar[tuple[Sql, _protocol.Transaction] | None] = ContextVar(
    "rivetkit_sql_transaction", default=None
)


@dataclass(frozen=True)
class SqlResult(Sequence[dict[str, Any]]):
    """The rows of one statement, each a dict of column name to value."""

    rows: tuple[dict[str, Any], ...]
    columns: tuple[str, ...]
    changes: int
    """Rows the statement inserted, updated or deleted."""
    last_insert_row_id: int | None
    """The rowid of the last insert, when the statement changed rows."""

    @overload
    def __getitem__(self, index: int) -> dict[str, Any]: ...
    @overload
    def __getitem__(self, index: slice) -> tuple[dict[str, Any], ...]: ...
    def __getitem__(self, index: int | slice) -> Any:
        return self.rows[index]

    def __len__(self) -> int:
        return len(self.rows)

    def one(self) -> dict[str, Any]:
        """The single row. Raises `ValueError` when there is not exactly one."""
        if len(self.rows) != 1:
            raise ValueError(f"expected exactly one row, got {len(self.rows)}")
        return self.rows[0]


@dataclass(frozen=True)
class SqliteNativeMetrics:
    """A snapshot of the actor's local SQLite engine, from `Sql.native_metrics()`. The `_ns`
    fields are the time the database's commits took so far, in nanoseconds: `total_ns` in all
    and the others by phase. The page counts are those of now, not the memory the actor uses."""

    request_build_ns: int
    serialize_ns: int
    transport_ns: int
    state_update_ns: int
    total_ns: int
    commit_count: int
    page_cache_entries: int
    """Pages the page cache holds."""
    page_cache_weighted_size: int
    page_cache_capacity_pages: int
    """Pages each cache can hold."""
    write_buffer_dirty_pages: int
    """Changed pages waiting to be committed."""
    db_size_pages: int


class Sql:
    """Runs SQL on the actor's database, available as `self.ctx.sql`."""

    def __init__(self, native: Callable[[], _protocol.Database]) -> None:
        # The database handle of the invocation the calling task serves, taken on each call.
        self._native = native

    @overload
    async def execute(self, sql: str, params: Mapping[str, Param], /) -> SqlResult: ...
    @overload
    async def execute(self, sql: str, *params: Param) -> SqlResult: ...
    async def execute(self, sql: str, *params: Any) -> SqlResult:
        """Runs one statement with positional `?` parameters, or with named parameters
        (`:name`, `@name`, `$name`) from one mapping.

        Inside `transaction()`, it runs in that transaction.
        """
        if len(params) == 1 and isinstance(params[0], Mapping):
            params = tuple(_named(sql, params[0]))
        bound = [_bind(param) for param in params]
        columns, rows, changes, last_insert_row_id = await self._target().execute(sql, bound)
        return SqlResult(
            rows=tuple(dict(zip(columns, row)) for row in rows),
            columns=tuple(columns),
            changes=changes,
            last_insert_row_id=last_insert_row_id,
        )

    async def execute_script(self, sql: str) -> None:
        """Runs every statement of `sql` in order, with no parameters.

        Inside `transaction()`, it runs in that transaction. Outside one, each statement commits
        on its own.
        """
        await self._target().exec(sql)

    def native_metrics(self) -> SqliteNativeMetrics | None:
        """A snapshot of the local SQLite engine under the database. None when the registry
        uses remote SQLite, or once the database closed."""
        metrics = self._native().metrics()
        return None if metrics is None else SqliteNativeMetrics(**metrics)

    def _target(self) -> _protocol.Database | _protocol.Transaction:
        """The transaction this `Sql` has open in the current context, else the database."""
        active = _active.get()
        return active[1] if active is not None and active[0] is self else self._native()

    @contextlib.asynccontextmanager
    async def transaction(
        self, *, name: str | None = None, timeout: float | timedelta | None = None
    ) -> AsyncIterator[None]:
        """Runs the block in one transaction: it commits on exit and rolls back on an exception.

        `timeout` is a number of seconds or a `timedelta`; core's default is 60 seconds.
        Transactions do not nest.
        """
        if _active.get() is not None:
            raise RuntimeError("a transaction is already open in this context")
        if timeout is not None and not _protocol.seconds(timeout) > 0:
            raise ValueError("transaction timeout must be greater than zero")
        tx = await self._native().begin(name, _protocol.milliseconds(timeout))
        token = _active.set((self, tx))
        try:
            yield
        except BaseException:
            _active.reset(token)
            await _rollback(tx)
            raise
        _active.reset(token)
        try:
            await tx.commit()
        except BaseException:
            await _rollback(tx)
            raise


async def _rollback(tx: _protocol.Transaction) -> None:
    # The error that caused the rollback is the one worth raising.
    with contextlib.suppress(RivetError):
        await tx.rollback()


def _named(sql: str, values: Mapping[str, Any]) -> list[Any]:
    """The values of `sql`'s named parameters in the order SQLite numbers them: each distinct
    name at its first appearance. A name reads the key as written, else the bare name."""
    names: dict[str, None] = {}
    for token in _PARAMETERS.finditer(sql):
        if token["positional"]:
            raise ValueError("SQL with a ? parameter takes positional values, not a mapping")
        if token["named"]:
            names[token["named"]] = None
    if not names:
        raise ValueError("SQL with no named parameter takes no mapping")
    bound = []
    for name in names:
        key = name if name in values else name[1:]
        if key not in values:
            raise ValueError(f"no value for SQL parameter {name}: the mapping has no {key!r}")
        bound.append(values[key])
    return bound


def _bind(param: Any) -> Any:
    if param is None or isinstance(param, (bool, int, float, str, bytes)):
        return param
    if isinstance(param, (bytearray, memoryview)):
        return bytes(param)
    if isinstance(param, Mapping):
        raise TypeError(
            f"cannot bind {type(param).__name__} as a SQL parameter; named parameters come in "
            "one mapping passed alone: call execute(sql, {'name': value})"
        )
    if isinstance(param, (list, tuple)):
        raise TypeError(
            f"SQL parameters are positional values: call execute(sql, a, b), not "
            f"execute(sql, {type(param).__name__})"
        )
    raise TypeError(
        f"cannot bind {type(param).__name__} as a SQL parameter; pass positional values of "
        "type None, bool, int, float, str or bytes"
    )


@dataclass(frozen=True, kw_only=True)
class SqliteProfilingMetrics:
    """Which families of SQLite profiling metrics Rivet records. A flag left None keeps Rivet's
    default, given with it. A family that is off allocates no series."""

    duration: bool | None = None
    """Count and total time of each query. On by default."""
    duration_histogram: bool | None = None
    """Duration buckets of each query, whose count and sum stand for `duration`; off, counters
    take their place. Needs `duration`. On by default."""
    outcomes: bool | None = None
    """Counts of each query by outcome, errors included. On by default."""
    phase_duration_histogram: bool | None = None
    """Time of each query in its phases: waiting, SQL, storage and commit. Off by default."""
    get_pages_round_trips_histogram: bool | None = None
    """Storage round trips of each query. Off by default."""
    transaction_statement_count_histogram: bool | None = None
    """Statements of each transaction. Off by default."""
    pages_fetched: bool | None = None
    """Pages each statement got from storage, prefetched pages included. On by default."""
    local_pages: bool | None = None
    """Page counters of the actor, by kind. Off by default."""
    local_bytes: bool | None = None
    """Byte counters of the actor, by kind. Off by default."""
    get_pages_duration_histogram: bool | None = None
    """Time of each storage request. Off by default."""
    get_pages_pages_histogram: bool | None = None
    """Pages of each storage request. Off by default."""
    get_pages_response_bytes_histogram: bool | None = None
    """Bytes of each storage response. Off by default."""
    get_pages_missing_pages: bool | None = None
    """Pages a storage response lacked. Off by default."""
    worker_queue_depth: bool | None = None
    """SQLite work waiting to run. On by default."""
    worker_inflight: bool | None = None
    """SQLite work running. On by default."""
    coordinator_queue_depth: bool | None = None
    """Transactions waiting for another. On by default."""
    fingerprint_overflow: bool | None = None
    """Queries past the tracking limits. On by default."""
    event_dropped: bool | None = None
    """Diagnostic log events dropped. On by default."""

    def __post_init__(self) -> None:
        for name, value in self._set().items():
            if not isinstance(value, bool):
                raise TypeError(f"metrics.{name} must be a bool, not {type(value).__name__}")

    def _set(self) -> dict[str, bool]:
        """The flags that were set, by name."""
        return {
            field.name: value
            for field in dataclasses.fields(self)
            if (value := getattr(self, field.name)) is not None
        }


@dataclass(frozen=True, kw_only=True)
class SqliteProfiling:
    """How Rivet profiles the actor's SQLite statements and transactions: the metrics it
    records, the queries they cover, and the slow queries it logs. Rivet profiles every actor
    with its defaults; this changes them, and Rivet calls these settings experimental. A field
    left None keeps Rivet's default, given with it. See README.md.

    `RIVETKIT_SQLITE_PROFILING`, a JSON object of `filterQueries` and
    `filterQueryFingerprints`, replaces both filters for the whole process."""

    filter_queries: Collection[str] = ()
    """The exact SQL of the queries whose metrics Rivet records. With
    `filter_query_fingerprints`, both empty selects every query."""
    filter_query_fingerprints: Collection[str] = ()
    """Fingerprints of the statements and transactions whose metrics Rivet records."""
    metrics: SqliteProfilingMetrics = SqliteProfilingMetrics()
    duration_histogram_buckets: Sequence[float] | None = None
    """Bucket bounds in seconds, greater than zero and increasing; by default 0.01, 0.1 and 1.
    Every actor of a process that records the histogram must use the same bounds."""
    max_tracked_statement_fingerprints: int | None = None
    """Distinct statements tracked per process; by default 512."""
    max_tracked_transaction_fingerprints: int | None = None
    """Distinct transactions tracked per process; by default 8."""
    max_prometheus_series: int | None = None
    """Profiling series per process; by default 25,000."""
    max_statements_per_transaction_trace: int | None = None
    """Statements a transaction's log line lists, at most 32, the default."""
    max_get_pages_requests_per_trace: int | None = None
    """Storage requests a log line lists, at most 16, the default."""
    max_transaction_name_bytes: int | None = None
    """Longest transaction name kept, greater than zero; by default 128 bytes."""
    slow_operation_threshold: float | timedelta | None = None
    """A query slower than this is logged, in seconds or as a `timedelta`; by default 10 ms."""
    baseline_sample_rate: float | None = None
    """The share of other queries logged, from 0 to 1; by default 0.001."""
    max_diagnostic_events_per_minute: int | None = None
    """Log events per minute; by default 120."""
    diagnostic_event_queue_capacity: int | None = None
    """Log events waiting to be written; by default 256."""

    def __post_init__(self) -> None:
        for name in ("filter_queries", "filter_query_fingerprints"):
            _check_strings(name, getattr(self, name))
        if not isinstance(self.metrics, SqliteProfilingMetrics):
            raise TypeError("metrics must be a SqliteProfilingMetrics")
        if self.duration_histogram_buckets is not None:
            _check_buckets(self.duration_histogram_buckets)
        for name, low, high in _COUNTS:
            if (value := getattr(self, name)) is not None:
                _protocol.check_whole(name, value, low, high)
        if self.slow_operation_threshold is not None:
            _protocol.check_duration(
                "slow_operation_threshold", self.slow_operation_threshold, zero=True
            )
        if self.baseline_sample_rate is not None:
            _protocol.check_rate("baseline_sample_rate", self.baseline_sample_rate)

    def _native(self) -> dict[str, Any]:
        """The settings as the native half takes them: core's names, milliseconds, and only the
        metric flags that were set."""
        native: dict[str, Any] = {name: getattr(self, name) for name, _, _ in _COUNTS}
        buckets = self.duration_histogram_buckets
        return native | {
            "filter_queries": list(self.filter_queries),
            "filter_query_fingerprints": list(self.filter_query_fingerprints),
            "metrics": self.metrics._set(),
            "duration_histogram_buckets_seconds": None if buckets is None else list(buckets),
            "slow_operation_threshold_ms": _protocol.milliseconds(self.slow_operation_threshold),
            "baseline_sample_rate": self.baseline_sample_rate,
        }


_COUNTS = (
    ("max_tracked_statement_fingerprints", 0, _protocol.MAX_U32),
    ("max_tracked_transaction_fingerprints", 0, _protocol.MAX_U32),
    ("max_prometheus_series", 0, _protocol.MAX_U32),
    ("max_statements_per_transaction_trace", 0, 32),
    ("max_get_pages_requests_per_trace", 0, 16),
    ("max_transaction_name_bytes", 1, _protocol.MAX_U32),
    ("max_diagnostic_events_per_minute", 0, _protocol.MAX_U32),
    ("diagnostic_event_queue_capacity", 0, _protocol.MAX_U32),
)
"""The whole-number settings of `SqliteProfiling`, with the bounds core takes."""


def _check_strings(name: str, values: object) -> None:
    if isinstance(values, (str, bytes)) or not isinstance(values, Collection):
        raise TypeError(f"{name} must be a collection of str, not {type(values).__name__}")
    for value in values:
        if not isinstance(value, str):
            raise TypeError(f"{name} must hold str, not {type(value).__name__}")


def _check_buckets(buckets: object) -> None:
    name = "duration_histogram_buckets"
    if isinstance(buckets, (str, bytes)) or not isinstance(buckets, Sequence):
        raise TypeError(f"{name} must be a sequence of seconds, not {type(buckets).__name__}")
    for bound in buckets:
        if isinstance(bound, bool) or not isinstance(bound, (int, float)):
            raise TypeError(f"{name} must hold numbers, not {type(bound).__name__}")
    if not (
        buckets
        and all(math.isfinite(bound) and bound > 0 for bound in buckets)
        and all(low < high for low, high in zip(buckets, buckets[1:]))
    ):
        raise ValueError(
            f"{name} must not be empty, and its bounds must be finite, greater than zero and "
            f"increasing, got {buckets!r}"
        )

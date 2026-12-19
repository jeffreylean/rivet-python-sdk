"""The actor's SQLite database."""

from __future__ import annotations

import contextlib
import re
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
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

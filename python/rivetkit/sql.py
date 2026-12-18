"""The actor's SQLite database.

Known gaps: named bindings (`:name`, `$name`) are not supported, and `execute` runs exactly one
statement; core refuses SQL that holds more than one.
"""

from __future__ import annotations

import contextlib
import math
from collections.abc import AsyncIterator, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Union, overload

from . import _protocol
from .errors import RivetError

Param = Union[None, bool, int, float, str, bytes, bytearray, memoryview]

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

    def __init__(self, native: _protocol.Database) -> None:
        self._native = native

    async def execute(self, sql: str, *params: Param) -> SqlResult:
        """Runs one statement with positional `?` parameters.

        Inside `transaction()`, it runs in that transaction.
        """
        bound = [_bind(param) for param in params]
        active = _active.get()
        target = active[1] if active is not None and active[0] is self else self._native
        columns, rows, changes, last_insert_row_id = await target.execute(sql, bound)
        return SqlResult(
            rows=tuple(dict(zip(columns, row)) for row in rows),
            columns=tuple(columns),
            changes=changes,
            last_insert_row_id=last_insert_row_id,
        )

    @contextlib.asynccontextmanager
    async def transaction(
        self, *, name: str | None = None, timeout: float | None = None
    ) -> AsyncIterator[None]:
        """Runs the block in one transaction: it commits on exit and rolls back on an exception.

        `timeout` is in seconds; core's default is 60. Transactions do not nest.
        """
        if _active.get() is not None:
            raise RuntimeError("a transaction is already open in this context")
        if timeout is not None and not timeout > 0:
            raise ValueError("transaction timeout must be greater than zero")
        timeout_ms = None if timeout is None else math.ceil(timeout * 1000)
        tx = await self._native.begin(name, timeout_ms)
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


def _bind(param: Any) -> Any:
    if param is None or isinstance(param, (bool, int, float, str, bytes)):
        return param
    if isinstance(param, (bytearray, memoryview)):
        return bytes(param)
    if isinstance(param, (list, tuple, dict)):
        raise TypeError(
            f"SQL parameters are positional values: call execute(sql, a, b), not "
            f"execute(sql, {type(param).__name__}); named parameters are not supported"
        )
    raise TypeError(
        f"cannot bind {type(param).__name__} as a SQL parameter; pass positional values of "
        "type None, bool, int, float, str or bytes"
    )

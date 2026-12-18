"""The shapes of the native half, as the runtime sees them.

`rivetkit._runtime` reaches `rivetkit._native` only through these Protocols, so tests drive
it with fakes and no engine.
"""

from __future__ import annotations

import math
from typing import Any, Awaitable, Literal, Protocol, Union, runtime_checkable


ExecuteOutput = tuple[list[str], list[list[Any]], int, Union[int, None]]
"""`(columns, rows, changes, last_insert_row_id)` of one statement."""


class Transaction(Protocol):
    def execute(self, sql: str, params: list[Any]) -> Awaitable[ExecuteOutput]: ...
    def commit(self) -> Awaitable[None]: ...
    def rollback(self) -> Awaitable[None]: ...


class Database(Protocol):
    def execute(self, sql: str, params: list[Any]) -> Awaitable[ExecuteOutput]: ...
    def begin(self, name: str | None, timeout_ms: int | None) -> Awaitable[Transaction]: ...


class ActorContext(Protocol):
    @property
    def actor_id(self) -> str: ...
    @property
    def name(self) -> str: ...
    @property
    def key(self) -> tuple[str | float, ...]: ...
    @property
    def region(self) -> str: ...
    @property
    def sql(self) -> Database: ...
    @property
    def aborted(self) -> bool: ...
    def sleep(self) -> None: ...
    def destroy(self) -> None: ...
    def wait_shutdown_deadline(self) -> Awaitable[None]:
        """Resolves when core's shutdown deadline passes; a cleanup hook still running must stop."""
        ...
    def wait_action_revoked(self) -> Awaitable[None]:
        """Resolves when core revokes action execution; actions still running must stop."""
        ...


def milliseconds(seconds: float) -> int:
    """A duration in whole milliseconds, as the native half takes it. Rounds up, so a duration
    greater than zero stays greater than zero."""
    return math.ceil(seconds * 1000)


@runtime_checkable
class ActionEvent(Protocol):
    """A client called an action. Use `reply` or `fail` once."""

    @property
    def name(self) -> str: ...
    @property
    def args(self) -> bytes: ...
    def reply(self, output: bytes) -> None: ...
    def fail(self, exc: BaseException) -> None: ...


class CleanupEvent(Protocol):
    """The actor is going to sleep or being destroyed. Use `done` or `fail` once."""

    @property
    def reason(self) -> Literal["sleep", "destroy"]: ...
    def done(self) -> None: ...
    def fail(self, exc: BaseException) -> None: ...


Event = Union[ActionEvent, CleanupEvent]


class ActorEvents(Protocol):
    def recv(self) -> Awaitable[Event | None]:
        """The next event, or None once core closed the channel."""
        ...


class ActorStart(Protocol):
    @property
    def ctx(self) -> ActorContext: ...
    @property
    def input(self) -> bytes | None: ...
    @property
    def is_new(self) -> bool: ...
    @property
    def events(self) -> ActorEvents: ...
    def ready(self) -> None: ...
    def fail(self, exc: BaseException) -> None: ...

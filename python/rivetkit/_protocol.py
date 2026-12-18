"""The shapes of the native half, as the runtime sees them.

`rivetkit._runtime` reaches `rivetkit._native` only through these Protocols, so tests drive
it with fakes and no engine.
"""

from __future__ import annotations

from typing import Awaitable, Literal, Protocol, Union, runtime_checkable


class ActorContext(Protocol):
    @property
    def actor_id(self) -> str: ...
    @property
    def name(self) -> str: ...
    @property
    def key(self) -> tuple[str | float, ...]: ...
    @property
    def region(self) -> str: ...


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

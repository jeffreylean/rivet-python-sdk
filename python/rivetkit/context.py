from __future__ import annotations

from collections.abc import Mapping
from contextvars import ContextVar
from types import MappingProxyType
from typing import Any

from . import _codec, _protocol
from .conn import Conn
from .sql import Sql

caller: ContextVar[Conn | None] = ContextVar("rivetkit_caller", default=None)
"""The connection whose action runs in the current task. The runtime sets it inside each action
task, so actions running at once each see their own."""


class ActorContext:
    """What an actor knows about itself, available as `self.ctx`."""

    def __init__(self, native: _protocol.ActorContext) -> None:
        self._native = native
        self.sql = Sql(native.sql)
        """The actor's SQLite database, its only durable storage."""

    @property
    def actor_id(self) -> str:
        return self._native.actor_id

    @property
    def name(self) -> str:
        return self._native.name

    @property
    def key(self) -> tuple[str | float, ...]:
        """The key segment values the actor was created with."""
        return self._native.key

    @property
    def region(self) -> str:
        return self._native.region

    @property
    def aborted(self) -> bool:
        """True once the actor started to shut down, before `on_sleep` or `on_destroy` runs."""
        return self._native.aborted

    @property
    def conn(self) -> Conn | None:
        """The connection that called the running action. None outside an action, and in an
        action that came with no connection."""
        return caller.get()

    @property
    def conns(self) -> Mapping[str, Conn]:
        """The open connections by id, read from Rivet on each access. A connection is in it
        from `on_connect` until it closes."""
        return MappingProxyType({native.id: Conn(native) for native in self._native.conns()})

    def broadcast(self, event: str, *args: Any) -> None:
        """Sends `event` with `args` to every connection subscribed to it. Clients get `args` as
        a list; each one must fit the value model of action outputs."""
        self._native.broadcast(event, _codec.encode_args(args))

    def sleep(self) -> None:
        """Asks Rivet to put the actor to sleep: `on_sleep` runs and the actor leaves memory.
        The next request wakes it."""
        self._native.sleep()

    def destroy(self) -> None:
        """Asks Rivet to destroy the actor: `on_destroy` runs, then the actor and its database
        are deleted."""
        self._native.destroy()

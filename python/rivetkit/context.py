from __future__ import annotations

from . import _protocol
from .sql import Sql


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

    def sleep(self) -> None:
        """Asks Rivet to put the actor to sleep: `on_sleep` runs and the actor leaves memory.
        The next request wakes it."""
        self._native.sleep()

    def destroy(self) -> None:
        """Asks Rivet to destroy the actor: `on_destroy` runs, then the actor and its database
        are deleted."""
        self._native.destroy()

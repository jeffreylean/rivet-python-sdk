from __future__ import annotations

from . import _protocol


class ActorContext:
    """What an actor knows about itself, available as `self.ctx`."""

    def __init__(self, native: _protocol.ActorContext) -> None:
        self._native = native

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

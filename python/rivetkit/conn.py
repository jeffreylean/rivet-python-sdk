"""Client connections to an actor."""

from __future__ import annotations

import functools
from typing import Any

from . import _codec, _protocol


class Conn:
    """A client connected to the actor: over a WebSocket, or for one HTTP action call or plain
    request.

    Two `Conn` objects for the same connection are equal. To keep data per connection, use a
    dict keyed by `id`: Rivet 3 has no connection state.
    """

    def __init__(self, native: _protocol.Conn) -> None:
        self._native = native

    @property
    def id(self) -> str:
        return self._native.id

    @property
    def hibernatable(self) -> bool:
        """True when the connection's WebSocket stays open while the actor sleeps. See
        `ActorOptions.can_hibernate_websocket`."""
        return self._native.hibernatable

    @functools.cached_property
    def params(self) -> Any:
        """The decoded params the client connected with, or None when it sent none."""
        return _codec.decode_optional(self._native.params)

    def send(self, event: str, *args: Any) -> None:
        """Sends `event` with `args` to this connection only. The client gets `args` as a list;
        each one must fit the value model of action outputs."""
        self._native.send(event, _codec.encode_args(args))

    async def disconnect(self, reason: str | None = None) -> None:
        """Closes the connection. `on_disconnect` runs for it afterwards. A WebSocket client
        gets `reason` as the close reason."""
        await self._native.disconnect(reason)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Conn):
            return NotImplemented
        return self.id == other.id

    def __hash__(self) -> int:
        return hash(self.id)

    def __repr__(self) -> str:
        return f"Conn({self.id!r})"

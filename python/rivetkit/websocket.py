"""Plain WebSockets: the `WebSocket` an actor's `on_websocket` gets, and the members it shares
with the client's socket."""

from __future__ import annotations

from collections.abc import Callable
from typing import Union

from . import _protocol
from .errors import WebSocketClosed
from .http import Request

Message = Union[str, bytes]
"""A text message is a str and a binary one bytes."""
Close = tuple[int, str]
"""A close code and reason."""


class WebSocketBase:
    """Sends and receives messages until the socket closes. `async for message in socket`
    reads until then. A subclass moves the frames."""

    def __init__(self) -> None:
        self._closed: Close | None = None

    @property
    def close_code(self) -> int | None:
        """The code of the first close, by either side, or None while the socket is open."""
        return None if self._closed is None else self._closed[0]

    @property
    def close_reason(self) -> str | None:
        """The reason of the first close, or None while the socket is open."""
        return None if self._closed is None else self._closed[1]

    async def send(self, data: str | bytes) -> None:
        """Sends `data`: a text message for str, a binary one for bytes. Does nothing once the
        socket closed."""
        if not isinstance(data, (str, bytes, bytearray, memoryview)):
            raise TypeError(f"a message is str or bytes, not {type(data).__name__}")
        if self._closed is None:
            await self._send(data if isinstance(data, str) else bytes(data))

    async def recv(self) -> Message:
        """The next message. Raises `WebSocketClosed` once the socket closed."""
        if self._closed is None:
            received = await self._recv()
            if not isinstance(received, tuple):
                return received
            self._closed = received
        raise WebSocketClosed(*self._closed)

    def __aiter__(self) -> WebSocketBase:
        return self

    async def __anext__(self) -> Message:
        try:
            return await self.recv()
        except WebSocketClosed:
            raise StopAsyncIteration from None

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Closes the socket with `code` and `reason`. Does nothing once it closed."""
        if self._closed is None:
            self._closed = (code, reason)
            await self._close(code, reason)

    async def _send(self, data: Message) -> None:
        raise NotImplementedError

    async def _recv(self) -> Message | Close:
        raise NotImplementedError

    async def _close(self, code: int, reason: str) -> None:
        raise NotImplementedError


class WebSocket(WebSocketBase):
    """A plain WebSocket a client opened to the actor.

    `request` is the request that opened it, with the path after `/websocket`. Messages wait
    for `recv`, so none is lost while the handler is busy. `conn.send` and `ctx.broadcast` do
    not reach this socket; use `send`.

    The handler holds the actor awake from the moment `recv` returns, with a message or the
    close, until it calls `recv` again or ends, as Rivet's TypeScript runtime holds it while an
    async message listener runs. Shutdown waits for that work. A handler that only sends, such
    as a push loop, holds nothing.
    """

    def __init__(
        self,
        native: _protocol.WebSocket,
        request: Request,
        *,
        restored: bool,
        busy: Callable[[], _protocol.WorkRegion],
    ) -> None:
        super().__init__()
        self._native = native
        self.request = request
        self.restored = restored
        """True when the socket outlived the actor's sleep and `on_websocket` runs again."""
        self._busy = busy
        self._region: _protocol.WorkRegion | None = None

    async def send(self, data: str | bytes) -> None:
        """Sends `data`: a text message for str, a binary one for bytes. Raises
        `WebSocketClosed` once the socket closed, by either side."""
        if self._closed is not None:
            raise WebSocketClosed(*self._closed)
        await super().send(data)

    async def _send(self, data: Message) -> None:
        if isinstance(data, str):
            closed = self._native.send_text(data)
        else:
            closed = self._native.send_binary(data)
        if closed is not None:
            raise WebSocketClosed(*closed)

    async def _recv(self) -> Message | Close:
        self._release()
        received = await self._native.recv()
        self._region = self._busy()
        return received

    async def _close(self, code: int, reason: str) -> None:
        await self._native.close(code, reason)

    async def _end(self, reason: str) -> None:
        """Closes the socket because its connection went away. A pending `recv` then raises with
        the first close, which may be the client's."""
        await self._native.close(1000, reason)

    def _release(self) -> None:
        """The handler waits or ended: it holds the actor awake no longer."""
        if self._region is not None:
            self._region.release()
            self._region = None

    def __repr__(self) -> str:
        return f"WebSocket({self.request.url!r})"

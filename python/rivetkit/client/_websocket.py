"""The client's end of a plain WebSocket to an actor's `on_websocket`."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from ..websocket import Close, Message, WebSocketBase
from ._transport import Closed, Socket


class ActorWebSocket(WebSocketBase):
    """A plain WebSocket to an actor's `on_websocket`, from `ActorHandle.websocket`. Leaving
    `async with` closes it with 1000."""

    def __init__(self, socket: Socket, on_closed: Callable[[Closed], Awaitable[Any]]) -> None:
        super().__init__()
        self._socket = socket
        self._on_closed = on_closed
        """Called with the close the socket received, which may renew the token."""

    async def __aenter__(self) -> ActorWebSocket:
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        await self.close()

    async def _send(self, data: Message) -> None:
        await self._socket.send(data)

    async def _recv(self) -> Message | Close:
        frame = await self._socket.recv()
        if not isinstance(frame, Closed):
            return frame
        await self._on_closed(frame)
        return (frame.code, frame.reason)

    async def _close(self, code: int, reason: str) -> None:
        await self._socket.close(code, reason)

"""The client's end of a plain WebSocket to an actor's `on_websocket`."""

from __future__ import annotations

from typing import Any

from ..websocket import Close, Message, WebSocketBase
from ._transport import Closed, Socket


class ActorWebSocket(WebSocketBase):
    """A plain WebSocket to an actor's `on_websocket`, from `ActorHandle.web_socket`. Leaving
    `async with` closes it with 1000."""

    def __init__(self, socket: Socket) -> None:
        super().__init__()
        self._socket = socket

    async def __aenter__(self) -> ActorWebSocket:
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        await self.close()

    async def _send(self, data: Message) -> None:
        await self._socket.send(data)

    async def _recv(self) -> Message | Close:
        frame = await self._socket.recv()
        return (frame.code, frame.reason) if isinstance(frame, Closed) else frame

    async def _close(self, code: int, reason: str) -> None:
        await self._socket.close(code, reason)

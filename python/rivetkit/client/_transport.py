"""The network under a client: one HTTP request, or one WebSocket.

`Transport` is what the client needs from the network. `NetworkTransport` implements it on
httpx and websockets, and no other module imports either library, so their exceptions never
reach a caller: a failure becomes `HttpRequestError` with the library's exception as its cause.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import Protocol

import httpx
import websockets
from websockets.asyncio.client import ClientConnection
from websockets.asyncio.client import connect as open_websocket
from websockets.typing import Subprotocol

from ..errors import HttpRequestError
from ..http import Response


@dataclass(frozen=True)
class Closed:
    """The socket closed. `code` is 1006 when it closed without a close frame."""

    code: int
    reason: str


Frame = str | bytes


class Socket(Protocol):
    async def send(self, frame: Frame) -> None:
        """Sends `frame`, a text frame for `str`. Does nothing once the socket closed, because
        `recv` reports the close."""
        ...

    async def recv(self) -> Frame | Closed:
        """The next frame, or `Closed` once the socket closed."""
        ...

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Closes the socket with `code` and `reason` and waits for the server to close it
        too."""
        ...


class Transport(Protocol):
    async def request(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None = None
    ) -> Response:
        """Sends one request and returns the response, whatever its status, with its body read.
        Raises `HttpRequestError` when no response arrives."""
        ...

    def stream(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None = None
    ) -> AbstractAsyncContextManager[Response]:
        """Sends one request and yields the response, whatever its status, once its head
        arrives. Its body is an async iterator of the bytes as they arrive, which raises
        `HttpRequestError` when the rest does not. Leaving the context releases the response."""
        ...

    async def connect(
        self, url: str, subprotocols: Sequence[str], headers: Mapping[str, str]
    ) -> Socket:
        """Opens a WebSocket. Raises `HttpRequestError` when it does not open."""
        ...

    async def close(self) -> None:
        """Releases the connection pool. Open sockets are closed by their owners."""
        ...


class NetworkTransport:
    def __init__(self) -> None:
        self._http: httpx.AsyncClient | None = None

    async def request(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None = None
    ) -> Response:
        try:
            response = await self._client().request(
                method, url, headers=dict(headers), content=body
            )
        except httpx.HTTPError as error:
            raise HttpRequestError(f"Request failed: {error}") from error
        # httpx joins the values of a repeated header with commas.
        return Response(
            response.content, status=response.status_code, headers=dict(response.headers)
        )

    @contextlib.asynccontextmanager
    async def stream(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None = None
    ) -> AsyncIterator[Response]:
        opened = contextlib.AsyncExitStack()
        try:
            response = await opened.enter_async_context(
                self._client().stream(method, url, headers=dict(headers), content=body)
            )
        except httpx.HTTPError as error:
            raise HttpRequestError(f"Request failed: {error}") from error
        async with opened:
            yield Response(
                _chunks(response), status=response.status_code, headers=dict(response.headers)
            )

    def _client(self) -> httpx.AsyncClient:
        if self._http is None:
            # No timeout, as in the Rust and TypeScript clients: an action may run for as long
            # as its actor allows. Callers bound a call with `asyncio.wait_for`.
            self._http = httpx.AsyncClient(timeout=None)
        return self._http

    async def connect(
        self, url: str, subprotocols: Sequence[str], headers: Mapping[str, str]
    ) -> Socket:
        try:
            ws = await open_websocket(
                url,
                subprotocols=[Subprotocol(protocol) for protocol in subprotocols],
                additional_headers=dict(headers),
                # Each actor's `max_outgoing_message_size` bounds what core sends. A smaller
                # limit here would only drop the socket and reconnect into the same message.
                max_size=None,
            )
        except (OSError, asyncio.TimeoutError, websockets.WebSocketException) as error:
            raise HttpRequestError(f"WebSocket failed to open: {error}") from error
        return _WebSocket(ws)

    async def close(self) -> None:
        if self._http is not None:
            await self._http.aclose()
            self._http = None


async def _chunks(response: httpx.Response) -> AsyncIterator[bytes]:
    try:
        async for chunk in response.aiter_bytes():
            yield chunk
    except httpx.HTTPError as error:
        raise HttpRequestError(f"Reading the response failed: {error}") from error


class _WebSocket:
    def __init__(self, ws: ClientConnection) -> None:
        self._ws = ws

    async def send(self, frame: Frame) -> None:
        try:
            await self._ws.send(frame)
        except websockets.ConnectionClosed:
            pass

    async def recv(self) -> Frame | Closed:
        try:
            return await self._ws.recv()
        except websockets.ConnectionClosed:
            return Closed(self._ws.close_code or 1006, self._ws.close_reason or "")

    async def close(self, code: int = 1000, reason: str = "") -> None:
        await self._ws.close(code, reason)

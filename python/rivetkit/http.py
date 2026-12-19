"""Plain HTTP: the `Request` an actor's `on_request` gets and the `Response` it returns, which is
also what the client's `fetch` returns."""

from __future__ import annotations

import json as _json
from collections.abc import AsyncIterable, AsyncIterator, Iterator, Mapping
from types import MappingProxyType
from typing import Any, Union
from urllib.parse import parse_qsl

from .abort import AbortSignal

Body = Union[bytes, AsyncIterable[Union[bytes, str]]]
"""A response body: bytes, or an async iterable of bytes or str, which is streamed."""

_UNSET: Any = object()


class Headers(Mapping[str, str]):
    """Read-only HTTP headers. Names are compared without case and listed in lower case."""

    def __init__(self, headers: Mapping[str, str] | None = None) -> None:
        self._headers = {name.lower(): value for name, value in (headers or {}).items()}

    def __getitem__(self, name: str) -> str:
        return self._headers[name.lower()]

    def __contains__(self, name: object) -> bool:
        return isinstance(name, str) and name.lower() in self._headers

    def __iter__(self) -> Iterator[str]:
        return iter(self._headers)

    def __len__(self) -> int:
        return len(self._headers)

    def __repr__(self) -> str:
        return f"Headers({self._headers!r})"


class Request:
    """A plain HTTP request to the actor, or the request that opened a WebSocket.

    Rivet keeps one value per header name. The body arrives as the client sends it. As in
    Starlette, it is read once: `body()`, `text()` and `json()` keep it, so they can be called
    again, and `stream()` after them yields the kept body. `stream()` keeps nothing, so once it
    began, another `stream()` or a `body()` raises `RuntimeError`. A body that ends early
    raises `ClientDisconnect`. `body` is the whole body as `bytes`, or an async iterable of its
    chunks.
    """

    def __init__(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str] | None = None,
        body: bytes | AsyncIterable[bytes] = b"",
        *,
        signal: AbortSignal | None = None,
    ) -> None:
        path, _, query = url.partition("?")
        self.method = method
        self.path = path or "/"
        """Always starts with `/`."""
        self.url = f"{self.path}?{query}" if query else self.path
        """The path and query, such as `/hello?x=1`."""
        self.query: Mapping[str, str] = MappingProxyType(
            dict(parse_qsl(query, keep_blank_values=True))
        )
        """The decoded query parameters. The last value wins for a repeated name."""
        self.headers = Headers(headers)
        self.signal = signal
        """For `on_request`, fires when the client went away, when the actor starts to shut
        down, and when the request is finished. None on a WebSocket's request."""
        self._body: bytes | None = None
        """The whole body, once known."""
        self._chunks: AsyncIterator[bytes] | None = None
        """The chunks of the body not read yet, until a reader takes them."""
        if isinstance(body, (bytes, bytearray, memoryview)):
            self._body = bytes(body)
        elif isinstance(body, AsyncIterable):
            self._chunks = aiter(body)
        else:
            raise TypeError(f"body must be bytes or an async iterable, not {type(body).__name__}")

    async def body(self) -> bytes:
        """The whole body. Reads it on the first call and keeps it."""
        if self._body is None:
            self._body = b"".join([chunk async for chunk in self._take_chunks()])
        return self._body

    async def text(self) -> str:
        """The body decoded as UTF-8."""
        return (await self.body()).decode()

    async def json(self) -> Any:
        """The body parsed as JSON."""
        return _json.loads(await self.body())

    async def stream(self) -> AsyncIterator[bytes]:
        """The body in chunks, as they arrive. Yields the kept body after `body()`."""
        if self._body is not None:
            if self._body:
                yield self._body
            return
        async for chunk in self._take_chunks():
            yield chunk

    def _take_chunks(self) -> AsyncIterator[bytes]:
        chunks, self._chunks = self._chunks, None
        if chunks is None:
            raise RuntimeError("the request body was already streamed; stream() reads it once")
        return chunks

    def __repr__(self) -> str:
        return f"Request({self.method!r}, {self.url!r})"


class Response:
    """An HTTP response: what `on_request` returns and what the client's `fetch` returns.

    `body` is bytes, str, or an async iterable of bytes or str, which the actor streams as it
    produces it. `json=value` is the body `value` as JSON, and excludes `body`; `json=None` is
    JSON null. A str body gets `content-type: text/plain; charset=utf-8` and a `json` body
    `application/json`, unless `headers` sets a content type.
    """

    def __init__(
        self,
        body: bytes | str | AsyncIterable[bytes | str] = b"",
        *,
        json: Any = _UNSET,
        status: int = 200,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        if isinstance(status, bool) or not isinstance(status, int):
            raise TypeError(f"status must be an int, not {type(status).__name__}")
        if not 100 <= status <= 599:
            raise ValueError(f"status must be from 100 to 599, got {status}")
        fields = dict(headers or {})
        content_type = None
        if json is not _UNSET:
            if body != b"":
                raise TypeError("Response takes a body or json=, not both")
            body = _json.dumps(json, allow_nan=False, separators=(",", ":")).encode()
            content_type = "application/json"
        elif isinstance(body, str):
            body = body.encode()
            content_type = "text/plain; charset=utf-8"
        elif isinstance(body, (bytearray, memoryview)):
            body = bytes(body)
        elif not isinstance(body, (bytes, AsyncIterable)):
            raise TypeError(
                f"body must be bytes, str or an async iterable, not {type(body).__name__}"
            )
        self.headers = Headers(fields)
        if content_type is not None and "content-type" not in self.headers:
            self.headers = Headers({**self.headers, "content-type": content_type})
        self.status = status
        self.body: Body = body

    def text(self) -> str:
        """The body decoded as UTF-8. Raises `TypeError` for a streamed body."""
        return self._bytes().decode()

    def json(self) -> Any:
        """The body parsed as JSON. Raises `TypeError` for a streamed body."""
        return _json.loads(self._bytes())

    def _bytes(self) -> bytes:
        if not isinstance(self.body, bytes):
            raise TypeError("a streamed body cannot be read; iterate over it instead")
        return self.body

    def __repr__(self) -> str:
        return f"Response(status={self.status})"

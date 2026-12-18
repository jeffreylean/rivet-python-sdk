"""The client and its actor handles."""

from __future__ import annotations

import asyncio
import base64
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal, TypeVar
from urllib.parse import quote

from .. import _codec
from ..errors import ActorClientError, HttpRequestError, RivetError
from . import _settings
from ._connection import ActorConnection
from ._encoding import ENCODINGS, JSON, Encoding
from ._query import (
    ActorQuery,
    GetForId,
    GetForKey,
    GetOrCreateForKey,
    actor_key,
    control_plane_key,
    gateway_target,
)
from ._settings import Settings
from ._sugar import ActionAttributes
from ._transport import NetworkTransport, Response, Transport

_T = TypeVar("_T")


class Client:
    """Calls actors through a Rivet engine's gateway.

    `endpoint` may carry the namespace and token as `https://namespace:token@host`. A missing
    `token` falls back to `RIVET_TOKEN`, then to `default` for an engine on this machine; a
    missing `namespace` to `RIVET_NAMESPACE`, then `default`; a missing `pool_name` to
    `RIVET_POOL`, then `default`. Raises `ValueError` for an invalid endpoint, or for a
    namespace or token given both in the endpoint and separately.

    `headers` go with every request. `encoding` is the wire encoding, `"cbor"` or `"json"`.
    Unless `disable_metadata_lookup` is set, the first request asks the engine's `/metadata`
    for the endpoint, namespace and token clients should use.

    `close()`, or leaving `async with`, disconnects every connection and releases the network.
    """

    def __init__(
        self,
        endpoint: str,
        *,
        token: str | None = None,
        namespace: str | None = None,
        pool_name: str | None = None,
        headers: Mapping[str, str] | None = None,
        encoding: Literal["cbor", "json"] = "cbor",
        disable_metadata_lookup: bool = False,
        _transport: Transport | None = None,
    ) -> None:
        if encoding not in ENCODINGS:
            raise ValueError(f"encoding must be one of {sorted(ENCODINGS)}, got {encoding!r}")
        self._encoding: Encoding = ENCODINGS[encoding]
        self._base = _settings.resolve(endpoint, token, namespace, pool_name)
        self._resolved: Settings | None = self._base if disable_metadata_lookup else None
        self._lookup = asyncio.Lock()
        self._headers = dict(headers or {})
        self._transport: Transport = _transport or NetworkTransport()
        self._connections: set[ActorConnection] = set()
        self._closed = False

    async def __aenter__(self) -> Client:
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        await self.close()

    async def close(self) -> None:
        """Disconnects every connection and releases the network. Requests after it raise
        `ActorClientError`."""
        if self._closed:
            return
        self._closed = True
        await asyncio.gather(*(conn.disconnect() for conn in list(self._connections)))
        await self._transport.close()

    def get(self, name: str, key: str | Sequence[str], *, params: Any = None) -> ActorHandle:
        """The existing actor `name` with `key`. Calls fail when it does not exist."""
        return ActorHandle(self, GetForKey(name, actor_key(key)), params)

    def get_or_create(
        self,
        name: str,
        key: str | Sequence[str],
        *,
        params: Any = None,
        create_with_input: Any = None,
        create_in_region: str | None = None,
        pool_name: str | None = None,
    ) -> ActorHandle:
        """The actor `name` with `key`, created on the first call if it does not exist. Its
        `on_create` then gets `create_with_input`."""
        if create_with_input is not None:
            _codec.check(create_with_input)
        query = GetOrCreateForKey(
            name, actor_key(key), create_with_input, create_in_region, pool_name
        )
        return ActorHandle(self, query, params)

    def get_for_id(self, name: str, actor_id: str, *, params: Any = None) -> ActorHandle:
        """The actor `name` with ID `actor_id`."""
        return ActorHandle(self, GetForId(name, actor_id), params)

    async def create(
        self,
        name: str,
        key: str | Sequence[str],
        *,
        params: Any = None,
        input: Any = None,
        region: str | None = None,
        pool_name: str | None = None,
    ) -> ActorHandle:
        """Creates actor `name` with `key` now and returns a handle to it by ID. Fails when an
        actor with this name and key exists."""
        actor_id = await self._put_actor("POST", name, actor_key(key), input, region, pool_name)
        return ActorHandle(self, GetForId(name, actor_id), params)

    async def _settings(self) -> Settings:
        if self._resolved is None:
            async with self._lookup:
                if self._resolved is None:
                    response = await self._request("GET", self._base, "/metadata", JSON)
                    self._resolved = _parse(
                        lambda body: self._base.with_metadata(JSON.loads(body)), response
                    )
        return self._resolved

    async def _request(
        self,
        method: str,
        settings: Settings,
        path: str,
        encoding: Encoding,
        *,
        params: Any = (),
        headers: Mapping[str, str] | None = None,
        body: bytes | None = None,
    ) -> Response:
        """Sends a request with the client's headers and credentials and returns a successful
        response. An error response raises the `RivetError` it carries."""
        if self._closed:
            raise ActorClientError("the client is closed")
        sent = {**self._headers, **(headers or {})}
        if body is not None:
            sent["content-type"] = encoding.content_type
        if settings.token is not None:
            sent["x-rivet-token"] = settings.token
        sent["x-rivet-namespace"] = settings.namespace
        response = await self._transport.request(method, settings.url(path, params), sent, body)
        if 200 <= response.status < 300:
            return response
        # Errors from the gateway itself are JSON whatever the request's encoding.
        answered = JSON if "application/json" in response.content_type else encoding
        try:
            error = answered.error(response.body)
        except ValueError:
            text = response.body.decode(errors="replace")
            raise HttpRequestError(f"HTTP {response.status}: {text}") from None
        raise error

    async def _put_actor(
        self,
        method: Literal["PUT", "POST"],
        name: str,
        key: tuple[str, ...],
        input: Any,
        region: str | None,
        pool_name: str | None,
    ) -> str:
        """Creates the actor through the control plane, or with `PUT` gets it if it exists, and
        returns its ID."""
        request: dict[str, Any] = {"name": name, "key": control_plane_key(key)}
        if input is not None:
            # The control plane decodes standard base64, unlike the gateway's `rvt-input`.
            request["input"] = base64.b64encode(_codec.encode(input)).decode()
        settings = await self._settings()
        request["pool"] = pool_name or settings.pool_name
        if region is not None:
            request["datacenter"] = region
        response = await self._request(
            method,
            settings,
            "/actors",
            JSON,
            params=[("namespace", settings.namespace)],
            body=JSON.dumps(request),
        )
        return _parse(lambda body: JSON.loads(body)["actor"]["actor_id"], response)

    async def _actor_id_for_key(self, name: str, key: tuple[str, ...]) -> str:
        settings = await self._settings()
        response = await self._request(
            "GET",
            settings,
            "/actors",
            JSON,
            params=[
                ("namespace", settings.namespace),
                ("name", name),
                ("key", control_plane_key(key)),
            ],
        )
        actor_id = _parse(_first_actor_id, response)
        if actor_id is None:
            raise RivetError("actor", "not_found", "The actor does not exist or was destroyed.")
        return actor_id


class ActorHandle(ActionAttributes):
    """Names one actor. Getting a handle makes no request; each call is a request of its own.

    `handle.increment(5)` is `handle.action("increment", 5)`.
    """

    def __init__(self, client: Client, query: ActorQuery, params: Any) -> None:
        if params is not None:
            _codec.check(params)
        self._client = client
        self._query = query
        self._params = params

    async def action(self, name: str, *args: Any) -> Any:
        """Calls action `name` with `args` and returns its output. An error the actor raised
        arrives as `RivetError`, or `UserError` for group `user`."""
        client = self._client
        encoding = client._encoding
        body = encoding.action_request(args)
        settings = await client._settings()
        target = gateway_target(self._query, settings.namespace, settings.pool_name)
        headers = {"x-rivet-encoding": encoding.name}
        if self._params is not None:
            headers["x-rivet-conn-params"] = JSON.dumps(self._params).decode()
        response = await client._request(
            "POST",
            settings,
            f"{target.path}/action/{quote(name, safe='')}",
            encoding,
            params=target.params,
            headers=headers,
            body=body,
        )
        return _parse(encoding.action_output, response)

    async def resolve(self) -> str:
        """The actor's ID. A `get_or_create` handle creates the actor if it does not exist."""
        query = self._query
        if isinstance(query, GetForId):
            return query.actor_id
        if isinstance(query, GetForKey):
            return await self._client._actor_id_for_key(query.name, query.key)
        try:
            return await self._client._put_actor(
                "PUT", query.name, query.key, query.input, query.region, query.pool_name
            )
        except RivetError as error:
            # Another datacenter holds the key, so the actor exists there.
            if (error.group, error.code) != ("actor", "key_reserved_in_different_datacenter"):
                raise
            return await self._client._actor_id_for_key(query.name, query.key)

    def connect(self) -> ActorConnection:
        """Opens a connection to the actor in the background and returns it at once. Must be
        called inside a running event loop."""
        client = self._client
        if client._closed:
            raise ActorClientError("the client is closed")
        conn = ActorConnection(client, self._query, self._params)
        client._connections.add(conn)
        return conn

    def __repr__(self) -> str:
        return f"ActorHandle({self._query!r})"


def _parse(read: Callable[[bytes], _T], response: Response) -> _T:
    """`read(response.body)`, with a body the client cannot read raised as `HttpRequestError`."""
    try:
        return read(response.body)
    except (ValueError, LookupError, TypeError, AttributeError) as error:
        raise HttpRequestError(f"Failed to parse response: {error}") from error


def _first_actor_id(body: bytes) -> str | None:
    actors = JSON.loads(body)["actors"]
    return actors[0]["actor_id"] if actors else None

"""The client and its actor handles."""

from __future__ import annotations

import asyncio
import base64
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, Literal, TypeVar
from urllib.parse import quote

from .. import _codec
from ..errors import ActorClientError, HttpRequestError, RivetError
from ..http import Response
from . import _settings
from ._connection import ActorConnection
from ._encoding import ENCODINGS, JSON, Encoding
from ._query import (
    ActorQuery,
    GatewayTarget,
    GetForId,
    GetForKey,
    GetOrCreateForKey,
    actor_key,
    control_plane_key,
    gateway_target,
)
from ._retry import (
    RetryBudget,
    Tokens,
    backoff,
    is_create_refusal,
    is_fork_refusal,
    is_scheduling_error,
    is_stale_actor,
    retrying,
)
from ._settings import Settings
from ._sugar import ActionAttributes
from ._transport import NetworkTransport, Socket, Transport
from ._websocket import ActorWebSocket

_T = TypeVar("_T")

log = logging.getLogger("rivetkit.client")

_STALE_ATTEMPTS: dict[type[ActorQuery], int] = {GetForId: 1, GetForKey: 24, GetOrCreateForKey: 60}
"""How many times a stateless call is sent while the actor its key names is gone or not running
yet, as in the TypeScript client. An actor ID names one actor, so it is sent once."""
_STALE_WAIT = 0.1
"""Seconds between those sends."""
_METADATA_WAIT = (0.5, 15.0)
"""The first and the longest wait, in seconds, between attempts of the metadata lookup."""


class Client:
    """Calls actors through a Rivet engine's gateway.

    `endpoint` may carry the namespace and token as `https://namespace:token@host`. A missing
    `token` falls back to `RIVET_TOKEN`, then to `default` for an engine on this machine; a
    missing `namespace` to `RIVET_NAMESPACE`, then `default`; a missing `pool_name` to
    `RIVET_POOL`, then `default`. Raises `ValueError` for an invalid endpoint, or for a
    namespace or token given both in the endpoint and separately.

    `headers` go with every request. `encoding` is the wire encoding, `"cbor"` or `"json"`.
    Unless `disable_metadata_lookup` is set, the first request asks the engine's `/metadata`
    for the endpoint, namespace and token clients should use, and asks again until the engine
    answers. `retry_budget` bounds the retries of refused calls.

    `close()`, or leaving `async with`, closes every connection and releases the network.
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
        retry_budget: RetryBudget | None = None,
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
        self._tokens = Tokens(retry_budget or RetryBudget())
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
        await asyncio.gather(*(conn.close() for conn in list(self._connections)))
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
        actor_id = await retrying(
            lambda: self._put_actor("POST", name, actor_key(key), input, region, pool_name),
            self._tokens,
            retryable=is_create_refusal,
        )
        return ActorHandle(self, GetForId(name, actor_id), params)

    async def fork(
        self,
        name: str,
        actor_id: str,
        *,
        key: str | Sequence[str] | None = None,
        input: Any = None,
        params: Any = None,
    ) -> ActorHandle:
        """Forks actor `name` with ID `actor_id` into a new actor and returns a handle to it by
        ID. The new actor starts with the source's SQLite database and runs `on_fork` with
        `input`. `key` is its key, or None for a keyless actor. Each call makes a new actor; a
        key that is taken raises `RivetError` with code `duplicate_key`, and a source that never
        started raises one with code `fork_failed`. A fork Rivet refused before it did anything,
        as during an engine upgrade, is sent again after the hint Rivet gave."""
        request = {} if key is None else {"key": control_plane_key(actor_key(key))}

        async def send() -> str:
            settings = await self._settings()
            path = f"/actors/{quote(actor_id, safe='')}/fork"
            return await self._write_actor("POST", settings, path, request, input)

        forked = await retrying(send, self._tokens, retryable=is_fork_refusal)
        return ActorHandle(self, GetForId(name, forked), params)

    async def _settings(self) -> Settings:
        """The settings requests go with. The first call asks `/metadata`, as often as it takes:
        an engine that is still starting answers a later attempt, as in the TypeScript
        client."""
        if self._resolved is None:
            async with self._lookup:
                failures = 0
                while self._resolved is None:
                    try:
                        response = await self._request("GET", self._base, "/metadata", JSON)
                        self._resolved = _parse(
                            lambda body: self._base.with_metadata(JSON.loads(body)), response
                        )
                    except (HttpRequestError, RivetError) as error:
                        failures += 1
                        if failures > 1:
                            log.warning("metadata lookup failed, retrying: %s", error)
                        first, most = _METADATA_WAIT
                        await asyncio.sleep(backoff(failures, first=first, most=most))
        return self._resolved

    async def _target(self, query: ActorQuery) -> tuple[Settings, GatewayTarget]:
        """The settings, and where a gateway request for the actor `query` names goes."""
        settings = await self._settings()
        return settings, gateway_target(query, settings.namespace, settings.pool_name)

    async def _send(
        self,
        method: str,
        settings: Settings,
        path: str,
        *,
        params: Any = (),
        headers: Mapping[str, str] | None = None,
        body: bytes | None = None,
    ) -> Response:
        """Sends a request with the client's headers and credentials and returns the response,
        whatever its status."""
        if self._closed:
            raise ActorClientError("the client is closed")
        sent = {**self._headers, **(headers or {})}
        if settings.token is not None:
            sent["x-rivet-token"] = settings.token
        sent["x-rivet-namespace"] = settings.namespace
        return await self._transport.request(method, settings.url(path, params), sent, body)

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
        """Sends a request in `encoding` and returns a successful response. An error response
        raises the `RivetError` it carries."""
        if body is not None:
            headers = {**(headers or {}), "content-type": encoding.content_type}
        response = await self._send(
            method, settings, path, params=params, headers=headers, body=body
        )
        if 200 <= response.status < 300:
            return response
        raise _error_of(response, encoding)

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
        settings = await self._settings()
        request = {
            "name": name,
            "key": control_plane_key(key),
            "pool": pool_name or settings.pool_name,
        }
        if region is not None:
            request["datacenter"] = region
        return await self._write_actor(method, settings, "/actors", request, input)

    async def _write_actor(
        self,
        method: Literal["PUT", "POST"],
        settings: Settings,
        path: str,
        request: dict[str, Any],
        input: Any,
    ) -> str:
        """Sends `request`, with `input` unless None, to the control plane's `path` as JSON and
        returns the ID of the actor the answer names."""
        if input is not None:
            # The control plane decodes standard base64, unlike the gateway's `rvt-input`.
            request = {**request, "input": base64.b64encode(_codec.encode(input)).decode()}
        response = await self._request(
            method,
            settings,
            path,
            JSON,
            params=[("namespace", settings.namespace)],
            body=JSON.dumps(request),
        )
        return _parse(_created_actor_id, response)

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

    async def _open_socket(
        self,
        query: ActorQuery,
        path: str,
        params: Any,
        *,
        encoding: str | None = None,
        protocols: Sequence[str] = (),
    ) -> Socket:
        """Opens a WebSocket to `path` on the actor `query` names. Its subprotocols are `rivet`,
        the encoding, the token, the connection `params` unless None, then `protocols`."""
        if self._closed:
            raise ActorClientError("the client is closed")
        settings, target = await self._target(query)
        url = "ws" + settings.url(target.path + path, target.params).removeprefix("http")
        sent = ["rivet"]
        if encoding is not None:
            sent.append(f"rivet_encoding.{encoding}")
        if settings.token is not None:
            sent.append(f"rivet_token.{settings.token}")
        if params is not None:
            sent.append(f"rivet_conn_params.{quote(_json_text(params), safe='')}")
        sent.extend(protocols)
        return await self._transport.connect(url, sent, self._headers)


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
        arrives as `RivetError`, or `UserError` for group `user`.

        A call that never reached a running actor is sent again, as the TypeScript client's
        handle sends it: up to 5 times while the actor restarts or the gateway refuses it, and,
        for a handle by key, while the actor is not running yet or is gone, until the key
        resolves to a running actor. An action named `destroy` is not sent again after a
        restart, and an actor being destroyed is its success, not a reason to send it again.
        """
        client = self._client
        encoding = client._encoding
        body = encoding.action_request(args)

        async def send(last: bool) -> Any:
            settings, target = await client._target(self._query)
            headers = {"x-rivet-encoding": encoding.name, **self._params_header()}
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

        if name == "destroy":
            return await self._while_stale(send, destroying=False)
        return await retrying(lambda: self._while_stale(send), client._tokens)

    async def _while_stale(
        self, send: Callable[[bool], Awaitable[_T]], *, destroying: bool = True
    ) -> _T:
        """`send(last)`, sent again while it fails because the actor the key names is gone or
        not running yet. `last` is whether this is the last send, which returns whatever it
        gets."""
        attempts = _STALE_ATTEMPTS[type(self._query)]
        for attempt in range(attempts):
            last = attempt == attempts - 1
            try:
                return await send(last)
            except RivetError as error:
                if not last and _actor_may_be_back(error, destroying=destroying):
                    await asyncio.sleep(_STALE_WAIT)
                    continue
                if isinstance(self._query, GetForId) and (error.group, error.code) == (
                    "actor",
                    "destroyed_while_waiting_for_ready",
                ):
                    raise RivetError(
                        "actor",
                        "not_found",
                        "The actor does not exist or was destroyed.",
                        metadata=error.metadata,
                        status_code=404,
                        ray_id=error.ray_id,
                        actor=error.actor,
                    ) from error
                raise
        raise AssertionError("unreachable")

    async def resolve(self) -> str:
        """The actor's ID. A `get_or_create` handle creates the actor if it does not exist."""
        query = self._query
        if isinstance(query, GetForId):
            return query.actor_id
        client = self._client
        if isinstance(query, GetForKey):
            return await client._actor_id_for_key(query.name, query.key)

        async def get_or_create() -> str:
            try:
                return await client._put_actor(
                    "PUT", query.name, query.key, query.input, query.region, query.pool_name
                )
            except RivetError as error:
                # Another datacenter holds the key, so the actor exists there.
                if (error.group, error.code) != (
                    "actor",
                    "key_reserved_in_different_datacenter",
                ):
                    raise
                return await client._actor_id_for_key(query.name, query.key)

        return await retrying(get_or_create, client._tokens, retryable=is_create_refusal)

    async def fetch(
        self,
        path: str = "/",
        *,
        method: str = "GET",
        headers: Mapping[str, str] | None = None,
        body: bytes | str | None = None,
    ) -> Response:
        """Sends a plain HTTP request to the actor's `on_request`, which sees `path` with its
        query. Returns the response, whatever its status, with its body read whole. Raises
        `HttpRequestError` only when no response arrives. The handle's params go in the
        `x-rivet-conn-params` header.

        For a handle by key, an error answer that says the actor is not running yet or is gone
        is not returned: the request is sent again until the key resolves to a running actor,
        as the TypeScript client's `fetch` does."""
        client = self._client
        sent = {**(headers or {}), **self._params_header()}
        content = body.encode() if isinstance(body, str) else body

        async def send(last: bool) -> Response:
            settings, target = await client._target(self._query)
            response = await client._send(
                method,
                settings,
                target.path + _route("request", path),
                params=target.params,
                headers=sent,
                body=content,
            )
            if not last and not 200 <= response.status < 300:
                error = _error_of(response, client._encoding)
                if isinstance(error, RivetError) and _actor_may_be_back(error):
                    raise error
            return response

        return await self._while_stale(send)

    async def websocket(self, path: str = "/", *, protocols: Sequence[str] = ()) -> ActorWebSocket:
        """Opens a plain WebSocket to the actor's `on_websocket`, which sees `path` with its
        query. `protocols` go after Rivet's subprotocols, which carry the token and the
        handle's params. Raises `HttpRequestError` when it does not open."""
        socket = await self._client._open_socket(
            self._query, _route("websocket", path), self._params, protocols=protocols
        )
        return ActorWebSocket(socket)

    async def gateway_url(self) -> str:
        """The actor's URL on the gateway, with its routing and the token, as the TypeScript
        client's `getGatewayUrl` builds it. Add `/request/{path}` or `/websocket/{path}` to the
        URL's path, before its query, to reach `on_request` or `on_websocket`. The URL holds the
        token, so keep it from anyone who should not have it."""
        settings, target = await self._client._target(self._query)
        token = settings.token
        if isinstance(self._query, GetForId):
            at = "" if token is None else "@" + quote(token, safe="")
            return settings.url(target.path + at, target.params)
        params = [*target.params, *([] if token is None else [("rvt-token", token)])]
        return settings.url(target.path, params)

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

    def _params_header(self) -> dict[str, str]:
        """The handle's params as a plain request carries them, if it has any."""
        if self._params is None:
            return {}
        return {"x-rivet-conn-params": _json_text(self._params)}


def _actor_may_be_back(error: RivetError, *, destroying: bool = True) -> bool:
    """Whether a call by key that failed with `error` may reach a running actor if sent again:
    the actor did not start in time, or it is not running yet or is gone."""
    return is_scheduling_error(error) or is_stale_actor(error, destroying=destroying)


def _route(route: str, path: str) -> str:
    """`path`, with its query, under `/{route}`, as the Rust client's `normalize_fetch_path` and
    `normalize_raw_websocket_path` place it. Core strips `/{route}` again."""
    return f"/{route}/{path.lstrip('/')}"


def _json_text(value: Any) -> str:
    return JSON.dumps(value).decode()


def _parse(read: Callable[[bytes], _T], response: Response) -> _T:
    """`read(response.body)`, with a body the client cannot read raised as `HttpRequestError`."""
    try:
        return read(response._bytes())
    except (ValueError, LookupError, TypeError, AttributeError) as error:
        raise HttpRequestError(f"Failed to parse response: {error}") from error


def _error_of(response: Response, encoding: Encoding) -> Exception:
    """The error an error response carries: the `RivetError` in its body, with its status and
    ray ID, or `HttpRequestError` with its text when the body holds none."""
    # Errors from the gateway itself are JSON whatever the request's encoding.
    content_type = response.headers.get("content-type", "")
    answered = JSON if "application/json" in content_type else encoding
    ray_id = response.headers.get("x-rivet-ray-id")
    try:
        return answered.error(response._bytes(), status_code=response.status, ray_id=ray_id)
    except ValueError:
        text = response._bytes().decode(errors="replace")
        ray = "" if ray_id is None else f" (Ray ID: {ray_id})"
        return HttpRequestError(f"HTTP {response.status}{ray}: {text}")


def _created_actor_id(body: bytes) -> str:
    actor_id = JSON.loads(body)["actor"]["actor_id"]
    if not isinstance(actor_id, str):
        raise TypeError(f"actor_id is a {type(actor_id).__name__}, not a str")
    return actor_id


def _first_actor_id(body: bytes) -> str | None:
    actors = JSON.loads(body)["actors"]
    return actors[0]["actor_id"] if actors else None

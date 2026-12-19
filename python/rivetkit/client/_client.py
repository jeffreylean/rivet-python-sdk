"""The client and its actor handles."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import logging
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack
from typing import Any, Literal, TypeVar
from urllib.parse import quote

from .. import _codec
from ..errors import ActorClientError, HttpRequestError, RivetError
from ..http import Response
from . import _settings
from ._auth import (
    ActorResource,
    GetToken,
    IssuedToken,
    Operation,
    TokenGrant,
    TokenProvider,
    actor_grants,
    is_invalid_token,
)
from ._connection import ERROR_NAME, ActorConnection, Params, resolve_params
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
from ._telemetry import RAY_ID, TRACE_CONTEXT, Caller, outbound_headers, with_outbound
from ._transport import Closed, NetworkTransport, Socket, Transport
from ._websocket import ActorWebSocket

_T = TypeVar("_T")

log = logging.getLogger("rivetkit.client")

_STALE_ATTEMPTS: dict[type[ActorQuery], int] = {GetForId: 1, GetForKey: 24, GetOrCreateForKey: 60}
"""How many times a stateless call is sent while the actor its key names is gone or not running
yet, as in the TypeScript client. An actor ID names one actor, so it is sent once."""
_STALE_WAIT = 0.1
"""Seconds between those sends."""
_DESTROY_WAIT = 1.0
"""Seconds an action named `destroy` waits, at most, for the engine to stop listing its actor,
as the TypeScript client's `waitForDestroyActionToSettle` waits."""
_DESTROY_POLL = 0.025
"""Seconds between the lookups of that wait."""
_METADATA_WAIT = (0.5, 15.0)
"""The first and the longest wait, in seconds, between attempts of the metadata lookup."""
_REQUEST_HEADERS = TRACE_CONTEXT | {RAY_ID}
"""Headers in which a request's own value wins over the client's `headers`."""


class Client:
    """Calls actors through a Rivet engine's gateway.

    `endpoint` may carry the namespace and token as `https://namespace:token@host`. A missing
    `token` falls back to `RIVET_TOKEN`, then to `default` for an engine on this machine; a
    missing `namespace` to `RIVET_NAMESPACE`, then `default`; a missing `pool_name` to
    `RIVET_POOL`, then `default`. Raises `ValueError` for an invalid endpoint, or for a
    namespace or token given both in the endpoint and separately.

    `token` may also be a function, plain or coroutine, that the client calls with keyword
    `force_refresh` for a token when it needs one. The client keeps the token until 5 s before
    the `exp` of a JWT, and asks again, with `force_refresh=True`, when Rivet refuses it as
    invalid or expired. A request that only reads is then sent again with the new token; one
    that may have changed something raises the refusal, and the next call gets the new token.

    A client and its handles and connections belong to the event loop of its first call. Use
    one client per event loop.

    `headers` go with every request, and replace a request's own header of the same name,
    except its trace context and ray ID. `encoding` is the wire encoding, `"cbor"` or `"json"`.
    `max_input_size` bounds the encoded `create_with_input` of a `get_or_create` handle, which
    a gateway request carries in its URL.
    Unless `disable_metadata_lookup` is set, the first request asks the engine's `/metadata`
    for the endpoint, namespace and token clients should use, and asks again until the engine
    answers. `retry_budget` bounds the retries of refused calls.

    By default the gateway holds a request until its actor is ready: started, and not in its
    sleep grace period. With `skip_ready_wait`, it forwards each request as soon as it finds the
    actor, so a health check reaches `on_request` while the actor starts or shuts down. A call's
    own `skip_ready_wait` overrides the client's.

    `close()`, or leaving `async with`, closes every connection and releases the network.
    """

    def __init__(
        self,
        endpoint: str | None = None,
        *,
        token: str | GetToken | None = None,
        namespace: str | None = None,
        pool_name: str | None = None,
        headers: Mapping[str, str] | None = None,
        encoding: Literal["cbor", "json"] = "cbor",
        disable_metadata_lookup: bool = False,
        retry_budget: RetryBudget | None = None,
        max_input_size: int = 4096,
        skip_ready_wait: bool = False,
        _transport: Transport | None = None,
        _caller: Callable[[], Caller] | None = None,
    ) -> None:
        if encoding not in ENCODINGS:
            raise ValueError(f"encoding must be one of {sorted(ENCODINGS)}, got {encoding!r}")
        self._encoding: Encoding = ENCODINGS[encoding]
        self._token_provider = TokenProvider(token) if callable(token) else None
        static_token = None if callable(token) else token
        self._base = _settings.resolve(endpoint, static_token, namespace, pool_name)
        self._resolved: Settings | None = self._base if disable_metadata_lookup else None
        self._lookup = asyncio.Lock()
        self._headers = dict(headers or {})
        self._transport: Transport = _transport or NetworkTransport()
        self._connections: set[ActorConnection] = set()
        self._tokens = Tokens(retry_budget or RetryBudget())
        self._max_input_size = max_input_size
        self._skip_ready_wait = skip_ready_wait
        self._caller = _caller
        """The invocation a call is made from, for `ctx.client()`'s client."""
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

    def get(
        self, name: str, key: str | Sequence[str] = (), *, params: Params = None
    ) -> ActorHandle:
        """The existing actor `name` with `key`. Calls fail when it does not exist."""
        return ActorHandle(self, GetForKey(name, actor_key(key)), params)

    def get_or_create(
        self,
        name: str,
        key: str | Sequence[str] = (),
        *,
        params: Params = None,
        create_with_input: Any = None,
        create_in_region: str | None = None,
        pool_name: str | None = None,
    ) -> ActorHandle:
        """The actor `name` with `key`, created on the first call if it does not exist. Its
        `on_create` then gets `create_with_input`. Raises `ValueError` when the encoded input is
        larger than the client's `max_input_size`."""
        if create_with_input is not None:
            size = len(_codec.encode(create_with_input))
            if size > self._max_input_size:
                raise ValueError(
                    f"Actor query input exceeds max_input_size ({size} > "
                    f"{self._max_input_size} bytes). Increase the client's max_input_size to "
                    "allow larger query payloads."
                )
        query = GetOrCreateForKey(
            name, actor_key(key), create_with_input, create_in_region, pool_name
        )
        return ActorHandle(self, query, params)

    def get_for_id(self, name: str, actor_id: str, *, params: Params = None) -> ActorHandle:
        """The actor `name` with ID `actor_id`."""
        return ActorHandle(self, GetForId(name, actor_id), params)

    async def create(
        self,
        name: str,
        key: str | Sequence[str] = (),
        *,
        params: Params = None,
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
        params: Params = None,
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

    async def issue_token(
        self,
        grants: Sequence[TokenGrant],
        *,
        subject: str | None = None,
        expires_in: int | None = None,
    ) -> IssuedToken:
        """Has Rivet issue a token of the client's namespace that carries `grants`. `subject`
        names whom it is for, for correlation only, and `expires_in` is its lifetime in seconds,
        or None for the engine's default. The client's own token must be one that may issue
        tokens, such as the admin token, so call this on a backend."""
        settings = await self._settings()
        request: dict[str, Any] = {
            "namespace": settings.namespace,
            "grants": [grant.to_json() for grant in grants],
        }
        if subject is not None:
            request["subject"] = subject
        if expires_in is not None:
            request["duration"] = expires_in
        response = await self._request(
            "POST", settings, "/auth/tokens", JSON, body=_control_plane_json(request)
        )
        return _parse(lambda body: IssuedToken.from_json(json.loads(body)), response)

    def _calling(self) -> Caller | None:
        """The invocation a call is made from now, for `ctx.client()`'s client."""
        return None if self._caller is None else self._caller()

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
                            lambda body: self._base.with_metadata(json.loads(body)), response
                        )
                    except (HttpRequestError, RivetError) as error:
                        failures += 1
                        if failures > 1:
                            log.warning("metadata lookup failed, retrying: %s", error)
                        first, most = _METADATA_WAIT
                        await asyncio.sleep(backoff(failures, first=first, most=most))
        return self._resolved

    async def _target(
        self, query: ActorQuery, skip_ready_wait: bool | None = None
    ) -> tuple[Settings, GatewayTarget]:
        """The settings, and where a gateway request for the actor `query` names goes.
        `skip_ready_wait` is a call's own, or None for the client's."""
        settings = await self._settings()
        skips = self._skip_ready_wait if skip_ready_wait is None else skip_ready_wait
        target = gateway_target(
            query, settings.namespace, settings.pool_name, skip_ready_wait=skips
        )
        return settings, target

    async def _send(
        self,
        method: str,
        settings: Settings,
        path: str,
        *,
        params: Any = (),
        headers: Mapping[str, str] | None = None,
        body: bytes | None = None,
        resend: bool | None = None,
        streamed: AsyncExitStack | None = None,
    ) -> Response:
        """Sends a request with the client's headers and credentials and returns the response,
        whatever its status. With `streamed`, the response's body is an async iterator of its
        bytes, and `streamed` releases the response.

        When Rivet refuses a token from the client's token function as invalid or expired, the
        client gets a new one. With `resend`, which defaults to whether the method only reads,
        the request goes again with it; otherwise the refusal is returned, because the request
        may have done something."""
        if self._closed:
            raise ActorClientError("the client is closed")
        url = settings.url(path, params)

        async def send(token: str | None) -> Response:
            sent = _merged(headers or {}, self._headers)
            if token is not None:
                sent["x-rivet-token"] = token
            sent["x-rivet-namespace"] = settings.namespace
            if streamed is None:
                return await self._transport.request(method, url, sent, body)
            return await streamed.enter_async_context(
                self._transport.stream(method, url, sent, body)
            )

        token = await self._credential(settings)
        response = await send(token)
        if self._token_provider is None or token is None or not _refuses_token(response):
            return response
        renewed = await self._token_provider.refresh_if_current(token)
        if resend if resend is not None else method in ("GET", "HEAD"):
            return await send(renewed)
        return response

    async def _credential(self, settings: Settings) -> str | None:
        """The token a request carries: the token function's when there is one."""
        if self._token_provider is not None:
            return await self._token_provider.current()
        return settings.token

    async def _renew_after(self, closed: Closed, token: str | None) -> bool:
        """Gets a new token when Rivet closed a socket that carried `token` with 1008 because the
        token is invalid or expired. Returns whether it got one."""
        provider = self._token_provider
        if (
            provider is None
            or token is None
            or closed.code != 1008
            or not _names_invalid_token(closed.reason)
        ):
            return False
        try:
            await provider.refresh_if_current(token)
        except Exception:
            log.warning("failed to renew the token", exc_info=True)
            return False
        return True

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
            body=_control_plane_json(request),
        )
        return _parse(_created_actor_id, response)

    async def _actor_record(self, query: ActorQuery) -> dict[str, Any] | None:
        """The control plane's record of the actor `query` names, by its ID or its key, or None
        when it lists none, as for a destroyed actor. The lookup never creates an actor."""
        settings = await self._settings()
        params = [("namespace", settings.namespace)]
        if isinstance(query, GetForId):
            params.append(("actor_ids", query.actor_id))
        else:
            params += [("name", query.name), ("key", control_plane_key(query.key))]
        response = await self._request("GET", settings, "/actors", JSON, params=params)
        return _parse(_first_actor, response)

    async def _actor_id_for_key(self, name: str, key: tuple[str, ...]) -> str:
        record = await self._actor_record(GetForKey(name, key))
        if record is None:
            raise RivetError("actor", "not_found", "The actor does not exist or was destroyed.")
        actor_id: str = record["actor_id"]
        return actor_id

    async def _with_start_failure(self, error: Exception, query: ActorQuery) -> Exception:
        """`error`, with why the actor `query` names failed to start when it did not start in
        time and the engine recorded why, as the TypeScript client's `checkForSchedulingError`
        adds it. A failed lookup leaves `error` as it is."""
        if not isinstance(error, RivetError) or not is_scheduling_error(error):
            return error
        try:
            record = await self._actor_record(query)
        except (HttpRequestError, RivetError) as lookup:
            log.warning("could not look up why %r failed to start: %s", query, lookup)
            return error
        if record is None or record.get("error") is None:
            return error
        actor_id, details = record["actor_id"], record["error"]
        failed = RivetError(
            error.group,
            error.code,
            f"Actor failed to start ({actor_id}): {json.dumps(details, separators=(',', ':'))}",
            metadata={"actorId": actor_id, "details": details},
            ray_id=error.ray_id,
        )
        failed.__cause__ = error
        return failed

    async def _open_socket(
        self,
        query: ActorQuery,
        path: str,
        params: Params,
        *,
        encoding: str | None = None,
        protocols: Sequence[str] = (),
        skip_ready_wait: bool | None = None,
    ) -> tuple[Socket, str | None]:
        """Opens a WebSocket to `path` on the actor `query` names, and returns it with the token
        it carried. Its subprotocols are `rivet`, the encoding, the token, the target's, the
        connection `params` unless None, then `protocols`."""
        if self._closed:
            raise ActorClientError("the client is closed")
        params = await resolve_params(params)
        settings, target = await self._target(query, skip_ready_wait)
        token = await self._credential(settings)
        url = "ws" + settings.url(target.path + path, target.params).removeprefix("http")
        sent = ["rivet"]
        if encoding is not None:
            sent.append(f"rivet_encoding.{encoding}")
        if token is not None:
            sent.append(f"rivet_token.{token}")
        sent.extend(target.protocols)
        if params is not None:
            sent.append(f"rivet_conn_params.{quote(_json_text(params), safe='')}")
        sent.extend(protocols)
        return await self._transport.connect(url, sent, self._headers), token


class ActorHandle(ActionAttributes):
    """Names one actor. Getting a handle makes no request; each call is a request of its own.

    `handle.increment(5)` is `handle.action("increment", 5)`.
    """

    def __init__(self, client: Client, query: ActorQuery, params: Params) -> None:
        if params is not None and not callable(params):
            _codec.check(params)
        self._client = client
        self._query = query
        self._params = params

    async def action(self, name: str, *args: Any, skip_ready_wait: bool | None = None) -> Any:
        """Calls action `name` with `args` and returns its output. An error the actor raised
        arrives as `RivetError`, or `UserError` for group `user`. `skip_ready_wait`, unless
        None, replaces the client's for this call.

        A call that never reached a running actor is sent again, as the TypeScript client's
        handle sends it: up to 5 times while the actor restarts or the gateway refuses it, and,
        for a handle by key, while the actor is not running yet or is gone, until the key
        resolves to a running actor. An action named `destroy` is not sent again after a
        restart, and an actor being destroyed is its success, not a reason to send it again.
        It returns once the engine no longer lists the actor, or after 1 s, so the next call
        does not reach the actor it destroyed.

        From `ctx.client()` inside an action or a request, the call carries its ray ID and
        trace context, under a span of the call, so the other actor joins its trace.
        """
        client = self._client
        encoding = client._encoding
        body = encoding.action_request(args)
        caller = client._calling()
        # Opened before the first send, so every send of the call is under one span.
        call = None if caller is None else caller.start_call_span(self._query.name, name)
        call_span = None if call is None else call.span

        async def send(last: bool) -> Any:
            settings, target = await client._target(self._query, skip_ready_wait)
            headers = {
                "x-rivet-encoding": encoding.name,
                **target.headers,
                **outbound_headers(caller, call_span),
                **await self._params_header(),
            }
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
            sending = self._destroy(send)
        else:
            sending = retrying(lambda: self._while_stale(send), client._tokens)
        if call is None:
            return await sending
        try:
            output = await sending
        except Exception as exc:
            call.finish(exc)
            raise
        call.finish(None)
        return output

    async def _destroy(self, send: Callable[[bool], Awaitable[_T]]) -> _T:
        """Sends an action named `destroy`, then waits until the engine no longer lists the
        actor, for up to `_DESTROY_WAIT`, as the TypeScript client's handle waits. A failed
        lookup raises."""
        output = await self._while_stale(send, destroying=False)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _DESTROY_WAIT
        while loop.time() < deadline:
            if await self._client._actor_record(self._query) is None:
                break
            await asyncio.sleep(_DESTROY_POLL)
        return output

    async def _while_stale(
        self, send: Callable[[bool], Awaitable[_T]], *, destroying: bool = True
    ) -> _T:
        """`send(last)`, sent again while it fails because the actor the key names is gone or
        not running yet. `last` is whether this is the last send, which returns whatever it
        gets. An actor that did not start in time and whose record says why raises at once,
        with why."""
        attempts = _STALE_ATTEMPTS[type(self._query)]
        for attempt in range(attempts):
            last = attempt == attempts - 1
            try:
                return await send(last)
            except RivetError as error:
                failed = await self._client._with_start_failure(error, self._query)
                if failed is not error:
                    raise failed from error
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
        skip_ready_wait: bool | None = None,
    ) -> Response:
        """Sends a plain HTTP request to the actor's `on_request`, which sees `path` with its
        query. Returns the response, whatever its status, with its body read whole. Raises
        `HttpRequestError` only when no response arrives. The handle's params go in the
        `x-rivet-conn-params` header. `skip_ready_wait`, unless None, replaces the client's for
        this request. See `stream` for when the request is sent again."""
        async with self.stream(
            path, method=method, headers=headers, body=body, skip_ready_wait=skip_ready_wait
        ) as response:
            content = await _read(response)
        return Response(content, status=response.status, headers=response.headers)

    @contextlib.asynccontextmanager
    async def stream(
        self,
        path: str = "/",
        *,
        method: str = "GET",
        headers: Mapping[str, str] | None = None,
        body: bytes | str | None = None,
        skip_ready_wait: bool | None = None,
    ) -> AsyncIterator[Response]:
        """Sends a plain HTTP request as `fetch` does, and yields the response once its head
        arrives. Its `body` is an async iterator of the bytes as they arrive:

            async with handle.stream("/events") as response:
                async for chunk in response.body:
                    ...

        Leaving the block releases the response, read or not. Reading it raises
        `HttpRequestError` when the rest of the body does not arrive.

        For a handle by key, an error answer that says the actor is not running yet or is gone
        is not returned: the request is sent again until the key resolves to a running actor,
        as the TypeScript client's `fetch` does.

        From `ctx.client()` inside an action or a request, the request carries its ray ID and
        trace context, unless `headers` set them: a `traceparent` or `tracestate` there keeps
        both out."""
        client = self._client
        content = body.encode() if isinstance(body, str) else body
        headers = with_outbound(headers or {}, outbound_headers(client._calling()))

        async def send(last: bool) -> tuple[Response, AsyncExitStack]:
            streamed = AsyncExitStack()
            try:
                settings, target = await client._target(self._query, skip_ready_wait)
                response = await client._send(
                    method,
                    settings,
                    target.path + _route("request", path),
                    params=target.params,
                    headers={**headers, **target.headers, **await self._params_header()},
                    body=content,
                    # A request by key may create the actor, so it never goes twice.
                    resend=method in ("GET", "HEAD")
                    and not isinstance(self._query, GetOrCreateForKey),
                    streamed=streamed,
                )
                if not last and not 200 <= response.status < 300:
                    # An error answer is small, so it is read to see whether to send again.
                    read = await _read(response)
                    error = _error_of(Response(read, headers=response.headers), client._encoding)
                    if isinstance(error, RivetError) and _actor_may_be_back(error):
                        raise error
                    response = Response(
                        _replay(read), status=response.status, headers=response.headers
                    )
                return response, streamed
            except BaseException:
                await streamed.aclose()
                raise

        response, streamed = await self._while_stale(send)
        async with streamed:
            yield response

    async def websocket(
        self,
        path: str = "/",
        *,
        protocols: Sequence[str] = (),
        skip_ready_wait: bool | None = None,
    ) -> ActorWebSocket:
        """Opens a plain WebSocket to the actor's `on_websocket`, which sees `path` with its
        query. `protocols` go after Rivet's subprotocols, which carry the token and the
        handle's params. `skip_ready_wait`, unless None, replaces the client's for this
        WebSocket. Raises `HttpRequestError` when it does not open.

        When Rivet closes it because the token from the client's token function is invalid
        or expired, the client gets a new token for the next call."""
        client = self._client
        socket, token = await client._open_socket(
            self._query,
            _route("websocket", path),
            self._params,
            protocols=protocols,
            skip_ready_wait=skip_ready_wait,
        )
        return ActorWebSocket(socket, lambda closed: client._renew_after(closed, token))

    async def gateway_url(self) -> str:
        """The actor's URL on the gateway, with its routing and the token, as the TypeScript
        client's `getGatewayUrl` builds it. Add `/request/{path}` or `/websocket/{path}` to the
        URL's path, before its query, to reach `on_request` or `on_websocket`. The URL holds the
        token, so keep it from anyone who should not have it."""
        settings, target = await self._client._target(self._query)
        token = await self._client._credential(settings)
        if isinstance(self._query, GetForId):
            at = "" if token is None else "@" + quote(token, safe="")
            return settings.url(target.path + at, target.params)
        params = [*target.params, *([] if token is None else [("rvt-token", token)])]
        return settings.url(target.path, params)

    def connect(
        self, *, params: Params = None, skip_ready_wait: bool | None = None
    ) -> ActorConnection:
        """Opens a connection to the actor in the background and returns it at once. Must be
        called inside a running event loop. `params` and `skip_ready_wait`, unless None,
        replace the handle's params and the client's `skip_ready_wait` for this connection."""
        client = self._client
        if client._closed:
            raise ActorClientError("the client is closed")
        if params is not None and not callable(params):
            _codec.check(params)
        conn = ActorConnection(
            client, self._query, self._params if params is None else params, skip_ready_wait
        )
        client._connections.add(conn)
        return conn

    async def issue_token(
        self,
        *,
        permissions: Mapping[ActorResource, Sequence[Operation]] | None = None,
        subject: str | None = None,
        expires_in: int | None = None,
    ) -> IssuedToken:
        """Has Rivet issue a token scoped to this actor: for each resource of `permissions`,
        such as `{"actor_gateway": ["read", "update"]}`, its operations on this actor only.
        None grants reading through the gateway only. A `get_or_create` handle creates the
        actor if it does not exist. See `Client.issue_token`."""
        actor_id = await self.resolve()
        return await self._client.issue_token(
            actor_grants(actor_id, permissions), subject=subject, expires_in=expires_in
        )

    def __repr__(self) -> str:
        return f"ActorHandle({self._query!r})"

    async def _params_header(self) -> dict[str, str]:
        """The handle's params as a plain request carries them, if it has any."""
        params = await resolve_params(self._params)
        if params is None:
            return {}
        return {"x-rivet-conn-params": _json_text(params)}


def _actor_may_be_back(error: RivetError, *, destroying: bool = True) -> bool:
    """Whether a call by key that failed with `error` may reach a running actor if sent again:
    the actor did not start in time, or it is not running yet or is gone."""
    return is_scheduling_error(error) or is_stale_actor(error, destroying=destroying)


def _names_invalid_token(name: str) -> bool:
    named = ERROR_NAME.fullmatch(name)
    return named is not None and is_invalid_token(named[1], named[2])


def _refuses_token(response: Response) -> bool:
    """Whether Rivet answered 401 because the token is invalid or expired. The gateway names
    the error in `x-rivet-error`; the control plane in its JSON body."""
    if response.status != 401:
        return False
    named = response.headers.get("x-rivet-error")
    if named is not None:
        return _names_invalid_token(named)
    if not isinstance(response.body, bytes):
        return False
    error = _error_of(response, JSON)
    return isinstance(error, RivetError) and is_invalid_token(error.group, error.code)


def _route(route: str, path: str) -> str:
    """`path`, with its query, under `/{route}`, as the Rust client's `normalize_fetch_path` and
    `normalize_raw_websocket_path` place it. Core strips `/{route}` again."""
    return f"/{route}/{path.lstrip('/')}"


def _merged(request: Mapping[str, str], client: Mapping[str, str]) -> dict[str, str]:
    """A request's headers with the client's in place of any of the same name, whatever its
    case, as the TypeScript client's `buildGuardHeaders` merges them. The request's trace
    context and ray ID stay."""
    kept = {name.lower() for name in request if name.lower() in _REQUEST_HEADERS}
    sent = {
        name: value
        for name, value in client.items()
        if name.lower() not in kept and name.lower() not in TRACE_CONTEXT
    }
    replaced = {name.lower() for name in sent}
    merged = {name: value for name, value in request.items() if name.lower() not in replaced}
    return {**merged, **sent}


async def _read(response: Response) -> bytes:
    """The whole body of a streamed response."""
    body = response.body
    if isinstance(body, bytes):
        return body
    assert isinstance(body, AsyncIterable)
    return b"".join(
        [bytes(chunk) if isinstance(chunk, bytes) else chunk.encode() async for chunk in body]
    )


async def _replay(content: bytes) -> AsyncIterator[bytes]:
    """`content`, read already, as the body of a streamed response."""
    if content:
        yield content


def _json_text(value: Any) -> str:
    return JSON.dumps(value).decode()


def _control_plane_json(request: dict[str, Any]) -> bytes:
    """A control-plane request body. The engine API reads plain JSON, not the value model's
    tags, as the TypeScript client sends it with `JSON.stringify`."""
    return json.dumps(request, separators=(",", ":")).encode()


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
    ray_id = response.headers.get(RAY_ID)
    try:
        return answered.error(response._bytes(), status_code=response.status, ray_id=ray_id)
    except ValueError:
        text = response._bytes().decode(errors="replace")
        ray = "" if ray_id is None else f" (Ray ID: {ray_id})"
        return HttpRequestError(f"HTTP {response.status}{ray}: {text}")


def _created_actor_id(body: bytes) -> str:
    actor_id = json.loads(body)["actor"]["actor_id"]
    if not isinstance(actor_id, str):
        raise TypeError(f"actor_id is a {type(actor_id).__name__}, not a str")
    return actor_id


def _first_actor(body: bytes) -> dict[str, Any] | None:
    actors = json.loads(body)["actors"]
    if not actors:
        return None
    actor = actors[0]
    if not isinstance(actor["actor_id"], str):
        raise TypeError(f"actor_id is a {type(actor['actor_id']).__name__}, not a str")
    return dict(actor)

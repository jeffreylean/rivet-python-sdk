"""A Rivet engine in memory, as the client's `Transport`: the metadata lookup, the control
plane's `/actors` and its fork route, the gateway's action route and its connect WebSocket, with
actors whose actions are functions.

It reads each request the way the engine does (`rvt-*` routing, both key forms, both input
encodings, both wire encodings, the connection subprotocols), so a client test fails when the
client sends something the engine would not read. It writes connection messages the way core
does, action IDs in JSON included.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import itertools
import json
import re
from collections.abc import AsyncIterable, AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qsl, unquote, urlsplit

import cbor2

from rivetkit import Response, RivetError
from rivetkit.http import Headers
from rivetkit.client import HttpRequestError
from rivetkit.client._transport import Closed, Frame

Key = tuple[str, ...]
Action = Callable[..., Any]
"""`action(actor, *args)` returns the output or raises `RivetError`. Over a connection, an
output of `NO_REPLY` leaves the action unanswered."""
BeforeConnect = Callable[[Any, Any], None]
"""`on_before_connect(actor, params)` raises `RivetError` to refuse a connection."""
OnRequest = Callable[[Any, "Request"], Response]
"""`on_request(actor, request)` answers a plain request sent to the actor."""
NO_REPLY = object()
RAY_ID = "ray-fake"
"""The ray ID of every error answer."""
RESERVED_QUERY_PARAMS = {
    "rvt-namespace",
    "rvt-runner",
    "rvt-pool",
    "rvt-crash-policy",
    "rvt-method",
    "rvt-key",
    "rvt-input",
    "rvt-token",
    "rvt-region",
    "rvt-skip-ready-wait",
}
"""The `rvt-*` parameters the gateway reads, as its `RESERVED_QUERY_PARAMS` lists them. It
answers any other with 400."""


@dataclass
class FakeActor:
    actor_id: str
    namespace: str
    name: str
    key: Key
    input: Any
    pool: str | None
    region: str | None
    data: dict[str, Any] = field(default_factory=dict)
    params: Any = None
    """The connection params of the call being served."""
    error: Any = None
    """Why the actor failed to start, as the engine records it."""


@dataclass
class Request:
    method: str
    url: str
    headers: dict[str, str]
    body: bytes | None

    @property
    def path(self) -> str:
        return urlsplit(self.url).path

    @property
    def origin(self) -> str:
        parts = urlsplit(self.url)
        return f"{parts.scheme}://{parts.netloc}"

    @property
    def query(self) -> dict[str, str]:
        return dict(parse_qsl(urlsplit(self.url).query, keep_blank_values=True))


class FakeEngine:
    def __init__(
        self,
        actions: Mapping[str, Mapping[str, Action]] | None = None,
        *,
        metadata: Any = None,
        base_path: str = "",
        on_before_connect: Mapping[str, BeforeConnect] | None = None,
        on_request: Mapping[str, OnRequest] | None = None,
    ) -> None:
        self.actions = actions or {}
        self.on_before_connect = on_before_connect or {}
        self.on_request = on_request or {}
        self.base_path = base_path
        """Where the engine's routes start, for an endpoint with a path."""
        self.metadata = {} if metadata is None else metadata
        self.actors: dict[str, FakeActor] = {}
        self.requests: list[Request] = []
        self.closed = False
        self.reserved_elsewhere = False
        """Answer every `PUT /actors` with `actor.key_reserved_in_different_datacenter`."""
        self.unreachable = False
        """Fail every WebSocket open."""
        self.hold_init = False
        """Leave each connection that opens without its `Init` until `release_init()`."""
        self.accepted_tokens: set[str] | None = None
        """When set, refuse every other token with `auth.invalid_token`, as the engine refuses
        an expired JWT: 401 with `x-rivet-error` from the gateway, 401 from the control plane,
        and a close with 1008 for a WebSocket."""
        self.streams_open = 0
        """Responses the client has not released yet."""
        self.issued: list[Any] = []
        """The JSON of each `POST /auth/tokens`."""
        self.held: list[FakeSocket] = []
        self.dials: list[Dial] = []
        self.sockets: list[FakeSocket] = []
        self.raw_sockets: list[FakeRawSocket] = []
        self._ids = itertools.count(1)
        self._refusals: dict[str, list[tuple[int, RivetError]]] = {}
        self._destroying: dict[str, int] = {}
        """Actors being destroyed, each with how many more lookups still list it."""

    def refuse_next(
        self, route: str, error: RivetError, *, times: int = 1, status: int = 503
    ) -> None:
        """Answers the next `times` requests to `route` with `error` before they reach anything:
        `metadata`, `actors` (a create), `fork`, `action`, `request`, or `connect`, whose socket
        closes with the error as its reason and its `retry_after_ms` hint after `#`."""
        self._refusals.setdefault(route, []).extend([(status, error)] * times)

    def _refusal(self, route: str) -> tuple[int, RivetError] | None:
        queue = self._refusals.get(route)
        return queue.pop(0) if queue else None

    def _refused(self, route: str) -> Response | None:
        refusal = self._refusal(route)
        if refusal is None:
            return None
        status, error = refusal
        return _error(status, error.group, error.code, error.message, metadata=error.metadata)

    def sent(self, path: str) -> list[Request]:
        return [request for request in self.requests if request.path == path]

    def sent_actions(self) -> list[Request]:
        """The action requests the gateway received."""
        return [request for request in self.requests if "/action/" in request.path]

    async def request(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None = None
    ) -> Response:
        async with self.stream(method, url, headers, body) as response:
            assert not isinstance(response.body, bytes)
            content = b"".join([chunk async for chunk in response.body])
        return Response(content, status=response.status, headers=response.headers)

    @contextlib.asynccontextmanager
    async def stream(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None = None
    ) -> AsyncIterator[Response]:
        response = await self._answer(Request(method, url, dict(headers), body))
        self.streams_open += 1
        try:
            yield Response(_chunks(response.body), status=response.status, headers=response.headers)
        finally:
            self.streams_open -= 1

    async def _answer(self, request: Request) -> Response:
        method = request.method
        self.requests.append(request)
        path = request.path
        if not path.startswith(self.base_path):
            return _error(404, "guard", "no_route", f"no route for {method} {path}")
        path = path[len(self.base_path) :]
        if not self._accepts(request.headers.get("x-rivet-token")):
            response = _error(401, "auth", "invalid_token", "The token is invalid.")
            if path.startswith("/gateway/"):
                response.headers = Headers(
                    {**response.headers, "x-rivet-error": "auth.invalid_token"}
                )
            return response
        if path == "/auth/tokens" and method == "POST":
            return self._issue(request)
        if path == "/metadata" and method == "GET":
            return self._refused("metadata") or _json(200, self.metadata)
        if path == "/actors":
            refused = None if method == "GET" else self._refused("actors")
            return refused or self._actors(request)
        route = re.fullmatch(r"/actors/([^/]+)/fork", path)
        if route and method == "POST":
            return self._refused("fork") or self._fork(request, unquote(route[1]))
        route = re.fullmatch(r"/gateway/([^/]+)/action/([^/]+)", path)
        if route and method == "POST":
            refused = self._refused("action")
            return refused or self._action(request, unquote(route[1]), unquote(route[2]))
        route = re.fullmatch(r"/gateway/([^/]+)/request(/.*)?", path)
        if route:
            refused = self._refused("request")
            if refused is not None:
                return refused
            actor = self._resolve(
                request.query, unquote(route[1]), request.headers.get("x-rivet-namespace")
            )
            if isinstance(actor, Response):
                return actor
            # Core answers 404 for an actor without `on_request`.
            answer = self.on_request.get(actor.name)
            return Response(status=404) if answer is None else answer(actor, request)
        return _error(404, "guard", "no_route", f"no route for {method} {path}")

    async def connect(
        self, url: str, subprotocols: Sequence[str], headers: Mapping[str, str]
    ) -> FakeSocket | FakeRawSocket:
        dial = Dial(url, list(subprotocols), dict(headers))
        self.dials.append(dial)
        if self.unreachable:
            raise HttpRequestError("WebSocket failed to open: connection refused")
        parts = urlsplit(url)
        assert parts.scheme in ("ws", "wss")
        assert dial.protocols[0] == "rivet"
        path = parts.path[len(self.base_path) :]
        query = dict(parse_qsl(parts.query, keep_blank_values=True))
        route = re.fullmatch(r"/gateway/([^/]+)/websocket/.*", path)
        if route:
            raw = FakeRawSocket(dial)
            self.raw_sockets.append(raw)
            if not self._accepts(dial.protocol("rivet_token")):
                raw.close_from_server(1008, "auth.invalid_token#ray")
                return raw
            raw.actor = self._resolve(query, unquote(route[1]), dial.protocol("rivet_namespace"))
            if isinstance(raw.actor, Response):
                raw.close_from_server(1011, "actor.not_found#ray")
            return raw
        route = re.fullmatch(r"/gateway/([^/]+)/connect", path)
        assert route, url
        encoding = dial.protocol("rivet_encoding")
        assert encoding in ("cbor", "json")
        params = dial.protocol("rivet_conn_params")
        params = json.loads(unquote(params)) if params is not None else None
        actor = self._resolve(query, unquote(route[1]), dial.protocol("rivet_namespace"))
        socket = FakeSocket(self, actor, encoding == "cbor", params)
        self.sockets.append(socket)
        if not self._accepts(dial.protocol("rivet_token")):
            socket.close_from_server(1008, "auth.invalid_token#ray")
            return socket
        refusal = self._refusal("connect")
        if refusal is not None:
            _, error = refusal
            hint = (error.metadata or {}).get("retry_after_ms")
            suffix = "ray" if hint is None else f"retry_after_ms={hint}"
            socket.close_from_server(1011, f"{error.group}.{error.code}#{suffix}")
            return socket
        if isinstance(actor, Response):
            socket.close_from_server(1011, "actor.not_found#ray")
            return socket
        refuse = self.on_before_connect.get(actor.name)
        try:
            if refuse is not None:
                refuse(actor, params)
        except RivetError as error:
            socket.push_error(error, None)
            socket.close_from_server(1011, f"{error.group}.{error.code}#ray")
            return socket
        if self.hold_init:
            self.held.append(socket)
        else:
            socket.push_init()
        return socket

    def _accepts(self, token: str | None) -> bool:
        return self.accepted_tokens is None or token in self.accepted_tokens

    def _issue(self, request: Request) -> Response:
        body = json.loads(request.body or b"")
        # The engine denies unknown fields.
        assert set(body) <= {"namespace", "duration", "subject", "grants"}, body
        for grant in body["grants"]:
            assert set(grant) == {"resource", "target", "operations"}, grant
            assert grant["target"] == "any" or set(grant["target"]) == {"id"}, grant
        self.issued.append(body)
        return _json(
            200, {"token": f"issued{len(self.issued)}", "issued_ts": 1000, "expires_ts": 61000}
        )

    def release_init(self) -> None:
        """Sends the `Init` of every held connection that is still open."""
        self.hold_init = False
        for socket in self.held:
            if socket.closed is None:
                socket.push_init()
        self.held.clear()

    def open_sockets(self, actor_id: str | None = None) -> list[FakeSocket]:
        return [
            socket
            for socket in self.sockets
            if socket.closed is None and (actor_id is None or socket.actor_id == actor_id)
        ]

    def broadcast(self, actor_id: str, event: str, *args: Any) -> None:
        for socket in self.open_sockets(actor_id):
            if event in socket.subscriptions:
                socket.push("Event", {"name": event, "args": list(args)})

    def drop(self, actor_id: str, code: int = 1000, reason: str = "") -> None:
        """Closes every socket of the actor, as core does when the actor sleeps."""
        for socket in self.open_sockets(actor_id):
            socket.close_from_server(code, reason)

    def destroy(self, actor_id: str) -> None:
        self.drop(actor_id, 1000, "actor.destroyed#ray")
        del self.actors[actor_id]

    def destroy_later(self, actor_id: str, lookups: int) -> None:
        """Destroys the actor once `lookups` more `GET /actors` have listed it, as the engine
        destroys an actor some time after the actor asks."""
        self._destroying[actor_id] = lookups

    async def close(self) -> None:
        self.closed = True

    def _find(self, namespace: str, name: str, key: Key) -> FakeActor | None:
        for actor in self.actors.values():
            if (actor.namespace, actor.name, actor.key) == (namespace, name, key):
                return actor
        return None

    def _create(self, namespace: str, name: str, key: Key, **fields: Any) -> FakeActor:
        actor_id = f"actor{next(self._ids)}"
        actor = self.actors[actor_id] = FakeActor(actor_id, namespace, name, key, **fields)
        return actor

    def _actors(self, request: Request) -> Response:
        if request.method == "GET":
            for actor_id, lookups in list(self._destroying.items()):
                if lookups == 0:
                    del self._destroying[actor_id]
                    self.destroy(actor_id)
                else:
                    self._destroying[actor_id] = lookups - 1
        namespace = request.query["namespace"]
        if request.method == "GET" and "actor_ids" in request.query:
            listed = [self.actors.get(id) for id in request.query["actor_ids"].split(",")]
            found = [actor for actor in listed if actor and actor.namespace == namespace]
            return _json(200, {"actors": [_actor_json(actor) for actor in found]})
        if request.method == "GET":
            name, key = request.query["name"], _split_key(request.query["key"], "/")
            actor = self._find(namespace, name, key)
            return _json(200, {"actors": [_actor_json(actor)] if actor else []})
        assert request.body is not None
        assert request.headers["content-type"] == "application/json"
        body = json.loads(request.body)
        name, key = body["name"], _split_key(body["key"], "/")
        if request.method == "PUT" and self.reserved_elsewhere:
            return _error(400, "actor", "key_reserved_in_different_datacenter", "reserved")
        existing = self._find(namespace, name, key)
        if existing and request.method == "POST":
            return _error(400, "actor", "duplicate_key", "Actor already exists with this key.")
        if existing:
            return _json(200, {"actor": _actor_json(existing), "created": False})
        # The engine decodes standard base64, which rejects the URL-safe alphabet.
        raw = body.get("input")
        input = cbor2.loads(base64.b64decode(raw, validate=True)) if raw is not None else None
        actor = self._create(
            namespace,
            name,
            key,
            input=input,
            pool=body.get("pool"),
            region=body.get("datacenter"),
        )
        return _json(200, {"actor": _actor_json(actor), "created": True})

    def _fork(self, request: Request, source_id: str) -> Response:
        """Copies the source's data into a new actor with the source's name, the body's key, or
        none, and the fork input as its input, as the engine's fork route does."""
        source = self.actors.get(source_id)
        if source is None:
            return _not_found()
        assert request.body is not None
        assert request.headers["content-type"] == "application/json"
        body = json.loads(request.body)
        namespace = request.query["namespace"]
        key = _split_key(body["key"], "/") if "key" in body else ()
        if "key" in body and self._find(namespace, source.name, key):
            return _error(400, "actor", "duplicate_key", "Actor already exists with this key.")
        raw = body.get("input")
        fork = self._create(
            namespace,
            source.name,
            key,
            input=cbor2.loads(base64.b64decode(raw, validate=True)) if raw is not None else None,
            pool=source.pool,
            region=source.region,
            data=dict(source.data),
        )
        return _json(200, {"actor": {**_actor_json(fork), "forked_from": source.actor_id}})

    def _action(self, request: Request, target: str, action: str) -> Response:
        encoding = request.headers.get("x-rivet-encoding", "json")
        actor = self._resolve(request.query, target, request.headers.get("x-rivet-namespace"))
        if isinstance(actor, Response):
            return actor
        assert request.body is not None
        loads = cbor2.loads if encoding == "cbor" else json.loads
        args = loads(request.body)["args"]
        params = request.headers.get("x-rivet-conn-params")
        try:
            output = self.run(actor, action, args, json.loads(params) if params else None)
        except RivetError as error:
            status = (
                404 if error.code == "action_not_found" else 400 if error.group == "user" else 500
            )
            metadata = error.metadata if error.group == "user" else None
            return _error(
                status, error.group, error.code, error.message, encoding, metadata, actor=actor
            )
        return _encoded(200, {"output": output}, encoding)

    def run(self, actor: FakeActor, action: str, args: list[Any], params: Any) -> Any:
        function = self.actions.get(actor.name, {}).get(action)
        if function is None:
            raise RivetError("actor", "action_not_found", f"no action {action}")
        actor.params = params
        return function(actor, *args)

    def _resolve(
        self, query: dict[str, str], target: str, transport_namespace: str | None
    ) -> FakeActor | Response:
        """The actor a gateway request names, as the gateway's `named_namespace` and
        `request_namespace` resolve it: in the namespace of `rvt-namespace` or of the request's
        transport, `x-rivet-namespace` or the `rivet_namespace.` subprotocol. A request that
        names none resolves in `default`, as the admin token's requests do."""
        unknown = sorted(
            name for name in query if name.startswith("rvt-") and name not in RESERVED_QUERY_PARAMS
        )
        if unknown:
            return _error(400, "guard", "query_invalid_params", f"unknown {unknown}")
        queried = query.get("rvt-namespace") or None
        transport = transport_namespace or None
        if queried and transport and queried != transport:
            return _error(400, "guard", "query_invalid_params", "two namespaces")
        namespace = queried or transport or "default"
        if "rvt-method" not in query:
            actor = self.actors.get(target)
            return actor if actor and actor.namespace == namespace else _not_found()
        key = _split_key(query["rvt-key"], ",") if "rvt-key" in query else ()
        actor = self._find(namespace, target, key)
        if query["rvt-method"] == "get" or actor is not None:
            return actor or _not_found()
        assert query["rvt-method"] == "getOrCreate"
        raw = query.get("rvt-input")
        if raw is not None:
            assert "=" not in raw, "rvt-input is unpadded"
            raw = cbor2.loads(base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4)))
        return self._create(
            namespace,
            target,
            key,
            input=raw,
            pool=query["rvt-pool"],
            region=query.get("rvt-region"),
        )


@dataclass
class Dial:
    url: str
    protocols: list[str]
    headers: dict[str, str]

    def protocol(self, prefix: str) -> str | None:
        """The value of the `{prefix}.{value}` subprotocol."""
        for protocol in self.protocols:
            if protocol.startswith(prefix + "."):
                return protocol[len(prefix) + 1 :]
        return None


class _ServedSocket:
    """The client's end of a socket: the frames on their way to the client, and the first
    close, by either side, after them."""

    def __init__(self) -> None:
        self.closed: Closed | None = None
        self.closed_by_client = False
        self._inbox: asyncio.Queue[Frame | Closed] = asyncio.Queue()

    async def recv(self) -> Frame | Closed:
        return await self._inbox.get()

    async def close(self, code: int = 1000, reason: str = "") -> None:
        if self.closed is None:
            self.closed = Closed(code, reason)
            self.closed_by_client = True
            self._inbox.put_nowait(self.closed)

    def close_from_server(self, code: int, reason: str) -> None:
        self.closed = Closed(code, reason)
        self._inbox.put_nowait(self.closed)


class FakeRawSocket(_ServedSocket):
    """A plain WebSocket, served as an `on_websocket` that echoes each message. `received`
    records what the client sent, and `actor` is the actor it reached, or the error answer
    when it reached none."""

    def __init__(self, dial: Dial) -> None:
        super().__init__()
        self.dial = dial
        self.actor: FakeActor | Response | None = None
        self.received: list[Frame] = []

    async def send(self, frame: Frame) -> None:
        if self.closed is None:
            self.received.append(frame)
            self._inbox.put_nowait(frame)


class FakeSocket(_ServedSocket):
    """The client's end of a connection, served by the fake engine as core serves it."""

    _connection_ids = itertools.count(1)

    def __init__(self, engine: FakeEngine, actor: Any, cbor: bool, params: Any) -> None:
        super().__init__()
        self.engine = engine
        self.actor = actor
        self.actor_id = actor.actor_id if isinstance(actor, FakeActor) else None
        self.cbor = cbor
        self.params = params
        self.connection_id = f"conn{next(self._connection_ids)}"
        self.subscriptions: set[str] = set()
        self.received: list[dict[str, Any]] = []
        """The messages the client sent, decoded."""
        self.broken = False
        """Raise from `send`, as a socket whose network failed under it would."""

    async def send(self, frame: Frame) -> None:
        if self.broken:
            raise OSError("the network failed")
        if self.closed is not None:
            return
        assert isinstance(frame, bytes) == self.cbor, "CBOR is binary and JSON is text"
        message = (cbor2.loads if self.cbor else json.loads)(frame)
        self.received.append(message)
        body = message["body"]
        val = body["val"]
        if body["tag"] == "SubscriptionRequest":
            update = self.subscriptions.add if val["subscribe"] else self.subscriptions.discard
            update(val["eventName"])
            return
        assert body["tag"] == "ActionRequest"
        assert isinstance(val["id"], int) and not isinstance(val["id"], bool)
        try:
            output = self.engine.run(self.actor, val["name"], val["args"], self.params)
        except RivetError as error:
            self.push_error(error, val["id"])
            return
        if output is not NO_REPLY:
            self.push("ActionResponse", {"id": self._id(val["id"]), "output": output})

    def push_init(self) -> None:
        self.push("Init", {"actorId": self.actor_id, "connectionId": self.connection_id})

    def push(self, tag: str, val: Any) -> None:
        message = {"body": {"tag": tag, "val": val}}
        self._inbox.put_nowait(cbor2.dumps(message) if self.cbor else json.dumps(message))

    def push_error(self, error: RivetError, action_id: int | None) -> None:
        val: dict[str, Any] = {"group": error.group, "code": error.code, "message": error.message}
        if error.metadata is not None and error.group == "user":
            val["metadata"] = error.metadata
        val["actionId"] = None if action_id is None else self._id(action_id)
        self.push("Error", val)

    def sent_actions(self) -> list[str]:
        return [
            m["body"]["val"]["name"] for m in self.received if m["body"]["tag"] == "ActionRequest"
        ]

    def _id(self, action_id: int) -> Any:
        # Core writes IDs in JSON as tagged strings, so they survive JavaScript numbers.
        return action_id if self.cbor else ["$BigInt", str(action_id)]


async def _chunks(body: bytes | str | AsyncIterable[bytes | str]) -> AsyncIterator[bytes]:
    """A body as the network delivers it: bytes, as they come."""
    if isinstance(body, str):
        body = body.encode()
    if isinstance(body, bytes):
        if body:
            yield body
        return
    async for part in body:
        yield part.encode() if isinstance(part, str) else part


def _split_key(text: str, separator: str) -> Key:
    """The engine's key parsing: `separator` splits parts, `\\` escapes, `\\0` is an empty part,
    and a lone `/` is the empty key in the slash form."""
    if separator == "/" and text == "/":
        return ()
    parts: list[str] = []
    part = ""
    chars = iter(text)
    for char in chars:
        if char == "\\":
            escaped = next(chars)
            part += "" if escaped == "0" else escaped
        elif char == separator:
            parts.append(part)
            part = ""
        else:
            part += char
    parts.append(part)
    return tuple(parts)


def _actor_json(actor: FakeActor) -> dict[str, Any]:
    listed = {"actor_id": actor.actor_id, "name": actor.name, "namespace_id": actor.namespace}
    if actor.error is not None:
        listed["error"] = actor.error
    return listed


def _not_found() -> Response:
    return _error(404, "actor", "not_found", "The actor does not exist or was destroyed.")


def _error(
    status: int,
    group: str,
    code: str,
    message: str,
    encoding: str = "json",
    metadata: Any = None,
    *,
    actor: FakeActor | None = None,
) -> Response:
    """An error answer as the gateway and core write it, with the ray ID header the gateway
    adds and the `actor` core adds when it knows the actor."""
    body: dict[str, Any] = {"group": group, "code": code, "message": message}
    if metadata is not None:
        body["metadata"] = metadata
    if actor is not None:
        body["actor"] = {"actorId": actor.actor_id, "generation": 1}
    response = _encoded(status, body, encoding)
    response.headers = Headers({**response.headers, "x-rivet-ray-id": RAY_ID})
    return response


def _encoded(status: int, value: Any, encoding: str) -> Response:
    if encoding == "cbor":
        return _answer(status, "application/octet-stream", cbor2.dumps(value))
    return _json(status, value)


def _json(status: int, value: Any) -> Response:
    return _answer(status, "application/json", json.dumps(value).encode())


def _answer(status: int, content_type: str, body: bytes) -> Response:
    return Response(body, status=status, headers={"content-type": content_type})

"""A Rivet engine in memory, as the client's `Transport`: the metadata lookup, the control
plane's `/actors` and the gateway's action route, with actors whose actions are functions.

It reads each request the way the engine does (`rvt-*` routing, both key forms, both input
encodings, both wire encodings), so a client test fails when the client sends something the
engine would not read.
"""

from __future__ import annotations

import base64
import itertools
import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qsl, unquote, urlsplit

import cbor2

from rivetkit import RivetError
from rivetkit.client._transport import Response

Key = tuple[str, ...]
Action = Callable[..., Any]
"""`action(actor, *args)` returns the output or raises `RivetError`."""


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
    ) -> None:
        self.actions = actions or {}
        self.base_path = base_path
        """Where the engine's routes start, for an endpoint with a path."""
        self.metadata = {} if metadata is None else metadata
        self.actors: dict[str, FakeActor] = {}
        self.requests: list[Request] = []
        self.closed = False
        self.reserved_elsewhere = False
        """Answer every `PUT /actors` with `actor.key_reserved_in_different_datacenter`."""
        self._ids = itertools.count(1)

    def sent(self, path: str) -> list[Request]:
        return [request for request in self.requests if request.path == path]

    async def request(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None = None
    ) -> Response:
        request = Request(method, url, dict(headers), body)
        self.requests.append(request)
        path = request.path
        if not path.startswith(self.base_path):
            return _error(404, "guard", "no_route", f"no route for {method} {path}")
        path = path[len(self.base_path) :]
        if path == "/metadata" and method == "GET":
            return _json(200, self.metadata)
        if path == "/actors":
            return self._actors(request)
        route = re.fullmatch(r"/gateway/([^/]+)/action/([^/]+)", path)
        if route and method == "POST":
            return self._action(request, unquote(route[1]), unquote(route[2]))
        return _error(404, "guard", "no_route", f"no route for {method} {path}")

    async def connect(self, url: str, subprotocols: Any, headers: Any) -> Any:
        raise NotImplementedError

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
        namespace = request.query["namespace"]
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

    def _action(self, request: Request, target: str, action: str) -> Response:
        encoding = request.headers.get("x-rivet-encoding", "json")
        actor = self._resolve(request, target)
        if isinstance(actor, Response):
            return actor
        assert request.body is not None
        loads = cbor2.loads if encoding == "cbor" else json.loads
        args = loads(request.body)["args"]
        function = self.actions.get(actor.name, {}).get(action)
        if function is None:
            return _error(404, "actor", "action_not_found", f"no action {action}", encoding)
        params = request.headers.get("x-rivet-conn-params")
        actor.params = json.loads(params) if params is not None else None
        try:
            output = function(actor, *args)
        except RivetError as error:
            status = 400 if error.group == "user" else 500
            metadata = error.metadata if error.group == "user" else None
            return _error(status, error.group, error.code, error.message, encoding, metadata)
        return _encoded(200, {"output": output}, encoding)

    def _resolve(self, request: Request, target: str) -> FakeActor | Response:
        query = request.query
        if not any(name.startswith("rvt-") for name in query):
            return self.actors.get(target) or _not_found()
        namespace = query["rvt-namespace"]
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
    return {"actor_id": actor.actor_id, "name": actor.name, "namespace_id": actor.namespace}


def _not_found() -> Response:
    return _error(404, "actor", "not_found", "The actor does not exist or was destroyed.")


def _error(
    status: int,
    group: str,
    code: str,
    message: str,
    encoding: str = "json",
    metadata: Any = None,
) -> Response:
    body: dict[str, Any] = {"group": group, "code": code, "message": message}
    if metadata is not None:
        body["metadata"] = metadata
    return _encoded(status, body, encoding)


def _encoded(status: int, value: Any, encoding: str) -> Response:
    if encoding == "cbor":
        return Response(status, "application/octet-stream", cbor2.dumps(value))
    return _json(status, value)


def _json(status: int, value: Any) -> Response:
    return Response(status, "application/json", json.dumps(value).encode())

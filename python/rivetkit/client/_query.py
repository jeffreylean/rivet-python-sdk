"""The ways to name an actor, and where each one sends a gateway request."""

from __future__ import annotations

import base64
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

from .. import _codec

Key = tuple[str, ...]


@dataclass(frozen=True)
class GetForKey:
    """The existing actor with this name and key."""

    name: str
    key: Key


@dataclass(frozen=True)
class GetOrCreateForKey:
    """The actor with this name and key, created on first use."""

    name: str
    key: Key
    input: Any = None
    """What `on_create` gets when a request creates the actor."""
    region: str | None = None
    pool_name: str | None = None
    """The pool to create the actor in, instead of the client's."""


@dataclass(frozen=True)
class GetForId:
    """The actor with this ID."""

    name: str
    actor_id: str


ActorQuery = GetForKey | GetOrCreateForKey | GetForId


def actor_key(key: str | Sequence[str]) -> Key:
    """A key as a tuple of parts. A str is a one-part key."""
    parts = (key,) if isinstance(key, str) else tuple(key)
    for part in parts:
        if not isinstance(part, str):
            raise TypeError(f"an actor key is a list of str, got a {type(part).__name__} part")
    return parts


@dataclass(frozen=True)
class GatewayTarget:
    path: str
    """`/gateway/{actor}`: the actor ID, or the actor name to resolve with `params`."""
    params: tuple[tuple[str, str], ...]
    """The `rvt-*` query parameters."""


def gateway_target(query: ActorQuery, namespace: str, pool_name: str) -> GatewayTarget:
    """Where a gateway request for the actor `query` names goes, as
    `docs/api/content/actor-routing.mdx` in Rivet's repository describes. `pool_name` is the
    client's pool, for a query that sets none.

    Every target names its namespace, an actor ID too: the gateway resolves an ID within the
    namespace the request names, and otherwise within the token's, or `default` for the admin
    token. A WebSocket carries no `x-rivet-namespace` header, so the parameter is its only way
    to name one, as in the TypeScript client's `buildActorGatewayUrl`."""
    params = [("rvt-namespace", namespace)]
    if isinstance(query, GetForId):
        return GatewayTarget(f"/gateway/{quote(query.actor_id, safe='')}", tuple(params))
    if isinstance(query, GetForKey):
        params.append(("rvt-method", "get"))
    else:
        params.append(("rvt-method", "getOrCreate"))
        params.append(("rvt-pool", query.pool_name or pool_name))
        if query.input is not None:
            encoded = base64.urlsafe_b64encode(_codec.encode(query.input)).rstrip(b"=")
            params.append(("rvt-input", encoded.decode()))
        if query.region is not None:
            params.append(("rvt-region", query.region))
    if query.key:
        params.append(("rvt-key", gateway_key(query.key)))
    return GatewayTarget(f"/gateway/{quote(query.name, safe='')}", tuple(params))


def gateway_key(key: Key) -> str:
    """The `rvt-key` form of a key: the canonical form of the engine's `actor_key::encode`."""
    return ",".join(_escape(part, ",") for part in key)


def control_plane_key(key: Key) -> str:
    """The `key` field of the `/actors` endpoints: the engine's `actor_key::slash::serialize`."""
    return "/".join(_escape(part, "/") for part in key) if key else "/"


def _escape(part: str, separator: str) -> str:
    if not part:
        return "\\0"
    return part.replace("\\", "\\\\").replace(separator, "\\" + separator)

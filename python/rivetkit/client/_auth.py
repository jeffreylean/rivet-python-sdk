"""Credentials: a token the client gets from a function, and the tokens Rivet issues.

It follows the TypeScript client's `token-provider.ts` and `client/auth.ts`.
"""

from __future__ import annotations

import asyncio
import base64
import inspect
import json
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Literal

GetToken = Callable[..., str | Awaitable[str]]
"""`get_token(force_refresh=...)` returns a token, or a coroutine of one. `force_refresh` is
True when Rivet refused the last token, so a cache of tokens must not answer with it again."""

Resource = Literal["namespace", "actor", "node", "pool", "datacenter", "actor_gateway", "actor_kv"]
ActorResource = Literal["actor_gateway", "actor", "actor_kv"]
"""The resources a grant can scope to one actor."""
Operation = Literal["read", "update", "list", "create", "delete", "fork"]

_EARLY = 5.0
"""Seconds before a JWT's `exp` at which a cached token is no longer used."""
_INVALID_TOKEN = ("invalid_token", "token_expired")


def is_invalid_token(group: str, code: str) -> bool:
    """Whether Rivet refused a token that a new one may replace. Only these refusals renew it."""
    return group == "auth" and code in _INVALID_TOKEN


class TokenProvider:
    """One cache of tokens per client. Concurrent requests, and concurrent renewals, share one
    call of `get_token`."""

    def __init__(self, get_token: GetToken) -> None:
        self._get_token = get_token
        self._token: str | None = None
        self._expires: float | None = None
        self._pending: asyncio.Future[str] | None = None
        self._pending_forced = False

    async def current(self) -> str:
        """The cached token while it has more than 5 s left, or a new one."""
        if self._token is not None and (
            self._expires is None or time.time() < self._expires - _EARLY
        ):
            return self._token
        return await self._load(force_refresh=False)

    async def refresh_if_current(self, failed: str) -> str:
        """A token to use instead of `failed`, which Rivet refused. A refusal of a token that a
        newer one already replaced gets the newer one, so a late refusal never discards a newer
        token."""
        pending = self._pending
        if pending is not None:
            forced = self._pending_forced
            refreshed = await asyncio.shield(pending)
            if forced or refreshed != failed:
                return refreshed
        if self._token != failed:
            return await self.current()
        return await self._load(force_refresh=True)

    async def _load(self, *, force_refresh: bool) -> str:
        if self._pending is None:
            self._pending = asyncio.ensure_future(self._call(force_refresh))
            self._pending_forced = force_refresh
            self._pending.add_done_callback(self._done)
        # A caller that gives up must not cancel the call the others wait for.
        return await asyncio.shield(self._pending)

    async def _call(self, force_refresh: bool) -> str:
        token = self._get_token(force_refresh=force_refresh)
        if inspect.isawaitable(token):
            token = await token
        if not isinstance(token, str) or not token:
            raise TypeError(f"get_token must return a nonempty str, got {token!r}")
        self._token, self._expires = token, _jwt_expiry(token)
        return token

    def _done(self, pending: asyncio.Future[str]) -> None:
        if self._pending is pending:
            self._pending = None
        if not pending.cancelled():
            # Every waiter got the outcome; retrieving it here keeps an error nobody awaited
            # out of the event loop's log.
            pending.exception()


def _jwt_expiry(token: str) -> float | None:
    """The `exp` claim of a JWT, in seconds since the epoch, as a hint for the cache only. The
    engine verifies the token; this reads it without checking its signature."""
    parts = token.split(".")
    if len(parts) < 2:
        return None
    try:
        claims = json.loads(base64.urlsafe_b64decode(parts[1] + "=" * (-len(parts[1]) % 4)))
    except (ValueError, TypeError):
        return None
    expiry = claims.get("exp") if isinstance(claims, dict) else None
    return float(expiry) if type(expiry) is int else None


@dataclass(frozen=True)
class TokenGrant:
    """Access a token carries in its namespace: `operations` on `resource`, for the resource
    with ID `target`, or for every one when `target` is None."""

    resource: Resource
    operations: Sequence[Operation]
    target: str | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "resource": self.resource,
            "target": "any" if self.target is None else {"id": self.target},
            "operations": list(self.operations),
        }


@dataclass(frozen=True)
class IssuedToken:
    """A token Rivet issued, and when it was issued and expires."""

    token: str
    issued_at: datetime
    expires_at: datetime

    @classmethod
    def from_json(cls, value: Mapping[str, Any]) -> IssuedToken:
        token, issued, expires = value["token"], value["issued_ts"], value["expires_ts"]
        if not isinstance(token, str) or type(issued) is not int or type(expires) is not int:
            raise ValueError(f"not an issued token: {value!r}")
        return cls(token, _from_millis(issued), _from_millis(expires))


def _from_millis(millis: int) -> datetime:
    return datetime.fromtimestamp(millis / 1000, tz=timezone.utc)


def actor_grants(
    actor_id: str, permissions: Mapping[ActorResource, Sequence[Operation]] | None
) -> list[TokenGrant]:
    """The grants of `permissions`, each scoped to the actor `actor_id`. None grants reading
    through the gateway only."""
    if permissions is None:
        permissions = {"actor_gateway": ("read",)}
    return [
        TokenGrant(resource, tuple(operations), actor_id)
        for resource, operations in permissions.items()
    ]

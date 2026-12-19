"""Errors that cross the boundary between an actor and its clients."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ActorSpecifier:
    """The actor instance an error came from, as core names it in an error."""

    actor_id: str
    generation: int
    """Counts the actor's starts, so it tells a restarted actor from the one that failed."""
    key: str | None = None


class RivetError(Exception):
    """A structured error with a `group`, a `code`, a `message` and optional metadata.

    Errors raised by Rivet itself arrive as this type. Clients see the message and metadata
    only for public groups such as `user`; Rivet hides the rest behind `internal_error`.
    `metadata` must be JSON-serializable.

    An error the client received also carries what the TypeScript client's `ActorError` does:
    `status_code`, the HTTP status of a failed request; `ray_id`, from its `x-rivet-ray-id`
    header or a WebSocket close reason, which Rivet's support uses to find the request; and
    `actor`, the actor instance core says it came from. Each is None when nothing carried it.
    """

    def __init__(
        self,
        group: str,
        code: str,
        message: str,
        *,
        metadata: Any = None,
        status_code: int | None = None,
        ray_id: str | None = None,
        actor: ActorSpecifier | None = None,
    ) -> None:
        if metadata is not None:
            try:
                json.dumps(metadata, allow_nan=False)
            except (TypeError, ValueError) as exc:
                raise TypeError(f"error metadata must be JSON-serializable: {exc}") from None
        super().__init__(message)
        self.group = group
        self.code = code
        self.message = message
        self.metadata = metadata
        self.status_code = status_code
        self.ray_id = ray_id
        self.actor = actor

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.group!r}, {self.code!r}, {self.message!r})"


class UserError(RivetError):
    """An error the client sees in full: HTTP 400 with group `user`, the code and the metadata."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "user_error",
        metadata: Any = None,
        status_code: int | None = None,
        ray_id: str | None = None,
        actor: ActorSpecifier | None = None,
    ) -> None:
        super().__init__(
            "user",
            code,
            message,
            metadata=metadata,
            status_code=status_code,
            ray_id=ray_id,
            actor=actor,
        )


def received_error(
    group: str,
    code: str,
    message: str,
    metadata: Any = None,
    *,
    status_code: int | None = None,
    ray_id: str | None = None,
    actor: ActorSpecifier | None = None,
) -> RivetError:
    """The error a client raises for one that Rivet or an actor sent. Group `user` is a
    `UserError`, so `except UserError` catches it on the client as it does in the actor."""
    fields: dict[str, Any] = {
        "metadata": metadata,
        "status_code": status_code,
        "ray_id": ray_id,
        "actor": actor,
    }
    if group == "user":
        return UserError(message, code=code, **fields)
    return RivetError(group, code, message, **fields)


class WebSocketClosed(Exception):
    """`recv()` on a WebSocket that closed, in an actor or in the client, and `send()` on an
    actor's WebSocket that closed. `code` and `reason` are the first close, by either side; 1006
    means it ended without a close frame."""

    def __init__(self, code: int, reason: str) -> None:
        super().__init__(f"WebSocket closed (code: {code}, reason: {reason!r})")
        self.code = code
        self.reason = reason


class ClientDisconnect(Exception):
    """A plain request's body ended before it was complete: the client went away, or the actor
    started to shut down while the body was arriving. `request.signal` has fired by then.
    Raised by `Request.body()`, `text()`, `json()` and `stream()`."""


def not_configured(component: str) -> RivetError:
    """Core's `actor/not_configured` error for a capability the actor lacks."""
    return RivetError(
        "actor", "not_configured", f"Actor capability '{component}' is not configured."
    )


class ActorClientError(Exception):
    """A failure on the client's side of the wire, as opposed to an error Rivet or an actor
    sent, which is a `RivetError`."""


class HttpRequestError(ActorClientError):
    """A request got no answer from Rivet, or an answer the client could not read. The network
    library's exception, if any, is the `__cause__`."""


class ActorConnDisposed(ActorClientError):
    """The connection was closed, by its `close()` or by closing its client."""

    def __init__(self) -> None:
        super().__init__("Attempting to interact with a disposed actor connection.")

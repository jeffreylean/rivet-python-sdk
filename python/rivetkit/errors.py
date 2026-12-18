"""Errors that cross the boundary between an actor and its clients."""

from __future__ import annotations

import json
from typing import Any


class RivetError(Exception):
    """A structured error with a `group`, a `code`, a `message` and optional metadata.

    Errors raised by Rivet itself arrive as this type. Clients see the message and metadata
    only for public groups such as `user`; Rivet hides the rest behind `internal_error`.
    `metadata` must be JSON-serializable.
    """

    def __init__(self, group: str, code: str, message: str, *, metadata: Any = None) -> None:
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

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.group!r}, {self.code!r}, {self.message!r})"


class UserError(RivetError):
    """An error the client sees in full: HTTP 400 with group `user`, the code and the metadata."""

    def __init__(self, message: str, *, code: str = "user_error", metadata: Any = None) -> None:
        super().__init__("user", code, message, metadata=metadata)


def received_error(group: str, code: str, message: str, metadata: Any = None) -> RivetError:
    """The error a client raises for one that Rivet or an actor sent. Group `user` is a
    `UserError`, so `except UserError` catches it on the client as it does in the actor."""
    if group == "user":
        return UserError(message, code=code, metadata=metadata)
    return RivetError(group, code, message, metadata=metadata)


class WebSocketClosed(Exception):
    """`recv()` on a WebSocket that closed, in an actor or in the client. `code` and `reason`
    are the first close, by either side; 1006 means it ended without a close frame."""

    def __init__(self, code: int, reason: str) -> None:
        super().__init__(f"WebSocket closed (code: {code}, reason: {reason!r})")
        self.code = code
        self.reason = reason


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
    """The connection was disconnected, by `disconnect()` or by closing its client."""

    def __init__(self) -> None:
        super().__init__("Attempting to interact with a disposed actor connection.")

"""Call Rivet actors from Python: from a backend, from another actor, or from tests.

The client speaks Rivet's public gateway API: HTTP for calls, and a WebSocket for a connection
that also receives the actor's events. `fetch` and `websocket` reach an actor's `on_request`
and `on_websocket`. Errors Rivet or an actor sends arrive as `RivetError`, or `UserError` for
group `user`. A request that gets no answer, or an answer the client cannot read, raises
`HttpRequestError`; an action on a closed connection raises `ActorConnDisposed`. This module
exports every error a caller catches.
"""

from ..errors import (
    ActorClientError,
    ActorConnDisposed,
    ActorSpecifier,
    HttpRequestError,
    RivetError,
    UserError,
    WebSocketClosed,
)
from ._auth import GetToken, IssuedToken, TokenGrant
from ._client import ActorHandle, Client
from ._connection import ActorConnection, ConnectionStatus
from ._retry import RetryBudget
from ._websocket import ActorWebSocket

__all__ = [
    "ActorClientError",
    "ActorConnDisposed",
    "ActorConnection",
    "ActorHandle",
    "ActorSpecifier",
    "ActorWebSocket",
    "Client",
    "ConnectionStatus",
    "GetToken",
    "HttpRequestError",
    "IssuedToken",
    "RetryBudget",
    "RivetError",
    "TokenGrant",
    "UserError",
    "WebSocketClosed",
]

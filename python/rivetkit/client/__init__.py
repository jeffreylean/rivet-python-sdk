"""Call Rivet actors from Python: from a backend, from another actor, or from tests.

The client speaks Rivet's public gateway API: HTTP for calls, and a WebSocket for a connection
that also receives the actor's events. `fetch` and `web_socket` reach an actor's `on_request`
and `on_websocket`. Errors an actor raises arrive as `rivetkit.RivetError`,
or `rivetkit.UserError` for group `user`. A request that gets no answer, or an answer the client
cannot read, raises `HttpRequestError`; an action on a disconnected connection raises
`ActorConnDisposed`.
"""

from ..errors import ActorClientError, ActorConnDisposed, HttpRequestError, WebSocketClosed
from ._client import ActorHandle, Client
from ._connection import ActorConnection, ConnectionStatus
from ._websocket import ActorWebSocket

__all__ = [
    "ActorClientError",
    "ActorConnDisposed",
    "ActorConnection",
    "ActorHandle",
    "ActorWebSocket",
    "Client",
    "ConnectionStatus",
    "HttpRequestError",
    "WebSocketClosed",
]

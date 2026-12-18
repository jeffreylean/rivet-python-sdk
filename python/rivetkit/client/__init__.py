"""Call Rivet actors from Python: from a backend, from another actor, or from tests.

The client speaks Rivet's public gateway API over HTTP. Errors an actor raises arrive as
`rivetkit.RivetError`, or `rivetkit.UserError` for group `user`. A request that gets no answer,
or an answer the client cannot read, raises `HttpRequestError`.
"""

from ..errors import ActorClientError, HttpRequestError
from ._client import ActorHandle, Client

__all__ = ["ActorClientError", "ActorHandle", "Client", "HttpRequestError"]

"""Where a client sends its requests: the endpoint, token, namespace and pool, resolved the way
the Rust client's `resolve_connection` and RivetKit for TypeScript's `transformClientConfig`
resolve them."""

from __future__ import annotations

import os
import warnings
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Any
from urllib.parse import quote, urlencode

from .._endpoint import is_local, parse_endpoint

DEFAULT = "default"
DEFAULT_ENDPOINT = "http://localhost:6420"


@dataclass(frozen=True)
class Settings:
    endpoint: str
    """The engine URL, without credentials."""
    token: str | None
    namespace: str
    pool_name: str
    """The pool `get_or_create` and `create` place new actors in."""

    def url(self, path: str, params: Any = ()) -> str:
        """`path` on the endpoint, with `params`, a sequence of pairs, in the query string after
        any query `path` has."""
        url = self.endpoint.rstrip("/") + path
        query = urlencode(params, quote_via=quote)
        if not query:
            return url
        return f"{url}{'&' if '?' in path else '?'}{query}"

    def with_metadata(self, metadata: Mapping[str, Any]) -> Settings:
        """The settings the control plane's `/metadata` answer overrides: it may name another
        endpoint, namespace and token for clients."""
        return replace(
            self,
            endpoint=metadata.get("clientEndpoint") or self.endpoint,
            namespace=metadata.get("clientNamespace") or self.namespace,
            token=metadata.get("clientToken") or self.token,
        )


def resolve(
    endpoint: str | None, token: str | None, namespace: str | None, pool_name: str | None
) -> Settings:
    """The endpoint, or `RIVET_ENGINE`, then `RIVET_ENDPOINT`, then `DEFAULT_ENDPOINT` with a
    `FutureWarning`. Credentials in the endpoint URL (`https://namespace:token@host`), then the
    arguments, then `RIVET_TOKEN`, `RIVET_NAMESPACE` and `RIVET_POOL`, then `default`. Only an
    engine on this machine gets the `default` token. Raises `ValueError` for an invalid endpoint
    or a credential given both in the URL and separately."""
    if endpoint is None:
        endpoint = os.environ.get("RIVET_ENGINE") or os.environ.get("RIVET_ENDPOINT")
    if not endpoint:
        warnings.warn(
            f"No endpoint given to Client. Defaulting to {DEFAULT_ENDPOINT}. TypeScript RivetKit "
            "3.2.0 requires an explicit endpoint. Pass one, or set RIVET_ENDPOINT.",
            FutureWarning,
            stacklevel=3,
        )
        endpoint = DEFAULT_ENDPOINT
    token = token if token is not None else os.environ.get("RIVET_TOKEN")
    namespace = namespace if namespace is not None else os.environ.get("RIVET_NAMESPACE")
    parsed = parse_endpoint(endpoint, namespace=namespace, token=token)
    token = parsed.token if parsed.token is not None else token
    if token is None and is_local(parsed.url):
        token = DEFAULT
    return Settings(
        endpoint=parsed.url,
        token=token,
        namespace=parsed.namespace or namespace or DEFAULT,
        pool_name=pool_name or os.environ.get("RIVET_POOL") or DEFAULT,
    )

"""Where a client sends its requests: the endpoint, token, namespace and pool, resolved the way
the Rust client's `resolve_connection` and RivetKit for TypeScript's `transformClientConfig`
resolve them."""

from __future__ import annotations

import ipaddress
import os
import warnings
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Any
from urllib.parse import quote, unquote, urlencode, urlsplit, urlunsplit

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
    parts = urlsplit(endpoint)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError(f"invalid endpoint {endpoint!r}: expected an http or https URL")
    parts.port  # noqa: B018 - raises ValueError for a port that is not a number
    if parts.query:
        raise ValueError("endpoint cannot contain a query string")
    if parts.fragment:
        raise ValueError("endpoint cannot contain a fragment")
    url_namespace = unquote(parts.username) if parts.username else None
    url_token = unquote(parts.password) if parts.password else None
    if url_token is not None and url_namespace is None:
        raise ValueError("endpoint cannot have a token without a namespace")

    token = token if token is not None else os.environ.get("RIVET_TOKEN")
    namespace = namespace if namespace is not None else os.environ.get("RIVET_NAMESPACE")
    if url_namespace is not None and namespace is not None:
        raise ValueError(
            "cannot specify namespace both in the endpoint URL and as a separate option"
        )
    if url_token is not None and token is not None:
        raise ValueError("cannot specify token both in the endpoint URL and as a separate option")

    token = url_token if url_token is not None else token
    if token is None and _is_local(parts.hostname):
        token = DEFAULT
    netloc = parts.netloc.rpartition("@")[2]
    return Settings(
        endpoint=urlunsplit((parts.scheme, netloc, parts.path, "", "")),
        token=token,
        namespace=url_namespace or namespace or DEFAULT,
        pool_name=pool_name or os.environ.get("RIVET_POOL") or DEFAULT,
    )


def _is_local(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    return address.is_loopback or address.is_unspecified

"""An engine endpoint URL and the credentials it can hold, parsed as RivetKit for TypeScript's
`tryParseEndpoint` parses them. Clients and registries both use it."""

from __future__ import annotations

import ipaddress
from dataclasses import dataclass
from urllib.parse import unquote, urlsplit, urlunsplit


@dataclass(frozen=True)
class Endpoint:
    url: str
    """The endpoint, without credentials."""
    namespace: str | None
    """The namespace the URL held, as in `https://namespace:token@host`."""
    token: str | None
    """The token the URL held."""


def parse_endpoint(endpoint: str, *, namespace: str | None, token: str | None) -> Endpoint:
    """Takes the credentials out of `endpoint`. `namespace` and `token` are the ones given
    separately. Raises `ValueError` for an invalid endpoint, or for a credential given both in
    the URL and separately."""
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
    if url_namespace is not None and namespace is not None:
        raise ValueError(
            "cannot specify namespace both in the endpoint URL and as a separate option"
        )
    if url_token is not None and token is not None:
        raise ValueError("cannot specify token both in the endpoint URL and as a separate option")
    netloc = parts.netloc.rpartition("@")[2]
    return Endpoint(
        urlunsplit((parts.scheme, netloc, parts.path, "", "")), url_namespace, url_token
    )


def is_local(url: str) -> bool:
    """Whether `url` names this machine: `localhost`, a loopback address or an unspecified one.
    Only such an engine gets the built-in `default` token."""
    host = urlsplit(url).hostname
    if host is None:
        return False
    if host == "localhost":
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    return address.is_loopback or address.is_unspecified

"""Where a registry serves: the settings given to `Registry(...)`, then the environment, resolved
in the order RivetKit for TypeScript's registry config resolves them
(`registry/config/index.ts`)."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Literal, TypeVar, overload

from ._endpoint import is_local, parse_endpoint
from .errors import RivetError

ENGINE_HOST = "127.0.0.1"
ENGINE_PORT = 6420
DEFAULT = "default"
_MAX_U32 = 2**32 - 1
_T = TypeVar("_T")

CONNECTION_VARIABLES = ("RIVET_ENGINE", "RIVET_ENDPOINT", "RIVET_TOKEN", "RIVET_NAMESPACE")
"""The variables that point a registry at an engine. `testing.serve` ignores them."""


@dataclass(frozen=True)
class ServeConfig:
    """What the native half serves with. It reads each field by name."""

    endpoint: str
    token: str | None
    namespace: str
    pool_name: str
    version: int
    version_source: Literal["code", "environment", "default"]
    engine_spawn: bool
    """Start a local engine at `engine_host` and `engine_port`, or reuse the one there."""
    engine_host: str
    engine_port: int
    start_services: bool
    engine_binary_path: str | None
    services_binary_path: str | None
    engine_auto_download: bool

    @property
    def manages_local_engine(self) -> bool:
        return self.engine_spawn and is_local(self.endpoint)


@dataclass(frozen=True)
class ServeSettings:
    """The connection settings given in code. Each one left None falls back to the
    environment."""

    endpoint: str | None = None
    token: str | None = None
    namespace: str | None = None
    pool_name: str | None = None
    version: int | None = None
    start_engine: bool | None = None
    engine_host: str | None = None
    engine_port: int | None = None
    start_services: bool | None = None

    def __post_init__(self) -> None:
        for name in ("endpoint", "token", "namespace", "pool_name", "engine_host"):
            value = getattr(self, name)
            if value is not None and not isinstance(value, str):
                raise TypeError(f"{name} must be a str, not {type(value).__name__}")
        for name in ("start_engine", "start_services"):
            value = getattr(self, name)
            if value is not None and not isinstance(value, bool):
                raise TypeError(f"{name} must be a bool, not {type(value).__name__}")
        if self.version is not None:
            _check_whole("version", self.version, 0, _MAX_U32)
        if self.engine_port is not None:
            _check_whole("engine_port", self.engine_port, 1, 65_535)

    def resolve(self, env: Mapping[str, str] = os.environ) -> ServeConfig:
        """The config to serve with. Raises `ValueError` for invalid or conflicting settings,
        and the `RivetError` `native.endpoint_not_configured` when `NODE_ENV` is `production`
        and nothing names an endpoint."""
        _check_runtime_mode(env)
        endpoint = _first(self.endpoint, env.get("RIVET_ENGINE"), env.get("RIVET_ENDPOINT"))
        token = _first(self.token, env.get("RIVET_TOKEN"))
        namespace = _first(self.namespace, env.get("RIVET_NAMESPACE"))
        parsed = parse_endpoint(endpoint, namespace=namespace, token=token) if endpoint else None
        start_engine = _first(self.start_engine, default=env.get("RIVET_RUN_ENGINE") == "1")
        if start_engine and parsed is not None:
            raise ValueError("cannot specify both start_engine and endpoint")
        engine_host = _first(
            self.engine_host, env.get("RIVET_RUN_ENGINE_HOST"), default=ENGINE_HOST
        )
        engine_port = _first(
            self.engine_port,
            _env_whole(env, "RIVET_RUN_ENGINE_PORT", 1, 65_535),
            default=ENGINE_PORT,
        )
        if parsed is not None and not start_engine:
            url = parsed.url
        elif start_engine or env.get("NODE_ENV") != "production":
            url = engine_endpoint(engine_host, engine_port)
        else:
            raise RivetError(
                "native",
                "endpoint_not_configured",
                "registry endpoint is required for native envoy startup",
            )
        engine_spawn = parsed is None
        services_binary_path = env.get("RIVET_SERVICES_BINARY") or None
        run_services = env.get("RIVET_RUN_SERVICES")
        start_services = _first(
            self.start_services,
            None if run_services is None else run_services == "1",
            # TypeScript starts Services by default with a managed local engine, from the binary
            # its npm package ships. No Python package ships one, so here the default needs it
            # named in RIVET_SERVICES_BINARY.
            default=engine_spawn and services_binary_path is not None,
        )
        token = _first(parsed.token if parsed else None, token)
        if token is None and is_local(url):
            token = DEFAULT
        version, version_source = self._version(env)
        return ServeConfig(
            endpoint=url,
            token=token,
            namespace=_first(parsed.namespace if parsed else None, namespace, default=DEFAULT),
            pool_name=_first(self.pool_name, env.get("RIVET_POOL"), default=DEFAULT),
            version=version,
            version_source=version_source,
            engine_spawn=engine_spawn,
            engine_host=engine_host,
            engine_port=engine_port,
            start_services=start_services,
            engine_binary_path=env.get("RIVET_ENGINE_BINARY_PATH") or None,
            services_binary_path=services_binary_path,
            engine_auto_download=env.get("RIVETKIT_ENGINE_AUTO_DOWNLOAD")
            in ("1", "true", "TRUE", "yes", "YES"),
        )

    def resolve_local(self, pool_name: str, env: Mapping[str, str] = os.environ) -> ServeConfig:
        """The config of a registry that starts or reuses a local engine and joins `pool_name`
        in namespace `default`, whatever the endpoint settings and variables say."""
        local = replace(
            self, endpoint=None, token=None, namespace=None, pool_name=pool_name, start_engine=True
        )
        return local.resolve({k: v for k, v in env.items() if k not in CONNECTION_VARIABLES})

    def _version(
        self, env: Mapping[str, str]
    ) -> tuple[int, Literal["code", "environment", "default"]]:
        if self.version is not None:
            return self.version, "code"
        # The legacy platform deployment still sets the old name.
        name = "RIVET_NODE_VERSION" if "RIVET_NODE_VERSION" in env else "RIVET_ENVOY_VERSION"
        version = _env_whole(env, name, 0, _MAX_U32)
        return (1, "default") if version is None else (version, "environment")


def engine_endpoint(host: str, port: int) -> str:
    """The URL of a local engine bound to `host` and `port`."""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    return f"http://{host}:{port}"


def _check_runtime_mode(env: Mapping[str, str]) -> None:
    mode = env.get("RIVETKIT_RUNTIME_MODE")
    if mode is None or mode in ("envoy", "node"):
        return
    if mode == "serverless":
        raise ValueError("serverless is disabled in this version")
    raise ValueError(f'RIVETKIT_RUNTIME_MODE env var must be "node" or "serverless"; got "{mode}"')


@overload
def _first(*values: _T | None, default: _T) -> _T: ...
@overload
def _first(*values: _T | None) -> _T | None: ...
def _first(*values: _T | None, default: _T | None = None) -> _T | None:
    """The first value that is not None, as TypeScript's `??` picks it."""
    return next((value for value in values if value is not None), default)


def _check_whole(name: str, value: object, low: int, high: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an int, not {type(value).__name__}")
    if not low <= value <= high:
        raise ValueError(f"{name} must be from {low} to {high}, got {value!r}")


def _env_whole(env: Mapping[str, str], name: str, low: int, high: int) -> int | None:
    raw = env.get(name)
    if raw is None:
        return None
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{name} must be a whole number from {low} to {high}, got {raw!r}")
    _check_whole(name, value, low, high)
    return value

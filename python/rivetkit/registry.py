from __future__ import annotations

import asyncio
import functools
import importlib.metadata
import logging
import os
import signal
from collections.abc import Callable

from . import _logging, _native
from ._protocol import MAX_U32, check_whole, milliseconds
from ._runtime import run_actor
from ._serve_config import ServeConfig, ServeSettings
from .actor import Actor, ActorDefinition, ActorOptions, define_actor
from .http import Response


log = logging.getLogger("rivetkit")


class Registry:
    """The actors this process hosts, and where it serves them.

    Each connection setting left None falls back to its environment variable, in the order
    RivetKit for TypeScript reads them: `endpoint` to `RIVET_ENGINE`, then `RIVET_ENDPOINT`;
    `token` to `RIVET_TOKEN`; `namespace` to `RIVET_NAMESPACE`; `pool_name` to `RIVET_POOL`;
    `version` to `RIVET_NODE_VERSION`, then `RIVET_ENVOY_VERSION`; `start_engine` to
    `RIVET_RUN_ENGINE=1`; `engine_host` and `engine_port` to `RIVET_RUN_ENGINE_HOST` and
    `RIVET_RUN_ENGINE_PORT`; `start_services` to `RIVET_RUN_SERVICES`. `serve()` reads the
    environment, so a variable set before it counts.

    `max_incoming_message_size` and `max_outgoing_message_size` cap, in bytes, a message to
    and from every actor of the registry: action arguments, an action's result, a plain HTTP
    body. A larger one fails with the `RivetError` `message.incoming_too_long` or
    `message.outgoing_too_long`.
    """

    def __init__(
        self,
        *,
        endpoint: str | None = None,
        token: str | None = None,
        namespace: str | None = None,
        pool_name: str | None = None,
        version: int | None = None,
        start_engine: bool | None = None,
        engine_host: str | None = None,
        engine_port: int | None = None,
        start_services: bool | None = None,
        max_incoming_message_size: int = 65_536,
        max_outgoing_message_size: int = 1_048_576,
    ) -> None:
        self._settings = ServeSettings(
            endpoint=endpoint,
            token=token,
            namespace=namespace,
            pool_name=pool_name,
            version=version,
            start_engine=start_engine,
            engine_host=engine_host,
            engine_port=engine_port,
            start_services=start_services,
        )
        check_whole("max_incoming_message_size", max_incoming_message_size, 0, MAX_U32)
        check_whole("max_outgoing_message_size", max_outgoing_message_size, 0, MAX_U32)
        self._message_sizes = {
            "max_incoming_message_size": max_incoming_message_size,
            "max_outgoing_message_size": max_outgoing_message_size,
        }
        self._native = _native.Registry()
        self._definitions: dict[str, ActorDefinition] = {}
        self._count_listeners: set[Callable[[int], object]] = set()
        self._last_active_actor_count: int | None = None
        self._serving_loop: asyncio.AbstractEventLoop | None = None

    def register(self, name: str, cls: type[Actor], options: ActorOptions = ActorOptions()) -> None:
        """Hosts actor class `cls` under `name` with `options`. Fails at once if the class or
        the options are invalid."""
        if name in self._definitions:
            raise ValueError(f"actor {name!r} is already registered")
        definition = define_actor(name, cls, options)
        self._native.register(
            name,
            functools.partial(run_actor, definition),
            sleep_timeout_ms=milliseconds(options.sleep_timeout),
            sleep_grace_period_ms=milliseconds(options.sleep_grace_period),
            on_migrate_timeout_ms=milliseconds(options.on_migrate_timeout),
            action_timeout_ms=milliseconds(options.action_timeout),
            on_before_connect_timeout_ms=milliseconds(options.on_before_connect_timeout),
            on_connect_timeout_ms=milliseconds(options.on_connect_timeout),
            max_schedules=options.max_schedules,
            **self._message_sizes,
            can_hibernate_websocket=options.can_hibernate_websocket,
            display_name=options.name,
            icon=options.icon,
            actions=sorted(definition.actions),
        )
        self._definitions[name] = definition

    async def serve(self) -> None:
        """Serves the registered actors on the running event loop until `shutdown()`.

        Raises `ValueError` for invalid or conflicting settings, and the `RivetError`
        `native.endpoint_not_configured` when `NODE_ENV` is `production` and no setting names
        an endpoint. Outside production, a registry with no endpoint starts a local engine, or
        reuses the one on its port."""
        await self._serve(self._settings.resolve())

    async def _serve(self, config: ServeConfig) -> None:
        log.info(
            "starting rivetkit envoy",
            extra={
                "rivetkit_version": _version(),
                "envoy_version": config.version,
                "envoy_version_source": config.version_source,
            },
        )
        if config.version_source == "default" and os.environ.get("NODE_ENV") == "production":
            log.error(
                "node version defaulted because neither Registry(version=...) nor "
                "RIVET_NODE_VERSION is set; actors will not drain automatically across deploys. "
                "See https://rivet.dev/docs/actors/versions",
                extra={"envoy_version": config.version},
            )
        self._serving_loop = asyncio.get_running_loop()
        try:
            await self._native.serve(config, self._deliver_active_actor_count)
        finally:
            self._serving_loop = None

    async def wait_ready(self) -> None:
        """Returns once the registry joined the engine, so the engine routes to its actors.
        Waits while the registry has not started to serve. Raises `RuntimeError` when serving
        ends first, as it does when the engine does not answer within 30 seconds."""
        await self._native.ready()

    def active_actor_count(self) -> int:
        """How many actors this process hosts now: zero while it does not serve."""
        return self._native.active_actor_count()

    def on_active_actor_count_change(self, callback: Callable[[int], object]) -> Callable[[], None]:
        """Calls `callback` with the number of actors this process hosts, and again whenever it
        changes, while the registry serves. Rapid changes may coalesce; the last call, with 0,
        comes before `serve()` returns. Calls run on the event loop that serves, and one that
        raises is logged. A callback added while the registry serves gets the current count
        first. Returns a function that removes the callback."""
        # A wrapper of its own, so a callback added twice is called twice and removed per add.
        listener = functools.partial(callback)
        self._count_listeners.add(listener)
        loop, count = self._serving_loop, self._last_active_actor_count
        if loop is not None and count is not None:
            loop.call_soon_threadsafe(self._call_count_listener, listener, count)
        return functools.partial(self._count_listeners.discard, listener)

    def _deliver_active_actor_count(self, count: int) -> None:
        self._last_active_actor_count = count
        for listener in list(self._count_listeners):
            self._call_count_listener(listener, count)

    def _call_count_listener(self, listener: Callable[[int], object], count: int) -> None:
        if listener not in self._count_listeners:
            return
        try:
            listener(count)
        except Exception:
            log.exception("an active actor count callback raised")

    def shutdown(self) -> None:
        """Stops serving: actors sleep and `serve()` returns."""
        self._native.shutdown()

    def health(self) -> Response:
        """Whether this process serves its actors, for a health check: status 200 while it does
        and 503 otherwise, with a JSON body of `status`, `runtime` and `version`. `status` is
        `ok` once the registry joined the engine and the engine's pings arrive, and otherwise
        `not_started`, `starting`, `engine_ping_stale`, `shutting_down` or `shut_down`. Safe to
        call from any thread."""
        status = self._native.health()
        return Response(
            json={"status": status, "runtime": "rivetkit", "version": _version()},
            status=200 if status == "ok" else 503,
        )

    def prometheus_metrics(self) -> Response:
        """This process's metrics in the Prometheus text format, for a scrape route. Safe to call
        from any thread."""
        content_type, body = _native.prometheus_metrics()
        return Response(body, headers={"content-type": content_type})

    def start(self) -> None:
        """Serves until SIGINT or SIGTERM, then shuts down cleanly. Blocks.

        Unless the program set up logging itself, it first sends the SDK's log records to stderr
        as logfmt lines, at the level of `RIVET_LOG_LEVEL`. Once serving ended, it exports the
        spans still queued, when trace export is on."""
        _logging.configure()
        asyncio.run(self._serve_until_signal())

    async def _serve_until_signal(self) -> None:
        loop = asyncio.get_running_loop()
        signals = (signal.SIGINT, signal.SIGTERM)
        for sig in signals:
            loop.add_signal_handler(sig, self.shutdown)
        try:
            await self.serve()
        finally:
            for sig in signals:
                loop.remove_signal_handler(sig)
            # Trace export is process-wide, so only `start()`, which owns the process, ends it.
            await _native.shutdown_telemetry()


@functools.cache
def _version() -> str:
    return importlib.metadata.version("rivetkit")

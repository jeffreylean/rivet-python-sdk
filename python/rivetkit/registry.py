from __future__ import annotations

import asyncio
import functools
import importlib.metadata
import signal

from . import _logging, _native
from ._protocol import milliseconds
from ._runtime import run_actor
from .actor import Actor, ActorDefinition, ActorOptions, define_actor
from .http import Response


class Registry:
    """The actors this process hosts."""

    def __init__(self) -> None:
        self._native = _native.Registry()
        self._definitions: dict[str, ActorDefinition] = {}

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
            can_hibernate_websocket=options.can_hibernate_websocket,
            display_name=options.name,
            icon=options.icon,
            actions=sorted(definition.actions),
        )
        self._definitions[name] = definition

    async def serve(self) -> None:
        """Serves the registered actors on the running event loop until `shutdown()`."""
        await self._native.serve()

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

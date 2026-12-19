from __future__ import annotations

import asyncio
import functools
import importlib.metadata
import logging
import math
import os
import signal
import sys
from collections.abc import Callable
from datetime import timedelta
from typing import Literal, NoReturn

from . import _logging, _native
from ._protocol import MAX_U32, check_whole, milliseconds, seconds
from ._runtime import run_actor
from ._serve_config import ServeConfig, ServeSettings
from .actor import Actor, ActorDefinition, ActorOptions, define_actor
from .http import Response


log = logging.getLogger("rivetkit")

DEFAULT_SHUTDOWN_GRACE_PERIOD = 30.0
"""The engine's default shutdown budget, for a registry that has not learned its own: a pool
without an eviction delay or period, plus the default actor stop threshold."""
LOCAL_DEV_SHUTDOWN_GRACE_PERIOD = 4.0
"""Core gives local actors three seconds to stop; this leaves time to close the connection
while staying below the five seconds a file watcher waits before it kills the process."""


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
    and from every actor of the registry: action arguments and results, over HTTP or a
    connection, and a connection's events. Core does not cap a plain HTTP body. A larger
    message fails with the `RivetError` `message.incoming_too_long` or
    `message.outgoing_too_long`.

    `sqlite` is where every actor's SQLite database runs: `local`, in this process, which
    keeps the pages it reads in memory, or `remote`, in the engine, which runs each statement
    over the connection.

    `shutdown_grace_period`, at least one second, caps how long `serve()` waits for actors to
    stop once shutdown began. By default it is the engine's shutdown budget, 30 seconds before
    the registry learned it, and 4 seconds after a signal to a host that runs a local engine in
    development.

    `log_level` sets the level of the SDK's log lines: `trace`, `debug`, `info`, `warn`,
    `error`, `fatal` or `silent`. When it is None, `RIVET_LOG_LEVEL` and then `LOG_LEVEL` set
    it. The Rust half's level is that of the process's first registry.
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
        sqlite: Literal["local", "remote"] = "local",
        shutdown_grace_period: float | timedelta | None = None,
        log_level: str | None = None,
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
        if sqlite not in ("local", "remote"):
            raise ValueError(f"sqlite must be 'local' or 'remote', got {sqlite!r}")
        self._remote_sqlite = sqlite == "remote"
        if shutdown_grace_period is not None:
            shutdown_grace_period = seconds(shutdown_grace_period)
        if shutdown_grace_period is not None and not (
            isinstance(shutdown_grace_period, (int, float))
            and not isinstance(shutdown_grace_period, bool)
            and math.isfinite(shutdown_grace_period)
            and shutdown_grace_period >= 1
        ):
            raise ValueError(
                "shutdown_grace_period must be a finite number of seconds, at least 1, or a "
                f"timedelta, got {shutdown_grace_period!r}"
            )
        self._shutdown_grace_period = shutdown_grace_period
        if log_level is not None and log_level not in _logging.LEVELS:
            raise ValueError(
                f"log_level must be one of {', '.join(_logging.LEVELS)}, got {log_level!r}"
            )
        self._log_level = log_level
        self._native = _native.Registry(log_level)
        self._definitions: dict[str, ActorDefinition] = {}
        self._served = False
        """Set once `serve()` began. A registry serves once: serving consumes core's registry."""
        self._stopping = False
        """Set by `shutdown()`. It never goes back, because a registry serves once."""
        self._shutdown_signal: int | None = None
        self._count_listeners: set[Callable[[int], object]] = set()
        self._last_active_actor_count: int | None = None
        self._serving_loop: asyncio.AbstractEventLoop | None = None

    def register(self, name: str, cls: type[Actor], options: ActorOptions = ActorOptions()) -> None:
        """Hosts actor class `cls` under `name` with `options`. Fails at once if the class or
        the options are invalid, or if an inspector tab's source is no directory."""
        if name in self._definitions:
            raise ValueError(f"actor {name!r} is already registered")
        definition = define_actor(name, cls, options)
        profiling = options.sqlite_profiling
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
            remote_sqlite=self._remote_sqlite,
            sqlite_profiling=None if profiling is None else profiling._native(),
            trace_sample_rate=options.trace_sample_rate,
            action_trace_sample_rates=dict(options.action_trace_sample_rates),
            inspector_tabs=[
                (tab.id, tab.label, tab.icon, tab._root()) for tab in options.inspector_tabs
            ],
            hidden_inspector_tabs=sorted(options.hidden_inspector_tabs),
        )
        self._definitions[name] = definition

    async def serve(self) -> None:
        """Serves the registered actors on the running event loop until `shutdown()`. Then
        actors sleep, and `serve()` returns once they stopped, or once the shutdown grace
        period ended. Cancelling the task that runs `serve()` shuts down the same way before
        the cancellation goes on. A registry serves once.

        Raises how serving failed when it ends before `serve()` returns; a failure after the
        cancellation or the grace period is logged instead. Raises `RuntimeError` when the
        registry served before, `ValueError` for invalid or conflicting settings, and the
        `RivetError` `native.endpoint_not_configured` when `NODE_ENV` is `production` and no
        setting names an endpoint. Outside production, a registry with no endpoint starts a
        local engine, or reuses the one on its port."""
        await self._serve(self._settings.resolve())

    async def _serve(self, config: ServeConfig) -> None:
        if self._served:
            raise RuntimeError("a Registry serves once; make a new Registry to serve again")
        self._served = True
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
        serving = asyncio.ensure_future(
            self._native.serve(config, self._deliver_active_actor_count)
        )
        stopping = asyncio.ensure_future(self._native.shutdown_requested())
        # Whether serving ended while `serve()` waited, so `serve()` raises how it failed.
        ended = False
        try:
            try:
                await asyncio.wait([serving, stopping], return_when=asyncio.FIRST_COMPLETED)
            except asyncio.CancelledError:
                self.shutdown()
                await self._drain(serving, config)
                raise
            if not serving.done():
                await self._drain(serving, config)
            ended = serving.done()
        finally:
            stopping.cancel()
            self._serving_loop = None
            if not ended:
                # Cancelled, or past the grace period: a failure is logged once serving ends,
                # now if it did, while the loop still runs.
                if serving.done():
                    _log_failure(serving)
                else:
                    serving.add_done_callback(_log_failure)
        if ended:
            serving.result()

    async def _drain(self, serving: asyncio.Future[None], config: ServeConfig) -> None:
        """Waits for `serving` to end, at most for the shutdown grace period."""
        grace_period = await self._grace_period(config)
        done, _ = await asyncio.wait([serving], timeout=grace_period)
        if not done:
            log.warning(
                "actors did not stop within the shutdown grace period; serve() returns without "
                "them",
                extra={"grace_period": grace_period},
            )

    async def _grace_period(self, config: ServeConfig) -> float:
        if self._shutdown_grace_period is not None:
            return self._shutdown_grace_period
        if (
            self._shutdown_signal is not None
            and os.environ.get("NODE_ENV") != "production"
            and config.manages_local_engine
        ):
            return LOCAL_DEV_SHUTDOWN_GRACE_PERIOD
        budget = await self._native.shutdown_budget()
        return DEFAULT_SHUTDOWN_GRACE_PERIOD if budget is None else budget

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
        """Stops serving: actors sleep and `serve()` returns once they stopped, or once the
        shutdown grace period ended."""
        self._stopping = True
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
        """Serves until SIGINT or SIGTERM, then shuts down cleanly, and ends the process with
        that signal: its exit status is 130 after SIGINT and 143 after SIGTERM. A second signal
        ends it at once. Blocks.

        Unless the program set up logging itself, it first sends the SDK's log records to stderr
        as logfmt lines, at the registry's `log_level`. Once serving ended, it exports the spans
        still queued, when trace export is on."""
        _logging.configure(self._log_level)
        signum = asyncio.run(self._serve_until_signal())
        if signum is not None:
            _end_with_signal(signum, at_once=False)

    async def _serve_until_signal(self) -> int | None:
        """Serves until a signal ended serving, and returns that signal."""
        loop = asyncio.get_running_loop()
        signals = (signal.SIGINT, signal.SIGTERM)
        for sig in signals:
            loop.add_signal_handler(sig, self._on_signal, sig)
        try:
            await self.serve()
        finally:
            for sig in signals:
                loop.remove_signal_handler(sig)
            # Trace export is process-wide, so only `start()`, which owns the process, ends it.
            await shutdown_telemetry()
        return self._shutdown_signal

    def _on_signal(self, signum: int) -> None:
        if self._stopping:
            # A second signal, or one after `shutdown()`: stop waiting for actors.
            _end_with_signal(signum, at_once=True)
        self._shutdown_signal = signum
        self.shutdown()


def _log_failure(serving: asyncio.Future[None]) -> None:
    if not serving.cancelled() and (error := serving.exception()) is not None:
        log.error("serving failed after serve() stopped waiting for it", exc_info=error)


async def shutdown_telemetry() -> None:
    """Exports the spans still queued and stops trace export for the rest of the process. Waits
    at most 5 seconds for the collector. `Registry.start()` calls it once serving ended; a
    program that awaits `Registry.serve()` itself calls it after its last `serve()` returns.
    Does nothing when trace export is off or already stopped."""
    await _native.shutdown_telemetry()


def _end_with_signal(signum: int, *, at_once: bool) -> NoReturn:
    """Ends the process as `signum` would have ended it without a handler, so a supervisor sees
    a signal and the shell an exit status of 128 plus its number. As PID 1, where the kernel
    drops a signal the process does not handle, exits with that status instead: at once, or
    through `SystemExit`, which runs `atexit` hooks."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.flush()
        except Exception:  # noqa: S110 - a closed or broken stream must not keep the process up
            pass
    if os.getpid() == 1:
        if at_once:
            os._exit(128 + signum)
        sys.exit(128 + signum)
    signal.signal(signum, signal.SIG_DFL)
    signal.raise_signal(signum)
    os._exit(128 + signum)


@functools.cache
def _version() -> str:
    return importlib.metadata.version("rivetkit")

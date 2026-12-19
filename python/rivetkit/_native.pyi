"""Type stub for the native half. The other native classes are described by `_protocol`."""

from collections.abc import Awaitable, Callable
from typing import Any

from ._protocol import ActorStart
from ._serve_config import ServeConfig

class Registry:
    def __init__(self, log_level: str | None = None) -> None: ...
    def register(
        self,
        name: str,
        entry: Callable[[ActorStart], Awaitable[None]],
        *,
        sleep_timeout_ms: int | None = None,
        sleep_grace_period_ms: int | None = None,
        on_migrate_timeout_ms: int | None = None,
        action_timeout_ms: int | None = None,
        on_before_connect_timeout_ms: int | None = None,
        on_connect_timeout_ms: int | None = None,
        max_schedules: int | None = None,
        max_incoming_message_size: int | None = None,
        max_outgoing_message_size: int | None = None,
        can_hibernate_websocket: bool = False,
        display_name: str | None = None,
        icon: str | None = None,
        actions: list[str] = ...,
        remote_sqlite: bool = False,
        sqlite_profiling: dict[str, Any] | None = None,
        trace_sample_rate: float | None = None,
        action_trace_sample_rates: dict[str, float] = ...,
        inspector_tabs: list[tuple[str, str, str | None, str]] = ...,
        hidden_inspector_tabs: list[str] = ...,
    ) -> None:
        """Raises `ValueError` when core refuses the settings, as when duration buckets differ
        from those an earlier actor of the process set. `inspector_tabs` holds `(id, label,
        icon, directory)`."""
        ...
    def serve(
        self, config: ServeConfig, on_active_actor_count: Callable[[int], object]
    ) -> Awaitable[None]:
        """Serves until `shutdown()`. Calls `on_active_actor_count` on the serving loop with
        the count of active actors and every change; the last call, with zero, comes before
        the awaitable resolves."""
        ...
    def active_actor_count(self) -> int: ...
    def shutdown(self) -> None: ...
    def shutdown_requested(self) -> Awaitable[None]:
        """Resolves once `shutdown()` was called."""
        ...
    def shutdown_budget(self) -> Awaitable[float | None]:
        """The engine's shutdown budget in seconds, or None before the envoy knows it."""
        ...
    def health(self) -> str:
        """`not_started`, `starting`, `ok`, `engine_ping_stale`, `shutting_down` or
        `shut_down`."""
        ...
    def ready(self) -> Awaitable[None]:
        """Resolves once `serve()` joined the engine. Raises `RuntimeError` when serving ends
        first."""
        ...

def prometheus_metrics() -> tuple[str, bytes]:
    """`(content_type, body)` of the process-wide metrics in the Prometheus text format."""
    ...

def shutdown_telemetry() -> Awaitable[None]:
    """Exports the spans still queued and stops trace export for the rest of the process."""
    ...

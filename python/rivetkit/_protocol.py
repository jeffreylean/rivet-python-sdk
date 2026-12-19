"""The shapes of the native half, as the runtime sees them.

`rivetkit._runtime` reaches `rivetkit._native` only through these Protocols, so tests drive
it with fakes and no engine.
"""

from __future__ import annotations

import math
from datetime import timedelta
from typing import Any, Awaitable, Callable, Literal, Protocol, Union, overload


ExecuteOutput = tuple[list[str], list[list[Any]], int, Union[int, None]]
"""`(columns, rows, changes, last_insert_row_id)` of one statement."""


class Transaction(Protocol):
    def execute(self, sql: str, params: list[Any]) -> Awaitable[ExecuteOutput]: ...
    def exec(self, sql: str) -> Awaitable[None]: ...
    def commit(self) -> Awaitable[None]: ...
    def rollback(self) -> Awaitable[None]: ...


class Database(Protocol):
    def execute(self, sql: str, params: list[Any]) -> Awaitable[ExecuteOutput]: ...
    def exec(self, sql: str) -> Awaitable[None]:
        """Runs every statement of `sql`, with no parameters."""
        ...

    def begin(self, name: str | None, timeout_ms: int | None) -> Awaitable[Transaction]: ...
    def metrics(self) -> dict[str, int] | None:
        """The local SQLite engine's counters, by `SqliteNativeMetrics` field name. None with
        remote SQLite, or once the database closed."""
        ...


class Conn(Protocol):
    @property
    def id(self) -> str: ...
    @property
    def hibernatable(self) -> bool: ...
    @property
    def params(self) -> bytes:
        """CBOR; null when the client sent no params."""
        ...

    def send(self, name: str, args: bytes) -> None:
        """Sends event `name` with CBOR `args`, whether or not the connection subscribed."""
        ...

    def disconnect(self, reason: str | None) -> Awaitable[None]: ...


class ScheduledEventInfo(Protocol):
    @property
    def id(self) -> str: ...
    @property
    def action(self) -> str: ...
    @property
    def args(self) -> bytes:
        """CBOR."""
        ...

    @property
    def run_at(self) -> int:
        """Unix milliseconds."""
        ...


class ScheduledFireInfo(Protocol):
    @property
    def kind(self) -> Literal["at", "cron", "every"]: ...
    @property
    def id(self) -> str: ...
    @property
    def name(self) -> str | None:
        """The recurring job's name; None for a one-shot schedule."""
        ...

    @property
    def scheduled_at(self) -> int:
        """Unix milliseconds."""
        ...

    @property
    def fired_at(self) -> int:
        """Unix milliseconds."""
        ...


class Schedule(Protocol):
    """Core's one-shot schedules. Times are Unix milliseconds and `args` is CBOR."""

    def after(self, delay_ms: int, action: str, args: bytes) -> Awaitable[str]:
        """Schedules `action` `delay_ms` from now by core's clock; resolves to its ID."""
        ...

    def at(self, timestamp_ms: int, action: str, args: bytes) -> Awaitable[str]: ...
    def cancel(self, id: str) -> Awaitable[bool]: ...
    def get(self, id: str) -> Awaitable[ScheduledEventInfo | None]: ...
    def list(self) -> Awaitable[list[ScheduledEventInfo]]: ...


class CronJobInfo(Protocol):
    @property
    def name(self) -> str: ...
    @property
    def kind(self) -> Literal["cron", "every"]: ...
    @property
    def action(self) -> str: ...
    @property
    def args(self) -> bytes:
        """CBOR."""
        ...

    @property
    def next_run_at(self) -> int:
        """Unix milliseconds, as are the other times."""
        ...

    @property
    def last_run_at(self) -> int | None: ...
    @property
    def expression(self) -> str | None: ...
    @property
    def timezone(self) -> str | None: ...
    @property
    def interval_ms(self) -> int | None: ...
    @property
    def max_history(self) -> int: ...


CronFireError = tuple[str, str, str, Union[str, None]]
"""`(group, code, message, metadata)` of a failed run, with the metadata as JSON."""


class CronFire(Protocol):
    @property
    def action(self) -> str: ...
    @property
    def scheduled_at(self) -> int:
        """Unix milliseconds, as are the other times."""
        ...

    @property
    def fired_at(self) -> int: ...
    @property
    def finished_at(self) -> int | None: ...
    @property
    def result(self) -> Literal["running", "ok", "error", "skipped"]: ...
    @property
    def error(self) -> CronFireError | None: ...


class Cron(Protocol):
    """Core's recurring jobs, by name. Times are milliseconds and `args` is CBOR. A None
    `timezone`, `max_history` or `limit` keeps core's default."""

    def set(
        self,
        name: str,
        expression: str,
        timezone: str | None,
        action: str,
        args: bytes,
        max_history: int | None,
    ) -> Awaitable[None]: ...
    def every(
        self, name: str, interval_ms: int, action: str, args: bytes, max_history: int | None
    ) -> Awaitable[None]: ...
    def get(self, name: str) -> Awaitable[CronJobInfo | None]: ...
    def delete(self, name: str) -> Awaitable[bool]: ...
    def history(self, name: str, limit: int | None) -> Awaitable[list[CronFire]]:
        """Newest first."""
        ...

    def list(self) -> Awaitable[list[CronJobInfo]]: ...


class Abortable(Protocol):
    """Work that can be told to stop: the actor, or one HTTP request."""

    @property
    def aborted(self) -> bool: ...
    def wait_aborted(self) -> Awaitable[None]:
        """Resolves once `aborted` becomes true, at once if it already is."""
        ...


ForkLink = tuple[str, tuple[str, ...], int]
"""`(actor_id, key, forked_at)` of one fork: the source actor and when the fork was made, in Unix
milliseconds."""

ForkStart = tuple[ForkLink, Union[bytes, None]]
"""`(link, input)` of the fork whose hook runs in a start, with the CBOR-encoded fork input."""


SpanContext = tuple[str, str, int, Union[str, None]]
"""`(trace_id, span_id, trace_flags, tracestate)` of a span, as W3C trace context carries it: the
IDs in lowercase hex."""

TraceContext = tuple[Union[str, None], Union[SpanContext, None]]
"""`(ray_id, span)` of a running invocation: the ray ID it carries, if any, and its span while
tracing records one."""


StartupHook = Literal["on_migrate", "on_create", "on_fork", "on_wake"]
"""The hooks of a start that core times with `ActorContext.time_runtime_callback`."""


class OutboundCall(Protocol):
    """The span of one call from an invocation out to another actor, open until `finish`."""

    @property
    def span(self) -> SpanContext | None:
        """The call's span, for the callee to parent to; None when the call is not sampled."""
        ...

    def finish(self, error: BaseException | None) -> None:
        """Records how the call ended: `error` is what it failed with, or None."""
        ...


class WorkRegion(Protocol):
    def release(self) -> None:
        """Ends the work. Later calls do nothing."""
        ...


class ActorContext(Protocol):
    """A handle of a running actor: the actor's own, or one core bound to an invocation of it,
    an action or a plain request, through which the invocation's work belongs to it in
    traces."""

    @property
    def actor_id(self) -> str: ...
    @property
    def name(self) -> str: ...
    @property
    def key(self) -> tuple[str, ...]: ...
    @property
    def namespace(self) -> str: ...
    @property
    def region(self) -> str: ...
    @property
    def fork_chain(self) -> list[ForkLink]:
        """The forks behind the actor, oldest first; empty when it was never forked."""
        ...

    @property
    def sql(self) -> Database: ...
    @property
    def schedule(self) -> Schedule: ...
    @property
    def cron(self) -> Cron: ...
    @property
    def aborted(self) -> bool: ...
    @property
    def client_endpoint(self) -> str | None:
        """Where the registry reaches the engine, for `ctx.client()`. None until configured."""
        ...

    @property
    def client_token(self) -> str | None: ...
    @property
    def client_namespace(self) -> str | None: ...
    @property
    def client_pool_name(self) -> str | None: ...
    def mark_initialized(self) -> Awaitable[None]:
        """Records that the actor has initialized and writes it at once, so the next start is
        not new."""
        ...

    def run_migration(self, migration: Awaitable[None]) -> Awaitable[None]:
        """Runs `migration` as a task until it ends or the engine stops the start, which cancels
        it and raises `actor/stopping`."""
        ...

    def time_runtime_callback(self, hook: StartupHook, work: Awaitable[Any]) -> Awaitable[Any]:
        """Runs `work`, the awaitable of startup hook `hook`, as a task, and core records how
        long it ran under the name the Node binding gives the hook, such as `onWake`."""
        ...

    def run_destroy_after_migration_abort(
        self, on_destroy: Callable[[], Awaitable[Any]]
    ) -> Awaitable[None]:
        """Runs what `on_destroy()` returns when the engine destroyed the actor during
        `run_migration`, within the sleep grace period; does nothing otherwise."""
        ...

    def sleep(self) -> None: ...
    def destroy(self) -> None: ...
    def stop_with_error(self, message: str) -> None: ...
    def conns(self) -> list[Conn]:
        """The open connections, read from core's list on each call."""
        ...

    def broadcast(self, name: str, args: bytes) -> None:
        """Sends event `name` with CBOR `args` to every connection subscribed to it."""
        ...

    def wait_shutdown_deadline(self) -> Awaitable[None]:
        """Resolves when core's shutdown deadline passes; a cleanup hook still running must stop."""
        ...

    def wait_aborted(self) -> Awaitable[None]:
        """Resolves once the actor started to shut down, when `aborted` becomes true."""
        ...

    def begin_work(self, kind: Literal["keep_awake", "wait_until", "websocket"]) -> WorkRegion:
        """Core counts the work until the region is released: shutdown waits for it, and
        `keep_awake` and `websocket` work also keep the actor from going to sleep."""
        ...

    def same_actor(self, other: ActorContext) -> bool:
        """True when `other` is a handle of the same start of the same actor."""
        ...

    def invocation_trace_context(self) -> TraceContext | None:
        """The trace context of the invocation this handle serves, while it runs. None for the
        actor's own handle."""
        ...

    def start_call_span(self, actor_name: str, action_name: str) -> OutboundCall | None:
        """Opens the span of one call from the invocation this handle serves to another actor.
        None for the actor's own handle, and when tracing records nothing."""
        ...


def seconds(value: float | timedelta) -> float:
    """A duration the user gave, as a number of seconds or a `timedelta`, in seconds."""
    return value.total_seconds() if isinstance(value, timedelta) else value


MAX_U32 = 2**32 - 1
"""The largest count core takes: it takes each count, and each duration in milliseconds, as a
u32."""


def check_whole(name: str, value: object, low: int, high: int) -> None:
    """Raises unless `value` is an int from `low` to `high`; a bool is no int here."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an int, not {type(value).__name__}")
    if not low <= value <= high:
        raise ValueError(f"{name} must be from {low} to {high}, got {value!r}")


def check_duration(name: str, value: object, *, zero: bool = False) -> None:
    """Raises unless `value` is a number of seconds or a `timedelta`: finite, greater than zero,
    or at least zero with `zero`, and at most core's u32 of milliseconds. A bool is no number
    here."""
    if isinstance(value, bool) or not isinstance(value, (int, float, timedelta)):
        raise TypeError(
            f"{name} must be a number of seconds or a timedelta, not {type(value).__name__}"
        )
    secs = seconds(value)
    if not (
        math.isfinite(secs) and (secs >= 0 if zero else secs > 0) and milliseconds(secs) <= MAX_U32
    ):
        least = "at least" if zero else "greater than"
        raise ValueError(
            f"{name} must be finite, {least} zero and at most {MAX_U32} ms, got {value!r}"
        )


def check_rate(name: str, value: object) -> None:
    """Raises unless `value` is a number from 0 to 1; a bool is no number here."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} must be a number from 0 to 1, not {type(value).__name__}")
    if not 0 <= value <= 1:
        raise ValueError(f"{name} must be from 0 to 1, got {value!r}")


@overload
def milliseconds(value: float | timedelta) -> int: ...
@overload
def milliseconds(value: None) -> None: ...
@overload
def milliseconds(value: float | timedelta | None) -> int | None: ...
def milliseconds(value: float | timedelta | None) -> int | None:
    """A duration, or a Unix time in seconds, in whole milliseconds, as the native half takes
    it; None stays None, which keeps core's default. Rounds up, so a duration greater than zero
    stays greater than zero."""
    return None if value is None else math.ceil(seconds(value) * 1000)


@overload
def from_milliseconds(milliseconds: int) -> float: ...
@overload
def from_milliseconds(milliseconds: None) -> None: ...
@overload
def from_milliseconds(milliseconds: int | None) -> float | None: ...
def from_milliseconds(milliseconds: int | None) -> float | None:
    """The inverse of `milliseconds`, for a duration or a Unix time the native half returns."""
    return None if milliseconds is None else milliseconds / 1000


class ActionEvent(Protocol):
    """A client or a schedule called an action. Use `reply` or `fail` once."""

    @property
    def kind(self) -> Literal["action"]: ...
    @property
    def ctx(self) -> ActorContext:
        """The actor's handle bound to the action's invocation."""
        ...

    @property
    def name(self) -> str: ...
    @property
    def args(self) -> bytes: ...
    @property
    def conn(self) -> Conn | None:
        """The calling connection, or None when the call came with none."""
        ...

    @property
    def scheduled_fire(self) -> ScheduledFireInfo | None:
        """The schedule that sent the action, or None for a client's call."""
        ...

    def reply(self, output: bytes) -> None: ...
    def fail(self, exc: BaseException) -> None: ...


class CleanupEvent(Protocol):
    """The actor is going to sleep or being destroyed. Use `done` or `fail` once."""

    @property
    def kind(self) -> Literal["cleanup"]: ...
    @property
    def reason(self) -> Literal["sleep", "destroy"]: ...
    def done(self) -> None: ...
    def fail(self, exc: BaseException) -> None: ...


RequestHead = tuple[str, str, dict[str, str]]
"""The method, the path and query, and the headers of the request that opened a connection."""


class BeforeConnectEvent(Protocol):
    """A client wants to connect; `fail` rejects it. Use `done` or `fail` once."""

    @property
    def kind(self) -> Literal["before_connect"]: ...
    @property
    def params(self) -> bytes:
        """CBOR; null when the client sent no params."""
        ...

    @property
    def request(self) -> RequestHead | None:
        """None for a connection that came without a request."""
        ...

    def done(self) -> None: ...
    def fail(self, exc: BaseException) -> None: ...


class ConnectEvent(Protocol):
    """A connection is in core's list; `fail` rejects it. Use `done` or `fail` once."""

    @property
    def kind(self) -> Literal["connect"]: ...
    @property
    def conn(self) -> Conn: ...
    @property
    def request(self) -> RequestHead | None:
        """None for a connection that came without a request."""
        ...

    def done(self) -> None: ...
    def fail(self, exc: BaseException) -> None: ...


class DisconnectEvent(Protocol):
    """A connection closed, or core closes it at shutdown. Core keeps the actor awake, and
    shutdown waits, until `done`."""

    @property
    def kind(self) -> Literal["disconnect"]: ...
    @property
    def conn(self) -> Conn: ...
    @property
    def at_shutdown(self) -> bool:
        """Core closed the connection because the actor is going to sleep or being destroyed."""
        ...

    @property
    def reason(self) -> str | None:
        """Core's close reason, such as `actor.destroyed`, or None."""
        ...

    def close(self) -> Awaitable[None]:
        """Closes the transport with `reason` when core closes the connection at shutdown; does
        nothing for one that closed by itself."""
        ...

    def done(self) -> None: ...


class ResponseWriter(Protocol):
    """The body of a streamed response."""

    def write(self, chunk: bytes) -> Awaitable[bool]:
        """Sends `chunk`, waiting while the client is behind. Resolves to False once the client
        left, and then sends nothing."""
        ...

    def end(self) -> Awaitable[None]:
        """Ends the body. Does nothing once the client left."""
        ...

    def error(self, message: str) -> Awaitable[None]:
        """Fails the body with `message`. Does nothing once the client left."""
        ...

    def wait_closed(self) -> Awaitable[None]:
        """Resolves once the client left."""
        ...


class RequestEvent(Protocol):
    """A plain HTTP request. `aborted` becomes true when the client went away, when the actor
    starts to shut down, and when the request is finished. Answer with `reply` or
    `reply_stream` once; `fail` fails it unless it was answered."""

    @property
    def kind(self) -> Literal["request"]: ...
    @property
    def ctx(self) -> ActorContext:
        """The actor's handle bound to the request's invocation."""
        ...

    @property
    def method(self) -> str: ...
    @property
    def url(self) -> str:
        """The path after `/request` and the query, as core passes them."""
        ...

    @property
    def headers(self) -> dict[str, str]:
        """Lowercase names, one value each."""
        ...

    def read_body(self) -> Awaitable[bytes | None]:
        """The next chunk of the body as the client sends it, or None once it ended. Raises
        `ClientDisconnect` when the body ends early, and `RuntimeError` after `close_body`."""
        ...

    def close_body(self) -> None:
        """Ends the upload, so the client stops sending what was not read."""
        ...

    @property
    def aborted(self) -> bool: ...
    def wait_aborted(self) -> Awaitable[None]: ...
    def connect(self, params: bytes) -> Awaitable[Conn]:
        """Opens a connection for the request with CBOR `params`: `on_before_connect` and then
        `on_connect` run on their own events before it resolves. Raises the error a hook
        refused with."""
        ...

    def reply(self, status: int, headers: dict[str, str], body: bytes) -> None: ...
    def reply_stream(self, status: int, headers: dict[str, str]) -> ResponseWriter:
        """Answers with the status and headers now; the body follows through the writer."""
        ...

    def fail(self, exc: BaseException) -> None: ...


class WebSocket(Protocol):
    """A plain WebSocket. Its messages and its close wait in a channel of its own."""

    def recv(self) -> Awaitable[str | bytes | tuple[int, str]]:
        """The next message, or `(code, reason)` once the socket closed: the first close, by
        either side, again on every later call."""
        ...

    def send_text(self, text: str) -> tuple[int, str] | None:
        """Sends `text`. Once the socket closed, sends nothing and returns the first close, as
        does `send_binary`."""
        ...

    def send_binary(self, data: bytes) -> tuple[int, str] | None: ...
    def close(self, code: int, reason: str) -> Awaitable[None]:
        """Closes the socket and ends `recv`, even when no close comes back. Does nothing once
        the socket closed."""
        ...


class WebSocketEvent(Protocol):
    """A plain WebSocket for `on_websocket`, opened by a client or reopened after sleep. Use
    `done` or `fail` once; core closes the socket with 1011 on `fail`."""

    @property
    def kind(self) -> Literal["websocket"]: ...
    @property
    def conn(self) -> Conn: ...
    @property
    def method(self) -> str: ...
    @property
    def url(self) -> str:
        """The gateway path, which starts with `/websocket`, and the query."""
        ...

    @property
    def headers(self) -> dict[str, str]: ...
    @property
    def socket(self) -> WebSocket: ...
    def done(self) -> None: ...
    def fail(self, exc: BaseException) -> None: ...


class SubscribeEvent(Protocol):
    """A connection asks for event `event_name`; `fail` refuses. Use `done` or `fail` once."""

    @property
    def kind(self) -> Literal["subscribe"]: ...
    @property
    def conn(self) -> Conn: ...
    @property
    def event_name(self) -> str: ...
    def done(self) -> None: ...
    def fail(self, exc: BaseException) -> None: ...


Event = Union[
    ActionEvent,
    CleanupEvent,
    BeforeConnectEvent,
    ConnectEvent,
    DisconnectEvent,
    SubscribeEvent,
    RequestEvent,
    WebSocketEvent,
]


class ActorEvents(Protocol):
    def recv(self) -> Awaitable[Event | None]:
        """The next event, or None once core closed the channel."""
        ...


class ActorStart(Protocol):
    @property
    def ctx(self) -> ActorContext: ...
    @property
    def input(self) -> bytes | None: ...
    @property
    def is_new(self) -> bool: ...
    @property
    def events(self) -> ActorEvents: ...
    @property
    def hibernated(self) -> list[str]:
        """The ids of the connections whose WebSockets stayed open while the actor slept."""
        ...

    @property
    def fork(self) -> ForkStart | None:
        """The fork whose hook runs in this start: at the first start of a fork that has not run
        the hook. None otherwise."""
        ...

    def ready(self) -> None: ...
    def fail(self, exc: BaseException) -> None: ...

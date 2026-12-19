"""Fakes of the native half, built on the Protocols in `rivetkit._protocol`, and `serve`, which
runs one actor start over them."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import itertools
import math
import sqlite3
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Literal

from rivetkit import ActorOptions, ClientDisconnect, RivetError, _codec
from rivetkit._runtime import run_actor
from rivetkit.actor import define_actor
from rivetkit.context import ActorContext


class Once:
    """Records the one outcome of a reply; a second use raises, as the native reply does."""

    def __init__(self) -> None:
        self.outcome: tuple[str, Any] | None = None
        self.settled = asyncio.Event()

    def settle(self, kind: str, value: Any = None) -> None:
        if self.outcome is not None:
            raise RuntimeError("this reply was already sent")
        self.outcome = (kind, value)
        self.settled.set()

    async def answered(self) -> None:
        """Waits for the outcome. A runtime that never answers fails the test instead of
        hanging it."""
        await asyncio.wait_for(self.settled.wait(), 5)


class FakeConn:
    """One connection. `sent` records each event sent to it as `(name, decoded args)`, and
    `disconnects` the reason of each `disconnect` call. With `start`, `disconnect` also removes
    the connection from core's list and sends its disconnect event, as core does, unless it was
    removed already."""

    def __init__(
        self, id: str = "conn-1", params: Any = None, *, start: Any = None, hibernatable=False
    ) -> None:
        self.id = id
        self.params = _codec.encode(params)
        self.hibernatable = hibernatable
        self.sent: list[tuple[str, Any]] = []
        self.disconnects: list[str | None] = []
        self.start = start

    def send(self, name: str, args: bytes) -> None:
        self.sent.append((name, _codec.decode(args)))

    async def disconnect(self, reason: str | None) -> None:
        self.disconnects.append(reason)
        if self.start is not None and self.start.ctx.connections.pop(self.id, None) is not None:
            self.start.events.push(FakeDisconnectEvent(self))


@dataclass(frozen=True)
class FakeFireInfo:
    """The native fire info: times in Unix milliseconds."""

    kind: Literal["at", "cron", "every"]
    id: str
    name: str | None
    scheduled_at: int
    fired_at: int


class FakeActionEvent(Once):
    kind = "action"

    def __init__(
        self,
        name: str,
        *args: Any,
        raw_args: bytes | None = None,
        conn: FakeConn | None = None,
        scheduled_fire: FakeFireInfo | None = None,
        ctx: FakeContext | None = None,
    ) -> None:
        super().__init__()
        self.name = name
        self.args = _codec.encode_args(args) if raw_args is None else raw_args
        self.conn = conn
        self.scheduled_fire = scheduled_fire
        self.ctx = ctx
        """The handle core bound to the action's invocation; None leaves the actor's own."""

    def reply(self, output: bytes) -> None:
        self.settle("reply", output)

    def fail(self, exc: BaseException) -> None:
        self.settle("fail", exc)

    async def result(self) -> Any:
        """The decoded output, or the exception the action failed with, raised."""
        await self.answered()
        assert self.outcome is not None
        kind, value = self.outcome
        if kind == "fail":
            raise value
        return _codec.decode(value)


class FakeHookEvent(Once):
    """An event answered with `done` or `fail`."""

    def done(self) -> None:
        self.settle("done")

    def fail(self, exc: BaseException) -> None:
        self.settle("fail", exc)


class FakeCleanupEvent(FakeHookEvent):
    kind = "cleanup"

    def __init__(self, reason: Literal["sleep", "destroy"] = "sleep") -> None:
        super().__init__()
        self.reason = reason


CONNECT_REQUEST = ("GET", "/connect?room=1", {"x-test": "yes"})
"""A native connect request: method, path and query, headers."""


class FakeBeforeConnectEvent(FakeHookEvent):
    kind = "before_connect"

    def __init__(
        self,
        params: Any = None,
        *,
        raw_params: bytes | None = None,
        request: tuple[str, str, dict[str, str]] | None = CONNECT_REQUEST,
    ) -> None:
        super().__init__()
        self.params = _codec.encode(params) if raw_params is None else raw_params
        self.request = request


class FakeConnectEvent(FakeHookEvent):
    kind = "connect"

    def __init__(
        self,
        conn: FakeConn,
        *,
        request: tuple[str, str, dict[str, str]] | None = CONNECT_REQUEST,
    ) -> None:
        super().__init__()
        self.conn = conn
        self.request = request


class FakeSubscribeEvent(FakeHookEvent):
    kind = "subscribe"

    def __init__(self, conn: FakeConn, event_name: str) -> None:
        super().__init__()
        self.conn = conn
        self.event_name = event_name


class FakeDisconnectEvent(Once):
    """`log` records `"close"` when the runtime closes the transport at shutdown, and
    `close_error` is what that close raises."""

    kind = "disconnect"

    def __init__(
        self,
        conn: FakeConn,
        *,
        at_shutdown: bool = False,
        reason: str | None = None,
        log: list[Any] | None = None,
        close_error: Exception | None = None,
    ) -> None:
        super().__init__()
        self.conn = conn
        self.at_shutdown = at_shutdown
        self.reason = reason
        self.log = [] if log is None else log
        self.close_error = close_error

    async def close(self) -> None:
        if self.at_shutdown:
            if self.close_error is not None:
                raise self.close_error
            self.log.append("close")

    def done(self) -> None:
        self.settle("done")


class FakeWriter:
    """The body of a streamed response. `chunks` records what was written and `ending` how it
    ended: `("end",)` or `("error", message)`. Setting `left` is the client leaving."""

    def __init__(self) -> None:
        self.chunks: list[bytes] = []
        self.ending: tuple[str, ...] | None = None
        self.ended = asyncio.Event()
        self.left = asyncio.Event()

    async def write(self, chunk: bytes) -> bool:
        if self.left.is_set():
            return False
        self.chunks.append(chunk)
        return True

    async def end(self) -> None:
        self._finish("end")

    async def error(self, message: str) -> None:
        self._finish("error", message)

    async def wait_closed(self) -> None:
        await self.left.wait()

    def _finish(self, *ending: str) -> None:
        if self.ending is None and not self.left.is_set():
            self.ending = ending
            self.ended.set()


class FakeRequestEvent(Once):
    """A plain HTTP request to the actor that `start` runs. `connect` opens its connection as
    core does: a preflight event, the connection in core's list, then an open event. The
    outcome is `("reply", (status, headers, body))`, `("stream", (status, headers))` with the
    body in `writer`, or `("fail", exc)`. Setting `abort` aborts the request.

    The body is `body`, bytes or a list of chunks, and ends there unless `more_body`; then
    `send_body` sends the rest, and `send_body(None)` ends it. Reads behave as the native
    reader's: a chunk that arrived wins over the abort, which then raises `ClientDisconnect`,
    and a read after `close_body` raises `RuntimeError`. `body_closed` is set by `close_body`.
    """

    kind = "request"
    _ids = itertools.count(1)

    def __init__(
        self,
        start: FakeStart,
        method: str = "GET",
        url: str = "/",
        headers: dict[str, str] | None = None,
        body: bytes | list[bytes] = b"",
        *,
        ctx: FakeContext | None = None,
        more_body: bool = False,
    ) -> None:
        super().__init__()
        self.start = start
        self.ctx = ctx
        """The handle core bound to the request's invocation; None leaves the actor's own."""
        self.method = method
        self.url = url
        self.headers = headers or {}
        self.abort = asyncio.Event()
        self.conn: FakeConn | None = None
        self.writer: FakeWriter | None = None
        self.body_closed = asyncio.Event()
        self._upload: asyncio.Queue[bytes | None] = asyncio.Queue()
        self._upload_ended = False
        for chunk in [body] if isinstance(body, bytes) else body:
            self.send_body(chunk)
        if not more_body:
            self.send_body(None)

    @property
    def aborted(self) -> bool:
        return self.abort.is_set()

    async def wait_aborted(self) -> None:
        await self.abort.wait()

    def send_body(self, chunk: bytes | None) -> None:
        """The client sends `chunk` of the body, or ends it with None."""
        if chunk != b"":
            self._upload.put_nowait(chunk)

    async def read_body(self) -> bytes | None:
        if self.body_closed.is_set():
            raise RuntimeError("the request body ends when on_request returns")
        if self._upload_ended:
            return None
        waits = [
            asyncio.ensure_future(self._upload.get()),
            asyncio.ensure_future(self.abort.wait()),
            asyncio.ensure_future(self.body_closed.wait()),
        ]
        _, pending = await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
        for wait in pending:
            wait.cancel()
        arrived, _, closed = waits
        if closed.done():
            raise RuntimeError("the request body ends when on_request returns")
        if not arrived.done():
            raise ClientDisconnect("the request was aborted before its body ended")
        chunk = arrived.result()
        self._upload_ended = chunk is None
        return chunk

    def close_body(self) -> None:
        self.body_closed.set()

    async def connect(self, params: bytes) -> FakeConn:
        events, connections = self.start.events, self.start.ctx.connections
        preflight = events.push(FakeBeforeConnectEvent(raw_params=params))
        await preflight.answered()
        if preflight.outcome[0] == "fail":
            raise preflight.outcome[1]
        conn = FakeConn(f"request-{next(self._ids)}", _codec.decode(params), start=self.start)
        connections[conn.id] = conn
        opened = events.push(FakeConnectEvent(conn))
        await opened.answered()
        if opened.outcome[0] == "fail":
            del connections[conn.id]
            raise opened.outcome[1]
        self.conn = conn
        return conn

    def reply(self, status: int, headers: dict[str, str], body: bytes) -> None:
        self.settle("reply", (status, headers, body))

    def reply_stream(self, status: int, headers: dict[str, str]) -> FakeWriter:
        self.settle("stream", (status, headers))
        self.writer = FakeWriter()
        return self.writer

    def fail(self, exc: BaseException) -> None:
        # The native event ignores a failure once it was answered.
        if self.outcome is None:
            self.settle("fail", exc)


class FakeNativeWebSocket:
    """A plain WebSocket as the native socket holds it. `client_send` and `client_close` are the
    client's side; `sent` records each message the actor sent and `closes` each close it sent.
    The first close, by either side, comes after the messages before it and ends `recv`."""

    def __init__(self) -> None:
        self._incoming: asyncio.Queue[str | bytes | None] = asyncio.Queue()
        self._ended = False
        self.first_close: tuple[int, str] | None = None
        self.sent: list[str | bytes] = []
        self.closes: list[tuple[int, str]] = []

    def client_send(self, message: str | bytes) -> None:
        self._incoming.put_nowait(message)

    def client_close(self, code: int, reason: str) -> None:
        self._record(code, reason)

    async def recv(self) -> str | bytes | tuple[int, str]:
        if not self._ended:
            message = await self._incoming.get()
            if message is not None:
                return message
            self._ended = True
        assert self.first_close is not None
        return self.first_close

    def send_text(self, text: str) -> tuple[int, str] | None:
        if self.first_close is None:
            self.sent.append(text)
        return self.first_close

    def send_binary(self, data: bytes) -> tuple[int, str] | None:
        if self.first_close is None:
            self.sent.append(data)
        return self.first_close

    async def close(self, code: int, reason: str) -> None:
        if self._record(code, reason):
            self.closes.append((code, reason))

    def _record(self, code: int, reason: str) -> bool:
        if self.first_close is not None:
            return False
        self.first_close = (code, reason)
        self._incoming.put_nowait(None)
        return True


class FakeWebSocketEvent(Once):
    """A plain WebSocket to the actor that `start` runs, once core opened its connection, which
    is in core's list. With `conn`, the socket of that connection, which core restored after
    sleep. `client_close` closes the socket from the client's side, and core then disconnects
    the connection. The outcome is `("done", None)` or `("fail", exc)`."""

    kind = "websocket"
    _ids = itertools.count(1)

    def __init__(
        self,
        start: FakeStart,
        url: str = "/websocket",
        headers: dict[str, str] | None = None,
        *,
        conn: FakeConn | None = None,
    ) -> None:
        super().__init__()
        self.conn = conn or FakeConn(f"websocket-{next(self._ids)}", start=start)
        start.ctx.connections[self.conn.id] = self.conn
        self.method = "GET"
        self.url = url
        self.headers = headers or {}
        self.socket = FakeNativeWebSocket()

    async def client_close(self, code: int = 1000, reason: str = "") -> None:
        self.socket.client_close(code, reason)
        await self.conn.disconnect(reason)

    def done(self) -> None:
        self.settle("done")

    def fail(self, exc: BaseException) -> None:
        self.settle("fail", exc)


class FakeEvents:
    """Events the test pushes; `close()` makes `recv` return None, as core closing does."""

    def __init__(self) -> None:
        self._queue: asyncio.Queue[Any] = asyncio.Queue()

    def push(self, event: Any) -> Any:
        self._queue.put_nowait(event)
        return event

    def close(self) -> None:
        self._queue.put_nowait(None)

    async def recv(self) -> Any:
        return await self._queue.get()


class FakeDatabase:
    """An in-memory SQLite database. `log` records what each call ran on: `("db", sql)` for the
    database, `("tx", sql)` inside a transaction, and the transaction's begin and end."""

    def __init__(self) -> None:
        self.conn = sqlite3.connect(":memory:", isolation_level=None)
        self.log: list[tuple[Any, ...]] = []
        self.fail_next_commit = False
        self.native_metrics: dict[str, int] | None = None
        """What `metrics` returns; None, as with remote SQLite, until a test sets it."""

    async def execute(self, sql: str, params: list[Any]) -> Any:
        self.log.append(("db", sql))
        return self.run(sql, params)

    async def exec(self, sql: str) -> None:
        self.log.append(("db", sql))
        self.run_script(sql)

    def metrics(self) -> dict[str, int] | None:
        return self.native_metrics

    async def begin(self, name: str | None, timeout_ms: int | None) -> FakeTransaction:
        self.log.append(("begin", name, timeout_ms))
        self.conn.execute("BEGIN")
        return FakeTransaction(self)

    def run(self, sql: str, params: list[Any]) -> Any:
        cursor = self.conn.execute(sql, params)
        rows = [list(row) for row in cursor.fetchall()]
        columns = [column[0] for column in cursor.description or []]
        changes = max(cursor.rowcount, 0)
        return columns, rows, changes, cursor.lastrowid if changes else None

    def run_script(self, sql: str) -> None:
        # `executescript` commits an open transaction first, so this runs one statement at a time.
        statement = ""
        for piece in sql.split(";"):
            statement += piece + ";"
            if sqlite3.complete_statement(statement):
                self.conn.execute(statement)
                statement = ""

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        return self.conn.execute(sql).fetchall()


class FakeTransaction:
    def __init__(self, db: FakeDatabase) -> None:
        self.db = db

    async def execute(self, sql: str, params: list[Any]) -> Any:
        self.db.log.append(("tx", sql))
        return self.db.run(sql, params)

    async def exec(self, sql: str) -> None:
        self.db.log.append(("tx", sql))
        self.db.run_script(sql)

    async def commit(self) -> None:
        if self.db.fail_next_commit:
            self.db.fail_next_commit = False
            self.db.log.append(("commit failed",))
            raise RivetError("sqlite", "commit_failed", "commit failed")
        self.db.conn.execute("COMMIT")
        self.db.log.append(("commit",))

    async def rollback(self) -> None:
        self.db.conn.execute("ROLLBACK")
        self.db.log.append(("rollback",))


NOW_MS = 1_700_000_000_000
"""Core's clock in the fakes, in Unix milliseconds."""


@dataclass(frozen=True)
class FakeScheduledEvent:
    id: str
    action: str
    args: bytes
    run_at: int


class FakeSchedule:
    """Core's one-shot schedules, by ID. Nothing ever fires them."""

    def __init__(self) -> None:
        self.events: dict[str, FakeScheduledEvent] = {}

    async def after(self, delay_ms: int, action: str, args: bytes) -> str:
        return await self.at(NOW_MS + delay_ms, action, args)

    async def at(self, timestamp_ms: int, action: str, args: bytes) -> str:
        id = f"schedule-{len(self.events) + 1}"
        self.events[id] = FakeScheduledEvent(id, action, args, timestamp_ms)
        return id

    async def cancel(self, id: str) -> bool:
        return self.events.pop(id, None) is not None

    async def get(self, id: str) -> FakeScheduledEvent | None:
        return self.events.get(id)

    async def list(self) -> list[FakeScheduledEvent]:
        return list(self.events.values())


@dataclass(frozen=True)
class FakeCronJob:
    name: str
    kind: Literal["cron", "every"]
    action: str
    args: bytes
    next_run_at: int
    max_history: int
    last_run_at: int | None = None
    expression: str | None = None
    timezone: str | None = None
    interval_ms: int | None = None


@dataclass(frozen=True)
class FakeCronFire:
    action: str
    scheduled_at: int
    fired_at: int
    finished_at: int | None
    result: str
    error: tuple[str, str, str, str | None] | None = None


class FakeCron:
    """Core's recurring jobs, by name, with core's defaults. A cron job is next due a minute
    from `NOW_MS`. Nothing ever fires them, so tests fill `runs`: the history of each job,
    newest first."""

    def __init__(self) -> None:
        self.jobs: dict[str, FakeCronJob] = {}
        self.runs: dict[str, list[FakeCronFire]] = {}

    async def set(self, name, expression, timezone, action, args, max_history) -> None:
        self.jobs[name] = FakeCronJob(
            name,
            "cron",
            action,
            args,
            next_run_at=NOW_MS + 60_000,
            max_history=100 if max_history is None else max_history,
            expression=expression,
            timezone=timezone or "UTC",
        )

    async def every(self, name, interval_ms, action, args, max_history) -> None:
        self.jobs[name] = FakeCronJob(
            name,
            "every",
            action,
            args,
            next_run_at=NOW_MS + interval_ms,
            max_history=100 if max_history is None else max_history,
            interval_ms=interval_ms,
        )

    async def get(self, name: str) -> FakeCronJob | None:
        return self.jobs.get(name)

    async def delete(self, name: str) -> bool:
        self.runs.pop(name, None)
        return self.jobs.pop(name, None) is not None

    async def history(self, name: str, limit: int | None) -> list[FakeCronFire]:
        return self.runs.get(name, [])[: 20 if limit is None else limit]

    async def list(self) -> list[FakeCronJob]:
        return list(self.jobs.values())


@dataclass
class FakeCall:
    """The span of one call to another actor. `outcome` is what `finish` got: None, or the error
    the call failed with; `"open"` until then."""

    actor: str
    action: str
    span: tuple[str, str, int, str | None]
    outcome: Any = "open"

    def finish(self, error: BaseException | None) -> None:
        self.outcome = error


@dataclass
class FakeWorkRegion:
    """`releases` counts the calls of `release`, which core takes once and then ignores."""

    kind: str
    releases: int = 0

    def release(self) -> None:
        self.releases += 1


@dataclass
class FakeContext:
    """`requests` records `sleep()`, `destroy()` and `stop_with_error(message)` calls. Setting
    `abort` or `deadline` is the actor starting to shut down or core's shutdown deadline passing.
    `connections` is core's list of open connections, `broadcasts` records each broadcast as
    `(name, decoded args)`, and `regions` each work region begun."""

    actor_id: str = "actor-1"
    name: str = "counter"
    key: tuple[str, ...] = ("key-1",)
    namespace: str = "default"
    region: str = "local"
    fork_chain: list[tuple[str, tuple[str, ...], int]] = field(default_factory=list)
    """The native fork chain: `(actor_id, key, forked_at)` with times in Unix milliseconds."""
    sql: FakeDatabase = field(default_factory=FakeDatabase)
    schedule: FakeSchedule = field(default_factory=FakeSchedule)
    cron: FakeCron = field(default_factory=FakeCron)
    requests: list[str | tuple[str, str]] = field(default_factory=list)
    abort: asyncio.Event = field(default_factory=asyncio.Event)
    deadline: asyncio.Event = field(default_factory=asyncio.Event)
    connections: dict[str, FakeConn] = field(default_factory=dict)
    broadcasts: list[tuple[str, Any]] = field(default_factory=list)
    regions: list[FakeWorkRegion] = field(default_factory=list)
    client_endpoint: str | None = "http://127.0.0.1:6420"
    client_token: str | None = "default"
    client_namespace: str | None = "default"
    client_pool_name: str | None = "default"
    log: list[Any] = field(default_factory=list)
    """`"initialized"` once the runtime marked the actor initialized."""
    startup_stop: Literal["sleep", "destroy"] | None = None
    """Why the engine stopped the start, once `stop_start` ran."""
    startup_stopped: asyncio.Event = field(default_factory=asyncio.Event)
    actor: FakeContext | None = None
    """For a handle bound to an invocation, the actor's own handle."""
    trace: tuple[str | None, tuple[str, str, int, str | None] | None] | None = None
    """The invocation's native trace context: `(ray_id, (trace_id, span_id, flags, tracestate))`."""
    call_span: tuple[str, str, int, str | None] | None = None
    """The span each call to another actor gets; None opens none, as when tracing is off."""
    calls: list[FakeCall] = field(default_factory=list)
    timed: list[str] = field(default_factory=list)
    """The startup hooks core timed, in the order they ended."""

    def bound(self, **fields: Any) -> FakeContext:
        """A handle of this actor bound to an invocation, as core gives one with an action or a
        request. It shares everything with this one but the `fields` given."""
        return dataclasses.replace(self, actor=self, **fields)

    def same_actor(self, other: FakeContext) -> bool:
        return (self.actor or self) is (other.actor or other)

    def invocation_trace_context(self):
        return self.trace

    def start_call_span(self, actor_name: str, action_name: str) -> FakeCall | None:
        if self.call_span is None:
            return None
        self.calls.append(FakeCall(actor_name, action_name, self.call_span))
        return self.calls[-1]

    @property
    def aborted(self) -> bool:
        return self.abort.is_set()

    async def mark_initialized(self) -> None:
        self.log.append("initialized")

    def stop_start(self, reason: Literal["sleep", "destroy"]) -> None:
        """The engine stopping the start before it finished."""
        self.startup_stop = reason
        self.startup_stopped.set()

    async def run_migration(self, migration: Awaitable[None]) -> None:
        """Runs `migration` as core does: until it ends, or until `stop_start` cancels it."""
        task = asyncio.ensure_future(migration)
        stopped = asyncio.ensure_future(self.startup_stopped.wait())
        await asyncio.wait((task, stopped), return_when=asyncio.FIRST_COMPLETED)
        stopped.cancel()
        if not self.startup_stopped.is_set():
            return await task
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        self.abort.set()
        raise RivetError("actor", "stopping", "Actor is stopping.")

    async def time_runtime_callback(self, hook: str, work: Awaitable[Any]) -> Any:
        """Runs `work` and records `hook` once it ends, failed or not, as core observes how long
        a callback ran when its future resolves."""
        try:
            result = await work
        except Exception:
            self.timed.append(hook)
            raise
        self.timed.append(hook)
        return result

    async def run_destroy_after_migration_abort(
        self, on_destroy: Callable[[], Awaitable[Any]]
    ) -> None:
        if self.startup_stop == "destroy":
            await on_destroy()

    def conns(self) -> list[FakeConn]:
        return list(self.connections.values())

    def broadcast(self, name: str, args: bytes) -> None:
        self.broadcasts.append((name, _codec.decode(args)))

    def sleep(self) -> None:
        self.requests.append("sleep")

    def destroy(self) -> None:
        self.requests.append("destroy")

    def stop_with_error(self, message: str) -> None:
        self.requests.append(("stop_with_error", message))

    async def wait_shutdown_deadline(self) -> None:
        await self.deadline.wait()

    async def wait_aborted(self) -> None:
        await self.abort.wait()

    def begin_work(self, kind: str) -> FakeWorkRegion:
        region = FakeWorkRegion(kind)
        self.regions.append(region)
        return region


@dataclass
class FakeStart:
    ctx: FakeContext = field(default_factory=FakeContext)
    events: FakeEvents = field(default_factory=FakeEvents)
    input: bytes | None = None
    is_new: bool = True
    hibernated: list[str] = field(default_factory=list)
    """The ids of the connections whose WebSockets stayed open while the actor slept."""
    fork: tuple[tuple[str, tuple[str, ...], int], bytes | None] | None = None
    """The native fork start: `((actor_id, key, forked_at), input)`."""
    log: list[str] = field(default_factory=list)
    startup: Once = field(default_factory=Once)

    def ready(self) -> None:
        self.log.append("ready")
        self.startup.settle("ready")

    def fail(self, exc: BaseException) -> None:
        self.log.append("fail")
        self.startup.settle("fail", exc)


@contextlib.asynccontextmanager
async def running(cls, *, start=None, options=ActorOptions()) -> AsyncIterator[FakeStart]:
    """Runs one actor start while the block pushes events to `start.events`. When the block
    ends, closes the channel, as core does after the actor stops, and waits for the receive
    loop to end."""
    start = start or FakeStart()
    loop = asyncio.create_task(run_actor(define_actor("counter", cls, options), start))
    try:
        yield start
    finally:
        start.events.close()
        await loop


async def serve(cls, *events, start=None, options=ActorOptions()):
    """Runs one actor start over `events` until every event is answered."""
    async with running(cls, start=start, options=options) as start:
        for event in events:
            start.events.push(event)
        for event in events:
            await event.answered()
    return start


async def until(check, timeout=2.0):
    """Waits until `check()` is truthy, for work done in the background."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not check():
        if loop.time() > deadline:
            raise AssertionError("the condition did not hold in time")
        await asyncio.sleep(0.001)


def on_context(body):
    """Runs `body(ctx, native)`, an async function, on an `ActorContext` over a fresh
    `FakeContext`, and returns its result."""

    async def main():
        native = FakeContext()
        return await body(ActorContext(native), native)

    return asyncio.run(main())


class FakeNativeRegistry:
    """Stands in for `_native.Registry` while it serves: `serve` waits for `shutdown()`, then
    for `drain` seconds, which may be `math.inf`, and records both in `events`. `budget` is the
    engine shutdown budget it reports. Set `drain` and `budget` on a subclass."""

    drain = 0.0
    budget: float | None = None

    def __init__(self, log_level: str | None = None) -> None:
        self.log_level = log_level
        self.stopped = asyncio.Event()
        self.loop: asyncio.AbstractEventLoop | None = None
        self.events: list[str] = []

    async def serve(self, config: Any, on_active_actor_count: Callable[[int], object]) -> None:
        self.loop = asyncio.get_running_loop()
        self.events.append("serving")
        await self.stopped.wait()
        await asyncio.sleep(self.drain if math.isfinite(self.drain) else 3600)
        self.events.append("drained")

    def shutdown(self) -> None:
        # From any thread, as the native registry's.
        if self.loop is None:
            self.stopped.set()
        else:
            self.loop.call_soon_threadsafe(self.stopped.set)

    async def shutdown_requested(self) -> None:
        await self.stopped.wait()

    async def shutdown_budget(self) -> float | None:
        return self.budget

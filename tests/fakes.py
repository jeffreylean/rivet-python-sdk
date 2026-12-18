"""Fakes of the native half, built on the Protocols in `rivetkit._protocol`, and `serve`, which
runs one actor start over them."""

from __future__ import annotations

import asyncio
import contextlib
import sqlite3
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any, Literal

from rivetkit import ActorOptions, RivetError, _codec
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
    `disconnects` the reason of each `disconnect` call."""

    def __init__(self, id: str = "conn-1", params: Any = None) -> None:
        self.id = id
        self.params = _codec.encode(params)
        self.sent: list[tuple[str, Any]] = []
        self.disconnects: list[str | None] = []

    def send(self, name: str, args: bytes) -> None:
        self.sent.append((name, _codec.decode(args)))

    async def disconnect(self, reason: str | None) -> None:
        self.disconnects.append(reason)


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
    ) -> None:
        super().__init__()
        self.name = name
        self.args = _codec.encode_args(args) if raw_args is None else raw_args
        self.conn = conn
        self.scheduled_fire = scheduled_fire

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


class FakeBeforeConnectEvent(FakeHookEvent):
    kind = "before_connect"

    def __init__(self, params: Any = None, *, raw_params: bytes | None = None) -> None:
        super().__init__()
        self.params = _codec.encode(params) if raw_params is None else raw_params


class FakeConnectEvent(FakeHookEvent):
    kind = "connect"

    def __init__(self, conn: FakeConn) -> None:
        super().__init__()
        self.conn = conn


class FakeSubscribeEvent(FakeHookEvent):
    kind = "subscribe"

    def __init__(self, conn: FakeConn, event_name: str) -> None:
        super().__init__()
        self.conn = conn
        self.event_name = event_name


class FakeDisconnectEvent(Once):
    kind = "disconnect"

    def __init__(self, conn: FakeConn, *, at_shutdown: bool = False) -> None:
        super().__init__()
        self.conn = conn
        self.at_shutdown = at_shutdown

    def done(self) -> None:
        self.settle("done")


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

    async def execute(self, sql: str, params: list[Any]) -> Any:
        self.log.append(("db", sql))
        return self.run(sql, params)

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

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        return self.conn.execute(sql).fetchall()


class FakeTransaction:
    def __init__(self, db: FakeDatabase) -> None:
        self.db = db

    async def execute(self, sql: str, params: list[Any]) -> Any:
        self.db.log.append(("tx", sql))
        return self.db.run(sql, params)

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
class FakeWorkRegion:
    """`releases` counts the calls of `release`, which core takes once and then ignores."""

    kind: str
    releases: int = 0

    def release(self) -> None:
        self.releases += 1


@dataclass
class FakeContext:
    """`requests` records `sleep()` and `destroy()` calls. Setting `abort`, `deadline` or
    `revoked` is the actor starting to shut down, core's shutdown deadline passing or core
    revoking action execution. `connections` is core's list of open connections, `broadcasts`
    records each broadcast as `(name, decoded args)`, and `regions` each work region begun."""

    actor_id: str = "actor-1"
    name: str = "counter"
    key: tuple[str | float, ...] = ("key-1",)
    region: str = "local"
    sql: FakeDatabase = field(default_factory=FakeDatabase)
    schedule: FakeSchedule = field(default_factory=FakeSchedule)
    cron: FakeCron = field(default_factory=FakeCron)
    requests: list[str] = field(default_factory=list)
    abort: asyncio.Event = field(default_factory=asyncio.Event)
    deadline: asyncio.Event = field(default_factory=asyncio.Event)
    revoked: asyncio.Event = field(default_factory=asyncio.Event)
    connections: dict[str, FakeConn] = field(default_factory=dict)
    broadcasts: list[tuple[str, Any]] = field(default_factory=list)
    regions: list[FakeWorkRegion] = field(default_factory=list)
    client_endpoint: str | None = "http://127.0.0.1:6420"
    client_token: str | None = "default"
    client_namespace: str | None = "default"
    client_pool_name: str | None = "default"

    @property
    def aborted(self) -> bool:
        return self.abort.is_set()

    def conns(self) -> list[FakeConn]:
        return list(self.connections.values())

    def broadcast(self, name: str, args: bytes) -> None:
        self.broadcasts.append((name, _codec.decode(args)))

    def sleep(self) -> None:
        self.requests.append("sleep")

    def destroy(self) -> None:
        self.requests.append("destroy")

    async def wait_shutdown_deadline(self) -> None:
        await self.deadline.wait()

    async def wait_action_revoked(self) -> None:
        await self.revoked.wait()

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


def on_context(body):
    """Runs `body(ctx, native)`, an async function, on an `ActorContext` over a fresh
    `FakeContext`, and returns its result."""

    async def main():
        native = FakeContext()
        return await body(ActorContext(native), native)

    return asyncio.run(main())

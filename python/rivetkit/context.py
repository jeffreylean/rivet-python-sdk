from __future__ import annotations

import asyncio
import functools
import logging
from collections.abc import Awaitable, Collection, Mapping
from contextvars import ContextVar
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Literal, TypeVar, cast

from . import _codec, _protocol
from ._logging import ActorLog
from .abort import AbortSignal
from .client import Client
from .conn import Conn
from .errors import not_configured
from .fork import ForkLink, fork_link
from .http import Request
from .schedule import Cron, Schedule, ScheduledFireInfo
from .sql import Sql

log = logging.getLogger("rivetkit")

_T = TypeVar("_T")

STOP_WAIT = 5.0
"""How long the end of an actor's run waits for the tasks it cancelled. A task that swallows its
cancellation is left behind then, so it cannot hold the end forever."""


@dataclass(frozen=True)
class Invocation:
    """What runs in the current task: the connection and the request behind it, the schedule
    that fired an action, and the native handle core bound to an action or a plain request."""

    conn: Conn | None = None
    request: Request | None = None
    scheduled_fire: ScheduledFireInfo | None = None
    native: _protocol.ActorContext | None = None
    """What the invocation does through it belongs to the invocation in traces."""


invocation: ContextVar[Invocation] = ContextVar("rivetkit_invocation", default=Invocation())
"""The runtime sets it inside each event's task, so events running at once each see their own."""


class ActorContext:
    """What an actor knows about itself, available as `self.ctx`."""

    def __init__(self, native: _protocol.ActorContext) -> None:
        self._native = native
        self.sql = Sql(cast(_protocol.Database, _TaskPart(self, "sql")))
        """The actor's SQLite database, its only durable storage."""
        self.schedule = Schedule(cast(_protocol.Schedule, _TaskPart(self, "schedule")))
        """One-shot schedules: an action of this actor that runs once, later."""
        self.cron = Cron(cast(_protocol.Cron, _TaskPart(self, "cron")))
        """Recurring jobs: an action of this actor that runs again and again."""
        self.abort_signal = AbortSignal(native)
        self.log = ActorLog(
            logging.getLogger("rivetkit.actor"),
            {
                "actor": native.name,
                "key": "/".join(native.key),
                "actor_id": native.actor_id,
            },
            self._trace_fields,
        )
        """A `logging.LoggerAdapter` over the `rivetkit.actor` logger. It adds the record fields
        `actor`, the registered name, `key`, the key parts joined with `/`, and `actor_id`. In
        an action or a plain request it also adds `ray_id`, and `trace_id` and `span_id` of its
        span while tracing records one."""
        self._client: Client | None = None
        self._background: set[asyncio.Future[Any]] = set()

    @property
    def actor_id(self) -> str:
        return self._native.actor_id

    @property
    def name(self) -> str:
        return self._native.name

    @property
    def key(self) -> tuple[str, ...]:
        """The key segments the actor was created with, each a `str`, as the TypeScript
        runtime gives them: a number segment is written as JavaScript writes the number."""
        return self._native.key

    @property
    def namespace(self) -> str:
        """The namespace the actor runs in."""
        return self._native.namespace

    @property
    def region(self) -> str:
        return self._native.region

    @property
    def fork_chain(self) -> tuple[ForkLink, ...]:
        """The forks behind the actor, oldest first: the last is the actor this one was forked
        from. Empty for an actor that was never forked. In `on_fork` it already ends with the
        fork that runs it."""
        return tuple(fork_link(link) for link in self._native.fork_chain)

    @property
    def aborted(self) -> bool:
        """True once the actor started to shut down, before `on_sleep` or `on_destroy` runs."""
        return self.abort_signal.aborted

    @property
    def conn(self) -> Conn | None:
        """The connection the running code serves: the caller of an action, and the connection
        of `on_connect`, `on_disconnect`, `on_subscribe`, `on_request` and `on_websocket`. None
        elsewhere, as in `on_before_connect`, and in an action that came with no connection."""
        return invocation.get().conn

    @property
    def request(self) -> Request | None:
        """The request behind the running hook: the connect request in `on_before_connect` and
        `on_connect`, the request in `on_request`, and the one that opened the socket in
        `on_websocket`. None elsewhere, as in actions, and for a connection that came without a
        request."""
        return invocation.get().request

    @property
    def scheduled_fire(self) -> ScheduledFireInfo | None:
        """The schedule that runs the current action. None outside an action, and in an action
        that a client called."""
        return invocation.get().scheduled_fire

    @property
    def conns(self) -> Mapping[str, Conn]:
        """The open connections by id, read from Rivet on each access. A connection is in it
        from `on_connect` until it closes."""
        return MappingProxyType({native.id: Conn(native) for native in self._native.conns()})

    def broadcast(self, event: str, *args: Any) -> None:
        """Sends `event` with `args` to every connection subscribed to it. Clients get `args` as
        a list; each one must fit the value model of action outputs."""
        self._native.broadcast(event, _codec.encode_args(args))

    def sleep(self) -> None:
        """Asks Rivet to put the actor to sleep: `on_sleep` runs and the actor leaves memory.
        The next request wakes it."""
        self._native.sleep()

    def destroy(self) -> None:
        """Asks Rivet to destroy the actor: `on_destroy` runs, then the actor and its database
        are deleted."""
        self._native.destroy()

    def stop_with_error(self, message: str) -> None:
        """Stops the actor with an error: Rivet gets `message` as the error of the stop,
        `on_sleep` runs and the actor goes to sleep. The next request wakes it."""
        self._native.stop_with_error(message)

    def keep_awake(self, awaitable: Awaitable[_T]) -> asyncio.Future[_T]:
        """Runs `awaitable` in the background and keeps the actor from going to sleep until it
        ends. Shutdown waits for it until the grace period runs out. Returns the running task,
        which a coroutine becomes; await it for the result. A failure is logged."""
        return self._track(awaitable, "keep_awake")

    def wait_until(self, awaitable: Awaitable[Any]) -> None:
        """Runs `awaitable` in the background. It does not keep the actor awake, but shutdown
        waits for it until the grace period runs out. A failure is logged."""
        self._track(awaitable, "wait_until")

    def _track(
        self, awaitable: Awaitable[_T], kind: Literal["keep_awake", "wait_until"]
    ) -> asyncio.Future[_T]:
        task = asyncio.ensure_future(awaitable)
        region = self._native.begin_work(kind)
        self._background.add(task)
        task.add_done_callback(functools.partial(self._untrack, region, kind))
        return task

    def _untrack(self, region: _protocol.WorkRegion, kind: str, task: asyncio.Future[Any]) -> None:
        self._background.discard(task)
        region.release()
        # Reading the exception also keeps asyncio from reporting it as never retrieved.
        if not task.cancelled() and (exc := task.exception()) is not None:
            log.warning(
                "%s task of actor %r (%s) failed", kind, self.name, self.actor_id, exc_info=exc
            )

    def client(self) -> Client:
        """A client of the engine this actor runs on, for calling other actors. Each call
        returns the same client; it closes when the actor stops."""
        if self._client is None:
            native = self._native
            if native.client_endpoint is None:
                raise not_configured("actor client endpoint")
            if native.client_namespace is None:
                raise not_configured("actor client namespace")
            if native.client_pool_name is None:
                raise not_configured("actor client pool name")
            # These are the settings the registry reached the engine with, so a metadata lookup
            # has nothing to add, as in the Rust SDK.
            self._client = Client(
                native.client_endpoint,
                token=native.client_token,
                namespace=native.client_namespace,
                pool_name=native.client_pool_name,
                disable_metadata_lookup=True,
                _caller=self._task_native,
            )
        return self._client

    def _task_native(self) -> _protocol.ActorContext:
        """The native handle the running task works through: the one core bound to the action
        or plain request the task serves, when that is one of this actor's, else the actor's
        own. Work through it, such as SQL and schedules, then belongs to that invocation in
        traces, as the TypeScript runtime's `#actorContextForOperation` makes it."""
        bound = invocation.get().native
        if bound is not None and bound.same_actor(self._native):
            return bound
        return self._native

    def _trace_fields(self) -> dict[str, str]:
        """The log fields of the invocation the running task serves: its ray ID, and the trace
        and span IDs of its span, as the TypeScript runtime's `c.log` adds them."""
        trace = self._task_native().invocation_trace_context()
        if trace is None:
            return {}
        ray_id, span = trace
        fields = {"ray_id": ray_id} if ray_id else {}
        if span is not None:
            fields["trace_id"], fields["span_id"] = span[0], span[1]
        return fields

    async def _close(self) -> None:
        """Ends what the actor started: cancels the background tasks still running and waits
        for them, then closes the client."""
        await _cancel_and_wait(
            self._background, f"a background task of actor {self.name!r} ({self.actor_id})"
        )
        if self._client is not None:
            await self._client.close()


class _TaskPart:
    """The part `name` of the actor's native handle, its database, schedules or cron jobs,
    taken from `ActorContext._task_native` on each call."""

    def __init__(self, ctx: ActorContext, name: str) -> None:
        self._ctx = ctx
        self._name = name

    def __getattr__(self, method: str) -> Any:
        return getattr(getattr(self._ctx._task_native(), self._name), method)


async def _cancel_and_wait(tasks: Collection[asyncio.Future[Any]], what: str) -> None:
    """Cancels `tasks` and waits for them for at most `STOP_WAIT` seconds. Logs each one still
    running then, named by `what`."""
    tasks = list(tasks)
    for task in tasks:
        task.cancel()
    if not tasks:
        return
    # `gather` reads each task's exception, so asyncio reports none as never retrieved.
    ended = asyncio.gather(*tasks, return_exceptions=True)
    await asyncio.wait((ended,), timeout=STOP_WAIT)
    for task in tasks:
        if not task.done():
            log.error("%s ignored its cancellation and is left running: %r", what, task)

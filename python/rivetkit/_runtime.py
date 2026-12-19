"""The start order, the receive loop and the handler of each event kind for one actor start."""

from __future__ import annotations

import asyncio
import functools
import inspect
import json
import logging
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Coroutine
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, TypeVar, Union

from . import _codec, _protocol
from .abort import AbortSignal
from .actor import Actor, ActorDefinition
from .conn import Conn
from .context import ActorContext, Invocation, _cancel_and_wait, invocation
from .errors import RivetError, UserError, WebSocketClosed, not_configured
from .fork import fork_start
from .http import Request, Response
from .schedule import fire_info
from .websocket import WebSocket

log = logging.getLogger("rivetkit")

_T = TypeVar("_T")

# The Node binding's limits for the start hooks a TypeScript actor cannot configure (the
# `AdapterConfig` defaults of rivetkit-napi): `onCreate` and `onFork` get 5 seconds, `onWake` 30.
ON_CREATE_TIMEOUT = 5.0
ON_WAKE_TIMEOUT = 30.0


async def run_actor(definition: ActorDefinition, start: _protocol.ActorStart) -> None:
    """Starts one actor and serves its events until core closes the channel.

    `on_create` and `on_fork` have `ON_CREATE_TIMEOUT`, and `on_wake` has `ON_WAKE_TIMEOUT`.
    `on_sleep` and `on_destroy` run until core's shutdown deadline. `on_migrate`, actions and the
    connection hooks have the limits of the definition's options. Core records how long each
    startup hook ran, as the Node binding times them.
    """
    ctx = ActorContext(start.ctx)
    actor: Actor | None = None
    try:
        try:
            actor = definition.cls(ctx)
            if _overrides(definition, "on_migrate"):
                await start.ctx.run_migration(
                    _timed(
                        start.ctx,
                        "on_migrate",
                        definition.options.on_migrate_timeout,
                        actor.on_migrate,
                        start.is_new,
                    )
                )
            if start.is_new:
                if _overrides(definition, "on_create"):
                    await _timed(
                        start.ctx,
                        "on_create",
                        ON_CREATE_TIMEOUT,
                        actor.on_create,
                        _codec.decode_optional(start.input),
                    )
                # Written now, as the Node binding writes it, so a later hook that fails the
                # start does not make the next start run `on_create` again.
                await start.ctx.mark_initialized()
            if start.fork is not None and _overrides(definition, "on_fork"):
                await _timed(
                    start.ctx, "on_fork", ON_CREATE_TIMEOUT, actor.on_fork, fork_start(start.fork)
                )
            if _overrides(definition, "on_wake"):
                await _timed(start.ctx, "on_wake", ON_WAKE_TIMEOUT, actor.on_wake)
        except Exception as exc:
            if _is_stopping(exc):
                log.info(
                    "actor %r (%s) stopped while starting", definition.name, start.ctx.actor_id
                )
            else:
                log.exception("actor %r (%s) failed to start", definition.name, start.ctx.actor_id)
            if actor is not None and _overrides(definition, "on_destroy"):
                await start.ctx.run_destroy_after_migration_abort(
                    functools.partial(_call, actor.on_destroy)
                )
            start.fail(exc)
            raise
        start.ready()
        await _Server(definition, actor, start.ctx, frozenset(start.hibernated)).serve(start.events)
    finally:
        await ctx._close()


class _Server:
    """The receive loop of one actor start, and the handler of each event kind."""

    def __init__(
        self,
        definition: ActorDefinition,
        actor: Actor,
        native: _protocol.ActorContext,
        restored: frozenset[str],
    ) -> None:
        self.definition = definition
        self.actor = actor
        self.native = native
        self.restored = restored
        """The ids of the connections whose WebSockets stayed open while the actor slept."""
        self.sockets: dict[str, WebSocket] = {}
        """The open plain WebSocket of each connection that has one, by connection id."""

    async def serve(self, events: _protocol.ActorEvents) -> None:
        """Runs each event as its own task, so no user code holds up the loop or another event.

        Actions and hooks run on through the shutdown grace period, as in the Node adapter.
        When the channel closes, or core drops the actor's run at the shutdown deadline, every
        task still running is cancelled and awaited. A cancelled task's event gets the answer
        its handler gives for cancellation.
        """
        tasks: set[asyncio.Task[None]] = set()
        try:
            while (event := await events.recv()) is not None:
                handler = _HANDLERS[event.kind]
                task = asyncio.create_task(handler.run(self, event))
                tasks.add(task)
                task.add_done_callback(functools.partial(_on_done, tasks, handler.cancelled, event))
        finally:
            await _cancel_and_wait(
                tasks, f"an event task of actor {self.definition.name!r} ({self.native.actor_id})"
            )

    async def action(self, event: _protocol.ActionEvent) -> None:
        attr = self.definition.actions.get(event.name)
        if attr is None:
            event.fail(
                RivetError("actor", "action_not_found", f"Action `{event.name}` was not found.")
            )
            return
        # Set before `_within` starts the action's own task, which copies this context.
        fire = event.scheduled_fire
        invocation.set(
            Invocation(
                conn=None if event.conn is None else Conn(event.conn),
                scheduled_fire=None if fire is None else fire_info(fire),
                native=event.ctx,
            )
        )
        try:
            args = _codec.decode_args(event.args)
            output = await self._within_action_timeout(_call(getattr(self.actor, attr), *args))
            if _overrides(self.definition, "on_before_action_response"):
                output = await self._within_action_timeout(
                    _call(self.actor.on_before_action_response, event.name, tuple(args), output)
                )
            encoded = _codec.encode(output)
        except Exception as exc:
            self._reject(event, exc, f"action {event.name!r}")
        else:
            event.reply(encoded)

    async def _within_action_timeout(self, work: Awaitable[_T]) -> _T:
        """Awaits `work` within `action_timeout`, as the Node adapter runs an action, then
        `onBeforeActionResponse` on its own, and `onRequest`."""
        return await _within(
            self.definition.options.action_timeout,
            work,
            RivetError("actor", "action_timed_out", "Action timed out"),
        )

    async def cleanup(self, event: _protocol.CleanupEvent) -> None:
        """Runs `on_sleep` or `on_destroy` and answers `event` with its outcome, as the Rust
        SDK does. When core's shutdown deadline passes first, the hook is cancelled and the event
        is answered as done, as the Node adapter answers it."""
        hook = "on_sleep" if event.reason == "sleep" else "on_destroy"
        if not _overrides(self.definition, hook):
            event.done()
            return
        work = asyncio.ensure_future(_call(getattr(self.actor, hook)))
        deadline = asyncio.ensure_future(self.native.wait_shutdown_deadline())
        try:
            await asyncio.wait((work, deadline), return_when=asyncio.FIRST_COMPLETED)
        finally:
            deadline.cancel()
            if not work.done():
                work.cancel()
                await asyncio.wait((work,))
        if work.cancelled():
            log.warning(
                "%s of actor %r (%s) was cancelled at the shutdown deadline",
                hook,
                self.definition.name,
                self.native.actor_id,
            )
            event.done()
        elif (exc := work.exception()) is not None:
            self._log_failure(hook, exc)
            event.fail(exc)
        else:
            event.done()

    async def before_connect(self, event: _protocol.BeforeConnectEvent) -> None:
        # The connection does not exist yet, as in the Node adapter's `onBeforeConnect`.
        invocation.set(Invocation(request=_connect_request(event)))
        await self._guard(
            event,
            "on_before_connect",
            self.definition.options.on_before_connect_timeout,
            _codec.decode_optional(event.params),
        )

    async def connect(self, event: _protocol.ConnectEvent) -> None:
        conn = Conn(event.conn)
        invocation.set(Invocation(conn=conn, request=_connect_request(event)))
        await self._guard(event, "on_connect", self.definition.options.on_connect_timeout, conn)

    async def subscribe(self, event: _protocol.SubscribeEvent) -> None:
        conn = Conn(event.conn)
        invocation.set(Invocation(conn=conn))
        # The Node adapter gives `onBeforeSubscribe` the `on_before_connect` limit.
        await self._guard(
            event,
            "on_subscribe",
            self.definition.options.on_before_connect_timeout,
            conn,
            event.event_name,
        )

    async def disconnect(self, event: _protocol.DisconnectEvent) -> None:
        """Ends a connection as the Node adapter does: closes the transport of one core closes
        at shutdown, so the client learns the reason whatever the hook does, then the plain
        WebSocket, if it has one, then runs `on_disconnect`. The hook has `on_connect_timeout`,
        or no limit at shutdown, where it runs until the actor stops. A transport that fails to
        close skips the hook. Nothing waits on the outcome, so an error is only logged."""
        try:
            await event.close()
        except Exception as exc:
            self._log_failure("closing a connection", exc)
            event.done()
            return
        socket = self.sockets.get(event.conn.id)
        if socket is not None:
            await socket._end(event.reason or "")
        hook = "on_disconnect"
        if _overrides(self.definition, hook):
            conn = Conn(event.conn)
            invocation.set(Invocation(conn=conn))
            if event.at_shutdown:
                work = _call(self.actor.on_disconnect, conn)
            else:
                limit = self.definition.options.on_connect_timeout
                work = _limited(hook, limit, self.actor.on_disconnect, conn)
            try:
                await work
            except Exception as exc:
                self._log_failure(hook, exc)
        event.done()

    async def request(self, event: _protocol.RequestEvent) -> None:
        """Runs `on_request` for a plain HTTP request, as the TypeScript runtime runs
        `onRequest`: the request gets a connection, with params from the `x-rivet-conn-params`
        header, which is disconnected once the response is complete. Without the hook, the
        answer is 404 with an empty body."""
        if not _overrides(self.definition, "on_request"):
            event.reply(404, {}, b"")
            return
        try:
            params = _codec.encode(_conn_params(event.headers))
        except Exception as exc:
            self._reject(event, exc, "reading x-rivet-conn-params")
            return
        try:
            native_conn = await event.connect(params)
        except Exception as exc:
            # A refusing hook was logged where it ran.
            event.fail(exc)
            return
        try:
            await self._respond(event, Conn(native_conn))
        finally:
            try:
                await native_conn.disconnect(None)
            except Exception as exc:
                self._log_failure("disconnecting a request", exc)

    async def _respond(self, event: _protocol.RequestEvent, conn: Conn) -> None:
        """Answers `event` with what `on_request` returns, and then streams the body if it is
        not bytes. A GET or HEAD request has no body, as in the TypeScript runtime, and the
        upload ends when `on_request` returns, read or not, as it does there."""
        hook = "on_request"
        body = b"" if event.method in ("GET", "HEAD") else _read_body(event)
        request = Request(event.method, event.url, event.headers, body, signal=AbortSignal(event))
        invocation.set(Invocation(conn=conn, request=request, native=event.ctx))
        try:
            try:
                response = await self._within_action_timeout(_call(self.actor.on_request, request))
            finally:
                event.close_body()
            if not isinstance(response, Response):
                raise TypeError(
                    f"{hook} must return a rivetkit.Response, not {type(response).__name__}"
                )
            headers = dict(response.headers)
            if isinstance(response.body, bytes):
                event.reply(response.status, headers, response.body)
                return
            writer = event.reply_stream(response.status, headers)
        except Exception as exc:
            self._reject(event, exc, hook)
            return
        await self._stream(writer, response.body)

    async def _stream(
        self, writer: _protocol.ResponseWriter, body: AsyncIterable[bytes | str]
    ) -> None:
        """Pumps `body` into `writer` until it ends or the client leaves, which stops it at
        once, even while it waits for its next chunk."""
        pump = asyncio.ensure_future(self._pump(writer, body))
        left = asyncio.ensure_future(writer.wait_closed())
        try:
            await asyncio.wait((pump, left), return_when=asyncio.FIRST_COMPLETED)
        finally:
            left.cancel()
            if not pump.done():
                pump.cancel()
                await asyncio.wait((pump,))

    async def _pump(
        self, writer: _protocol.ResponseWriter, body: AsyncIterable[bytes | str]
    ) -> None:
        """Writes each chunk of `body`, then ends the stream. Closes `body` however it stops,
        so a generator's `finally` runs. A failing body fails the stream and is logged."""
        chunks = aiter(body)
        try:
            try:
                async for chunk in chunks:
                    if isinstance(chunk, str):
                        chunk = chunk.encode()
                    elif not isinstance(chunk, (bytes, bytearray, memoryview)):
                        raise TypeError(
                            f"a streamed body yields bytes or str, not {type(chunk).__name__}"
                        )
                    if not await writer.write(bytes(chunk)):
                        return
            finally:
                close = getattr(chunks, "aclose", None)
                if close is not None:
                    await close()
            await writer.end()
        except Exception as exc:
            self._log_failure("the streamed body of on_request", exc)
            await writer.error("the actor's response body failed")

    async def websocket(self, event: _protocol.WebSocketEvent) -> None:
        """Runs `on_websocket` for the life of a plain WebSocket. When it returns, the socket
        closes with 1000; when it raises, with 1011 and the error's `group.code`, as core closes
        a socket whose open failed."""
        hook = "on_websocket"
        if not _overrides(self.definition, hook):
            event.fail(not_configured("websocket handler"))
            return
        conn = Conn(event.conn)
        socket = WebSocket(
            event.socket,
            Request(event.method, _websocket_path(event.url), event.headers),
            restored=conn.id in self.restored,
            busy=functools.partial(self.native.begin_work, "websocket"),
        )
        try:
            self.sockets[conn.id] = socket
            invocation.set(Invocation(conn=conn, request=socket.request))
            event.done()
            try:
                await _call(self.actor.on_websocket, socket)
            except WebSocketClosed:
                # A send after the client closed ends the handler, as the close ends it.
                await socket.close()
            except Exception as exc:
                self._log_failure(hook, exc)
                if isinstance(exc, RivetError):
                    await socket.close(1011, f"{exc.group}.{exc.code}")
                else:
                    await socket.close(1011, "core.internal_error")
            else:
                await socket.close()
        finally:
            # A handler cancelled at shutdown leaves the socket as it is: core closes it, or
            # keeps it open across sleep and reopens it at the next start.
            self.sockets.pop(conn.id, None)
            socket._release()

    async def _guard(
        self, event: _Guarded, hook: str, limit: float | timedelta, *args: Any
    ) -> None:
        """Runs `hook` with `args` within `limit`: the event is done when the hook returns, and
        fails with what it raises."""
        if _overrides(self.definition, hook):
            try:
                await _limited(hook, limit, getattr(self.actor, hook), *args)
            except Exception as exc:
                self._reject(event, exc, hook)
                return
        event.done()

    def _reject(self, event: _Rejectable, exc: Exception, what: str) -> None:
        """Fails `event` with `exc`. A `UserError` is meant for the client. Core may hide
        anything else behind `internal_error`, so its traceback has to be in this process's
        log."""
        if not isinstance(exc, UserError):
            self._log_failure(what, exc)
        event.fail(exc)

    def _log_failure(self, what: str, exc: BaseException) -> None:
        log.error(
            "%s of actor %r (%s) failed",
            what,
            self.definition.name,
            self.native.actor_id,
            exc_info=exc,
        )


_Guarded = Union[_protocol.BeforeConnectEvent, _protocol.ConnectEvent, _protocol.SubscribeEvent]
_Rejectable = Union[_Guarded, _protocol.ActionEvent, _protocol.RequestEvent]


@dataclass(frozen=True)
class _Handler:
    run: Callable[[_Server, Any], Coroutine[Any, Any, None]]
    cancelled: Callable[[Any], None]
    """Answers the event of a cancelled task, which may have been cancelled before it ran."""


def _done(event: Any) -> None:
    event.done()


def _stopping(event: Any) -> None:
    """Fails an action, connection hook or subscription still running when the loop ends, as
    the Node adapter fails one when its abort token fires."""
    event.fail(RivetError("actor", "stopping", "Actor is stopping."))


_HANDLERS: dict[str, _Handler] = {
    "action": _Handler(_Server.action, _stopping),
    "cleanup": _Handler(_Server.cleanup, _done),
    "before_connect": _Handler(_Server.before_connect, _stopping),
    "connect": _Handler(_Server.connect, _stopping),
    "disconnect": _Handler(_Server.disconnect, _done),
    "subscribe": _Handler(_Server.subscribe, _stopping),
    "request": _Handler(_Server.request, _stopping),
    # A plain WebSocket is answered as its handler starts. One cancelled at shutdown is left to
    # core.
    "websocket": _Handler(_Server.websocket, lambda event: None),
}


def _on_done(
    tasks: set[asyncio.Task[None]],
    cancelled: Callable[[Any], None],
    event: Any,
    task: asyncio.Task[None],
) -> None:
    tasks.discard(task)
    # A cancelled handler did not answer its event, and a task cancelled before it began never
    # ran at all, so the event is answered here.
    if task.cancelled():
        cancelled(event)


def _connect_request(
    event: _protocol.BeforeConnectEvent | _protocol.ConnectEvent,
) -> Request | None:
    """The request a connection came with, as `ctx.request` gives it, or None."""
    head = event.request
    return None if head is None else Request(*head)


async def _read_body(event: _protocol.RequestEvent) -> AsyncIterator[bytes]:
    """The chunks of a plain request's body as the client sends them."""
    while (chunk := await event.read_body()) is not None:
        yield chunk


def _conn_params(headers: dict[str, str]) -> Any:
    """The connection params a plain request carries as JSON in `x-rivet-conn-params`, or None.
    Raises `ValueError` for a header that is not JSON, which fails the request as it does in
    core's action route and the TypeScript runtime."""
    raw = headers.get("x-rivet-conn-params")
    return None if raw is None else json.loads(raw)


def _websocket_path(url: str) -> str:
    """The path and query after `/websocket` in a plain WebSocket's gateway URL. Core strips
    `/request` from a plain request's the same way, in `normalize_actor_request_path`
    (rivetkit-core registry/http.rs)."""
    rest = url.removeprefix("/websocket")
    return rest if rest[:1] in ("", "/", "?") else url


def _overrides(definition: ActorDefinition, hook: str) -> bool:
    return getattr(definition.cls, hook) is not getattr(Actor, hook)


async def _call(fn: Callable[..., Any], *args: Any) -> Any:
    """Calls user code, sync or async, inside the awaiting task."""
    result = fn(*args)
    if inspect.isawaitable(result):
        result = await result
    return result


async def _within(limit: float | timedelta, work: Awaitable[_T], timed_out: RivetError) -> _T:
    """Awaits `work` for at most `limit`. Past that, cancels it and raises `timed_out`."""
    task = asyncio.ensure_future(work)
    try:
        return await asyncio.wait_for(task, _protocol.seconds(limit))
    except asyncio.TimeoutError:
        if task.cancelled():
            raise timed_out
        raise  # `work` raised the TimeoutError itself


async def _limited(hook: str, limit: float | timedelta, fn: Callable[..., Any], *args: Any) -> Any:
    """Runs `hook`, the user's `fn`, with `args` for at most `limit`, as the Node binding's
    `with_timeout` runs a callback: past it, cancels it and raises `callback_timed_out`."""
    return await _within(limit, _call(fn, *args), _callback_timed_out(hook, limit))


def _timed(
    ctx: _protocol.ActorContext,
    hook: _protocol.StartupHook,
    limit: float | timedelta,
    fn: Callable[..., Any],
    *args: Any,
) -> Awaitable[Any]:
    """`_limited` for a startup hook, which core times as the Node binding's
    `time_runtime_callback` does."""
    return ctx.time_runtime_callback(hook, _limited(hook, limit, fn, *args))


def _is_stopping(exc: Exception) -> bool:
    """True for core's error when the engine stops a start that has not finished."""
    return isinstance(exc, RivetError) and (exc.group, exc.code) == ("actor", "stopping")


def _callback_timed_out(hook: str, limit: float | timedelta) -> RivetError:
    """The Node adapter's error for a lifecycle hook that overran its limit."""
    ms = _protocol.milliseconds(limit)
    return RivetError(
        "actor",
        "callback_timed_out",
        f"callback `{hook}` timed out after {ms} ms",
        metadata={"callback_name": hook, "duration_ms": ms},
    )

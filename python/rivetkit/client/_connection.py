from __future__ import annotations

import asyncio
import enum
import inspect
import logging
import re
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .. import _codec
from ..errors import (
    ActorClientError,
    ActorConnDisposed,
    HttpRequestError,
    RivetError,
    received_error,
)
from ._auth import is_invalid_token
from ._encoding import ActionResponse, ErrorMessage, Event, Init, Message
from ._query import ActorQuery, GetForId, GetForKey
from ._retry import backoff, boundary, is_stale_actor, retry_after
from ._sugar import ActionAttributes
from ._transport import Closed, Frame, Socket

if TYPE_CHECKING:
    from ._client import Client

log = logging.getLogger("rivetkit.client")

_CONNECT_TIMEOUT = 20.0
"""Seconds an attempt waits for the actor's `Init`. Longer than the engine's own deadline to
open a WebSocket, 15 s, so a typed close from the engine wins over this timeout."""
_RETRY_FIRST = 0.25
_RETRY_MAX = 30.0
ERROR_NAME = re.compile(r"([\w-]+)\.([\w-]+)(?:#(.*))?", re.DOTALL)
"""A Rivet error as a close reason or the `x-rivet-error` header names it: `group.code`, and
after `#` a ray ID or a retry hint."""
_RETRY_HINT = re.compile(r"retry_after_ms=(\d+)")
_REOPENING_CLIENT_ERRORS = {
    "connection_open_timeout",
    "connection_open_interrupted",
    "get_params_failed",
}
"""The client's own errors after which an attempt is made again."""

Unsubscribe = Callable[[], None]
Params = Any
"""Connection params: a value, or a function, plain or coroutine, that returns the value for
each connection attempt and each call."""


def check_params(params: Params) -> None:
    if params is not None and not callable(params):
        _codec.check(params)


async def resolve_params(params: Params) -> Any:
    if not callable(params):
        return params
    try:
        value = params()
        if inspect.isawaitable(value):
            value = await value
        if value is not None:
            _codec.check(value)
    except Exception as error:
        raise RivetError(
            "client",
            "get_params_failed",
            f"Failed to resolve connection params: {error}",
            metadata={"error": str(error)},
        ) from error
    return value


class ConnectionStatus(enum.Enum):
    IDLE = "idle"
    """Stopped for good, or closed."""
    CONNECTING = "connecting"
    CONNECTED = "connected"
    DISCONNECTED = "disconnected"
    """Between attempts."""


@dataclass(frozen=True)
class _Opening: ...


@dataclass(frozen=True)
class _Open: ...


@dataclass(frozen=True)
class _Waiting: ...


@dataclass(frozen=True)
class _Stopped:
    error: Exception


@dataclass(frozen=True)
class _Closed: ...


_State = _Opening | _Open | _Waiting | _Stopped | _Closed

_STATUS = {
    _Opening: ConnectionStatus.CONNECTING,
    _Open: ConnectionStatus.CONNECTED,
    _Waiting: ConnectionStatus.DISCONNECTED,
    _Stopped: ConnectionStatus.IDLE,
    _Closed: ConnectionStatus.IDLE,
}


class _Listener:
    """One registration. Registering the same callback twice gives two listeners."""

    def __init__(self, callback: Callable[..., Any]) -> None:
        self.callback = callback


class ActorConnection(ActionAttributes):
    """A connection to one actor, opened in the background and reopened after it drops.

    `conn.increment(5)` is `conn.action("increment", 5)`. Leaving `async with` closes it.
    """

    def __init__(
        self, client: Client, query: ActorQuery, params: Params, skip_ready_wait: bool | None
    ) -> None:
        self._client = client
        self._query = query
        self._params = params
        self._skip_ready_wait = skip_ready_wait
        """The connection's own, or None for the client's."""
        self._auth_retry = True
        """Whether a token Rivet refuses may still be renewed and tried. Each open resets it."""
        self._encoding = client._encoding
        self._state: _State = _Opening()
        self._changed = asyncio.Event()
        """Set, and replaced, at each change of state."""
        self._actor_id = query.actor_id if isinstance(query, GetForId) else None
        self._connection_id: str | None = None
        self._next_id = 0
        self._actions: dict[int, asyncio.Future[Any]] = {}
        self._outbox: deque[tuple[int | None, Frame]] = deque()
        """Frames to send once open, each with its action ID, or None for a subscription."""
        self._wake = asyncio.Event()
        self._socket: Socket | None = None
        """The socket of the attempt under way."""
        self._events: dict[str, list[_Listener]] = {}
        self._on_open: list[_Listener] = []
        self._on_close: list[_Listener] = []
        self._on_error: list[_Listener] = []
        self._on_status_change: list[_Listener] = []
        self._callbacks: set[asyncio.Future[Any]] = set()
        self._task = asyncio.get_running_loop().create_task(self._run())

    async def __aenter__(self) -> ActorConnection:
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        await self.close()

    @property
    def status(self) -> ConnectionStatus:
        return _STATUS[type(self._state)]

    @property
    def actor_id(self) -> str | None:
        """The ID of the actor the connection reached, from its `Init`. A connection by ID
        knows it from the start."""
        return self._actor_id

    @property
    def connection_id(self) -> str | None:
        """The ID the actor gave the last socket that opened, or None before one opened."""
        return self._connection_id

    async def wait_open(self) -> None:
        """Waits until the connection is open, and returns at once when it is. Raises the
        error that stopped the connection for good, or `ActorConnDisposed` once it is closed,
        instead of waiting for an open that cannot come."""
        while True:
            state, changed = self._state, self._changed
            if isinstance(state, _Open):
                return
            _raise_if_ended(state)
            await changed.wait()

    async def action(self, name: str, *args: Any) -> Any:
        """Calls action `name` with `args` over the connection and returns its output.

        An action waits while the connection opens or reconnects. Cancel it, for example with
        `asyncio.wait_for`, to give up; an action not yet sent is then never sent. When the
        connection drops or an attempt to open it fails, the action fails with that error,
        because its answer cannot arrive; one that was sent may still have run.
        """
        _raise_if_ended(self._state)
        action_id = self._next_id
        frame = self._encoding.action_message(action_id, name, args)
        self._next_id += 1
        future = asyncio.get_running_loop().create_future()
        self._actions[action_id] = future
        self._outbox.append((action_id, frame))
        self._wake.set()
        try:
            return await future
        finally:
            self._actions.pop(action_id, None)

    def on(self, event: str, callback: Callable[..., Any]) -> Unsubscribe:
        """Calls `callback` with the arguments of each `event` the actor sends. Returns the
        function that stops it."""
        listeners = self._events.get(event)
        if listeners is None:
            listeners = self._events[event] = []
            self._send_subscription(event, True)
        listener = _Listener(callback)
        listeners.append(listener)

        def off() -> None:
            if listener not in listeners:
                return
            listeners.remove(listener)
            if not listeners and self._events.get(event) is listeners:
                del self._events[event]
                self._send_subscription(event, False)

        return off

    def once(self, event: str, callback: Callable[..., Any]) -> Unsubscribe:
        """Calls `callback` for the next `event` only."""

        def fire(*args: Any) -> Any:
            off()
            return callback(*args)

        off = self.on(event, fire)
        return off

    def on_open(self, callback: Callable[[], Any]) -> Unsubscribe:
        """Calls `callback` each time the connection opens, and soon after this call when it is
        open already."""
        off = _register(self._on_open, callback)
        if isinstance(self._state, _Open):
            listener = self._on_open[-1]

            def fire() -> None:
                if listener in self._on_open:
                    self._call(callback)

            asyncio.get_running_loop().call_soon(fire)
        return off

    def on_close(self, callback: Callable[[], Any]) -> Unsubscribe:
        """Calls `callback` each time an open connection closes."""
        return _register(self._on_close, callback)

    def on_error(self, callback: Callable[[RivetError], Any]) -> Unsubscribe:
        """Calls `callback` with each `RivetError` that belongs to no action: an attempt that
        failed, an error the actor sent for the connection, or the error that stopped it for
        good."""
        return _register(self._on_error, callback)

    def on_status_change(self, callback: Callable[[ConnectionStatus], Any]) -> Unsubscribe:
        """Calls `callback` with each new status."""
        return _register(self._on_status_change, callback)

    async def close(self) -> None:
        """Closes the connection and stops reconnecting. Pending actions fail with
        `ActorConnDisposed`, and coroutine callbacks still running are cancelled."""
        if not isinstance(self._state, _Closed):
            self._enter(_Closed())
            self._client._connections.discard(self)
            self._fail_all(ActorConnDisposed())
            self._events.clear()
            current = asyncio.current_task()
            for callback in list(self._callbacks):
                if callback is not current:
                    callback.cancel()
            socket = self._socket
            if socket is not None:
                await socket.close(1000, "Disposed")
            else:
                self._task.cancel()
        await asyncio.wait([self._task])

    def __repr__(self) -> str:
        return f"ActorConnection({self._query!r}, {self.status.value})"

    async def _run(self) -> None:
        failures = 0
        try:
            while True:
                opened, error = await self._attempt()
                if isinstance(self._state, _Closed):
                    return
                if opened or not self._keeps_actions(error):
                    self._fail_all(error)
                    self._report(error)
                if self._ends(error, opened):
                    if not isinstance(error, RivetError):
                        failed = RivetError(
                            "client",
                            "connection_open_failed",
                            f"Failed to open connection: {error}",
                            metadata={"error": str(error)},
                        )
                        failed.__cause__ = error
                        error = failed
                        self._report(error)
                    self._stop(error)
                    return
                if opened:
                    failures = 0
                    continue
                failures += 1
                log.warning("failed to open the connection to %r: %s", self._query, error)
                wait = backoff(failures, first=_RETRY_FIRST, most=_RETRY_MAX)
                await asyncio.sleep(wait + (retry_after(error) or 0.0))
        except Exception as error:
            log.exception("the connection to %r failed", self._query)
            self._stop(ActorClientError(f"The connection failed: {error}"))

    async def _attempt(self) -> tuple[bool, Exception]:
        self._enter(_Opening())
        try:
            socket, token = await self._client._open_socket(
                self._query,
                "/connect",
                self._params,
                encoding=self._encoding.name,
                skip_ready_wait=self._skip_ready_wait,
            )
        except HttpRequestError as error:
            interrupted = RivetError("client", "connection_open_interrupted", str(error))
            interrupted.__cause__ = error
            self._enter(_Waiting())
            return False, interrupted
        except Exception as error:
            self._enter(_Waiting())
            return False, error
        self._socket = socket
        closing = (1000, "Connection opening failed")
        try:
            try:
                ended = await asyncio.wait_for(self._handshake(socket), _CONNECT_TIMEOUT)
            except asyncio.TimeoutError:
                closing = (1000, "Connect timeout")
                return False, RivetError(
                    "client",
                    "connection_open_timeout",
                    f"Connection did not open within {_CONNECT_TIMEOUT:g} s",
                )
            opened = isinstance(ended, Init)
            if isinstance(ended, Init):
                closing = (1000, "")
                self._open(ended)
                ended = await self._serve(socket)
            if not isinstance(ended, Closed):
                return opened, await self._with_start_failure(ended)
            closed_error = await self._with_start_failure(_closed_error(ended, opened=opened))
            if (
                isinstance(closed_error, RivetError)
                and is_invalid_token(closed_error.group, closed_error.code)
                and not await self._client._renew_after(ended, token)
            ):
                self._auth_retry = False
            return opened, closed_error
        finally:
            await socket.close(*closing)
            self._socket = None
            if not isinstance(self._state, _Closed):
                self._enter(_Waiting())

    async def _handshake(self, socket: Socket) -> Init | Exception | Closed:
        while True:
            frame = await socket.recv()
            if isinstance(frame, Closed):
                return frame
            message = self._read(frame)
            if isinstance(message, Init):
                return message
            if isinstance(message, ErrorMessage) and message.action_id is None:
                return message.error
            if message is not None:
                self._receive(message)

    async def _serve(self, socket: Socket) -> Closed:
        writer = asyncio.get_running_loop().create_task(self._write(socket))
        try:
            while True:
                frame = await socket.recv()
                if isinstance(frame, Closed):
                    return frame
                message = self._read(frame)
                if message is not None:
                    self._receive(message)
        finally:
            writer.cancel()
            await asyncio.wait([writer])

    async def _with_start_failure(self, error: Exception) -> Exception:
        if self._actor_id is None:
            return error
        actor = GetForId(self._query.name, self._actor_id)
        return await self._client._with_start_failure(error, actor)

    def _read(self, frame: Frame) -> Message | None:
        try:
            return self._encoding.message(frame)
        except ValueError:
            log.warning("ignored a message the client cannot read: %r", frame)
            return None

    def _open(self, init: Init) -> None:
        self._actor_id, self._connection_id = init.actor_id, init.connection_id
        self._auth_retry = True
        resubscribe = [(None, self._encoding.subscription_message(e, True)) for e in self._events]
        self._outbox = deque([*resubscribe, *self._outbox])
        self._wake.set()
        self._enter(_Open())

    async def _write(self, socket: Socket) -> None:
        try:
            while True:
                while self._outbox:
                    action_id, frame = self._outbox.popleft()
                    if action_id is None or action_id in self._actions:
                        await socket.send(frame)
                self._wake.clear()
                await self._wake.wait()
        except Exception:
            log.exception("sending on the connection to %r failed", self._query)
            await socket.close(1011, "client send failed")

    def _receive(self, message: Message) -> None:
        if isinstance(message, ActionResponse):
            _settle(self._actions.get(message.id), result=message.output)
        elif isinstance(message, Event):
            for listener in list(self._events.get(message.name, ())):
                self._call(listener.callback, *message.args)
        elif isinstance(message, ErrorMessage):
            if message.action_id is not None:
                _settle(self._actions.get(message.action_id), error=message.error)
            else:
                self._fail_all(message.error)
                self._report(message.error)

    def _send_subscription(self, event: str, subscribe: bool) -> None:
        # Sent only while open: the next socket sends every subscription when it opens.
        if isinstance(self._state, _Open):
            self._outbox.append((None, self._encoding.subscription_message(event, subscribe)))
            self._wake.set()

    def _keeps_actions(self, error: Exception) -> bool:
        timed_out = isinstance(error, RivetError) and (error.group, error.code) == (
            "client",
            "connection_open_timeout",
        )
        return timed_out or self._finds_actor_again(error)

    def _finds_actor_again(self, error: Exception) -> bool:
        if isinstance(self._query, GetForId) or not isinstance(error, RivetError):
            return False
        if isinstance(self._query, GetForKey) and (error.group, error.code) == (
            "actor",
            "not_found",
        ):
            return False
        return is_stale_actor(error, destroying=False)

    def _ends(self, error: Exception, opened: bool) -> bool:
        if isinstance(error, RivetError) and is_invalid_token(error.group, error.code):
            if not self._auth_retry:
                return True
            if not opened:
                self._auth_retry = False
            return False
        if isinstance(error, RivetError) and (error.group, error.code) in (
            ("actor", "destroyed"),
            ("auth", "forbidden"),
        ):
            return True
        if opened:
            return False
        return not self._reopens(error)

    def _reopens(self, error: Exception) -> bool:
        if not isinstance(error, RivetError):
            return False
        if error.group == "client" and error.code in _REOPENING_CLIENT_ERRORS:
            return True
        return self._finds_actor_again(error) or boundary(error) is not None

    def _stop(self, error: Exception) -> None:
        self._enter(_Stopped(error))
        self._client._connections.discard(self)
        self._fail_all(error)

    def _enter(self, state: _State) -> None:
        previous, self._state = self._state, state
        self._changed.set()
        self._changed = asyncio.Event()
        status = _STATUS[type(state)]
        if status is not _STATUS[type(previous)]:
            self._emit(self._on_status_change, status)
        if isinstance(state, _Open):
            self._emit(self._on_open)
        elif isinstance(previous, _Open):
            self._emit(self._on_close)

    def _fail_all(self, error: Exception) -> None:
        for future in self._actions.values():
            _settle(future, error=error)
        self._outbox.clear()

    def _report(self, error: Exception) -> None:
        if isinstance(error, RivetError):
            self._emit(self._on_error, error)

    def _emit(self, listeners: list[_Listener], *args: Any) -> None:
        for listener in list(listeners):
            self._call(listener.callback, *args)

    def _call(self, callback: Callable[..., Any], *args: Any) -> None:
        """Runs a user callback: a plain function now, a coroutine function as its own task,
        so a slow callback never holds up the connection."""
        try:
            result = callback(*args)
        except Exception:
            log.exception("connection callback %r raised", callback)
            return
        if inspect.isawaitable(result):
            task = asyncio.ensure_future(result)
            self._callbacks.add(task)
            task.add_done_callback(self._callback_done)

    def _callback_done(self, task: asyncio.Future[Any]) -> None:
        self._callbacks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            log.error("connection callback raised", exc_info=task.exception())


def _raise_if_ended(state: _State) -> None:
    if isinstance(state, _Closed):
        raise ActorConnDisposed()
    if isinstance(state, _Stopped):
        raise state.error.with_traceback(None)


def _register(listeners: list[_Listener], callback: Callable[..., Any]) -> Unsubscribe:
    listener = _Listener(callback)
    listeners.append(listener)

    def off() -> None:
        if listener in listeners:
            listeners.remove(listener)

    return off


def _settle(
    future: asyncio.Future[Any] | None, *, result: Any = None, error: Exception | None = None
) -> None:
    if future is None or future.done():
        return
    if error is not None:
        future.set_exception(error)
    else:
        future.set_result(result)


def _closed_error(closed: Closed, *, opened: bool) -> Exception:
    """The error for a socket that closed. A reason `group.code#ray` names a Rivet error; one
    ending in `#retry_after_ms=N` carries Rivet's hint for when to try again. A socket that
    closed without a close frame before it opened was interrupted, which an attempt survives."""
    parsed = ERROR_NAME.fullmatch(closed.reason)
    if parsed is None:
        how = "lost" if closed.code == 1006 else "closed"
        message = f"Connection {how} (code: {closed.code}, reason: {closed.reason})"
        if not opened and closed.code == 1006:
            return RivetError("client", "connection_open_interrupted", message)
        return ActorClientError(message)
    group, code, suffix = parsed.groups()
    message = f"Connection closed: {closed.reason}"
    hint = _RETRY_HINT.fullmatch(suffix or "")
    if hint is None:
        return received_error(group, code, message, ray_id=suffix)
    retry_after_ms = int(hint[1])
    if (group, code) == ("guard", "service_unavailable"):
        message = (
            "The gateway could not open the actor connection. RivetKit will retry "
            f"automatically after at least {retry_after_ms} ms. If connection failures increase "
            "with load, reduce concurrent connection attempts and ramp up gradually. If they "
            "persist at low load, ask your cluster operator to check gateway and storage health."
        )
    return received_error(group, code, message, {"retry_after_ms": retry_after_ms})

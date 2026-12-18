"""A WebSocket connection to one actor: actions, events and reconnection.

It reconnects the way the Rust client's `connection.rs` does: an attempt that opened is
followed at once by the next, and failed attempts wait 1 s, doubling up to 30 s. It stops for
good when the actor is destroyed, when Rivet refuses the token, and when an actor the query
names by ID, or by key with `get`, is not found.
"""

from __future__ import annotations

import asyncio
import enum
import inspect
import logging
import re
from collections import deque
from collections.abc import Callable
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from ..errors import ActorClientError, ActorConnDisposed, RivetError, received_error
from ._encoding import JSON, ActionResponse, ErrorMessage, Event, Init, Message
from ._query import ActorQuery, GetForId, GetForKey, gateway_target
from ._sugar import ActionAttributes
from ._transport import Closed, Frame, Socket

if TYPE_CHECKING:
    from ._client import Client

log = logging.getLogger("rivetkit.client")

_RETRY_FIRST = 1.0
_RETRY_MAX = 30.0
_STRUCTURED_REASON = re.compile(r"([\w-]+)\.([\w-]+)(?:#.*)?", re.DOTALL)
_REFUSED_TOKEN = {"invalid_token", "token_expired", "insufficient_permissions"}

Unsubscribe = Callable[[], None]


class ConnectionStatus(enum.Enum):
    IDLE = "idle"
    """Not started yet, or stopped for good."""
    CONNECTING = "connecting"
    CONNECTED = "connected"
    DISCONNECTED = "disconnected"
    """Between attempts, or after `disconnect()`."""


class _Listener:
    """One registration. Registering the same callback twice gives two listeners."""

    def __init__(self, callback: Callable[..., Any]) -> None:
        self.callback = callback


class ActorConnection(ActionAttributes):
    """A connection to one actor, opened in the background and reopened after it drops.

    `conn.increment(5)` is `conn.action("increment", 5)`. Leaving `async with` disconnects.
    """

    def __init__(self, client: Client, query: ActorQuery, params: Any) -> None:
        self._client = client
        self._query = query
        self._params = params
        self._encoding = client._encoding
        self._status = ConnectionStatus.IDLE
        self._next_id = 0
        self._actions: dict[int, asyncio.Future[Any]] = {}
        self._sent: set[int] = set()
        """Actions sent on the open socket. They fail when it closes."""
        self._outbox: deque[tuple[int | None, Frame]] = deque()
        """Frames to send once open, each with its action ID, or None for a subscription."""
        self._wake = asyncio.Event()
        self._events: dict[str, list[_Listener]] = {}
        self._on_open: list[_Listener] = []
        self._on_close: list[_Listener] = []
        self._on_error: list[_Listener] = []
        self._on_status_change: list[_Listener] = []
        self._callbacks: set[asyncio.Future[Any]] = set()
        self._stopped: Callable[[], Exception] | None = None
        self._disposed = False
        self._task = asyncio.get_running_loop().create_task(self._run())

    async def __aenter__(self) -> ActorConnection:
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        await self.disconnect()

    @property
    def status(self) -> ConnectionStatus:
        return self._status

    async def action(self, name: str, *args: Any) -> Any:
        """Calls action `name` with `args` over the connection and returns its output.

        An action waits while the connection opens or reconnects. Cancel it, for example with
        `asyncio.wait_for`, to give up; an action not yet sent is then never sent. An action
        sent before the connection dropped fails, because its answer cannot arrive; it may
        still have run.
        """
        if self._disposed:
            raise ActorConnDisposed()
        if self._stopped is not None:
            raise self._stopped()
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
            self._sent.discard(action_id)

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
        """Calls `callback` each time the connection opens."""
        return _register(self._on_open, callback)

    def on_close(self, callback: Callable[[], Any]) -> Unsubscribe:
        """Calls `callback` each time an open connection closes."""
        return _register(self._on_close, callback)

    def on_error(self, callback: Callable[[Exception], Any]) -> Unsubscribe:
        """Calls `callback` with each error that belongs to no action: an attempt that failed,
        an error the actor sent for the connection, or the error that stopped it for good."""
        return _register(self._on_error, callback)

    def on_status_change(self, callback: Callable[[ConnectionStatus], Any]) -> Unsubscribe:
        """Calls `callback` with each new status."""
        return _register(self._on_status_change, callback)

    async def disconnect(self) -> None:
        """Closes the connection and stops reconnecting. Pending actions fail with
        `ActorConnDisposed`."""
        if not self._disposed:
            self._disposed = True
            self._client._connections.discard(self)
            self._set_status(ConnectionStatus.DISCONNECTED)
            self._fail_all(ActorConnDisposed)
            self._events.clear()
            self._task.cancel()
        await asyncio.wait([self._task])

    def __repr__(self) -> str:
        return f"ActorConnection({self._query!r}, {self._status.value})"

    async def _run(self) -> None:
        delay = _RETRY_FIRST
        while True:
            opened, closed = await self._attempt()
            if closed is not None and self._stops(closed, opened):
                self._stop(closed)
                return
            if opened:
                delay = _RETRY_FIRST
                continue
            await asyncio.sleep(delay)
            delay = min(delay * 2, _RETRY_MAX)

    async def _attempt(self) -> tuple[bool, Closed | None]:
        """Opens one socket and serves it until it closes. Returns whether it opened and how
        it closed, or None for a socket that did not open."""
        self._set_status(ConnectionStatus.CONNECTING)
        try:
            socket = await self._dial()
        except (ActorClientError, RivetError) as error:
            self._emit(self._on_error, error)
            self._set_status(ConnectionStatus.DISCONNECTED)
            return False, None
        opened = False
        closed = Closed(1006, "")
        writer: asyncio.Task[None] | None = None
        try:
            while True:
                frame = await socket.recv()
                if isinstance(frame, Closed):
                    closed = frame
                    break
                try:
                    message = self._encoding.message(frame)
                except ValueError:
                    log.warning("ignored a message the client cannot read: %r", frame)
                    continue
                if isinstance(message, Init):
                    opened = True
                    self._open()
                    writer = asyncio.get_running_loop().create_task(self._write(socket))
                else:
                    self._receive(message)
        finally:
            if writer is not None:
                writer.cancel()
            self._fail_sent(closed)
            self._set_status(ConnectionStatus.DISCONNECTED)
            if opened:
                self._emit(self._on_close)
            # Last, so a `disconnect()` that interrupts the close skips no bookkeeping.
            await socket.close()
        return opened, closed

    async def _dial(self) -> Socket:
        client = self._client
        settings = await client._settings()
        target = gateway_target(self._query, settings.namespace, settings.pool_name)
        url = "ws" + settings.url(f"{target.path}/connect", target.params).removeprefix("http")
        protocols = ["rivet", f"rivet_encoding.{self._encoding.name}"]
        if settings.token is not None:
            protocols.append(f"rivet_token.{settings.token}")
        if self._params is not None:
            params = JSON.dumps(self._params).decode()
            protocols.append(f"rivet_conn_params.{quote(params, safe='')}")
        return await client._transport.connect(url, protocols, client._headers)

    def _open(self) -> None:
        self._set_status(ConnectionStatus.CONNECTED)
        self._emit(self._on_open)
        # The actor forgot this connection's subscriptions with the last socket, and the
        # subscriptions go before the actions queued meanwhile, as in the Rust client.
        resubscribe = [(None, self._encoding.subscription_message(e, True)) for e in self._events]
        self._outbox = deque([*resubscribe, *self._outbox])
        self._wake.set()

    async def _write(self, socket: Socket) -> None:
        while True:
            while self._outbox:
                action_id, frame = self._outbox.popleft()
                if action_id is not None:
                    if action_id not in self._actions:
                        continue
                    self._sent.add(action_id)
                await socket.send(frame)
            self._wake.clear()
            await self._wake.wait()

    def _receive(self, message: Message) -> None:
        if isinstance(message, ActionResponse):
            _settle(self._actions.get(message.id), result=message.output)
        elif isinstance(message, Event):
            for listener in list(self._events.get(message.name, ())):
                self._call(listener.callback, *message.args)
        elif isinstance(message, ErrorMessage):
            if message.action_id is None:
                self._emit(self._on_error, message.error)
            else:
                _settle(self._actions.get(message.action_id), error=message.error)

    def _send_subscription(self, event: str, subscribe: bool) -> None:
        # Sent only while open: the next socket sends every subscription when it opens.
        if self._status is ConnectionStatus.CONNECTED:
            self._outbox.append((None, self._encoding.subscription_message(event, subscribe)))
            self._wake.set()

    def _fail_sent(self, closed: Closed) -> None:
        for action_id in self._sent:
            _settle(self._actions.get(action_id), error=_closed_error(closed))
        self._sent.clear()
        self._outbox = deque(entry for entry in self._outbox if entry[0] is not None)

    def _fail_all(self, error: Callable[[], Exception]) -> None:
        for future in self._actions.values():
            _settle(future, error=error())
        self._sent.clear()
        self._outbox.clear()

    def _stops(self, closed: Closed, opened: bool) -> bool:
        """Whether every later attempt would close the same way."""
        parsed = _STRUCTURED_REASON.fullmatch(closed.reason)
        if parsed is None:
            return False
        group, code = parsed.groups()
        if (group, code) == ("actor", "destroyed"):
            return True
        if group == "auth" and code in _REFUSED_TOKEN:
            return True
        if (group, code) == ("actor", "not_found"):
            # A `get_or_create` creates the actor again; a `get` stops once it has none.
            return isinstance(self._query, GetForId) or (
                isinstance(self._query, GetForKey) and not opened
            )
        return False

    def _stop(self, closed: Closed) -> None:
        def stopped() -> Exception:
            return _closed_error(closed)

        self._stopped = stopped
        self._set_status(ConnectionStatus.IDLE)
        self._fail_all(stopped)
        self._emit(self._on_error, stopped())

    def _set_status(self, status: ConnectionStatus) -> None:
        if status is self._status:
            return
        self._status = status
        self._emit(self._on_status_change, status)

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


def _closed_error(closed: Closed) -> Exception:
    """The error for a socket that closed: the Rivet error its reason names, as
    `group.code#ray`, or a client error with the close code."""
    parsed = _STRUCTURED_REASON.fullmatch(closed.reason)
    if parsed is not None:
        group, code = parsed.groups()
        return received_error(group, code, f"Connection closed: {closed.reason}")
    how = "lost" if closed.code == 1006 else "closed"
    return ActorClientError(f"Connection {how} (code: {closed.code}, reason: {closed.reason})")

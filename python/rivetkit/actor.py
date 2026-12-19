"""Actor classes, the `@action` marker, actor options, and the definition `Registry.register`
builds."""

from __future__ import annotations

import dataclasses
import inspect
import os
import re
from collections.abc import Awaitable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from types import MappingProxyType
from typing import Any, Callable, TypeVar, overload

from . import _protocol
from .conn import Conn
from .context import ActorContext
from .fork import Fork
from .http import Request, Response
from .sql import SqliteProfiling
from .websocket import WebSocket

_F = TypeVar("_F", bound=Callable[..., Any])
_ACTION_MARK = "__rivetkit_action__"


class Actor:
    """Base class for an actor. One instance lives for each start of an actor.

    Fields set in `__init__` live in memory and are lost when the actor sleeps. Durable data
    belongs in `self.ctx.sql`.

    Override a hook with an `async def` or a plain `def`; the runtime runs only the hooks a
    subclass overrides.
    """

    def __init__(self, ctx: ActorContext) -> None:
        self.ctx = ctx

    def on_migrate(self, is_new: bool) -> Awaitable[None] | None:
        """Runs on every start, first. `is_new` is True on the actor's first start. It runs in
        no transaction; `self.ctx.sql.transaction()` groups statements that must apply together.
        When the engine stops the start, it is cancelled; when the engine destroyed the actor,
        `on_destroy` runs next."""

    def on_create(self, input: Any) -> Awaitable[None] | None:
        """Runs on the first start only, after `on_migrate`. `input` is the decoded input the
        actor was created with, or None. Store what later starts need in SQL. It has 5 seconds;
        a raise or a timeout fails the start."""

    def on_fork(self, fork: Fork) -> Awaitable[None] | None:
        """Runs once, at the first start of a fork, after `on_migrate` and before `on_wake`.
        `on_create` does not run for a fork. `fork` names the source actor and carries the fork
        input. It has 5 seconds; a raise or a timeout fails the start, and it runs again on the
        next start."""

    def on_wake(self) -> Awaitable[None] | None:
        """Runs on every start, last. Requests wait until it finishes. It has 30 seconds; a
        raise or a timeout fails the start."""

    def on_sleep(self) -> Awaitable[None] | None:
        """Runs when the actor starts to sleep. It is cancelled when the shutdown grace period
        runs out."""

    def on_destroy(self) -> Awaitable[None] | None:
        """Runs when an awake actor is destroyed. It is cancelled when the shutdown grace period
        runs out."""

    def on_before_connect(self, params: Any) -> Awaitable[None] | None:
        """Runs when a client connects: over a WebSocket, or for one HTTP action call or plain
        request. `params` is the decoded params the client sent, or None. Raise to reject the
        connection. The connection is not in `ctx.conns` yet."""

    def on_connect(self, conn: Conn) -> Awaitable[None] | None:
        """Runs once the connection is in `ctx.conns`. Raise to reject it."""

    def on_subscribe(self, conn: Conn, event_name: str) -> Awaitable[None] | None:
        """Runs when a connection subscribes to `event_name`. Raise to refuse; Rivet then closes
        the connection with the error."""

    def on_disconnect(self, conn: Conn) -> Awaitable[None] | None:
        """Runs when a connection closes for any reason: the client left, `conn.disconnect()`
        was called, or the actor is going to sleep or being destroyed. An error it raises is
        logged."""

    def on_before_action_response(self, name: str, args: tuple[Any, ...], output: Any) -> Any:
        """Runs after action `name` returned `output` for `args`, for every run of an action,
        those of schedules and cron jobs included. What it returns is the output sent. It has
        its own `action_timeout` limit, and an error it raises fails the action. `ctx.conn` and
        `ctx.scheduled_fire` are those of the action. It does not run when the action raised."""
        return output

    def on_request(self, request: Request) -> Awaitable[Response] | Response:
        """Answers a plain HTTP request sent to `/gateway/{actor}/request/{path}`; `request.path`
        is `/{path}`. It must return a `Response`. The request is a connection of its own, so
        the connection hooks run around it and `ctx.conn` is set inside. It has the
        `action_timeout` limit; a streamed body has none. Without this hook, requests get 404."""
        raise NotImplementedError

    def on_websocket(self, websocket: WebSocket) -> Awaitable[None] | None:
        """Serves a plain WebSocket opened at `/gateway/{actor}/websocket/{path}`;
        `websocket.request.path` is `/{path}`. It runs for the life of the socket. When it
        returns, the socket closes with 1000; when it raises, with 1011 and the error's
        `group.code`. The socket is a connection of its own, so the connection hooks run around
        it and `ctx.conn` is set inside. Without this hook, the socket closes with 1011."""
        raise NotImplementedError


@overload
def action(fn: _F, /) -> _F: ...
@overload
def action(*, name: str | None = None) -> Callable[[_F], _F]: ...


def action(fn: Any = None, /, *, name: str | None = None) -> Any:
    """Marks a method as an action clients can call. `name` overrides the wire name, which is
    the method name by default."""
    if name is not None and (not isinstance(name, str) or not name):
        raise TypeError("action name must be a non-empty str")

    def mark(fn: _F) -> _F:
        if not callable(fn):
            raise TypeError(f"@action applies to methods, not {type(fn).__name__}")
        setattr(fn, _ACTION_MARK, name or fn.__name__)
        return fn

    return mark if fn is None else mark(fn)


_CHECK = "rivetkit_check"
"""The metadata key of each option's check, a function of the field and its value."""


def _option(default: Any, check: Callable[[dataclasses.Field[Any], Any], None]) -> Any:
    """A field of `ActorOptions` with `default`, whose value `check` validates."""
    return dataclasses.field(default=default, metadata={_CHECK: check})


def _duration(option: dataclasses.Field[Any], value: Any) -> None:
    """A number of seconds or a `timedelta`: finite, greater than zero and at most core's u32
    of milliseconds. None only where it is the default, which keeps Rivet's."""
    if value is None and option.default is None:
        return
    _protocol.check_duration(option.name, value)


def _count(option: dataclasses.Field[Any], value: Any) -> None:
    """A whole number from zero to core's u32 maximum."""
    _protocol.check_whole(option.name, value, 0, _protocol.MAX_U32)


def _flag(option: dataclasses.Field[Any], value: Any) -> None:
    if not isinstance(value, bool):
        raise TypeError(f"{option.name} must be a bool, not {type(value).__name__}")


def _text(option: dataclasses.Field[Any], value: Any) -> None:
    """None, or a str that is not empty."""
    if value is None:
        return
    if not isinstance(value, str):
        raise TypeError(f"{option.name} must be a str, not {type(value).__name__}")
    if not value:
        raise ValueError(f"{option.name} must not be empty")


def _rate(option: dataclasses.Field[Any], value: Any) -> None:
    """None, or a sample rate from 0 to 1."""
    if value is not None:
        _protocol.check_rate(option.name, value)


def _action_rates(option: dataclasses.Field[Any], value: Any) -> None:
    """A mapping of action name to sample rate."""
    if not isinstance(value, Mapping):
        raise TypeError(f"{option.name} must be a mapping, not {type(value).__name__}")
    for name, rate in value.items():
        if not isinstance(name, str):
            raise TypeError(f"{option.name} keys must be action names, not {type(name).__name__}")
        _protocol.check_rate(f"{option.name}[{name!r}]", rate)


def _profiling(option: dataclasses.Field[Any], value: Any) -> None:
    if value is not None and not isinstance(value, SqliteProfiling):
        raise TypeError(f"{option.name} must be a SqliteProfiling, not {type(value).__name__}")


_BUILTIN_INSPECTOR_TABS = frozenset(
    ("workflow", "database", "state", "queue", "schedules", "connections", "console")
)
"""The ids of the inspector's own tabs, which `hidden_inspector_tabs` takes."""


@dataclass(frozen=True)
class InspectorTab:
    """A tab of the actor's own in Rivet's inspector, which shows the page in directory
    `source`, from its `index.html`. A relative `source` is taken from the working directory
    when the actor is registered. Rivet serves the directory's files to anyone who can reach
    the actor, without the inspector token."""

    id: str
    """Letters, digits, `_` and `-`, and not the id of a built-in tab."""
    label: str
    source: str | os.PathLike[str]
    icon: str | None = None
    """An icon name the dashboard knows; None, or an unknown name, shows a plain icon."""

    def __post_init__(self) -> None:
        kinds: dict[str, type | tuple[type, ...]] = {
            "id": str,
            "label": str,
            "icon": (str, type(None)),
            "source": (str, os.PathLike),
        }
        for name, kind in kinds.items():
            value = getattr(self, name)
            if not isinstance(value, kind):
                raise TypeError(f"inspector tab {name} cannot be a {type(value).__name__}")
        if not re.fullmatch(r"[A-Za-z0-9_-]+", self.id):
            raise ValueError(
                f"inspector tab id must be letters, digits, '_' and '-', got {self.id!r}"
            )
        if self.id in _BUILTIN_INSPECTOR_TABS:
            raise ValueError(
                f"inspector tab id {self.id!r} is a built-in tab's; hide that one with "
                "hidden_inspector_tabs"
            )
        if not (self.label and self.icon != "" and os.fspath(self.source)):
            raise ValueError(f"inspector tab {self.id!r} has an empty label, icon or source")

    def _root(self) -> str:
        """The absolute path of `source`. Raises `ValueError` unless it is a directory other
        than the filesystem root."""
        root = os.path.abspath(self.source)
        if root == os.path.dirname(root):
            raise ValueError(
                f"inspector tab {self.id!r}: source {root} is the filesystem root; point it at "
                "the tab's own directory"
            )
        if not os.path.isdir(root):
            raise ValueError(f"inspector tab {self.id!r}: source {root} is not a directory")
        return root


def _tabs(option: dataclasses.Field[Any], value: Any) -> None:
    """A sequence of `InspectorTab` with distinct ids."""
    if isinstance(value, (str, bytes)) or not isinstance(value, Sequence):
        raise TypeError(f"{option.name} must be a sequence of InspectorTab")
    ids = set()
    for tab in value:
        if not isinstance(tab, InspectorTab):
            raise TypeError(f"{option.name} must hold InspectorTab, not {type(tab).__name__}")
        if tab.id in ids:
            raise ValueError(f"{option.name} has the id {tab.id!r} twice")
        ids.add(tab.id)


def _builtin_tabs(option: dataclasses.Field[Any], value: Any) -> None:
    """A collection of built-in tab ids."""
    if isinstance(value, (str, bytes)) or not isinstance(value, Collection):
        raise TypeError(f"{option.name} must be a collection of tab ids")
    for tab in value:
        if tab not in _BUILTIN_INSPECTOR_TABS:
            raise ValueError(
                f"{option.name} takes the built-in tabs {sorted(_BUILTIN_INSPECTOR_TABS)}, "
                f"got {tab!r}"
            )


@dataclass(frozen=True, kw_only=True)
class ActorOptions:
    """Per-actor options. Each duration is a number of seconds or a `timedelta`, greater than
    zero. A field keeps the value as given."""

    sleep_timeout: float | timedelta | None = _option(None, _duration)
    """Idle time before the actor starts to sleep. None keeps Rivet's default, 30 s."""
    sleep_grace_period: float | timedelta | None = _option(None, _duration)
    """The whole shutdown window for sleep and destroy, cleanup hooks included. None keeps
    Rivet's default, 15 s."""
    on_migrate_timeout: float | timedelta = _option(30.0, _duration)
    """Time limit for `on_migrate`."""
    action_timeout: float | timedelta = _option(60.0, _duration)
    """Time limit for one action, and on its own for `on_before_action_response`."""
    on_before_connect_timeout: float | timedelta = _option(5.0, _duration)
    """Time limit for `on_before_connect` and `on_subscribe`."""
    on_connect_timeout: float | timedelta = _option(5.0, _duration)
    """Time limit for `on_connect` and `on_disconnect`. An `on_disconnect` for a connection
    closed by sleep or destroy has no limit and runs until the actor stops. Rivet also gives a
    WebSocket this long to connect, both hooks included."""
    max_schedules: int = _option(1000, _count)
    """The most schedules the actor keeps pending, one-shot schedules and cron jobs together.
    Adding one more raises a `RivetError` of group `schedule` with code
    `max_schedules_exceeded`. Setting a cron job again under its name does not count."""
    can_hibernate_websocket: bool = _option(False, _flag)
    """Asks Rivet to keep WebSockets open while the actor sleeps: a message wakes the actor, and
    a plain WebSocket's `on_websocket` runs again with `restored` set. Rivet calls this beta,
    and Rivet engine 3.1.4 closes the sockets all the same; see README.md."""
    name: str | None = _option(None, _text)
    """The actor's name in Rivet's dashboard. None shows the name it is registered under.
    Rivet engine 3.1.4 drops `name` and `icon`; see README.md."""
    icon: str | None = _option(None, _text)
    """The actor's icon in Rivet's dashboard: an emoji, or a FontAwesome icon name without the
    `fa` prefix, such as `"comments"`. None shows the default actor icon."""
    inspector_tabs: Sequence[InspectorTab] = _option((), _tabs)
    """Tabs of the actor's own in Rivet's inspector, in order."""
    hidden_inspector_tabs: Collection[str] = _option(frozenset(), _builtin_tabs)
    """Built-in inspector tabs to hide, by id, such as `"console"`."""
    trace_sample_rate: float | None = _option(None, _rate)
    """The share of the actor's traces Rivet records, from 0 to 1. None follows the process's
    sampler, `OTEL_TRACES_SAMPLER`. A rate lowers what that sampler records, never raises it."""
    action_trace_sample_rates: Mapping[str, float] = _option(MappingProxyType({}), _action_rates)
    """The sample rate of the traces of an action, and of its scheduled runs, by action name,
    in place of `trace_sample_rate`."""
    sqlite_profiling: SqliteProfiling | None = _option(None, _profiling)
    """How Rivet profiles the actor's SQL. None keeps Rivet's defaults."""

    def __post_init__(self) -> None:
        for option in dataclasses.fields(self):
            option.metadata[_CHECK](option, getattr(self, option.name))


@dataclass(frozen=True)
class ActorDefinition:
    """A validated actor class with its options. The runtime trusts it."""

    name: str
    cls: type[Actor]
    actions: Mapping[str, str]
    """Wire name to attribute name."""
    options: ActorOptions


def define_actor(
    name: str, cls: type[Actor], options: ActorOptions = ActorOptions()
) -> ActorDefinition:
    if not (isinstance(cls, type) and issubclass(cls, Actor)):
        raise TypeError(f"actor {name!r} must be a subclass of rivetkit.Actor")
    if not isinstance(options, ActorOptions):
        raise TypeError(f"options of actor {name!r} must be rivetkit.ActorOptions")
    actions: dict[str, str] = {}
    for attr in dir(cls):
        wire_name = getattr(inspect.getattr_static(cls, attr), _ACTION_MARK, None)
        if wire_name is None:
            continue
        if attr.startswith("_") or attr.startswith("on_"):
            raise ValueError(
                f"{cls.__name__}.{attr} cannot be an action: names starting with '_' or 'on_' "
                "are reserved for private methods and hooks"
            )
        if wire_name in actions:
            raise ValueError(
                f"{cls.__name__}.{actions[wire_name]} and {cls.__name__}.{attr} "
                f"share the action name {wire_name!r}"
            )
        actions[wire_name] = attr
    for wire_name in options.action_trace_sample_rates:
        if wire_name not in actions:
            raise ValueError(
                f"action_trace_sample_rates names {wire_name!r}, which is no action of "
                f"{cls.__name__}"
            )
    return ActorDefinition(name=name, cls=cls, actions=MappingProxyType(actions), options=options)

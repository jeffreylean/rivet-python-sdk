"""Actor classes, the `@action` marker, and the definition `Registry.register` builds."""

from __future__ import annotations

import inspect
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Callable, TypeVar, overload

from .context import ActorContext

_F = TypeVar("_F", bound=Callable[..., Any])
_ACTION_MARK = "__rivetkit_action__"


class Actor:
    """Base class for an actor. One instance lives for each start of an actor.

    Fields set in `__init__` live in memory and are lost when the actor sleeps. Durable data
    belongs in `self.ctx.sql`.
    """

    def __init__(self, ctx: ActorContext) -> None:
        self.ctx = ctx

    async def on_migrate(self) -> None:
        """Runs on every start, first, inside one SQL transaction."""

    async def on_create(self, input: Any) -> None:
        """Runs on the first start only, after `on_migrate`. `input` is the decoded input the
        actor was created with, or None. Store what later starts need in SQL."""

    async def on_wake(self) -> None:
        """Runs on every start, last. Requests wait until it finishes."""

    async def on_sleep(self) -> None:
        """Runs when the actor starts to sleep. It is cancelled when the shutdown grace period
        runs out."""

    async def on_destroy(self) -> None:
        """Runs when an awake actor is destroyed. It is cancelled when the shutdown grace period
        runs out."""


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


@dataclass(frozen=True)
class ActorDefinition:
    """A validated actor class. The runtime trusts it."""

    name: str
    cls: type[Actor]
    actions: Mapping[str, str]
    """Wire name to attribute name."""


def define_actor(name: str, cls: type[Actor]) -> ActorDefinition:
    if not (isinstance(cls, type) and issubclass(cls, Actor)):
        raise TypeError(f"actor {name!r} must be a subclass of rivetkit.Actor")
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
    return ActorDefinition(name=name, cls=cls, actions=MappingProxyType(actions))

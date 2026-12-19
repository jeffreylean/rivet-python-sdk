"""Forks: a new actor that starts with everything another actor had saved, its SQLite database
with its schedules and cron jobs, and then runs on its own.

Points in time are Unix seconds, as `time.time()` gives them.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from . import _codec, _protocol


@dataclass(frozen=True)
class ForkLink:
    """One fork behind an actor: the actor it was forked from and when."""

    actor_id: str
    """The source actor's ID."""
    key: tuple[str, ...]
    """The source actor's key, in the shape of `ctx.key`."""
    forked_at: float
    """When the fork was made, in Unix seconds."""


@dataclass(frozen=True)
class Fork(ForkLink):
    """The fork whose first start runs `on_fork`."""

    input: Any
    """The decoded input the fork call passed, or None. It comes from the caller, so check it
    like any client input."""


def fork_link(native: _protocol.ForkLink) -> ForkLink:
    actor_id, key, forked_at = native
    return ForkLink(actor_id, key, _protocol.from_milliseconds(forked_at))


def fork_start(native: _protocol.ForkStart) -> Fork:
    (actor_id, key, forked_at), input = native
    return Fork(
        actor_id, key, _protocol.from_milliseconds(forked_at), _codec.decode_optional(input)
    )

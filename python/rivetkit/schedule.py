"""Schedules: an action of the actor that runs later. Rivet keeps them in the actor's SQLite
database and wakes the actor when one is due.

Every duration is in seconds and every point in time is Unix seconds, as `time.time()` gives.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Literal

from . import _codec, _protocol


@dataclass(frozen=True)
class ScheduledEventInfo:
    """A pending one-shot schedule."""

    id: str
    action: str
    args: list[Any]
    run_at: float


@dataclass(frozen=True)
class ScheduledFireInfo:
    """The schedule that runs the current action, as `ctx.scheduled_fire` gives it."""

    kind: Literal["at", "cron", "every"]
    id: str
    name: str | None
    """The recurring job's name; None for a one-shot schedule."""
    scheduled_at: float
    fired_at: float


class Schedule:
    """One-shot schedules, available as `self.ctx.schedule`. Each runs an action of this actor
    once, with the arguments given here. A run that fails is not retried."""

    def __init__(self, native: _protocol.Schedule) -> None:
        self._native = native

    async def after(self, delay: float, action: str, *args: Any) -> str:
        """Runs `action` with `args` once, `delay` seconds from now. Returns the schedule ID."""
        if not (math.isfinite(delay) and delay >= 0):
            raise ValueError(f"delay must be a finite number of seconds, zero or more: {delay}")
        return await self._native.after(
            _protocol.milliseconds(delay), action, _codec.encode_args(args)
        )

    async def at(self, when: float, action: str, *args: Any) -> str:
        """Runs `action` with `args` once at `when`, in Unix seconds. A time in the past runs at
        once. Returns the schedule ID."""
        if not math.isfinite(when):
            raise ValueError(f"when must be a finite Unix time in seconds: {when}")
        return await self._native.at(_protocol.milliseconds(when), action, _codec.encode_args(args))

    async def get(self, id: str) -> ScheduledEventInfo | None:
        """The pending schedule with `id`, or None once it ran or was cancelled."""
        event = await self._native.get(id)
        return None if event is None else _event_info(event)

    async def list(self) -> list[ScheduledEventInfo]:
        """Every pending one-shot schedule."""
        return [_event_info(event) for event in await self._native.list()]

    async def cancel(self, id: str) -> bool:
        """Cancels the schedule with `id`. False when no pending schedule has it."""
        return await self._native.cancel(id)


def fire_info(native: _protocol.ScheduledFireInfo) -> ScheduledFireInfo:
    return ScheduledFireInfo(
        kind=native.kind,
        id=native.id,
        name=native.name,
        scheduled_at=_protocol.seconds(native.scheduled_at),
        fired_at=_protocol.seconds(native.fired_at),
    )


def _event_info(native: _protocol.ScheduledEventInfo) -> ScheduledEventInfo:
    return ScheduledEventInfo(
        id=native.id,
        action=native.action,
        args=_codec.decode_args(native.args),
        run_at=_protocol.seconds(native.run_at),
    )

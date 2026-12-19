"""Schedules and cron jobs: an action of the actor that runs later, once or again and again.
Rivet keeps them in the actor's SQLite database and wakes the actor when one is due.

Every duration is a number of seconds or a `timedelta`. A point in time you give is Unix seconds,
as `time.time()` gives, or a `datetime` with a timezone; one this module returns is Unix seconds.
"""

from __future__ import annotations

import json
import math
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal

from . import _codec, _protocol
from .errors import RivetError, received_error


@dataclass(frozen=True)
class ScheduledEventInfo:
    """A pending one-shot schedule."""

    id: str
    action: str
    args: list[Any]
    run_at: float


@dataclass(frozen=True)
class CronJobInfo:
    """A recurring job. `expression` and `timezone` belong to kind `cron`, `interval` to kind
    `every`; the others are None."""

    name: str
    kind: Literal["cron", "every"]
    action: str
    args: list[Any]
    next_run_at: float
    last_run_at: float | None
    expression: str | None
    timezone: str | None
    interval: float | None
    max_history: int


@dataclass(frozen=True)
class CronFire:
    """One run of a recurring job, from `ctx.cron.history`."""

    action: str
    scheduled_at: float
    fired_at: float
    finished_at: float | None
    result: Literal["running", "ok", "error", "skipped"]
    error: RivetError | None
    """What a run with result `error` failed with. Group `user` is a `UserError`."""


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

    def __init__(self, native: Callable[[], _protocol.Schedule]) -> None:
        # The schedule handle of the invocation the calling task serves, taken on each call.
        self._native = native

    async def after(self, delay: float | timedelta, action: str, *args: Any) -> str:
        """Runs `action` with `args` once, `delay` from now. Returns the schedule ID."""
        secs = _protocol.seconds(delay)
        if not (math.isfinite(secs) and secs >= 0):
            raise ValueError(f"delay must be a finite number of seconds, zero or more: {delay}")
        return await self._native().after(
            _protocol.milliseconds(secs), action, _codec.encode_args(args)
        )

    async def at(self, when: float | datetime, action: str, *args: Any) -> str:
        """Runs `action` with `args` once at `when`, in Unix seconds or as a `datetime` with a
        timezone. A time in the past runs at once. Returns the schedule ID."""
        if isinstance(when, datetime):
            if when.utcoffset() is None:
                raise ValueError(f"when must be a datetime with a timezone: {when!r}")
            when = when.timestamp()
        if not math.isfinite(when):
            raise ValueError(f"when must be a finite Unix time in seconds: {when}")
        return await self._native().at(
            _protocol.milliseconds(when), action, _codec.encode_args(args)
        )

    async def get(self, id: str) -> ScheduledEventInfo | None:
        """The pending schedule with `id`, or None once it ran or was cancelled."""
        event = await self._native().get(id)
        return None if event is None else _event_info(event)

    async def list(self) -> list[ScheduledEventInfo]:
        """Every pending one-shot schedule."""
        return [_event_info(event) for event in await self._native().list()]

    async def cancel(self, id: str) -> bool:
        """Cancels the schedule with `id`. False when no pending schedule has it."""
        return await self._native().cancel(id)


class Cron:
    """Recurring jobs, available as `self.ctx.cron`. Each job has a name, unique per actor, and
    runs an action of this actor again and again. Setting a job with a name that exists updates
    it; a new cadence gives it a new next run. A run that fails is not retried, and a job whose
    action no longer exists is deleted at its next run."""

    def __init__(self, native: Callable[[], _protocol.Cron]) -> None:
        # The cron handle of the invocation the calling task serves, taken on each call.
        self._native = native

    async def set(
        self,
        name: str,
        expression: str,
        action: str,
        *,
        args: Sequence[Any] = (),
        timezone: str | None = None,
        max_history: int | None = None,
    ) -> None:
        """Runs `action` with `args` on a five-field cron `expression`, in `timezone` (UTC by
        default). `max_history` runs are kept, 100 by default."""
        await self._native().set(
            name, expression, timezone, action, _codec.encode_args(args), max_history
        )

    async def every(
        self,
        name: str,
        interval: float | timedelta,
        action: str,
        *,
        args: Sequence[Any] = (),
        max_history: int | None = None,
    ) -> None:
        """Runs `action` with `args` every `interval`, at least 5 seconds. Each run is due one
        interval after the previous one was due."""
        secs = _protocol.seconds(interval)
        if not (math.isfinite(secs) and secs > 0):
            raise ValueError(
                f"interval must be a finite number of seconds greater than zero: {interval}"
            )
        await self._native().every(
            name, _protocol.milliseconds(secs), action, _codec.encode_args(args), max_history
        )

    async def get(self, name: str) -> CronJobInfo | None:
        job = await self._native().get(name)
        return None if job is None else _job_info(job)

    async def delete(self, name: str) -> bool:
        """Deletes the job and its history. False when there was no such job."""
        return await self._native().delete(name)

    async def history(self, name: str, limit: int | None = None) -> list[CronFire]:
        """The job's last `limit` runs, 20 by default, newest first."""
        return [_cron_fire(fire) for fire in await self._native().history(name, limit)]

    async def list(self) -> list[CronJobInfo]:
        """Every recurring job."""
        return [_job_info(job) for job in await self._native().list()]


def fire_info(native: _protocol.ScheduledFireInfo) -> ScheduledFireInfo:
    return ScheduledFireInfo(
        kind=native.kind,
        id=native.id,
        name=native.name,
        scheduled_at=_protocol.from_milliseconds(native.scheduled_at),
        fired_at=_protocol.from_milliseconds(native.fired_at),
    )


def _event_info(native: _protocol.ScheduledEventInfo) -> ScheduledEventInfo:
    return ScheduledEventInfo(
        id=native.id,
        action=native.action,
        args=_codec.decode_args(native.args),
        run_at=_protocol.from_milliseconds(native.run_at),
    )


def _job_info(native: _protocol.CronJobInfo) -> CronJobInfo:
    return CronJobInfo(
        name=native.name,
        kind=native.kind,
        action=native.action,
        args=_codec.decode_args(native.args),
        next_run_at=_protocol.from_milliseconds(native.next_run_at),
        last_run_at=_protocol.from_milliseconds(native.last_run_at),
        expression=native.expression,
        timezone=native.timezone,
        interval=_protocol.from_milliseconds(native.interval_ms),
        max_history=native.max_history,
    )


def _cron_fire(native: _protocol.CronFire) -> CronFire:
    error = None
    if native.error is not None:
        group, code, message, metadata = native.error
        error = received_error(
            group, code, message, None if metadata is None else json.loads(metadata)
        )
    return CronFire(
        action=native.action,
        scheduled_at=_protocol.from_milliseconds(native.scheduled_at),
        fired_at=_protocol.from_milliseconds(native.fired_at),
        finished_at=_protocol.from_milliseconds(native.finished_at),
        result=native.result,
        error=error,
    )

from __future__ import annotations

import asyncio
import enum
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from fractions import Fraction
from typing import TypeVar

from ..errors import RivetError

_T = TypeVar("_T")


class Boundary(enum.Enum):
    REQUEST = "request_retry"
    """The call never reached a running actor, so sending it again is safe."""
    RECONNECT = "reconnect_only"
    """A connection can open again, but a call that failed this way may already have run."""


_GUARD_REFUSALS = (
    "service_unavailable",
    "actor_wake_retries_exceeded",
    "actor_stopped_while_waiting",
    "tunnel_request_aborted",
    "tunnel_message_timeout",
    "tunnel_response_closed",
    "gateway_response_start_timeout",
)

BOUNDARIES: dict[tuple[str, str], Boundary] = {
    ("actor", "restarting"): Boundary.REQUEST,
    ("actor", "migrating_from_v2"): Boundary.REQUEST,
    **{("guard", code): Boundary.REQUEST for code in _GUARD_REFUSALS},
    ("sqlite", "storage_overloaded"): Boundary.RECONNECT,
    ("depot", "overloaded"): Boundary.RECONNECT,
    ("depot", "request_deadline_exceeded"): Boundary.RECONNECT,
    ("depot", "unavailable"): Boundary.RECONNECT,
    ("ups", "consumer_closed"): Boundary.RECONNECT,
    ("actor", "stopped"): Boundary.RECONNECT,
    ("ws", "going_away"): Boundary.RECONNECT,
}
"""Each lifecycle boundary error, by group and code."""

_LEGACY_RESTARTS = {
    ("actor", "internal_error", "Actor is stopping"),
    ("actor", "stopping", "Actor stopping: Cannot accept new connections while actor is stopping"),
}
"""Restarts that older engines report by message instead of as `actor.restarting`."""

_STALE_ACTOR_CODES = {"not_found", "starting", "stopping", "not_configured", "dropped_reply"}


def boundary(error: BaseException) -> Boundary | None:
    current: BaseException | None = error
    for _ in range(8):
        if current is None:
            return None
        if isinstance(current, RivetError):
            found = _boundary_of(current)
            if found is not None:
                return found
        current = current.__cause__
    return None


def _boundary_of(error: RivetError) -> Boundary | None:
    if "database accessed after actor stopped" in error.message:
        return None
    if (error.group, error.code, error.message) in _LEGACY_RESTARTS:
        return Boundary.REQUEST
    return BOUNDARIES.get((error.group, error.code))


def is_request_retry(error: BaseException) -> bool:
    return boundary(error) is Boundary.REQUEST


def retry_after(error: BaseException) -> float | None:
    if not isinstance(error, RivetError) or not isinstance(error.metadata, dict):
        return None
    hint = error.metadata.get("retry_after_ms")
    if isinstance(hint, bool) or not isinstance(hint, (int, float)) or hint < 0:
        return None
    return hint / 1000


def is_create_refusal(error: BaseException) -> bool:
    """Whether the engine refused an actor create before submitting it, so sending it again
    cannot make a second actor: a lifecycle boundary, or a storage, gateway or namespace refusal
    with a retry hint. A create that may have been sent answers `actor.create_pending`."""
    if is_request_retry(error):
        return True
    if not isinstance(error, RivetError) or retry_after(error) is None:
        return False
    return (error.group, error.code) in {
        ("depot", "overloaded"),
        ("depot", "read_interrupted"),
        ("guard", "service_unavailable"),
        ("namespace", "creating"),
    }


def is_fork_refusal(error: BaseException) -> bool:
    """Whether a fork was refused before it did anything, so sending it again cannot make a
    second copy: `actor.fork_unavailable` while an engine upgrade rolls out, and
    `guard.service_unavailable` while a keyed source waits for its namespace's backfill."""
    if not isinstance(error, RivetError):
        return False
    if (error.group, error.code) == ("actor", "fork_unavailable"):
        return True
    return (
        (error.group, error.code) == ("guard", "service_unavailable")
        and isinstance(error.metadata, dict)
        and error.metadata.get("reason") == "actor_moving"
    )


def is_scheduling_error(error: RivetError) -> bool:
    return error.group == "guard" and error.code in ("actor_ready_timeout", "actor_runner_failed")


def is_stale_actor(error: RivetError, *, destroying: bool = True) -> bool:
    if error.group != "actor":
        return False
    return (
        error.code in _STALE_ACTOR_CODES
        or error.code.startswith("destroyed_")
        or (destroying and error.code == "destroying")
    )


def delay(attempt: int, *, first: float, most: float, hint: float | None = None) -> float:
    backoff = min(first * 2**attempt, most)
    return max(backoff / 2 + random.random() * backoff / 2, hint or 0.0)


@dataclass(frozen=True)
class RetryBudget:
    """How many retries of refused calls a client may spend, as a share of its calls.

    Each call adds `percent / 100` of a retry, up to `max_tokens` banked for a burst, and each
    retry spends one. While the service sheds load, retries stay a fixed share of the traffic
    instead of multiplying it. A refusal past the budget is raised.
    """

    percent: float = 10
    max_tokens: int = 100

    def __post_init__(self) -> None:
        if not 0 <= self.percent <= 100:
            raise ValueError("retry_budget.percent must be from 0 to 100")
        if self.max_tokens < 0:
            raise ValueError("retry_budget.max_tokens must be at least 0")


class Tokens:
    def __init__(self, budget: RetryBudget) -> None:
        self._most = Fraction(budget.max_tokens)
        self._per_call = Fraction(budget.percent) / 100
        self._tokens = self._most

    def deposit(self) -> None:
        self._tokens = min(self._most, self._tokens + self._per_call)

    def withdraw(self) -> bool:
        if self._tokens < 1:
            return False
        self._tokens -= 1
        return True


async def retrying(
    run: Callable[[], Awaitable[_T]],
    tokens: Tokens,
    *,
    retryable: Callable[[BaseException], bool] = is_request_retry,
    attempts: int = 5,
    first: float = 0.025,
    most: float = 0.2,
) -> _T:
    tokens.deposit()
    for attempt in range(attempts):
        try:
            return await run()
        except Exception as error:
            if not retryable(error) or attempt == attempts - 1 or not tokens.withdraw():
                raise
            await asyncio.sleep(delay(attempt, first=first, most=most, hint=retry_after(error)))
    raise AssertionError("unreachable")


def backoff(failures: int, *, first: float, most: float) -> float:
    return min(first * 2 ** (failures - 1), most)

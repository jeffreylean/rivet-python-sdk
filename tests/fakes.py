"""Fakes of the native half, built on the Protocols in `rivetkit._protocol`."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any, Literal

from rivetkit import _codec


class Once:
    """Records the one outcome of a reply; a second use raises, as the native reply does."""

    def __init__(self) -> None:
        self.outcome: tuple[str, Any] | None = None
        self.settled = asyncio.Event()

    def settle(self, kind: str, value: Any = None) -> None:
        if self.outcome is not None:
            raise RuntimeError("this reply was already sent")
        self.outcome = (kind, value)
        self.settled.set()


class FakeActionEvent(Once):
    def __init__(self, name: str, *args: Any, raw_args: bytes | None = None) -> None:
        super().__init__()
        self.name = name
        self.args = _codec.encode(list(args)) if raw_args is None else raw_args

    def reply(self, output: bytes) -> None:
        self.settle("reply", output)

    def fail(self, exc: BaseException) -> None:
        self.settle("fail", exc)

    async def result(self) -> Any:
        """The decoded output, or the exception the action failed with, raised."""
        await self.settled.wait()
        assert self.outcome is not None
        kind, value = self.outcome
        if kind == "fail":
            raise value
        return _codec.decode(value)


class FakeCleanupEvent(Once):
    def __init__(self, reason: Literal["sleep", "destroy"] = "sleep") -> None:
        super().__init__()
        self.reason = reason

    def done(self) -> None:
        self.settle("done")

    def fail(self, exc: BaseException) -> None:
        self.settle("fail", exc)


class FakeEvents:
    """Events the test pushes; `close()` makes `recv` return None, as core closing does."""

    def __init__(self) -> None:
        self._queue: asyncio.Queue[Any] = asyncio.Queue()

    def push(self, event: Any) -> Any:
        self._queue.put_nowait(event)
        return event

    def close(self) -> None:
        self._queue.put_nowait(None)

    async def recv(self) -> Any:
        return await self._queue.get()


@dataclass
class FakeContext:
    actor_id: str = "actor-1"
    name: str = "counter"
    key: tuple[str | float, ...] = ("key-1",)
    region: str = "local"


@dataclass
class FakeStart:
    ctx: FakeContext = field(default_factory=FakeContext)
    events: FakeEvents = field(default_factory=FakeEvents)
    input: bytes | None = None
    is_new: bool = True
    log: list[str] = field(default_factory=list)
    startup: Once = field(default_factory=Once)

    def ready(self) -> None:
        self.log.append("ready")
        self.startup.settle("ready")

    def fail(self, exc: BaseException) -> None:
        self.log.append("fail")
        self.startup.settle("fail", exc)

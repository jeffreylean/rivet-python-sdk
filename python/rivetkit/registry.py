from __future__ import annotations

import asyncio
import functools
import signal

from . import _native
from ._runtime import run_actor
from .actor import Actor, ActorDefinition, define_actor


class Registry:
    """The actors this process hosts."""

    def __init__(self) -> None:
        self._native = _native.Registry()
        self._definitions: dict[str, ActorDefinition] = {}

    def register(self, name: str, cls: type[Actor]) -> None:
        """Hosts actor class `cls` under `name`. Fails at once if the class is invalid."""
        if name in self._definitions:
            raise ValueError(f"actor {name!r} is already registered")
        definition = define_actor(name, cls)
        self._native.register(name, functools.partial(run_actor, definition))
        self._definitions[name] = definition

    async def serve(self) -> None:
        """Serves the registered actors on the running event loop until `shutdown()`."""
        await self._native.serve()

    def shutdown(self) -> None:
        """Stops serving: actors sleep and `serve()` returns."""
        self._native.shutdown()

    def start(self) -> None:
        """Serves until SIGINT or SIGTERM, then shuts down cleanly. Blocks."""
        asyncio.run(self._serve_until_signal())

    async def _serve_until_signal(self) -> None:
        loop = asyncio.get_running_loop()
        signals = (signal.SIGINT, signal.SIGTERM)
        for sig in signals:
            loop.add_signal_handler(sig, self.shutdown)
        try:
            await self.serve()
        finally:
            for sig in signals:
                loop.remove_signal_handler(sig)

"""Test actors in-process: serve a registry for the length of a test and call its actors."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from typing import Any

from .client import Client
from .registry import Registry


@contextlib.asynccontextmanager
async def serve(registry: Registry) -> AsyncIterator[Client]:
    """Serves `registry` on the running event loop for the body of `async with`, and yields a
    client of the engine it serves on.

    The body starts once the registry joined the engine, so it can call the registry's actors
    at once. Leaving closes the client, shuts the registry down and waits until it stopped. A
    registry serves once, so each block needs a registry of its own. As `Registry.serve()`
    does, it starts a local engine when `RIVET_ENDPOINT` is not set.
    """
    serving = asyncio.ensure_future(registry.serve())
    try:
        endpoint, token, namespace, pool_name = await _joined(registry, serving)
    except BaseException:
        registry.shutdown()
        await asyncio.wait([serving])
        raise
    try:
        async with Client(
            endpoint, token=token, namespace=namespace, pool_name=pool_name
        ) as client:
            yield client
    finally:
        registry.shutdown()
        await serving


async def _joined(
    registry: Registry, serving: asyncio.Future[None]
) -> tuple[str, str | None, str, str]:
    """Where the registry reaches the engine, once it joined. Raises the error serving ended
    with, if it ended first."""
    ready = asyncio.ensure_future(registry._native.ready())
    first: list[asyncio.Future[Any]] = [serving, ready]
    try:
        await asyncio.wait(first, return_when=asyncio.FIRST_COMPLETED)
    except BaseException:
        ready.cancel()
        raise
    if ready.done() and ready.exception() is None:
        return ready.result()
    ready.cancel()
    await asyncio.wait([serving])
    serving.result()
    raise RuntimeError("the registry stopped serving before it joined the engine")

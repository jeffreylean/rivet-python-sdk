"""`rivetkit.testing.serve`, over a registry fake with the surface it uses."""

from __future__ import annotations

import asyncio
import types

import pytest
from loopback import http_gateway

from rivetkit import Registry, RivetError
from rivetkit.client import ActorClientError
from rivetkit.testing import serve


class FakeNativeRegistry:
    def __init__(self) -> None:
        self.joined = asyncio.Event()
        self.ended = asyncio.Event()

    async def ready(self):
        joined = asyncio.ensure_future(self.joined.wait())
        ended = asyncio.ensure_future(self.ended.wait())
        await asyncio.wait([joined, ended], return_when=asyncio.FIRST_COMPLETED)
        joined.cancel()
        ended.cancel()
        if not self.joined.is_set():
            raise RuntimeError("the registry stopped serving before it joined the engine")


class FakeRegistry:
    """Serves until `shutdown()`, after joining the engine at `served_at`, a tuple of endpoint,
    token, namespace and pool; or fails with `error`, or returns at once when `joins` is
    false."""

    def __init__(self, served_at=None, *, error=None, joins=True) -> None:
        endpoint, token, namespace, pool = served_at or ("http://127.0.0.1:1", None, "d", "d")
        config = types.SimpleNamespace(
            endpoint=endpoint, token=token, namespace=namespace, pool_name=pool
        )
        self._settings = types.SimpleNamespace(resolve=lambda: config)
        self._native = FakeNativeRegistry()
        self.error = error
        self.joins = joins
        self.shut_down = asyncio.Event()
        self.stopped = False

    async def _serve(self, config):
        try:
            await asyncio.sleep(0.01)
            if self.error is not None:
                raise self.error
            if self.joins:
                self._native.joined.set()
                await self.shut_down.wait()
            self.stopped = True
        finally:
            self._native.ended.set()

    def shutdown(self):
        self.shut_down.set()


def test_serve_yields_a_client_of_the_engine_the_registry_joined():
    async def main(endpoint):
        registry = FakeRegistry((endpoint, "tok", "ns", "pool"))
        async with serve(registry) as client:
            output = await client.get_or_create("echo", "k").echo(1)
        assert registry.stopped
        with pytest.raises(ActorClientError, match="closed"):
            await client.get("echo", "k").echo()
        return output

    with http_gateway() as (endpoint, seen):
        assert asyncio.run(main(endpoint)) == [1]
    lookup, action = seen
    assert lookup.path == "/metadata"
    assert "rvt-namespace=ns" in action.path
    assert "rvt-pool=pool" in action.path
    assert action.headers["x-rivet-token"] == "tok"


def test_two_registries_serve_one_after_another():
    async def main():
        first = FakeRegistry(("http://127.0.0.1:1", None, "default", "default"))
        second = FakeRegistry(("http://127.0.0.1:2", None, "default", "default"))
        async with serve(first):
            pass
        async with serve(second):
            pass
        return first.stopped, second.stopped

    assert asyncio.run(main()) == (True, True)


def test_an_error_in_the_body_still_shuts_the_registry_down():
    async def main():
        registry = FakeRegistry(("http://127.0.0.1:1", None, "default", "default"))
        with pytest.raises(ZeroDivisionError):
            async with serve(registry):
                raise ZeroDivisionError
        return registry.stopped

    assert asyncio.run(main())


def test_a_registry_that_fails_to_serve_raises_its_error():
    async def main():
        failing = FakeRegistry(error=RivetError("engine", "unreachable", "no engine"))
        async with serve(failing):
            raise AssertionError("the body must not run")

    with pytest.raises(RivetError, match="no engine"):
        asyncio.run(main())


def test_a_registry_that_stops_before_joining_raises_runtime_error():
    async def main():
        async with serve(FakeRegistry(joins=False)):
            raise AssertionError("the body must not run")

    with pytest.raises(RuntimeError, match="before it joined"):
        asyncio.run(main())


def test_the_native_readiness_waits_while_the_registry_is_not_serving():
    async def main():
        registry = Registry()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(registry._native.ready(), 0.05)

    asyncio.run(main())

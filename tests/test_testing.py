"""`rivetkit.testing.serve`, over a registry fake with the surface it uses."""

from __future__ import annotations

import asyncio
import os
import types

import pytest
from loopback import http_gateway

from rivetkit import RivetError
from rivetkit.client import ActorClientError
from rivetkit.testing import serve


class NativeReadiness:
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
        self.pools = []

        def resolve_local(pool_name):
            self.pools.append(pool_name)
            return config

        self._settings = types.SimpleNamespace(resolve_local=resolve_local)
        self._native = NativeReadiness()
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

    async def wait_ready(self):
        await self._native.ready()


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


def test_two_registries_serve_one_after_another_each_in_a_pool_of_its_own():
    async def main():
        first = FakeRegistry(("http://127.0.0.1:1", None, "default", "default"))
        second = FakeRegistry(("http://127.0.0.1:2", None, "default", "default"))
        async with serve(first):
            pass
        async with serve(second):
            pass
        return first, second

    first, second = asyncio.run(main())
    assert first.stopped and second.stopped
    [first_pool], [second_pool] = first.pools, second.pools
    assert first_pool.startswith("rivetkit-test-") and first_pool != second_pool


def test_serve_sets_the_inspector_test_token_unless_it_is_set(monkeypatch):
    async def main():
        async with serve(FakeRegistry()):
            return os.environ["_RIVET_TEST_INSPECTOR_TOKEN"]

    monkeypatch.delenv("_RIVET_TEST_INSPECTOR_TOKEN", raising=False)
    assert asyncio.run(main()) == "token"
    monkeypatch.setenv("_RIVET_TEST_INSPECTOR_TOKEN", "mine")
    assert asyncio.run(main()) == "mine"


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

"""`ctx.client()`: a client of the engine the actor runs on, closed when the actor stops."""

from __future__ import annotations

import asyncio

import pytest
from fakes import FakeActionEvent, FakeContext, FakeStart, serve
from loopback import http_gateway

from rivetkit import Actor, RivetError, UserError, action
from rivetkit.client import ActorClientError
from rivetkit.context import ActorContext


class Relay(Actor):
    clients: list = []

    @action
    async def relay(self, name, *args):
        client = self.ctx.client()
        Relay.clients.append(client)
        return await client.get_or_create("echo", ["k"]).action(name, *args)

    @action
    def same_client(self):
        return self.ctx.client() is self.ctx.client()


def test_ctx_client_reaches_the_engine_the_actor_runs_on_and_closes_when_it_stops():
    async def main(endpoint):
        ctx = FakeContext(
            client_endpoint=endpoint,
            client_token="tok",
            client_namespace="ns",
            client_pool_name="pool",
        )
        relayed = FakeActionEvent("relay", "echo", {"a": 1})
        same = FakeActionEvent("same_client")
        await serve(Relay, relayed, same, start=FakeStart(ctx=ctx))
        (client,) = Relay.clients
        with pytest.raises(ActorClientError, match="closed"):
            await client.get("echo", "k").echo()
        return await relayed.result(), await same.result()

    Relay.clients = []
    with http_gateway() as (endpoint, seen):
        assert asyncio.run(main(endpoint)) == ([{"a": 1}], True)
    # The registry's settings came from the engine, so there is no metadata lookup.
    (request,) = seen
    assert request.path.startswith("/gateway/echo/action/echo?")
    assert "rvt-namespace=ns" in request.path
    assert "rvt-pool=pool" in request.path
    assert request.headers["x-rivet-token"] == "tok"


def test_a_user_error_from_the_other_actor_reaches_the_caller_with_its_fields():
    async def main(endpoint):
        relayed = FakeActionEvent("relay", "refuse", 7)
        await serve(Relay, relayed, start=FakeStart(ctx=FakeContext(client_endpoint=endpoint)))
        with pytest.raises(UserError) as caught:
            await relayed.result()
        return caught.value

    with http_gateway() as (endpoint, _):
        error = asyncio.run(main(endpoint))
    assert (error.code, error.message, error.metadata) == ("nope", "refused", [7])


@pytest.mark.parametrize("missing", ["client_endpoint", "client_namespace", "client_pool_name"])
def test_ctx_client_without_engine_settings_raises_not_configured(missing):
    ctx = ActorContext(FakeContext(**{missing: None}))
    with pytest.raises(RivetError) as caught:
        ctx.client()
    assert (caught.value.group, caught.value.code) == ("actor", "not_configured")

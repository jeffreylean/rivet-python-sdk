"""The stateless client: configuration, handles, actions, `resolve`, `create`, errors and the
metadata lookup, against the in-memory engine of `fake_engine`."""

from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime
from urllib.parse import parse_qsl, urlsplit

import pytest
from fake_engine import RAY_ID, FakeEngine

from rivetkit import Response, RivetError, UserError
import rivetkit.client as client_module
from rivetkit.client import (
    ActorClientError,
    ActorSpecifier,
    Client,
    HttpRequestError,
    RetryBudget,
    _client,
)
from rivetkit.client._query import control_plane_key, gateway_key

LOCAL = "http://127.0.0.1:6420"
ENCODINGS = ["cbor", "json"]


def increment(actor, amount):
    actor.data["count"] = actor.data.get("count", 0) + amount
    return actor.data["count"]


def refuse(actor, amount):
    raise UserError("amount must be positive", code="bad_amount", metadata={"amount": amount})


def overload(actor):
    raise RivetError("actor", "overloaded", "The actor is at capacity.")


def whoami(actor):
    return {
        "id": actor.actor_id,
        "key": list(actor.key),
        "input": actor.input,
        "params": actor.params,
        "pool": actor.pool,
        "region": actor.region,
    }


ACTIONS = {
    "counter": {
        "increment": increment,
        "refuse": refuse,
        "overload": overload,
        "whoami": whoami,
        "echo": lambda actor, *args: list(args),
        "a/b c": lambda actor: "slash",
    }
}


@pytest.fixture(autouse=True)
def no_rivet_environment(monkeypatch):
    for name in ("RIVET_ENGINE", "RIVET_ENDPOINT", "RIVET_TOKEN", "RIVET_NAMESPACE", "RIVET_POOL"):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture(autouse=True)
def fast_retries(monkeypatch):
    # The client waits 100 ms between sends to a key whose actor is not running yet, and 0.5 s
    # and more between metadata lookups; tests wait a millisecond.
    monkeypatch.setattr(_client, "_STALE_WAIT", 0.001)
    monkeypatch.setattr(_client, "_METADATA_WAIT", (0.001, 0.001))


@pytest.fixture
def engine():
    return FakeEngine(ACTIONS)


def client_for(engine, endpoint=LOCAL, **options):
    return Client(endpoint, _transport=engine, **options)


def run(engine, body, endpoint=LOCAL, **options):
    """Runs `body(client)` on a client of `engine` and returns its result."""

    async def main():
        async with client_for(engine, endpoint, **options) as client:
            return await body(client)

    return asyncio.run(main())


class Stub:
    """A transport that answers every request with `response`."""

    def __init__(self, response: Response) -> None:
        self.response = response

    async def request(self, method, url, headers, body=None):
        return self.response

    async def connect(self, url, subprotocols, headers):
        raise NotImplementedError

    async def close(self):
        pass


def answered(response: Response, body):
    return run(Stub(response), body, disable_metadata_lookup=True)


# Configuration


def test_an_engine_on_this_machine_gets_the_default_token_and_namespace(engine):
    run(engine, lambda client: client.get_or_create("counter", "k").increment(1))
    for request in engine.requests:
        assert request.origin == LOCAL
        assert request.headers["x-rivet-token"] == "default"
        assert request.headers["x-rivet-namespace"] == "default"
    action = engine.requests[-1]
    assert action.query["rvt-namespace"] == "default"
    assert action.query["rvt-pool"] == "default"


def test_a_remote_engine_gets_no_token_unless_given_one(engine):
    run(
        engine,
        lambda client: client.get_or_create("counter", "k").increment(1),
        "https://rivet.example",
    )
    assert all("x-rivet-token" not in request.headers for request in engine.requests)

    run(
        engine,
        lambda client: client.get_or_create("counter", "k").increment(1),
        "https://rivet.example",
        token="secret",
    )
    assert engine.requests[-1].headers["x-rivet-token"] == "secret"


def test_credentials_in_the_endpoint_go_in_headers_not_in_the_url():
    engine = FakeEngine(ACTIONS, base_path="/base")
    run(
        engine,
        lambda client: client.get_or_create("counter", "k").increment(1),
        "https://team%2Fa:s3cret@rivet.example:8443/base",
    )
    action = engine.requests[-1]
    assert action.url.startswith("https://rivet.example:8443/base/gateway/counter/action/")
    assert action.headers["x-rivet-namespace"] == "team/a"
    assert action.headers["x-rivet-token"] == "s3cret"
    assert action.query["rvt-namespace"] == "team/a"


def test_the_environment_fills_a_missing_token_namespace_and_pool(engine, monkeypatch):
    monkeypatch.setenv("RIVET_TOKEN", "env-token")
    monkeypatch.setenv("RIVET_NAMESPACE", "env-ns")
    monkeypatch.setenv("RIVET_POOL", "env-pool")
    out = run(engine, lambda client: client.get_or_create("counter", "k").whoami())
    assert out["pool"] == "env-pool"
    action = engine.requests[-1]
    assert action.headers["x-rivet-token"] == "env-token"
    assert action.query["rvt-namespace"] == "env-ns"


@pytest.mark.parametrize(
    ("environment", "host"),
    [
        (
            {"RIVET_ENGINE": "http://engine.test", "RIVET_ENDPOINT": "http://other.test"},
            "engine.test",
        ),
        ({"RIVET_ENDPOINT": "http://endpoint.test"}, "endpoint.test"),
    ],
)
def test_the_environment_names_a_missing_endpoint(engine, monkeypatch, environment, host):
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    run(engine, lambda client: client.get_or_create("counter", "k").increment(1), None)
    assert {urlsplit(request.url).hostname for request in engine.requests} == {host}


def test_no_endpoint_anywhere_warns_and_uses_the_local_engine(engine):
    with pytest.warns(FutureWarning, match="explicit endpoint"):
        run(engine, lambda client: client.get_or_create("counter", "k").increment(1), None)
    assert {urlsplit(request.url).netloc for request in engine.requests} == {"localhost:6420"}


def test_arguments_win_over_the_environment(engine, monkeypatch):
    monkeypatch.setenv("RIVET_TOKEN", "env-token")
    monkeypatch.setenv("RIVET_NAMESPACE", "env-ns")
    monkeypatch.setenv("RIVET_POOL", "env-pool")
    out = run(
        engine,
        lambda client: client.get_or_create("counter", "k").whoami(),
        token="arg-token",
        namespace="arg-ns",
        pool_name="arg-pool",
    )
    assert out["pool"] == "arg-pool"
    action = engine.requests[-1]
    assert action.headers["x-rivet-token"] == "arg-token"
    assert action.query["rvt-namespace"] == "arg-ns"


@pytest.mark.parametrize(
    ("endpoint", "options", "message"),
    [
        ("ftp://rivet.example", {}, "http or https"),
        ("rivet.example", {}, "http or https"),
        ("http://rivet.example:port", {}, "port"),
        ("https://rivet.example?x=1", {}, "query string"),
        ("https://rivet.example#top", {}, "fragment"),
        ("https://:token@rivet.example", {}, "token without a namespace"),
        ("https://ns@rivet.example", {"namespace": "other"}, "namespace both"),
        ("https://ns:tok@rivet.example", {"token": "other"}, "token both"),
        (LOCAL, {"encoding": "bare"}, "encoding"),
    ],
)
def test_an_invalid_configuration_raises_value_error(endpoint, options, message):
    with pytest.raises(ValueError, match=message):
        Client(endpoint, _transport=FakeEngine(), **options)


def test_a_token_in_the_environment_conflicts_with_one_in_the_endpoint(monkeypatch):
    monkeypatch.setenv("RIVET_TOKEN", "env-token")
    with pytest.raises(ValueError, match="token both"):
        Client("https://ns:tok@rivet.example", _transport=FakeEngine())


def test_client_headers_go_with_every_request(engine):
    run(
        engine,
        lambda client: client.get_or_create("counter", "k").increment(1),
        headers={"x-team": "blue"},
    )
    assert all(request.headers["x-team"] == "blue" for request in engine.requests)


def test_client_headers_win_except_for_a_requests_trace_context_and_ray_id(engine):
    client_headers = {
        "x-team": "blue",
        "traceparent": "00-client-01",
        "tracestate": "client",
        "x-rivet-ray-id": "client-ray",
    }
    request_headers = {
        "X-Team": "red",
        "Traceparent": "00-request-01",
        "x-rivet-ray-id": "request-ray",
    }

    async def body(client):
        await client.get_or_create("counter", "k").fetch("/", headers=request_headers)
        await client.get_or_create("counter", "k").fetch("/")

    run(engine, body, headers=client_headers, disable_metadata_lookup=True)
    first, second = engine.requests
    sent = {name.lower(): value for name, value in first.headers.items()}
    assert (sent["x-team"], sent["traceparent"], sent["x-rivet-ray-id"]) == (
        "blue",
        "00-request-01",
        "request-ray",
    )
    assert "X-Team" not in first.headers and "tracestate" not in sent
    # The client's own trace context never goes; its ray ID goes when a request has none.
    assert "traceparent" not in second.headers and "tracestate" not in second.headers
    assert second.headers["x-rivet-ray-id"] == "client-ray"


# The metadata lookup


def test_the_metadata_lookup_redirects_later_requests(engine):
    engine.metadata = {
        "clientEndpoint": "https://edge.example",
        "clientNamespace": "edge-ns",
        "clientToken": "edge-token",
    }
    run(engine, lambda client: client.get_or_create("counter", "k").increment(1))
    lookup, action = engine.requests
    assert lookup.url == f"{LOCAL}/metadata"
    assert action.origin == "https://edge.example"
    assert action.headers["x-rivet-token"] == "edge-token"
    assert action.query["rvt-namespace"] == "edge-ns"


def test_the_metadata_lookup_runs_once_for_concurrent_calls(engine):
    async def body(client):
        handle = client.get_or_create("counter", "k")
        return await asyncio.gather(*(handle.increment(1) for _ in range(5)))

    assert sorted(run(engine, body)) == [1, 2, 3, 4, 5]
    assert len(engine.sent("/metadata")) == 1


def test_a_disabled_metadata_lookup_sends_none(engine):
    run(
        engine,
        lambda client: client.get_or_create("counter", "k").increment(1),
        disable_metadata_lookup=True,
    )
    assert engine.sent("/metadata") == []


def test_a_failed_metadata_lookup_is_retried_until_the_engine_answers(engine):
    # An engine that is still starting answers a later lookup, so the call waits for it.
    engine.refuse_next("metadata", RivetError("guard", "service_unavailable", "starting"), times=3)
    assert run(engine, lambda client: client.get_or_create("counter", "k").increment(1)) == 1
    assert len(engine.sent("/metadata")) == 4


async def every_kind_of_call(handle, **options):
    """Sends an action, a `fetch`, a WebSocket and a connection to `handle`'s actor, each with
    `options`."""
    await handle.action("increment", 1, **options)
    await handle.fetch("/", **options)
    async with await handle.websocket("/", **options):
        pass
    async with handle.connect(**options) as conn:
        await conn.wait_open()


def skips_seen(engine):
    """For each gateway request and WebSocket the engine got: its `rvt-skip-ready-wait` query
    parameter, and whether its header or subprotocol asked to skip the ready wait."""
    requests = [
        (request.query.get("rvt-skip-ready-wait"), "x-rivet-skip-ready-wait" in request.headers)
        for request in engine.requests
        if request.path.startswith("/gateway/")
    ]
    sockets = [
        (
            dict(parse_qsl(urlsplit(dial.url).query)).get("rvt-skip-ready-wait"),
            "rivet_skip_ready_wait" in dial.protocols,
        )
        for dial in engine.dials
    ]
    return requests + sockets


def test_skip_ready_wait_reaches_the_gateway_on_every_kind_of_call(engine):
    async def body(client):
        handle = client.get_or_create("counter", "k")
        await every_kind_of_call(handle)
        by_key = skips_seen(engine)
        engine.requests.clear()
        engine.dials.clear()
        await every_kind_of_call(client.get_for_id("counter", await handle.resolve()))
        return by_key, skips_seen(engine)

    by_key, by_id = run(engine, body, skip_ready_wait=True)
    # A request by key names it in its query too, which only a request by key can carry.
    assert by_key == [("true", True)] * 4
    assert by_id == [(None, True)] * 4
    request = engine.sent_actions()[-1]
    assert request.headers["x-rivet-skip-ready-wait"] == "1"


def test_a_calls_skip_ready_wait_replaces_the_clients(engine):
    def calls(clients, **calls):
        """What the gateway saw of every kind of call, with the client's `clients` and the
        calls' `calls`."""

        async def body(client):
            await every_kind_of_call(client.get_or_create("counter", "k"), **calls)
            return skips_seen(engine)

        engine.requests.clear()
        engine.dials.clear()
        return run(engine, body, skip_ready_wait=clients)

    assert calls(False) == [(None, False)] * 4
    assert calls(False, skip_ready_wait=True) == [("true", True)] * 4
    assert calls(True, skip_ready_wait=False) == [(None, False)] * 4


def test_gateway_url_carries_the_clients_skip_ready_wait(engine):
    async def body(client):
        return await client.get_or_create("counter", "k").gateway_url()

    query = dict(parse_qsl(urlsplit(run(engine, body, skip_ready_wait=True)).query))
    assert query["rvt-skip-ready-wait"] == "true"
    assert "rvt-skip-ready-wait" not in run(engine, body)


# Actions


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_an_action_returns_its_output_and_the_actor_keeps_its_data(engine, encoding):
    async def body(client):
        counter = client.get_or_create("counter", ["my-counter"])
        return await counter.increment(5), await counter.action("increment", 2)

    assert run(engine, body, encoding=encoding) == (5, 7)
    assert engine.requests[-1].headers["x-rivet-encoding"] == encoding


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_nested_values_round_trip(engine, encoding):
    value = {"list": [1, -2, 3.5, None, True], "nested": {"text": "héllo", "empty": {}}}
    out = run(
        engine,
        lambda client: client.get_or_create("counter", "k").echo(value, [1, [2]]),
        encoding=encoding,
    )
    assert out == [value, [1, [2]]]


def test_an_action_name_is_one_path_segment(engine):
    out = run(engine, lambda client: client.get_or_create("counter", "k").action("a/b c"))
    assert out == "slash"


def test_a_name_starting_with_an_underscore_is_not_an_action(engine):
    handle = Client(LOCAL, _transport=engine).get("counter", "k")
    assert not hasattr(handle, "_secret")
    with pytest.raises(AttributeError):
        handle.__wrapped__  # noqa: B018


def test_create_with_input_reaches_the_actor_that_call_creates(engine):
    async def body(client):
        first = await client.get_or_create("counter", "k", create_with_input={"start": 10}).whoami()
        again = await client.get_or_create("counter", "k", create_with_input={"start": 99}).whoami()
        return first, again

    first, again = run(engine, body)
    assert first["input"] == again["input"] == {"start": 10}


def test_params_reach_the_actor(engine):
    out = run(
        engine, lambda client: client.get_or_create("counter", "k", params={"user": "ann"}).whoami()
    )
    assert out["params"] == {"user": "ann"}


@pytest.mark.parametrize(
    ("key", "parts"),
    [
        ("solo", ["solo"]),
        (["room", "42"], ["room", "42"]),
        (["a,b", "c\\d", ""], ["a,b", "c\\d", ""]),
        (["x/y", "\\0"], ["x/y", "\\0"]),
        ([], []),
    ],
)
def test_a_key_reaches_the_actor_part_for_part(engine, key, parts):
    async def body(client):
        # Through the gateway's `rvt-key`, then through the control plane's slash form.
        out = await client.get_or_create("counter", key).whoami()
        resolved = await client.get("counter", key).resolve()
        return out, resolved

    out, resolved = run(engine, body)
    assert out["key"] == parts
    assert resolved == out["id"]


def test_region_and_pool_reach_the_actor_a_call_creates(engine):
    async def body(client):
        made = await client.get_or_create(
            "counter", "a", create_in_region="eu", pool_name="gpu"
        ).whoami()
        created = await client.create("counter", "b", region="us", pool_name="cpu")
        return made, await created.whoami()

    made, created = run(engine, body)
    assert (made["region"], made["pool"]) == ("eu", "gpu")
    assert (created["region"], created["pool"]) == ("us", "cpu")


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_a_user_error_arrives_as_user_error_with_its_fields(engine, encoding):
    async def body(client):
        with pytest.raises(UserError) as caught:
            await client.get_or_create("counter", "k").refuse(-3)
        return caught.value

    error = run(engine, body, encoding=encoding)
    assert (error.group, error.code, error.message) == (
        "user",
        "bad_amount",
        "amount must be positive",
    )
    assert error.metadata == {"amount": -3}


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_an_error_carries_its_status_ray_id_and_actor(engine, encoding):
    async def body(client):
        handle = client.get_or_create("counter", "k")
        with pytest.raises(UserError) as caught:
            await handle.refuse(-3)
        return caught.value, await handle.resolve()

    error, actor_id = run(engine, body, encoding=encoding)
    assert (error.status_code, error.ray_id) == (400, RAY_ID)
    assert error.actor == ActorSpecifier(actor_id, 1)


def test_the_client_module_exports_every_error_a_caller_catches():
    assert (client_module.RivetError, client_module.UserError) == (RivetError, UserError)


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_a_non_public_error_arrives_as_rivet_error(engine, encoding):
    async def body(client):
        with pytest.raises(RivetError) as caught:
            await client.get_or_create("counter", "k").overload()
        return caught.value

    error = run(engine, body, encoding=encoding)
    assert not isinstance(error, UserError)
    assert (error.group, error.code) == ("actor", "overloaded")


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_get_of_a_missing_actor_raises_not_found(engine, encoding):
    # The gateway answers in JSON whatever the request's encoding.
    async def body(client):
        with pytest.raises(RivetError) as caught:
            await client.get("counter", "nobody").increment(1)
        return caught.value

    error = run(engine, body, encoding=encoding)
    assert (error.group, error.code) == ("actor", "not_found")
    assert engine.actors == {}


def test_an_unreadable_error_answer_raises_http_request_error():
    gateway_down = Response(
        b"<h1>Bad Gateway</h1>",
        status=502,
        headers={"content-type": "text/html", "x-rivet-ray-id": "r1"},
    )
    with pytest.raises(HttpRequestError, match=r"HTTP 502 \(Ray ID: r1\): <h1>Bad Gateway</h1>"):
        answered(gateway_down, lambda client: client.get("counter", "k").increment(1))


@pytest.mark.parametrize(
    "response",
    [
        Response(b"\xff\xff", headers={"content-type": "application/octet-stream"}),
        Response(b"\xa1\x61x\x01", headers={"content-type": "application/octet-stream"}),
    ],
    ids=["not-cbor", "no-output"],
)
def test_an_unreadable_answer_raises_http_request_error(response):
    with pytest.raises(HttpRequestError, match="Failed to parse response") as caught:
        answered(response, lambda client: client.get("counter", "k").increment(1))
    assert caught.value.__cause__ is not None


def test_values_outside_the_value_model_raise_type_error(engine):
    client = Client(LOCAL, _transport=engine)
    with pytest.raises(TypeError):
        client.get("counter", "k", params={"when": object()})
    with pytest.raises(TypeError):
        client.get_or_create("counter", "k", create_with_input=[datetime.now()])
    with pytest.raises(TypeError):
        asyncio.run(client.get("counter", "k").echo({"at": object()}))
    with pytest.raises(TypeError):
        client.get("counter", ["room", 42])
    assert engine.requests == []


# Handles, resolve and create


def test_a_handle_without_a_key_names_the_actor_of_the_empty_key(engine):
    async def body(client):
        created = await client.create("counter")
        return (
            await created.resolve(),
            await client.get("counter").resolve(),
            await client.get_or_create("counter").resolve(),
        )

    created, got, got_or_created = run(engine, body)
    assert created == got == got_or_created
    (actor,) = engine.actors.values()
    assert actor.key == ()


def test_an_input_larger_than_max_input_size_raises_value_error(engine):
    async def body(client):
        client.get_or_create("counter", "k", create_with_input="x" * 90)
        with pytest.raises(ValueError, match=r"exceeds max_input_size \(\d+ > 100 bytes\)"):
            client.get_or_create("counter", "k", create_with_input="x" * 100)

    run(engine, body, max_input_size=100)


def test_getting_a_handle_makes_no_request(engine):
    client = Client(LOCAL, _transport=engine)
    client.get("counter", "k")
    client.get_or_create("counter", "k", create_with_input=1)
    client.get_for_id("counter", "actor1")
    assert engine.requests == []


def test_resolve_of_a_handle_by_id_makes_no_request(engine):
    assert run(engine, lambda client: client.get_for_id("counter", "abc").resolve()) == "abc"
    assert engine.requests == []


def test_resolve_of_get_or_create_creates_the_actor_once_with_its_input(engine):
    async def body(client):
        handle = client.get_or_create("counter", "k", create_with_input={"start": 10})
        first, second = await handle.resolve(), await handle.resolve()
        return first, second, await client.get_for_id("counter", first).whoami()

    first, second, out = run(engine, body)
    assert first == second == out["id"]
    assert out["input"] == {"start": 10}
    assert len(engine.actors) == 1


def test_resolve_of_get_finds_the_actor_or_raises_not_found(engine):
    async def body(client):
        with pytest.raises(RivetError) as caught:
            await client.get("counter", "k").resolve()
        await client.get_or_create("counter", "k").increment(1)
        return caught.value, await client.get("counter", "k").resolve()

    error, actor_id = run(engine, body)
    assert (error.group, error.code) == ("actor", "not_found")
    assert actor_id == next(iter(engine.actors))


def test_create_then_get_for_id_reaches_the_same_actor(engine):
    async def body(client):
        created = await client.create("counter", ["a", "b"], input={"start": 1})
        await created.increment(3)
        actor_id = await created.resolve()
        return actor_id, await client.get_for_id("counter", actor_id).increment(4)

    actor_id, count = run(engine, body)
    assert count == 7
    assert engine.actors[actor_id].input == {"start": 1}


def test_create_of_a_taken_key_raises(engine):
    async def body(client):
        await client.create("counter", "k")
        with pytest.raises(RivetError) as caught:
            await client.create("counter", "k")
        return caught.value

    error = run(engine, body)
    assert (error.group, error.code) == ("actor", "duplicate_key")


def test_resolve_finds_an_actor_whose_key_another_datacenter_holds(engine):
    async def body(client):
        await client.create("counter", "k")
        engine.reserved_elsewhere = True
        return await client.get_or_create("counter", "k").resolve()

    assert run(engine, body) == next(iter(engine.actors))


# Forks


def test_fork_sends_the_key_and_input_and_returns_a_handle_to_the_copy(engine):
    async def body(client):
        source = await client.create("counter", "doc-1")
        await source.increment(5)
        source_id = await source.resolve()
        copy = await client.fork(
            "counter", source_id, key=["doc", "2/b"], input={"title": "Copy"}, params={"u": 1}
        )
        return source_id, await copy.resolve(), await copy.whoami(), await copy.increment(1)

    source_id, copy_id, whoami, count = run(engine, body)
    [sent] = engine.sent(f"/actors/{source_id}/fork")
    assert (sent.method, sent.query) == ("POST", {"namespace": "default"})
    assert json.loads(sent.body) == {"key": "doc/2\\/b", "input": "oWV0aXRsZWRDb3B5"}
    assert copy_id != source_id
    assert (whoami["id"], whoami["key"], whoami["params"]) == (copy_id, ["doc", "2/b"], {"u": 1})
    assert whoami["input"] == {"title": "Copy"}
    # The copy starts from the source's count and counts on its own.
    assert count == 6
    assert engine.actors[source_id].data["count"] == 5


def test_fork_without_a_key_or_input_sends_an_empty_body(engine):
    async def body(client):
        source_id = await (await client.create("counter", "doc-1")).resolve()
        copy = await client.fork("counter", source_id)
        return source_id, await copy.whoami()

    source_id, whoami = run(engine, body)
    [sent] = engine.sent(f"/actors/{source_id}/fork")
    assert json.loads(sent.body) == {}
    assert (whoami["key"], whoami["input"]) == ([], None)


@pytest.mark.parametrize(
    "source, key, code", [("taken", "doc-1", "duplicate_key"), ("missing", "doc-2", "not_found")]
)
def test_a_refused_fork_raises_the_error_it_carries(engine, source, key, code):
    async def body(client):
        source_id = await (await client.create("counter", "doc-1")).resolve()
        with pytest.raises(RivetError) as caught:
            await client.fork("counter", source_id if source == "taken" else "nobody", key=key)
        return caught.value

    error = run(engine, body)
    assert (error.group, error.code) == ("actor", code)


# Closing


def test_close_releases_the_transport_and_later_calls_raise(engine):
    async def main():
        client = client_for(engine)
        await client.close()
        await client.close()
        with pytest.raises(ActorClientError, match="closed"):
            await client.get_or_create("counter", "k").increment(1)

    asyncio.run(main())
    assert engine.closed
    assert engine.requests == []


def test_leaving_async_with_closes_the_client(engine):
    run(engine, lambda client: client.get_or_create("counter", "k").increment(1))
    assert engine.closed


# Key encodings, against the examples in the engine's `actor_key` module


@pytest.mark.parametrize(
    ("key", "rvt_key"),
    [(("chat", "42"), "chat,42"), (("a,b", ""), "a\\,b,\\0"), (("a\\b",), "a\\\\b")],
)
def test_gateway_key_is_the_canonical_form(key, rvt_key):
    assert gateway_key(key) == rvt_key


@pytest.mark.parametrize(
    ("key", "slash"),
    [((), "/"), (("chat", "42"), "chat/42"), (("a/b", ""), "a\\/b/\\0"), (("a\\b",), "a\\\\b")],
)
def test_control_plane_key_is_the_slash_form(key, slash):
    assert control_plane_key(key) == slash


# Retries


RESTARTING = RivetError("actor", "restarting", "The actor is restarting.")
STOPPING = RivetError("actor", "stopping", "The actor is stopping.")
SHEDDING = RivetError("guard", "service_unavailable", "Busy.", metadata={"retry_after_ms": 60})


def test_an_action_is_sent_again_while_its_actor_restarts(engine):
    engine.refuse_next("action", RESTARTING, times=4)
    assert run(engine, lambda client: client.get_or_create("counter", "k").increment(1)) == 1
    assert len(engine.sent_actions()) == 5


def test_an_action_refused_five_times_raises_the_refusal(engine):
    engine.refuse_next("action", RESTARTING, times=5)

    async def body(client):
        with pytest.raises(RivetError) as caught:
            await client.get_or_create("counter", "k").increment(1)
        return caught.value

    assert (run(engine, body).code, len(engine.sent_actions())) == ("restarting", 5)


def test_a_retry_waits_at_least_the_hint_the_refusal_carries(engine):
    engine.refuse_next("action", SHEDDING)

    async def body(client):
        handle = await client.create("counter", "k")
        start = time.monotonic()
        await handle.increment(1)
        return time.monotonic() - start

    assert run(engine, body) >= 0.06


def test_a_spent_retry_budget_raises_the_refusal_at_once(engine):
    engine.refuse_next("action", RESTARTING)

    async def body(client):
        with pytest.raises(RivetError):
            await client.get_or_create("counter", "k").increment(1)

    run(engine, body, retry_budget=RetryBudget(percent=0, max_tokens=0))
    assert len(engine.sent_actions()) == 1


def test_an_error_that_is_no_lifecycle_boundary_is_not_sent_again(engine):
    async def body(client):
        with pytest.raises(RivetError):
            await client.get_or_create("counter", "k").overload()

    run(engine, body)
    assert len(engine.sent_actions()) == 1


def test_a_call_by_key_is_sent_again_until_its_actor_is_running(engine):
    engine.refuse_next("action", STOPPING, times=10, status=500)
    assert run(engine, lambda client: client.get_or_create("counter", "k").increment(1)) == 1
    assert len(engine.sent_actions()) == 11


def test_get_of_a_missing_actor_is_sent_24_times_before_it_raises(engine):
    async def body(client):
        with pytest.raises(RivetError) as caught:
            await client.get("counter", "nobody").increment(1)
        return caught.value

    assert run(engine, body).code == "not_found"
    assert len(engine.sent_actions()) == 24


def test_a_call_by_id_is_sent_once_and_a_destroyed_actor_is_not_found(engine):
    engine.refuse_next(
        "action", RivetError("actor", "destroyed_while_waiting_for_ready", "gone"), status=500
    )

    async def body(client):
        with pytest.raises(RivetError) as caught:
            await client.get_for_id("counter", "a1").increment(1)
        return caught.value

    error = run(engine, body)
    assert (error.code, error.status_code) == ("not_found", 404)
    assert len(engine.sent_actions()) == 1


def destroying_engine(lookups):
    """An engine whose `room` actors have an action named `destroy` that returns `"bye"` and
    destroys the actor once `lookups` more lookups have listed it."""
    engine = FakeEngine()

    def destroy(actor):
        engine.destroy_later(actor.actor_id, lookups)
        return "bye"

    engine.actions = {"room": {"destroy": destroy}}
    return engine


@pytest.mark.parametrize("by_id", [False, True])
def test_an_action_named_destroy_returns_once_the_engine_no_longer_lists_the_actor(by_id):
    engine = destroying_engine(lookups=3)

    async def body(client):
        handle = client.get_or_create("room", "k")
        actor_id = await handle.resolve()
        if by_id:
            handle = client.get_for_id("room", actor_id)
        engine.requests.clear()
        return await handle.destroy(), actor_id in engine.actors

    assert run(engine, body) == ("bye", False)
    lookups = [request for request in engine.sent("/actors") if request.method == "GET"]
    assert len(lookups) == 4


def test_an_action_named_destroy_waits_at_most_a_second(monkeypatch):
    monkeypatch.setattr(_client, "_DESTROY_WAIT", 0.05)
    engine = destroying_engine(lookups=1_000_000)

    async def body(client):
        handle = client.get_or_create("room", "k")
        started = time.monotonic()
        output = await handle.destroy()
        return output, time.monotonic() - started, len(engine.actors)

    output, took, actors = run(engine, body)
    assert output == "bye"
    assert 0.05 <= took < 0.5
    assert actors == 1


def test_an_action_of_another_name_does_not_wait(engine):
    run(engine, lambda client: client.get_or_create("counter", "k").increment(1))
    assert [request.method for request in engine.sent("/actors")] == []


NOT_READY = RivetError("guard", "actor_ready_timeout", "timed out")
CRASHED = {"crashed": {"message": "boom"}}


@pytest.mark.parametrize("by_id", [False, True])
def test_an_action_whose_actor_failed_to_start_reports_why_from_its_record(engine, by_id):
    async def body(client):
        handle = client.get_or_create("counter", "k")
        actor_id = await handle.resolve()
        engine.actors[actor_id].error = CRASHED
        engine.refuse_next("action", NOT_READY)
        if by_id:
            handle = client.get_for_id("counter", actor_id)
        with pytest.raises(RivetError) as caught:
            await handle.increment(1)
        return actor_id, caught.value

    actor_id, error = run(engine, body)
    assert (error.group, error.code) == ("guard", "actor_ready_timeout")
    assert error.message == (
        f'Actor failed to start ({actor_id}): {{"crashed":{{"message":"boom"}}}}'
    )
    assert error.metadata == {"actorId": actor_id, "details": CRASHED}
    assert error.ray_id == RAY_ID
    # Why it failed is final, so the call is not sent again.
    assert len(engine.sent_actions()) == 1


def test_a_fetch_whose_actor_failed_to_start_raises_why_from_its_record():
    engine = FakeEngine(on_request={"counter": lambda actor, request: Response(b"up")})

    async def body(client):
        handle = client.get_or_create("counter", "k")
        actor_id = await handle.resolve()
        engine.actors[actor_id].error = CRASHED
        engine.refuse_next("request", NOT_READY)
        with pytest.raises(RivetError) as caught:
            await handle.fetch("/")
        return actor_id, caught.value

    actor_id, error = run(engine, body)
    assert error.metadata == {"actorId": actor_id, "details": CRASHED}
    assert len(engine.sent("/gateway/counter/request/")) == 1


def test_an_actor_that_did_not_start_in_time_without_a_recorded_reason_is_sent_again(engine):
    engine.refuse_next("action", NOT_READY, times=2)
    assert run(engine, lambda client: client.get_or_create("counter", "k").increment(1)) == 1
    assert len(engine.sent_actions()) == 3


def test_fetch_by_key_is_sent_again_while_its_actor_is_stopping():
    engine = FakeEngine(on_request={"counter": lambda actor, request: Response(b"up")})
    engine.refuse_next("request", STOPPING, times=2, status=500)

    async def body(client):
        return await client.get_or_create("counter", "k").fetch("/")

    assert run(engine, body).body == b"up"


def test_a_refused_create_with_a_hint_is_sent_again(engine):
    engine.refuse_next(
        "actors", RivetError("depot", "overloaded", "Busy.", metadata={"retry_after_ms": 1})
    )

    async def body(client):
        return await (await client.create("counter", "k")).increment(1)

    assert run(engine, body) == 1
    assert len([r for r in engine.sent("/actors") if r.method == "POST"]) == 2


def test_a_refused_create_without_a_hint_raises(engine):
    engine.refuse_next("actors", RivetError("depot", "overloaded", "Busy."))

    async def body(client):
        with pytest.raises(RivetError):
            await client.create("counter", "k")
        with pytest.raises(RivetError):
            await client.get_or_create("counter", "j").resolve()

    engine.refuse_next("actors", RivetError("depot", "overloaded", "Busy."))
    run(engine, body)


def test_a_fork_refused_during_an_upgrade_is_sent_again(engine):
    engine.refuse_next("fork", RivetError("actor", "fork_unavailable", "Upgrading."), times=2)

    async def body(client):
        source = await client.create("counter", "k")
        await source.increment(4)
        copy = await client.fork("counter", await source.resolve())
        return await copy.increment(1)

    assert run(engine, body) == 5

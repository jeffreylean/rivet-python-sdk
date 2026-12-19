"""Credentials and params that functions supply, and the tokens Rivet issues, against the
in-memory engine of `fake_engine`."""

from __future__ import annotations

import asyncio
import base64
import json
import time
from datetime import datetime, timezone

import pytest
from fake_engine import FakeEngine
from fakes import until

from rivetkit import RivetError
from rivetkit.client import Client, ConnectionStatus, IssuedToken, TokenGrant, WebSocketClosed
from rivetkit.client import _connection

LOCAL = "http://127.0.0.1:6420"

ACTIONS = {
    "room": {
        "whoami": lambda actor: {"id": actor.actor_id, "params": actor.params},
        "echo": lambda actor, *args: list(args),
    }
}


@pytest.fixture(autouse=True)
def fast_retries(monkeypatch):
    monkeypatch.setattr(_connection, "_RETRY_FIRST", 0.01)
    monkeypatch.setattr(_connection, "_RETRY_MAX", 0.04)


@pytest.fixture
def engine():
    return FakeEngine(ACTIONS)


def run(engine, body, **options):
    async def main():
        async with Client(
            LOCAL, _transport=engine, disable_metadata_lookup=True, **options
        ) as client:
            return await body(client)

    return asyncio.run(main())


class Tokens:
    """A token function that returns `tokens` in turn, the last one ever after, and records the
    `force_refresh` of each call."""

    def __init__(self, *tokens: str) -> None:
        self.tokens = list(tokens)
        self.calls: list[bool] = []

    def __call__(self, *, force_refresh: bool) -> str:
        self.calls.append(force_refresh)
        return self.tokens.pop(0) if len(self.tokens) > 1 else self.tokens[0]


def jwt(expires_in: float) -> str:
    claims = json.dumps({"exp": int(time.time() + expires_in)}).encode()
    return f"h.{base64.urlsafe_b64encode(claims).decode().rstrip('=')}.s"


def tokens_sent(engine):
    return [request.headers.get("x-rivet-token") for request in engine.requests]


# Token functions


def test_a_token_function_is_called_once_for_concurrent_calls(engine):
    async def get_token(*, force_refresh):
        calls.append(force_refresh)
        await asyncio.sleep(0.01)
        return "t1"

    calls = []

    async def body(client):
        room = client.get_or_create("room", "k")
        await asyncio.gather(*(room.echo(n) for n in range(5)))
        await room.echo(5)

    run(engine, body, token=get_token)
    assert calls == [False]
    assert set(tokens_sent(engine)) == {"t1"}


@pytest.mark.parametrize(("expires_in", "calls"), [(3600, 1), (4, 3)])
def test_a_jwt_is_used_until_5_seconds_before_it_expires(engine, expires_in, calls):
    tokens = Tokens(jwt(expires_in))

    async def body(client):
        room = client.get_or_create("room", "k")
        for n in range(3):
            await room.echo(n)

    run(engine, body, token=tokens)
    assert len(tokens.calls) == calls


def test_a_refused_read_is_sent_again_with_a_new_token(engine):
    tokens = Tokens("old", "new")

    async def body(client):
        actor_id = await client.get_or_create("room", "k").resolve()
        engine.accepted_tokens = {"new"}
        return await client.get_for_id("room", actor_id).fetch("/")

    response = run(engine, body, token=tokens)
    assert response.status == 404  # The room has no `on_request`, so the request got through.
    assert tokens.calls == [False, True]
    assert tokens_sent(engine)[-2:] == ["old", "new"]


def test_a_refused_action_raises_and_the_next_call_has_a_new_token(engine):
    tokens = Tokens("old", "new")

    async def body(client):
        room = client.get_or_create("room", "k")
        await room.resolve()
        engine.accepted_tokens = {"new"}
        with pytest.raises(RivetError) as refused:
            await room.echo(1)
        return refused.value, await room.echo(2)

    refused, echoed = run(engine, body, token=tokens)
    assert (refused.group, refused.code, refused.status_code) == ("auth", "invalid_token", 401)
    assert echoed == [2]
    assert tokens.calls == [False, True]


def test_a_read_that_may_create_the_actor_is_not_sent_again(engine):
    tokens = Tokens("old", "new")

    async def body(client):
        engine.accepted_tokens = {"new"}
        return await client.get_or_create("room", "k").fetch("/")

    response = run(engine, body, token=tokens)
    assert response.status == 401
    assert tokens_sent(engine) == ["old"]


def test_a_refused_static_token_is_not_renewed(engine):
    async def body(client):
        engine.accepted_tokens = {"other"}
        return await client.get_or_create("room", "k").fetch("/")

    assert run(engine, body, token="mine").status == 401
    assert tokens_sent(engine) == ["mine"]


def test_a_connection_refused_for_its_token_opens_with_a_new_one(engine):
    tokens = Tokens("old", "new")

    async def body(client):
        actor_id = await client.get_or_create("room", "k").resolve()
        engine.accepted_tokens = {"new"}
        conn = client.get_for_id("room", actor_id).connect()
        errors = []
        conn.on_error(errors.append)
        await conn.wait_open()
        return errors, await conn.echo(1)

    errors, echoed = run(engine, body, token=tokens)
    assert [(error.group, error.code) for error in errors] == [("auth", "invalid_token")]
    assert echoed == [1]
    assert tokens.calls == [False, True]


def test_a_connection_whose_new_token_is_refused_too_stops(engine):
    async def body(client):
        actor_id = await client.get_or_create("room", "k").resolve()
        engine.accepted_tokens = set()
        conn = client.get_for_id("room", actor_id).connect()
        with pytest.raises(RivetError) as stopped:
            await conn.wait_open()
        return stopped.value, conn.status

    error, status = run(engine, body, token=Tokens("t"))
    assert (error.group, error.code) == ("auth", "invalid_token")
    assert status is ConnectionStatus.IDLE
    assert len(engine.dials) == 2


def test_a_websocket_closed_for_its_token_renews_it_for_the_next_call(engine):
    tokens = Tokens("old", "new")

    async def body(client):
        room = client.get_or_create("room", "k")
        await room.resolve()
        engine.accepted_tokens = {"new"}
        socket = await room.websocket()
        with pytest.raises(WebSocketClosed) as closed:
            await socket.recv()
        return closed.value, await room.echo(1)

    closed, echoed = run(engine, body, token=tokens)
    assert closed.code == 1008
    assert echoed == [1]
    assert tokens.calls == [False, True]


# Params functions


def test_a_params_function_is_called_for_each_call_and_each_attempt(engine):
    calls = []

    async def params():
        calls.append(None)
        return {"call": len(calls)}

    async def body(client):
        room = client.get_or_create("room", "k", params=params)
        over_http = [(await room.whoami())["params"] for _ in range(2)]
        conn = room.connect()
        first = (await conn.whoami())["params"]
        engine.drop(conn.actor_id)
        await until(lambda: len(engine.dials) == 2 and conn.status is ConnectionStatus.CONNECTED)
        second = (await conn.whoami())["params"]
        socket = await room.websocket()
        await socket.close()
        return over_http, first, second

    over_http, first, second = run(engine, body)
    assert over_http == [{"call": 1}, {"call": 2}]
    assert (first, second) == ({"call": 3}, {"call": 4})
    assert len(calls) == 5


def test_a_failing_params_function_raises_get_params_failed(engine):
    def params():
        raise RuntimeError("no session")

    async def body(client):
        with pytest.raises(RivetError) as caught:
            await client.get_or_create("room", "k", params=params).echo(1)
        return caught.value

    error = run(engine, body)
    assert (error.group, error.code) == ("client", "get_params_failed")
    assert error.metadata == {"error": "no session"}
    assert isinstance(error.__cause__, RuntimeError)


def test_a_connection_retries_a_failing_params_function(engine):
    answers = [RuntimeError("not yet"), {"user": "ann"}]

    def params():
        answer = answers.pop(0) if len(answers) > 1 else answers[0]
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def body(client):
        conn = client.get_or_create("room", "k", params=params).connect()
        errors = []
        conn.on_error(errors.append)
        await conn.wait_open()
        return errors, await conn.whoami()

    errors, me = run(engine, body)
    assert [(error.group, error.code) for error in errors] == [("client", "get_params_failed")]
    assert me["params"] == {"user": "ann"}


def test_connect_params_replace_the_handles(engine):
    async def body(client):
        room = client.get_or_create("room", "k", params={"user": "ann"})
        async with room.connect(params=lambda: {"user": "bob"}) as conn:
            over_connection = await conn.whoami()
        return over_connection, await room.whoami()

    over_connection, over_http = run(engine, body)
    assert over_connection["params"] == {"user": "bob"}
    assert over_http["params"] == {"user": "ann"}


# Issued tokens


def test_issue_token_sends_the_grants_and_returns_the_token(engine):
    async def body(client):
        return await client.issue_token(
            [
                TokenGrant("namespace", ["read", "list"]),
                TokenGrant("actor", ["read"], target="a1"),
            ],
            subject="user-1",
            expires_in=60,
        )

    issued = run(engine, body, namespace="prod")
    assert issued == IssuedToken(
        "issued1",
        datetime(1970, 1, 1, 0, 0, 1, tzinfo=timezone.utc),
        datetime(1970, 1, 1, 0, 1, 1, tzinfo=timezone.utc),
    )
    assert engine.issued == [
        {
            "namespace": "prod",
            "grants": [
                {"resource": "namespace", "target": "any", "operations": ["read", "list"]},
                {"resource": "actor", "target": {"id": "a1"}, "operations": ["read"]},
            ],
            "subject": "user-1",
            "duration": 60,
        }
    ]


def test_a_handles_token_is_scoped_to_its_actor(engine):
    async def body(client):
        room = client.get_or_create("room", "k")
        await room.issue_token()
        await room.issue_token(permissions={"actor_gateway": ["read", "update"], "actor": []})
        return await room.resolve()

    actor_id = run(engine, body)
    assert [body["grants"] for body in engine.issued] == [
        [{"resource": "actor_gateway", "target": {"id": actor_id}, "operations": ["read"]}],
        [
            {
                "resource": "actor_gateway",
                "target": {"id": actor_id},
                "operations": ["read", "update"],
            },
            {"resource": "actor", "target": {"id": actor_id}, "operations": []},
        ],
    ]

"""The Python client's stateless calls against a real engine."""

import asyncio

import pytest
from gateway import BASE_URL

from rivetkit import RivetError, UserError
from rivetkit.client import Client, TokenGrant

HOST_SCRIPT = "client_host.py"
ENCODINGS = ["cbor", "json"]


def run(body, encoding="cbor"):
    """Runs `body(client)` on a client of the test engine and returns its result."""

    async def main():
        async with Client(BASE_URL, encoding=encoding) as client:
            return await body(client)

    return asyncio.run(main())


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_an_action_returns_its_output_and_the_next_call_sees_stored_data(host, key, encoding):
    async def body(client):
        ledger = client.get_or_create("ledger", key)
        return await ledger.add(5), await ledger.action("add", 2)

    assert run(body, encoding) == (5, 7)


def test_create_with_input_reaches_on_create(host, key):
    async def body(client):
        ledger = client.get_or_create("ledger", key, create_with_input={"start": 10})
        return await ledger.created_with()

    assert run(body) == {"start": 10}


def test_params_reach_on_before_connect_and_the_connection(host, key):
    out = run(lambda client: client.get_or_create("ledger", key, params={"user": "ann"}).whoami())
    assert out["params"] == {"user": "ann"}
    assert out["before_connect"] == {"user": "ann"}


def test_a_two_part_key_arrives_as_ctx_key(host, key):
    out = run(lambda client: client.get_or_create("ledger", ["org,1", key]).whoami())
    assert out["key"] == ["org,1", key]


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_a_user_error_arrives_as_user_error_with_its_fields(host, key, encoding):
    async def body(client):
        with pytest.raises(UserError) as caught:
            await client.get_or_create("ledger", key).refuse(-3)
        return caught.value

    error = run(body, encoding)
    assert (error.group, error.code, error.message) == (
        "user",
        "bad_amount",
        "amount must be positive",
    )
    assert error.metadata == {"amount": -3}


def test_a_non_public_error_arrives_as_rivet_error_without_its_text(host, key):
    async def body(client):
        with pytest.raises(RivetError) as caught:
            await client.get_or_create("ledger", key).explode()
        return caught.value

    error = run(body)
    assert not isinstance(error, UserError)
    assert (error.group, error.code) == ("rivetkit", "internal_error")
    assert "secret-detail-7f3a" not in str(error)


def test_get_of_a_missing_actor_raises_not_found(host, key):
    async def body(client):
        with pytest.raises(RivetError) as caught:
            await client.get("ledger", key).add(1)
        return caught.value

    error = run(body)
    assert (error.group, error.code) == ("actor", "not_found")


def test_create_then_get_for_id_reaches_the_same_actor(host, key):
    async def body(client):
        created = await client.create("ledger", key, input={"start": 1})
        actor_id = await created.resolve()
        await created.add(3)
        by_id = client.get_for_id("ledger", actor_id)
        return actor_id, await by_id.add(4), await by_id.whoami(), await by_id.created_with()

    actor_id, total, whoami, created_with = run(body)
    assert total == 7
    assert whoami["actor_id"] == actor_id
    assert created_with == {"start": 1}


def test_resolve_of_get_or_create_is_the_actor_id(host, key):
    async def body(client):
        handle = client.get_or_create("ledger", key)
        return (
            await handle.resolve(),
            await handle.whoami(),
            await client.get("ledger", key).resolve(),
        )

    resolved, whoami, found = run(body)
    assert resolved == whoami["actor_id"] == found


@pytest.mark.parametrize("encoding", ENCODINGS)
def test_nested_values_round_trip(host, key, encoding):
    value = {"list": [1, -2, 3.5, None, True], "nested": {"text": "héllo", "empty": {}}}
    out = run(lambda client: client.get_or_create("ledger", key).echo(value), encoding)
    assert out == value


@pytest.mark.parametrize("by_id", [False, True])
def test_an_action_named_destroy_returns_once_the_actor_is_gone(host, key, by_id):
    async def body(client):
        handle = client.get_or_create("ledger", key)
        await handle.add(1)
        if by_id:
            handle = client.get_for_id("ledger", await handle.resolve())
        output = await handle.destroy()
        with pytest.raises(RivetError) as caught:
            await client.get("ledger", key).resolve()
        return output, caught.value

    output, error = run(body)
    assert output == "destroying"
    assert (error.group, error.code) == ("actor", "not_found")


def test_an_issued_actor_token_reaches_that_actor_by_id_and_no_other(host, key):
    async def main():
        async with Client(BASE_URL) as admin:
            ledger = admin.get_or_create("ledger", key)
            issued = await ledger.issue_token(subject="tester", expires_in=60)
            actor_id = await ledger.resolve()
            async with Client(BASE_URL, token=issued.token) as scoped:
                total = await scoped.get_for_id("ledger", actor_id).add(3)
                with pytest.raises(RivetError) as refused:
                    await scoped.get_or_create("ledger", f"{key}-other").add(3)
        return issued, total, refused.value

    issued, total, refused = asyncio.run(main())
    assert (issued.expires_at - issued.issued_at).total_seconds() == 60
    assert total == 3
    assert (refused.group, refused.code) == ("auth", "insufficient_permissions")


def test_the_client_issues_a_namespace_token(host):
    async def main():
        async with Client(BASE_URL) as admin:
            return await admin.issue_token([TokenGrant("namespace", ["read"])], expires_in=60)

    issued = asyncio.run(main())
    assert issued.token
    assert (issued.expires_at - issued.issued_at).total_seconds() == 60

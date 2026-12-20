from connection import Connection
from gateway import call, eventually

HOST_SCRIPT = "connections_host.py"


def test_an_action_over_a_websocket_sees_its_connection(host, key):
    with Connection("room", key, params={"user": "ann"}) as ann:
        init = ann.init()
        assert ann.output("whoami") == {
            "id": init["connectionId"],
            "params": {"user": "ann"},
            "connected": True,
        }


def test_on_before_connect_rejects_a_websocket_with_its_error(host, key):
    with Connection("room", key, params={"reject": True}) as rejected:
        tag, error = rejected.receive()
        assert tag == "Error"
        assert (error["group"], error["code"]) == ("user", "room_closed")
        assert error["metadata"] == {"reject": True}
        code, reason = rejected.closed()
        assert code == 1011
        assert reason.startswith("user.room_closed")


def test_an_exception_in_a_connection_hook_reaches_a_websocket_without_its_text(host, key):
    with Connection("room", key, params={"crash": True}) as crashed:
        tag, error = crashed.receive()
        assert tag == "Error"
        assert (error["group"], error["code"]) == ("rivetkit", "internal_error")
        assert error["message"] == "An internal error occurred"
        assert "secret-detail-7f3a" not in str(error)
        assert crashed.closed() == (1011, "rivetkit.internal_error")


def test_both_clients_are_in_conns_until_one_leaves(host, key):
    with Connection("room", key) as ann:
        ann.init()
        with Connection("room", key) as bob:
            bob.init()
            assert ann.output("conn_ids") == sorted([ann.id, bob.id])
        assert eventually(lambda: ann.output("disconnected", bob.id))
        assert ann.output("conn_ids") == [ann.id]


def test_a_kicked_client_is_closed_and_on_disconnect_runs_for_it(host, key):
    with Connection("room", key) as ann, Connection("room", key) as bob:
        ann.init()
        bob.init()
        ann.output("kick", bob.id)
        code, reason = bob.closed()
        assert code == 1000
        assert reason.startswith("kicked")
        assert eventually(lambda: ann.output("disconnected", bob.id))


def test_an_http_call_passes_its_params_through_on_before_connect(host, key):
    status, body = call("room", "whoami", key, params={"user": "ann"})
    assert status == 200, body
    assert body["output"]["params"] == {"user": "ann"}
    assert body["output"]["connected"] is True

    status, body = call("room", "whoami", key, params={"reject": True})
    assert status == 400
    assert (body["group"], body["code"]) == ("user", "room_closed")


def test_on_before_connect_past_its_limit_rejects_with_callback_timed_out(host, key):
    with Connection("slow_gate", key) as late:
        tag, error = late.receive()
        assert tag == "Error"
        assert (error["group"], error["code"]) == ("actor", "callback_timed_out")
        assert error["metadata"] == {"callback_name": "on_before_connect", "duration_ms": 500}
        code, reason = late.closed()
        assert code == 1011
        assert reason.startswith("actor.callback_timed_out")


def test_on_disconnect_runs_for_a_connection_closed_by_sleep(host, key):
    with Connection("room", key) as ann:
        ann.init()
        assert call("room", "request_sleep", key) == (200, {"output": None})
        ann.closed()
    # The next call wakes the actor, and the row was written before it went to sleep.
    assert eventually(lambda: call("room", "disconnected", key, ann.id) == (200, {"output": True}))


def test_the_connection_hooks_see_the_request_and_on_connect_the_connection(host, key):
    status, body = call("room", "requests", key)
    assert status == 200, body
    request = ["POST", "/action/requests"]
    [before, connect] = body["output"]
    assert before == ["on_before_connect", request, None]
    assert connect[:2] == ["on_connect", request] and connect[2] is not None

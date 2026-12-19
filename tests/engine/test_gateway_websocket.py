"""Plain WebSockets through the gateway to `on_websocket`."""

import json
import time

from connection import RawSocket
from websockets.exceptions import ConnectionClosed
from gateway import call, eventually

HOST_SCRIPT = "websocket_host.py"


def hooks(key):
    status, body = call("echo", "hooks", key)
    assert status == 200, body
    return body["output"]


def rows(key, hook):
    return [value for name, value in hooks(key) if name == hook]


def info(socket):
    """Reads the `/info` route's first message."""
    return json.loads(socket.recv())


def test_text_and_binary_messages_echo(host, key):
    with RawSocket("echo", key) as socket:
        socket.send("hello")
        assert socket.recv() == "hello"
        socket.send(b"\x00\x01\xff")
        assert socket.recv() == b"\x00\x01\xff"


def test_the_actor_can_send_before_it_reads_and_sees_the_request(host, key):
    with RawSocket("echo", key, "/info?x=1") as socket:
        sent = info(socket)
        assert (sent["path"], sent["query"]) == ("/info", {"x": "1"})
        socket.send("after")
        assert socket.recv() == "after"


def test_params_reach_on_before_connect_and_a_refusal_closes_with_1011(host, key):
    with RawSocket("echo", key, "/info", params={"user": "ann"}) as socket:
        conn = info(socket)["conn"]
    assert rows(key, "on_connect").count(conn) == 1
    assert '{"user": "ann"}' in rows(key, "on_before_connect")

    with RawSocket("echo", key, params={"reject": True}) as refused:
        code, reason = refused.closed()
    assert code == 1011
    assert reason.startswith("user."), reason


def test_twenty_messages_arrive_in_order(host, key):
    with RawSocket("echo", key) as socket:
        for n in range(20):
            socket.send(f"message {n}")
        assert [socket.recv() for _ in range(20)] == [f"message {n}" for n in range(20)]


def test_the_clients_close_ends_the_handler_and_on_disconnect_runs(host, key):
    with RawSocket("echo", key, "/info") as socket:
        conn = info(socket)["conn"]
        socket.close(4001, "done here")
    # Rivet engine 3.1.4 does not pass the client's close on: the actor reads this one instead,
    # whatever the client sent.
    assert eventually(
        lambda: [conn, 1001, "gateway disconnected"] in map(json.loads, rows(key, "closed"))
    )
    assert eventually(lambda: conn in rows(key, "on_disconnect"))


def test_a_handler_that_returns_closes_with_1000(host, key):
    with RawSocket("echo", key, "/return") as socket:
        assert socket.closed()[0] == 1000


def test_a_handler_that_raises_closes_with_1011(host, key):
    with RawSocket("echo", key, "/raise") as socket:
        assert socket.closed() == (1011, "core.internal_error")


def test_the_actors_close_code_and_reason_reach_the_client(host, key):
    with RawSocket("echo", key, "/close") as socket:
        assert socket.closed() == (4000, "bye")


def test_an_actor_without_on_websocket_closes_with_1011(host, key):
    with RawSocket("plain", key) as socket:
        code, reason = socket.closed()
    assert code == 1011
    assert reason.startswith("actor.not_configured"), reason


def test_sleep_closes_the_socket_and_on_disconnect_runs(host, key):
    with RawSocket("echo", key, "/info") as socket:
        conn = info(socket)["conn"]
        assert call("echo", "request_sleep", key) == (200, {"output": None})
        assert socket.closed()[0] == 1000
    # The next call wakes the actor, and the row was written before it went to sleep.
    assert eventually(lambda: conn in rows(key, "on_disconnect"))


def test_disconnecting_the_connection_from_an_action_closes_the_socket(host, key):
    with RawSocket("echo", key, "/info") as socket:
        conn = info(socket)["conn"]
        assert call("echo", "kick", key, conn) == (200, {"output": None})
        assert socket.closed()[0] == 1000
    assert eventually(lambda: conn in rows(key, "on_disconnect"))


def test_a_push_loop_does_not_hold_the_actor_sleep(host, key):
    with RawSocket("echo", key, "/push") as socket:
        assert socket.recv() == "tick"
        assert call("echo", "request_sleep", key) == (200, {"output": None})
        slept = time.monotonic()
        try:
            while True:
                socket.recv()
        except ConnectionClosed:
            pass
    # The next call waits for the actor to stop and start again. A loop that held the actor
    # would hold its stop until the 15 second grace period ran out.
    hooks(key)
    assert time.monotonic() - slept < 8

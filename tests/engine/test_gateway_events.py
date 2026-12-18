from connection import Connection
from gateway import call

HOST_SCRIPT = "events_host.py"


def subscribed(key, count):
    """`count` clients of the room with `key`, each past `Init` and subscribed to `message`."""
    clients = [Connection("room", key) for _ in range(count)]
    for client in clients:
        client.init()
        subscribe(client, "message")
    return clients


def subscribe(client, event):
    client.subscribe(event)
    # The server handles a connection's messages in order and acknowledges no subscription, so
    # an answered call after it proves the subscription is in place.
    assert client.output("ping") == "pong"


def test_a_subscribed_client_receives_a_broadcast_as_an_event(host, key):
    [ann] = subscribed(key, 1)
    with ann, Connection("room", key) as bob:
        bob.init()
        assert bob.output("say", "bob", {"text": "hi"}) is None
        assert ann.receive() == ("Event", {"name": "message", "args": ["bob", {"text": "hi"}]})


def test_a_client_that_did_not_subscribe_gets_no_broadcast(host, key):
    [ann] = subscribed(key, 1)
    with ann, Connection("room", key) as bob:
        bob.init()
        # The broadcast goes out while bob's own call runs, so an event for bob would arrive
        # before the answer: `output` fails unless the next message is the answer.
        assert bob.output("say", "hello") is None
        assert ann.receive() == ("Event", {"name": "message", "args": ["hello"]})


def test_conn_send_reaches_only_its_connection(host, key):
    ann, bob, cat = subscribed(key, 3)
    with ann, bob, cat:
        assert cat.output("whisper", bob.id, "psst") is None
        assert bob.receive() == ("Event", {"name": "message", "args": ["psst"]})
        # The whisper went out before cat's answer, so one for ann would arrive before this one.
        assert ann.output("ping") == "pong"


def test_on_subscribe_refuses_one_event_and_allows_another(host, key):
    with Connection("room", key) as ann, Connection("room", key) as bob:
        ann.init()
        bob.init()
        ann.subscribe("secrets")
        code, reason = ann.closed()
        assert code == 1011
        assert reason.startswith("user.subscription_refused")
        subscribe(bob, "message")
        assert call("room", "say", key, "still open") == (200, {"output": None})
        assert bob.receive() == ("Event", {"name": "message", "args": ["still open"]})


def test_a_broadcast_from_an_http_call_reaches_a_websocket_client(host, key):
    [ann] = subscribed(key, 1)
    with ann:
        assert call("room", "say", key, "from http") == (200, {"output": None})
        assert ann.receive() == ("Event", {"name": "message", "args": ["from http"]})

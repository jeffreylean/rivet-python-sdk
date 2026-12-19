"""Plain HTTP requests through the gateway to `on_request`."""

import hashlib
import http.client
import json
import os

from gateway import PORT, TOKEN, actor_path, call, eventually, fetch, open_request

HOST_SCRIPT = "http_host.py"


def output(response):
    status, body = response
    assert status == 200, body
    return body["output"]


def hooks(key, actor="echo"):
    return output(call(actor, "hooks", key))


def test_get_and_post_reach_on_request_and_the_response_comes_back(host, key):
    status, headers, body = fetch("echo", key, "/hello?x=1", headers={"x-test": "get"})
    assert status == 200, body
    assert headers["x-echo"] == "yes"
    assert headers["content-type"] == "application/json"
    echoed = json.loads(body)
    assert (echoed["method"], echoed["path"], echoed["header"]) == ("GET", "/hello", "get")
    assert echoed["query"]["x"] == "1"

    status, _, body = fetch(
        "echo", key, "/submit", method="POST", headers={"x-test": "post"}, body=b"payload"
    )
    assert status == 201, body
    echoed = json.loads(body)
    assert (echoed["method"], echoed["path"], echoed["body"]) == ("POST", "/submit", "payload")


def test_request_with_no_path_gives_path_slash(host, key):
    status, _, body = fetch("echo", key, "")
    assert status == 200, body
    assert json.loads(body)["path"] == "/"


def test_a_str_reply_carries_its_content_type(host, key):
    status, headers, body = fetch("echo", key, "/text")
    assert (status, body) == (200, b"plain text")
    assert headers["content-type"] == "text/plain; charset=utf-8"


def test_an_actor_without_on_request_answers_404(host, key):
    status, _, body = fetch("plain", key, "/anything")
    assert (status, body) == (404, b"")


def test_errors_from_on_request_reach_the_client(host, key):
    status, _, body = fetch("echo", key, "/user-error")
    assert status == 400, body
    assert (json.loads(body)["group"], json.loads(body)["code"]) == ("user", "refused")

    for path in ("/crash", "/not-a-response"):
        status, _, body = fetch("echo", key, path)
        assert status == 500, (path, body)
        assert json.loads(body)["code"] == "internal_error"


def test_params_reach_on_before_connect_and_the_hooks_run_once_around_the_request(host, key):
    status, _, body = fetch("echo", key, "/hello", params={"user": "ann"})
    assert status == 200, body
    conn = json.loads(body)["conn"]
    # The `hooks` action is a connection of its own, with params null, so only this request's
    # rows count.
    assert eventually(
        lambda: (
            [hook for hook, value in hooks(key) if value == conn] == ["on_connect", "on_disconnect"]
        )
    )
    params = [value for hook, value in hooks(key) if hook == "on_before_connect"]
    assert [value for value in params if value != "null"] == ['{"user": "ann"}']


def test_a_refusal_in_on_before_connect_fails_the_request(host, key):
    status, _, body = fetch("echo", key, "/hello", params={"reject": True})
    assert status == 400, body
    assert json.loads(body)["code"] == "closed"


def test_on_request_past_the_action_timeout_answers_408(host, key):
    status, _, body = fetch("slow_echo", key, "/slow")
    assert status == 408, body
    assert json.loads(body)["code"] == "action_timed_out"


def test_a_streamed_reply_arrives_in_pieces(host, key):
    with open_request("echo", key, "/stream") as response:
        assert response.status == 200
        # The last piece waits for `release`, so the first arrived on its own.
        assert response.readline() == b"first\n"
        output(call("echo", "release", key))
        assert response.read() == b"last\n"


def test_a_stream_the_client_drops_closes_its_generator(host, key):
    response = open_request("echo", key, "/forever")
    with response:
        assert response.readline() == b"data: tick\n"
    assert eventually(lambda: any(hook == "stream_closed" for hook, _ in hooks(key)))


def test_a_stream_that_raises_midway_leaves_the_actor_serving(host, key):
    try:
        with open_request("echo", key, "/broken") as response:
            response.read()
    except (OSError, http.client.HTTPException):
        pass  # The aborted stream may surface as a broken read.
    status, _, body = fetch("echo", key, "/hello")
    assert status == 200, body


def test_options_without_a_cors_preflight_reaches_on_request(host, key):
    status, _, body = fetch("echo", key, "/hello", method="OPTIONS")
    assert status == 200, body
    assert json.loads(body)["method"] == "OPTIONS"


def test_a_large_body_arrives_whole(host, key):
    data = os.urandom(1024 * 1024 + 7)
    status, _, body = fetch("echo", key, "/whole", method="POST", body=data)
    assert status == 200, body
    assert json.loads(body) == {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}


def upload(key):
    """Opens a chunked PUT to the echo's `/upload` and sends its head."""
    connection = http.client.HTTPConnection("127.0.0.1", PORT, timeout=60)
    connection.putrequest("PUT", actor_path("echo", key, "request", "/upload"))
    connection.putheader("x-rivet-token", TOKEN)
    connection.putheader("transfer-encoding", "chunked")
    connection.endheaders()
    return connection


def send(connection, chunk=b""):
    """Sends `chunk` of a chunked body. The empty chunk ends the body."""
    connection.send(b"%x\r\n%s\r\n" % (len(chunk), chunk))


def uploaded_bytes(key):
    return output(call("echo", "uploaded_bytes", key))


def test_a_body_reaches_on_request_while_the_client_still_sends_it(host, key):
    first, rest = os.urandom(200 * 1024), os.urandom(300 * 1024)
    connection = upload(key)
    try:
        send(connection, first)
        # More than one 64 KiB message of the gateway arrived before the body ended.
        assert eventually(lambda: uploaded_bytes(key) == len(first))
        send(connection, rest)
        send(connection)
        response = connection.getresponse()
        assert response.status == 200
        assert json.loads(response.read()) == {
            "bytes": len(first) + len(rest),
            "sha256": hashlib.sha256(first + rest).hexdigest(),
        }
    finally:
        connection.close()


def upload_cut(key):
    return [json.loads(value) for hook, value in hooks(key) if hook == "upload_cut"]


def test_a_client_that_goes_away_mid_body_raises_client_disconnect(host, key):
    connection = upload(key)
    send(connection, b"partial")
    assert eventually(lambda: uploaded_bytes(key) == len(b"partial"))
    connection.close()
    assert eventually(lambda: upload_cut(key)) == [{"bytes": len(b"partial"), "aborted": True}]


def test_an_actor_that_stops_mid_body_raises_client_disconnect(host, key):
    connection = upload(key)
    try:
        send(connection, b"partial")
        assert eventually(lambda: uploaded_bytes(key) == len(b"partial"))
        output(call("echo", "sleep", key))
        # `hooks` wakes the actor again; the row was written as it stopped.
        assert eventually(lambda: upload_cut(key)) == [{"bytes": len(b"partial"), "aborted": True}]
    finally:
        connection.close()

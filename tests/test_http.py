"""`Request` and `Response`: parsing what core passes, and the forms a response takes."""

from __future__ import annotations

import pytest

from rivetkit import Request, Response


@pytest.mark.parametrize(
    ("url", "path", "query", "normalized"),
    [
        ("/hello?x=1&y=two", "/hello", {"x": "1", "y": "two"}, "/hello?x=1&y=two"),
        ("/", "/", {}, "/"),
        # Core passes `?x` for `/request?x` and `/` for `/request`.
        ("?x", "/", {"x": ""}, "/?x"),
        ("", "/", {}, "/"),
        ("//double/slash", "//double/slash", {}, "//double/slash"),
        ("/q?name=a%20b&name=last&empty=", "/q", {"name": "last", "empty": ""}, None),
    ],
)
def test_a_request_splits_its_url_into_path_and_decoded_query(url, path, query, normalized):
    request = Request("GET", url)
    assert request.path == path
    assert dict(request.query) == query
    assert request.url == (url if normalized is None else normalized)


def test_request_headers_are_looked_up_without_case():
    request = Request("POST", "/", {"Content-Type": "text/plain", "x-one": "1"})
    assert request.headers["content-type"] == "text/plain"
    assert request.headers["X-ONE"] == "1"
    assert "CONTENT-TYPE" in request.headers
    assert request.headers.get("missing") is None
    assert sorted(request.headers) == ["content-type", "x-one"]


def test_a_request_reads_its_body_as_text_and_json():
    request = Request("POST", "/", body='{"name": "ann", "emoji": "é"}'.encode())
    assert request.text() == '{"name": "ann", "emoji": "é"}'
    assert request.json() == {"name": "ann", "emoji": "é"}
    assert request.signal is None


def test_a_request_is_read_only():
    request = Request("GET", "/?x=1", {"a": "b"})
    with pytest.raises(TypeError):
        request.headers["a"] = "c"  # type: ignore[index]
    with pytest.raises(TypeError):
        request.query["x"] = "2"  # type: ignore[index]


@pytest.mark.parametrize(
    ("response", "body", "content_type"),
    [
        (Response(b"\x00\x01"), b"\x00\x01", None),
        (Response("héllo"), "héllo".encode(), "text/plain; charset=utf-8"),
        (Response(json={"a": [1, 2]}), b'{"a":[1,2]}', "application/json"),
        (Response(json=None), b"null", "application/json"),
        (Response(json=[], headers={"Content-Type": "application/x"}), b"[]", "application/x"),
        (Response("x", headers={"content-type": "text/html"}), b"x", "text/html"),
        (Response(bytearray(b"ab")), b"ab", None),
    ],
)
def test_a_response_encodes_its_body_and_sets_a_content_type_only_when_none_was_given(
    response, body, content_type
):
    assert response.body == body
    assert response.headers.get("content-type") == content_type
    assert response.status == 200


def test_a_response_reads_its_body_back():
    response = Response(json={"ok": True}, status=201, headers={"X-Id": "7"})
    assert response.json() == {"ok": True}
    assert response.text() == '{"ok":true}'
    assert (response.status, response.headers["x-id"]) == (201, "7")


def test_json_and_body_exclude_each_other():
    with pytest.raises(TypeError):
        Response(b"x", json={"a": 1})


@pytest.mark.parametrize(
    ("kwargs", "error"),
    [
        ({"status": 99}, ValueError),
        ({"status": 600}, ValueError),
        ({"status": "200"}, TypeError),
        ({"status": True}, TypeError),
        ({"body": 5}, TypeError),
        ({"json": float("nan")}, ValueError),
    ],
)
def test_a_response_refuses_what_it_cannot_send(kwargs, error):
    with pytest.raises(error):
        Response(**kwargs)


def test_a_streamed_body_is_kept_as_is_and_cannot_be_read():
    async def chunks():
        yield b"a"

    stream = chunks()
    response = Response(stream, headers={"content-type": "text/event-stream"})
    assert response.body is stream
    with pytest.raises(TypeError):
        response.text()
    with pytest.raises(TypeError):
        response.json()

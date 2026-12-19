"""A gateway stand-in on the loopback interface, for tests of the real network transport."""

from __future__ import annotations

import contextlib
import json
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import cbor2


@dataclass
class Seen:
    method: str
    path: str
    headers: dict[str, str]
    """Lowercase names."""


class _Gateway(BaseHTTPRequestHandler):
    """Answers `/metadata` with no overrides, action `echo` with its arguments and any other
    action with a user error, in the request's encoding. A plain request gets status 418 and
    its method, path and body as JSON, with header `x-many` sent twice; a `GET` of
    `/request/slow` gets `one`, then `two` half a second later."""

    seen: list[Seen]

    def do_GET(self) -> None:  # noqa: N802 - the name http.server dispatches to
        self._record()
        if "/request/slow" in self.path:
            self._slow()
            return
        if "/request/" in self.path:
            self._plain()
            return
        self._answer(200, b"{}", "application/json")

    def do_POST(self) -> None:  # noqa: N802
        self._record()
        if "/request/" in self.path:
            self._plain()
            return
        cbor = self.headers["x-rivet-encoding"] == "cbor"
        loads, dumps = (cbor2.loads, cbor2.dumps) if cbor else (json.loads, _json_bytes)
        args = loads(self.rfile.read(int(self.headers["content-length"])))["args"]
        if self.path.split("?")[0].endswith("/action/echo"):
            status, body = 200, {"output": args}
        else:
            status = 400
            body = {"group": "user", "code": "nope", "message": "refused", "metadata": args}
        content_type = "application/octet-stream" if cbor else "application/json"
        self._answer(status, dumps(body), content_type)

    def log_message(self, format, *args) -> None:
        pass

    def _record(self) -> None:
        headers = {name.lower(): value for name, value in self.headers.items()}
        self.seen.append(Seen(self.command, self.path, headers))

    def _plain(self) -> None:
        body = self.rfile.read(int(self.headers.get("content-length") or 0)).decode()
        payload = {"method": self.command, "path": self.path, "body": body}
        many = (("x-many", "a"), ("x-many", "b"))
        self._answer(418, _json_bytes(payload), "application/json", many)

    def _slow(self) -> None:
        # Without a content length, the body ends when the connection closes.
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"one")
        self.wfile.flush()
        time.sleep(0.5)
        self.wfile.write(b"two")
        self.close_connection = True

    def _answer(
        self,
        status: int,
        payload: bytes,
        content_type: str,
        headers: tuple[tuple[str, str], ...] = (),
    ) -> None:
        self.send_response(status)
        self.send_header("content-type", content_type)
        self.send_header("content-length", str(len(payload)))
        for name, value in headers:
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(payload)


def _json_bytes(value) -> bytes:
    return json.dumps(value).encode()


@contextlib.contextmanager
def http_gateway() -> Iterator[tuple[str, list[Seen]]]:
    """Serves the stand-in on a free port. Yields its endpoint and the requests it saw."""
    seen: list[Seen] = []
    handler = type("Gateway", (_Gateway,), {"seen": seen})
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
    )
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}", seen
    finally:
        server.shutdown()
        server.server_close()
        thread.join()

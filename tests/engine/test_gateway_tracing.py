"""Trace export against a real engine: the spans of actions reach an OTLP collector."""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
from gateway import Host, call, eventually

HOST_SCRIPT = Path(__file__).parent / "hosts" / "tracing_host.py"


class Collector(ThreadingHTTPServer):
    """An OTLP/HTTP collector on a free port of 127.0.0.1. `bodies` holds the body of every
    export, kept before the exporter gets its answer."""

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _Export)
        self.bodies: list[bytes] = []

    def span_names(self) -> set[str]:
        """The names of the spans exported so far, from OTLP JSON bodies."""
        return {
            span["name"]
            for body in list(self.bodies)
            for resource in json.loads(body).get("resourceSpans", [])
            for scope in resource.get("scopeSpans", [])
            for span in scope.get("spans", [])
        }


class _Export(BaseHTTPRequestHandler):
    server: Collector

    def do_POST(self) -> None:
        self.server.bodies.append(self.rfile.read(int(self.headers["content-length"])))
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", "2")
        self.end_headers()
        self.wfile.write(b"{}")

    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture(scope="module")
def collector():
    collector = Collector()
    threading.Thread(target=collector.serve_forever, daemon=True).start()
    yield collector
    collector.shutdown()
    collector.server_close()


@pytest.fixture(scope="module")
def host(collector):
    """The host, exporting to `collector`. The exporter sends what it queued every 10 seconds,
    up from 5, so a span that arrives at once after a restart came from the flush at exit."""
    endpoint = f"http://127.0.0.1:{collector.server_address[1]}/v1/traces"
    host = Host(
        HOST_SCRIPT,
        env={
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": endpoint,
            "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "http/json",
            "OTEL_SERVICE_NAME": "rivetkit-python-test",
            "OTEL_BSP_SCHEDULE_DELAY": "10000",
        },
    )
    host.start()
    yield host
    host.stop()


def output(response):
    status, body = response
    assert status == 200, body
    return body["output"]


def test_an_action_exports_a_span_named_actor_slash_action(host, collector, key):
    assert output(call("traced", "first", key)) == "first"
    eventually(lambda: "traced/first" in collector.span_names(), timeout=30)


def test_start_exports_the_queued_spans_before_the_host_exits(host, collector, key):
    assert output(call("traced", "second", key)) == "second"
    host.restart()
    assert "traced/second" in collector.span_names()

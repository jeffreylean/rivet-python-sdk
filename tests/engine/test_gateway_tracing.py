import asyncio
import contextlib
import json
import threading
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
from gateway import BASE_URL, Host, call, eventually, fetch
from opentelemetry import baggage, context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import format_span_id, format_trace_id

from rivetkit.client import Client

HOST_SCRIPT = Path(__file__).parent / "hosts" / "tracing_host.py"


@dataclass(frozen=True)
class Span:
    name: str
    trace_id: str
    span_id: str
    parent_id: str
    attributes: dict
    links: tuple[tuple[str, str], ...]
    """`(trace_id, span_id)` of each linked span."""


class Collector(ThreadingHTTPServer):
    """An OTLP/HTTP collector on a free port of 127.0.0.1. `bodies` holds the body of every
    export, kept before the exporter gets its answer."""

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _Export)
        self.bodies: list[bytes] = []

    def spans(self) -> list[Span]:
        return [
            Span(
                name=span["name"],
                trace_id=span["traceId"],
                span_id=span["spanId"],
                parent_id=span.get("parentSpanId", ""),
                attributes={
                    attribute["key"]: next(iter(attribute["value"].values()), None)
                    for attribute in span.get("attributes", [])
                },
                links=tuple((link["traceId"], link["spanId"]) for link in span.get("links", [])),
            )
            for body in list(self.bodies)
            for resource in json.loads(body).get("resourceSpans", [])
            for scope in resource.get("scopeSpans", [])
            for span in scope.get("spans", [])
        ]

    def span_names(self) -> set[str]:
        return {span.name for span in self.spans()}

    def actor_span(self, name: str, key: str) -> Span | None:
        return next(
            (
                span
                for span in self.spans()
                if span.name == name and span.attributes.get("rivet.actor.key") == key
            ),
            None,
        )

    def children(self, parent_id: str) -> list[Span]:
        return [span for span in self.spans() if span.parent_id == parent_id]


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


@contextlib.contextmanager
def exporting(collector: Collector, every_ms: int, serves: bool = False):
    endpoint = f"http://127.0.0.1:{collector.server_address[1]}/v1/traces"
    host = Host(
        HOST_SCRIPT,
        env={
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": endpoint,
            "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "http/json",
            "OTEL_SERVICE_NAME": "rivetkit-python-test",
            "OTEL_BSP_SCHEDULE_DELAY": str(every_ms),
            "TRACING_HOST_SERVES": "1" if serves else "0",
        },
    )
    host.start()
    try:
        yield host
    finally:
        if host.process is not None:
            host.stop()


def output(response):
    status, body = response
    assert status == 200, body
    return body["output"]


def test_an_action_exports_a_span_named_actor_slash_action(collector, key):
    with exporting(collector, every_ms=1000):
        assert output(call("traced", "first", key)) == "first"
        eventually(lambda: "traced/first" in collector.span_names())


def test_start_exports_the_queued_spans_before_the_host_exits(collector, key):
    # An hour between exports, so the span can only arrive with the export at exit.
    with exporting(collector, every_ms=3_600_000) as host:
        assert output(call("traced", "second", key)) == "second"
        host.stop()
    assert "traced/second" in collector.span_names()


def test_an_actions_sql_is_under_its_span_and_its_schedule_links_back_to_it(collector, key):
    with exporting(collector, every_ms=200):
        assert output(call("traced", "write", key)) == "write"
        write = eventually(lambda: collector.actor_span("traced/write", key))
        [sql] = eventually(lambda: collector.children(write.span_id))
        scheduled = eventually(lambda: collector.actor_span("traced/scheduled", key))
    assert (sql.name, sql.trace_id) == ("rivet.sqlite.execute", write.trace_id)
    assert scheduled.links == ((write.trace_id, write.span_id),)


def test_a_plain_requests_sql_is_under_its_span(collector, key):
    with exporting(collector, every_ms=200):
        status, _, body = fetch("traced", key, "/count")
        assert (status, body) == (200, b"counted")
        request = eventually(lambda: collector.actor_span("traced/onRequest", key))
        [sql] = eventually(lambda: collector.children(request.span_id))
    assert (sql.name, sql.trace_id) == ("rivet.sqlite.execute", request.trace_id)


def test_a_log_record_of_an_action_carries_its_ray_trace_and_span_ids(collector, key):
    ray_id = f"ray-{key[:20]}"
    with exporting(collector, every_ms=200):
        fields = output(call("traced", "logged", key, headers={"x-rivet-ray-id": ray_id}))
        logged = eventually(lambda: collector.actor_span("traced/logged", key))
    assert logged.attributes["rivet.ray.id"] == ray_id
    assert fields == {"ray_id": ray_id, "trace_id": logged.trace_id, "span_id": logged.span_id}


def test_an_actor_called_from_an_action_joins_its_trace_under_a_span_of_the_call(collector, key):
    callee_key = f"{key}-callee"
    ray_id = f"ray-{key[:20]}"
    with exporting(collector, every_ms=200):
        relayed = call("traced", "relay", key, callee_key, headers={"x-rivet-ray-id": ray_id})
        assert output(relayed) == "first"
        relay = eventually(lambda: collector.actor_span("traced/relay", key))
        [call_span] = eventually(lambda: collector.children(relay.span_id))
        callee = eventually(lambda: collector.actor_span("traced/first", callee_key))
    assert (call_span.name, call_span.trace_id) == ("traced/first", relay.trace_id)
    assert (callee.trace_id, callee.parent_id) == (relay.trace_id, call_span.span_id)
    assert callee.attributes["rivet.ray.id"] == ray_id


def test_an_application_span_in_an_action_is_under_its_span_and_over_its_sql(collector, key):
    with exporting(collector, every_ms=200):
        app = output(call("traced", "nested", key))
        nested = eventually(lambda: collector.actor_span("traced/nested", key))
        [sql] = eventually(lambda: collector.children(app["span_id"]))
    assert (app["trace_id"], app["parent_id"]) == (nested.trace_id, nested.span_id)
    assert (sql.name, sql.trace_id) == ("rivet.sqlite.execute", nested.trace_id)
    assert collector.children(nested.span_id) == []


def test_a_client_call_outside_an_actor_joins_the_active_span_with_the_ray_id_in_baggage(
    collector, key
):
    ray_id = f"ray-{key[:20]}"
    tracer = TracerProvider().get_tracer("test")

    async def main():
        token = context.attach(baggage.set_baggage("rivet.ray.id", ray_id))
        try:
            async with Client(BASE_URL) as client:
                with tracer.start_as_current_span("app") as span:
                    assert await client.get_or_create("traced", key).first() == "first"
        finally:
            context.detach(token)
        return span.get_span_context()

    with exporting(collector, every_ms=200):
        app = asyncio.run(main())
        first = eventually(lambda: collector.actor_span("traced/first", key))
    assert (first.trace_id, first.parent_id) == (
        format_trace_id(app.trace_id),
        format_span_id(app.span_id),
    )
    assert first.attributes["rivet.ray.id"] == ray_id


def test_core_times_each_startup_hook_under_the_node_bindings_name(collector, key):
    # The engine can start other `traced` actors on this host too, so the test checks which hooks
    # were timed, not how often.
    with exporting(collector, every_ms=1000):
        assert output(call("traced", "timed_callbacks", key)) == ["onMigrate", "onWake"]


def test_shutdown_telemetry_exports_the_queued_spans_of_a_host_that_awaits_serve(collector, key):
    collector.bodies.clear()
    with exporting(collector, every_ms=3_600_000, serves=True) as host:
        assert output(call("traced", "first", key)) == "first"
        host.stop()
    assert "traced/first" in collector.span_names()


def test_the_sample_rates_drop_one_actions_trace_and_keep_anothers(collector, key):
    with exporting(collector, every_ms=200):
        assert output(call("sampled", "dropped", key)) == "dropped"
        assert output(call("sampled", "kept", key)) == "kept"
        eventually(lambda: collector.actor_span("sampled/kept", key))
    assert collector.actor_span("sampled/dropped", key) is None

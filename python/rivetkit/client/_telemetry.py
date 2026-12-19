from __future__ import annotations

from collections.abc import Mapping
from typing import Protocol

from .. import _otel, _protocol

RAY_ID = "x-rivet-ray-id"
TRACE_CONTEXT = frozenset({"traceparent", "tracestate"})
"""Headers the client's `headers` never set, because they would pin every call to one trace."""


class Caller(Protocol):
    def invocation_trace_context(self) -> _protocol.TraceContext | None: ...
    def start_call_span(
        self, actor_name: str, action_name: str
    ) -> _protocol.OutboundCall | None: ...


def outbound_headers(
    caller: Caller | None, call_span: _protocol.SpanContext | None = None
) -> dict[str, str]:
    """The ray ID and trace context of a call out to an actor, as `outboundTelemetryHeaders` in
    Rivet's TypeScript runtime sends them. The ray ID is the calling invocation's, else the one
    in the active OpenTelemetry baggage. The span is `call_span` when the runtime opened one for
    the call, else the span active in the current context, else the calling invocation's."""
    trace = None if caller is None else caller.invocation_trace_context()
    ray_id, span = (None, None) if trace is None else trace
    ray_id = ray_id or _otel.active_ray_id()
    headers = {RAY_ID: ray_id} if ray_id else {}
    span = call_span or _otel.active_span() or span
    if span is not None:
        headers["traceparent"] = _otel.traceparent(span)
        if span[3]:
            headers["tracestate"] = span[3]
    return headers


def with_outbound(headers: Mapping[str, str], outbound: Mapping[str, str]) -> dict[str, str]:
    names = {name.lower() for name in headers}
    own_trace = not names.isdisjoint(TRACE_CONTEXT)
    added = {
        name: value
        for name, value in outbound.items()
        if not (own_trace if name in TRACE_CONTEXT else name in names)
    }
    return {**headers, **added}

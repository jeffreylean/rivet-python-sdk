"""The ray ID and the trace context a call made inside an actor carries to the actor it calls, so
both invocations share one trace, as the TypeScript client's `outbound-telemetry.ts` sends them."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Protocol

from .. import _protocol

RAY_ID = "x-rivet-ray-id"
TRACE_CONTEXT = frozenset({"traceparent", "tracestate"})
"""Headers the client's `headers` never set, because they would pin every call to one trace."""


class Caller(Protocol):
    """The handle of the actor invocation a call is made from, which `ctx.client()` gives its
    client."""

    def invocation_trace_context(self) -> _protocol.TraceContext | None: ...
    def start_call_span(
        self, actor_name: str, action_name: str
    ) -> _protocol.OutboundCall | None: ...


def outbound_headers(
    caller: Caller | None, call_span: _protocol.SpanContext | None = None
) -> dict[str, str]:
    """The headers of one call from `caller`: the ray ID of its invocation, and the trace context
    of `call_span`, the call's own span, else of the invocation's span."""
    trace = None if caller is None else caller.invocation_trace_context()
    ray_id, span = (None, None) if trace is None else trace
    headers = {RAY_ID: ray_id} if ray_id else {}
    span = call_span or span
    if span is not None:
        trace_id, span_id, flags, tracestate = span
        headers["traceparent"] = f"00-{trace_id}-{span_id}-{flags:02x}"
        if tracestate:
            headers["tracestate"] = tracestate
    return headers


def with_outbound(headers: Mapping[str, str], outbound: Mapping[str, str]) -> dict[str, str]:
    """`headers` and those of `outbound` it does not set, whatever the case of the names. The
    trace context headers describe one span, so when `headers` sets either, neither is added."""
    names = {name.lower() for name in headers}
    own_trace = not names.isdisjoint(TRACE_CONTEXT)
    added = {
        name: value
        for name, value in outbound.items()
        if not (own_trace if name in TRACE_CONTEXT else name in names)
    }
    return {**headers, **added}

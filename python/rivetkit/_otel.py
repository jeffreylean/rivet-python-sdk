"""The bridge between the program's OpenTelemetry context and Rivet's spans, as
`ts/common/otel-context.ts` in Rivet's TypeScript runtime."""

from __future__ import annotations

import re

from opentelemetry import baggage, context, trace

from ._protocol import SpanContext

RAY_BAGGAGE_KEY = "rivet.ray.id"
"""The baggage entry that carries a ray ID through application code."""

_RAY_ID = re.compile(r"[A-Za-z0-9_-]{1,30}")
"""The bound core applies to a ray ID it receives, so an invalid one is never sent."""


def active_span() -> SpanContext | None:
    """The span active in the current context, when it is valid. Of its trace flags it keeps the
    sampled flag alone: core 3.1.4 drops a `traceparent` whose flags exceed `02`, such as the
    `03` of a sampled span whose trace ID the OpenTelemetry SDK marks random."""
    span = trace.get_current_span().get_span_context()
    if not span.is_valid:
        return None
    return (
        trace.format_trace_id(span.trace_id),
        trace.format_span_id(span.span_id),
        span.trace_flags & trace.TraceFlags.SAMPLED,
        span.trace_state.to_header() or None,
    )


def active_ray_id() -> str | None:
    """The ray ID in the current context's baggage, when core would accept it."""
    value = baggage.get_baggage(RAY_BAGGAGE_KEY)
    return value if isinstance(value, str) and _RAY_ID.fullmatch(value) else None


def traceparent(span: SpanContext) -> str:
    trace_id, span_id, flags, _ = span
    return f"00-{trace_id}-{span_id}-{flags:02x}"


def activate(span: SpanContext | None) -> None:
    """Makes `span` the active span of the running task, so spans the application starts in it,
    and in the tasks it starts, nest under it. Nothing changes for None or an invalid span."""
    if span is None:
        return
    trace_id, span_id, flags, tracestate = span
    parent = trace.SpanContext(
        int(trace_id, 16),
        int(span_id, 16),
        is_remote=False,
        trace_flags=trace.TraceFlags(flags),
        trace_state=None if tracestate is None else trace.TraceState.from_header([tracestate]),
    )
    if parent.is_valid:
        context.attach(trace.set_span_in_context(trace.NonRecordingSpan(parent)))

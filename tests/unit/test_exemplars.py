from __future__ import annotations

from opentelemetry.sdk.trace import TracerProvider
from prometheus_client import CollectorRegistry, Histogram

from txguard.common.metrics import observe_with_trace


def test_observe_with_trace_without_span() -> None:
    registry = CollectorRegistry()
    hist = Histogram(
        "txg_test_latency_seconds",
        "test",
        ["decision"],
        registry=registry,
        buckets=(0.1, 1.0),
    )
    observe_with_trace(hist, 0.05, decision="approve")
    samples = list(registry.collect())
    assert samples


def test_observe_with_trace_attaches_trace_id_of_recording_span() -> None:
    registry = CollectorRegistry()
    hist = Histogram("txg_test_exemplar_seconds", "test", registry=registry, buckets=(0.1, 1.0))
    tracer = TracerProvider().get_tracer("test")
    with tracer.start_as_current_span("op") as span:
        observe_with_trace(hist, 0.05)
        trace_id = format(span.get_span_context().trace_id, "032x")

    exemplars = [
        s.exemplar for m in registry.collect() for s in m.samples if s.exemplar is not None
    ]
    assert [e.labels for e in exemplars] == [{"trace_id": trace_id}]

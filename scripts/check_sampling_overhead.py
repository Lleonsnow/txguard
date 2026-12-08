from __future__ import annotations

import time

from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanExportResult
from opentelemetry.sdk.trace.sampling import ParentBasedTraceIdRatio


class _CountingExporter(SpanExporter):
    def __init__(self) -> None:
        self.count = 0

    def export(self, spans: list[object]) -> SpanExportResult:  # type: ignore[override]
        self.count += len(spans)
        return SpanExportResult.SUCCESS

    def shutdown(self) -> None:
        return None


def _bench(ratio: float, n: int = 20_000) -> tuple[float, int]:
    exporter = _CountingExporter()
    provider = TracerProvider(
        resource=Resource.create({"service.name": "sampling-bench"}),
        sampler=ParentBasedTraceIdRatio(ratio),
    )
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer("bench")
    started = time.perf_counter()
    for i in range(n):
        with tracer.start_as_current_span("op") as span:
            span.set_attribute("i", i)
    elapsed = time.perf_counter() - started
    provider.force_flush()
    provider.shutdown()
    return elapsed, exporter.count


def main() -> None:
    n = 20_000
    t_full, exported_full = _bench(1.0, n)
    t_low, exported_low = _bench(0.01, n)
    print(f"spans={n}")
    print(f"ratio=1.00 elapsed_s={t_full:.4f} exported={exported_full}")
    print(f"ratio=0.01 elapsed_s={t_low:.4f} exported={exported_low}")
    if exported_full > 0:
        print(f"export_ratio={exported_low / exported_full:.4f}")
    print("set TXG_TRACE_SAMPLE_RATIO in compose/.env to control pipeline sampling")


if __name__ == "__main__":
    main()

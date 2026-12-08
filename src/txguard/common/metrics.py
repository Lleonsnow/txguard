from __future__ import annotations

from opentelemetry import trace
from prometheus_client import Counter, Gauge, Histogram


def observe_with_trace(
    histogram: Histogram,
    value: float,
    **labels: str,
) -> None:
    span = trace.get_current_span()
    ctx = span.get_span_context()
    metric = histogram.labels(**labels) if labels else histogram
    if ctx.is_valid and span.is_recording():
        metric.observe(value, exemplar={"trace_id": format(ctx.trace_id, "032x")})
    else:
        metric.observe(value)


TXG_EVENTS_CONSUMED_TOTAL = Counter(
    "txg_events_consumed_total",
    "Events consumed",
    ["service", "topic", "outcome"],
)

TXG_EVENTS_PRODUCED_TOTAL = Counter(
    "txg_events_produced_total",
    "Events produced",
    ["service", "topic"],
)

TXG_EVENT_PROCESSING_SECONDS = Histogram(
    "txg_event_processing_seconds",
    "Event processing latency",
    ["service", "topic"],
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

TXG_INFLIGHT_TASKS = Gauge(
    "txg_inflight_tasks",
    "In-flight consumer tasks",
    ["service"],
)

TXG_REBALANCES_TOTAL = Counter(
    "txg_rebalances_total",
    "Kafka consumer rebalances",
    ["service", "group"],
)

TXG_OUTBOX_PENDING = Gauge(
    "txg_outbox_pending",
    "Unpublished outbox rows",
)

TXG_SCORING_BATCH_SIZE = Histogram(
    "txg_scoring_batch_size",
    "Scoring batch size",
    buckets=(1, 2, 4, 8, 16, 32, 64, 128, 256, 512),
)

TXG_SCORING_BATCH_SECONDS = Histogram(
    "txg_scoring_batch_seconds",
    "Scoring batch latency",
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)

TXG_PROCESS_POOL_INFLIGHT = Gauge(
    "txg_process_pool_inflight",
    "In-flight process pool scoring batches",
)

TXG_E2E_LATENCY_SECONDS = Histogram(
    "txg_e2e_latency_seconds",
    "End-to-end latency from created_at to decision",
    ["decision"],
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0),
)

TXG_DECISIONS_TOTAL = Counter(
    "txg_decisions_total",
    "Decisions made",
    ["decision"],
)

TXG_LOADGEN_TARGET_RPS = Gauge(
    "txg_loadgen_target_rps",
    "Loadgen target RPS per process",
    ["mode", "process"],
    multiprocess_mode="mostrecent",
)

TXG_LOADGEN_SENT_TOTAL = Counter(
    "txg_loadgen_sent_total",
    "Transactions sent by loadgen",
    ["mode", "process"],
)

TXG_WS_DROPPED_TOTAL = Counter(
    "txg_ws_dropped_total",
    "WebSocket messages dropped for slow clients",
    ["instance"],
)

TXG_WS_CONNECTIONS = Gauge(
    "txg_ws_connections",
    "Active WebSocket connections",
    ["instance"],
    multiprocess_mode="livesum",
)

TXG_RECONCILIATION_MISMATCHES = Gauge(
    "txg_reconciliation_mismatches",
    "Open reconciliation mismatches",
    ["kind"],
)

TXG_RECONCILIATION_RUNS_TOTAL = Counter(
    "txg_reconciliation_runs_total",
    "Reconciliation runs completed",
)

TXG_PSP_REQUESTS_TOTAL = Counter(
    "txg_psp_requests_total",
    "PSP HTTP requests",
    ["op", "outcome"],
)

TXG_WEBHOOKS_TOTAL = Counter(
    "txg_webhooks_total",
    "PSP webhooks received",
    ["outcome"],
)

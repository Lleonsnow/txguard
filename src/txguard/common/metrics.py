from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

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

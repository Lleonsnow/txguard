from __future__ import annotations

import logging
import sys
from collections.abc import MutableMapping
from typing import Any

import structlog
from opentelemetry import logs, trace
from opentelemetry.exporter.otlp.proto.grpc.log_exporter import OTLPLogExporter
from opentelemetry.logs import SeverityNumber
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.resources import Resource
from structlog.types import Processor

_otel_ready = False
_logger_provider: LoggerProvider | None = None


def _add_trace_context(
    logger: Any,
    method_name: str,
    event_dict: MutableMapping[str, Any],
) -> MutableMapping[str, Any]:
    _ = logger, method_name
    span = trace.get_current_span()
    ctx = span.get_span_context()
    if ctx.is_valid:
        event_dict["trace_id"] = format(ctx.trace_id, "032x")
        event_dict["span_id"] = format(ctx.span_id, "016x")
    return event_dict


def _otel_attributes(event_dict: MutableMapping[str, Any]) -> dict[str, str | int | float | bool]:
    attrs: dict[str, str | int | float | bool] = {}
    for key, value in event_dict.items():
        if key == "event":
            continue
        if isinstance(value, (str, int, float, bool)):
            attrs[key] = value
        else:
            attrs[key] = str(value)
    return attrs


def _emit_otel_log(
    logger: Any,
    method_name: str,
    event_dict: MutableMapping[str, Any],
) -> MutableMapping[str, Any]:
    _ = logger
    if not _otel_ready:
        return event_dict
    severity = {
        "debug": SeverityNumber.DEBUG,
        "info": SeverityNumber.INFO,
        "warning": SeverityNumber.WARN,
        "warn": SeverityNumber.WARN,
        "error": SeverityNumber.ERROR,
        "critical": SeverityNumber.FATAL,
        "exception": SeverityNumber.ERROR,
    }.get(method_name, SeverityNumber.INFO)
    body = str(event_dict.get("event", method_name))
    logs.get_logger("txguard").emit(
        severity_number=severity,
        body=body,
        attributes=_otel_attributes(event_dict),
    )
    return event_dict


def setup_logging(
    service_name: str,
    log_level: str = "INFO",
    otel_endpoint: str | None = None,
) -> None:
    global _otel_ready, _logger_provider
    level = getattr(logging, log_level.upper(), logging.INFO)

    if otel_endpoint is not None:
        endpoint = otel_endpoint if "://" in otel_endpoint else f"http://{otel_endpoint}"
        resource = Resource.create({"service.name": service_name})
        logger_provider = LoggerProvider(resource=resource)
        logger_provider.add_log_record_processor(
            BatchLogRecordProcessor(OTLPLogExporter(endpoint=endpoint, insecure=True))
        )
        logs.set_logger_provider(logger_provider)
        _logger_provider = logger_provider
        _otel_ready = True

    shared_processors: list[Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        _add_trace_context,
        _emit_otel_log,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]

    structlog.configure(
        processors=[
            *shared_processors,
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(level),
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared_processors,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            structlog.processors.JSONRenderer(),
        ],
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level)

    for name in ("aiokafka", "uvicorn", "uvicorn.error", "sqlalchemy.engine"):
        logging.getLogger(name).handlers.clear()
        logging.getLogger(name).propagate = True
    for name in ("uvicorn.access", "httpx", "httpcore"):
        logging.getLogger(name).handlers.clear()
        logging.getLogger(name).propagate = True
        logging.getLogger(name).setLevel(logging.WARNING)

    structlog.contextvars.clear_contextvars()
    structlog.contextvars.bind_contextvars(service=service_name)


def shutdown_logging() -> None:
    global _otel_ready, _logger_provider
    if _logger_provider is not None:
        _logger_provider.shutdown()
        _logger_provider = None
    _otel_ready = False


def get_logger(name: str | None = None) -> Any:
    return structlog.get_logger(name)

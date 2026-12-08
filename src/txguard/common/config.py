import os
from decimal import Decimal
from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="TXG_", env_file=".env", extra="ignore")

    service_name: str = "txguard"
    kafka_bootstrap: str = "kafka:9092"
    redis_url: str = "redis://redis:6379/0"
    redis_max_connections: int = 64
    redis_socket_timeout: float = 5.0
    redis_socket_connect_timeout: float = 5.0
    redis_health_check_interval: int = 30
    postgres_dsn: str = "postgresql+asyncpg://txguard:txguard@postgres:5432/txguard"
    db_pool_size: int = 5
    db_max_overflow: int = 15
    otel_endpoint: str = "otel-collector:4317"
    trace_sample_ratio: float = 1.0
    metrics_port: int = 9100
    log_level: str = "INFO"
    max_inflight: int = 1024
    outbox_batch_size: int = 100
    outbox_poll_interval_ms: int = 200
    idempotency_ttl_seconds: int = 900
    consumer_shutdown_timeout_s: float = 25.0
    scoring_batch_size: int = 256
    scoring_batch_ms: int = 20
    scoring_processes: int = Field(default_factory=lambda: os.cpu_count() or 2)
    models_dir: str = "models"
    model_path: str = "models/model-latest.joblib"
    loadgen_processes: int = Field(default_factory=lambda: min(4, os.cpu_count() or 2))
    loadgen_rps: float = 100.0
    loadgen_fraud_rate: float = 0.05
    loadgen_mode: str = "kafka"
    loadgen_accounts: int = 100_000
    loadgen_concurrency: int = 256
    loadgen_ingest_url: str = "http://ingest-api:8000"
    loadgen_http_port: int = 8002
    ws_heartbeat_seconds: float = 15.0
    dashboard_dir: str = "dashboard"
    psp_enabled: bool = True
    psp_base_url: str = "http://psp-emulator:8003"
    psp_webhook_url: str = "http://ingest-api:8000/webhooks/psp"
    psp_webhook_secret: str = "txguard-psp-secret"
    psp_fail_5xx_rate: float = 0.0
    psp_timeout_rate: float = 0.0
    psp_delay_ms: int = 0
    psp_webhook_dup_rate: float = 0.0
    psp_webhook_reorder_delay_ms: int = 0
    psp_webhook_loss_rate: float = 0.0
    psp_decline_rate: float = 0.0
    psp_http_timeout_s: float = 1.0
    limit_per_tx: Decimal = Decimal("1000000")
    limit_daily: Decimal = Decimal("10000000")
    reconcile_interval_seconds: int = 60
    reconcile_grace_seconds: int = 30
    reconcile_lookback_seconds: int = 300
    reconcile_stuck_seconds: int = 300
    reconcile_http_timeout_s: float = 30.0


@lru_cache
def get_settings() -> Settings:
    return Settings()

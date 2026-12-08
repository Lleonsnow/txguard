from __future__ import annotations

import asyncio
import contextlib
import json
import os
import socket
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, Response
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis

from txguard.common.config import Settings, get_settings
from txguard.common.logging import get_logger, setup_logging, shutdown_logging
from txguard.common.metrics import TXG_WS_CONNECTIONS, TXG_WS_DROPPED_TOTAL
from txguard.common.redis import close_redis, get_redis, init_redis
from txguard.common.telemetry import setup_telemetry, shutdown_telemetry
from txguard.services.decision_service.stats import STATS_CHANNEL

log = get_logger(__name__)

ALERT_CHANNELS = ("alerts.decline", "alerts.review", STATS_CHANNEL)
CLIENT_QUEUE_SIZE = 256


class Hub:
    def __init__(self, instance: str, max_queued: int = CLIENT_QUEUE_SIZE) -> None:
        self.instance = instance
        self.max_queued = max_queued
        self.clients: dict[object, asyncio.Queue[str]] = {}
        self._lock = asyncio.Lock()
        self._pump_tasks: dict[object, asyncio.Task[None]] = {}

    def add(self, client: object) -> asyncio.Queue[str]:
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=self.max_queued)
        self.clients[client] = queue
        TXG_WS_CONNECTIONS.labels(instance=self.instance).set(len(self.clients))
        return queue

    async def add_ws(self, ws: WebSocket) -> None:
        queue = self.add(ws)
        self._pump_tasks[ws] = asyncio.create_task(self._pump(ws, queue))

    async def remove(self, client: object) -> None:
        async with self._lock:
            self.clients.pop(client, None)
            task = self._pump_tasks.pop(client, None)
            TXG_WS_CONNECTIONS.labels(instance=self.instance).set(len(self.clients))
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    def broadcast(self, message: str) -> None:
        for queue in list(self.clients.values()):
            try:
                queue.put_nowait(message)
            except asyncio.QueueFull:
                TXG_WS_DROPPED_TOTAL.labels(instance=self.instance).inc()

    async def _pump(self, ws: WebSocket, queue: asyncio.Queue[str]) -> None:
        try:
            while True:
                message = await queue.get()
                await ws.send_text(message)
        except Exception:
            # remove() awaits this task, so detach here; the endpoint's finally does the rest
            self.clients.pop(ws, None)
            self._pump_tasks.pop(ws, None)
            TXG_WS_CONNECTIONS.labels(instance=self.instance).set(len(self.clients))


_hub: Hub | None = None
_pubsub_task: asyncio.Task[None] | None = None
_heartbeat_task: asyncio.Task[None] | None = None
_stop: asyncio.Event | None = None


async def pubsub_loop(hub: Hub, stop: asyncio.Event, redis: Redis) -> None:
    backoff = 0.5
    while not stop.is_set():
        pubsub = redis.pubsub()
        try:
            await pubsub.subscribe(*ALERT_CHANNELS)
            log.info("ws_pubsub_subscribed", channels=list(ALERT_CHANNELS))
            backoff = 0.5
            while not stop.is_set():
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg is None:
                    await asyncio.sleep(0.01)
                    continue
                channel = msg.get("channel")
                data = msg.get("data")
                if not channel or not isinstance(data, str):
                    continue
                hub.broadcast(f'{{"channel": {json.dumps(channel)}, "data": {data}}}')
        except Exception as exc:
            log.warning("ws_pubsub_error", error=repr(exc), backoff_s=backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 8.0)
        finally:
            with contextlib.suppress(Exception):
                await pubsub.unsubscribe(*ALERT_CHANNELS)
                await pubsub.aclose()


async def _heartbeat_loop(hub: Hub, stop: asyncio.Event, interval: float) -> None:
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval)
            break
        except TimeoutError:
            hub.broadcast('{"type": "heartbeat"}')


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    global _hub, _pubsub_task, _heartbeat_task, _stop
    settings = get_settings()
    setup_logging(settings.service_name, settings.log_level, settings.otel_endpoint)
    setup_telemetry(settings.service_name, settings.otel_endpoint, settings.trace_sample_ratio)
    await init_redis(settings)
    instance = os.environ.get("HOSTNAME") or socket.gethostname()
    _hub = Hub(instance=instance)
    _stop = asyncio.Event()
    _pubsub_task = asyncio.create_task(pubsub_loop(_hub, _stop, get_redis()))
    _heartbeat_task = asyncio.create_task(
        _heartbeat_loop(_hub, _stop, settings.ws_heartbeat_seconds)
    )
    log.info("ws_gateway_started", instance=instance)
    try:
        yield
    finally:
        _stop.set()
        for task in (_pubsub_task, _heartbeat_task):
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        await close_redis()
        shutdown_telemetry()
        shutdown_logging()


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    app = FastAPI(title="txguard-ws-gateway", lifespan=lifespan)
    dashboard = Path(settings.dashboard_dir)
    if dashboard.is_dir():
        app.mount("/static", StaticFiles(directory=str(dashboard)), name="static")

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/")
    async def index() -> FileResponse:
        index_path = Path(settings.dashboard_dir) / "index.html"
        return FileResponse(index_path)

    @app.websocket("/ws")
    async def websocket_endpoint(ws: WebSocket) -> None:
        assert _hub is not None
        await ws.accept()
        await _hub.add_ws(ws)
        try:
            while True:
                await ws.receive_text()
        except WebSocketDisconnect:
            pass
        finally:
            await _hub.remove(ws)

    return app


def main() -> None:
    import uvicorn

    settings = Settings()
    uvicorn.run(
        create_app(settings),
        host="0.0.0.0",
        port=settings.metrics_port if settings.metrics_port else 8001,
        log_config=None,
    )

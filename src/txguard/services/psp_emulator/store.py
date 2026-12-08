from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import random
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

import httpx
from redis.asyncio import Redis

from txguard.common.ids import new_uuid7
from txguard.common.logging import get_logger

log = get_logger(__name__)

_CHARGE_TTL_S = 60 * 60 * 24


def _same_request(stored: dict[str, Any], body: dict[str, Any]) -> bool:
    if stored.keys() != body.keys():
        return False
    return all(
        Decimal(str(stored[k])) == Decimal(str(body[k])) if k == "amount" else stored[k] == body[k]
        for k in body
    )


_CREATE_LUA = """
if not redis.call('SET', KEYS[1], ARGV[1], 'NX', 'EX', ARGV[2]) then
  return 0
end
redis.call('SET', KEYS[2], ARGV[1], 'EX', ARGV[2])
redis.call('SET', KEYS[3], ARGV[1], 'EX', ARGV[2])
if ARGV[4] == '1' then
  redis.call('ZADD', KEYS[4], ARGV[3], ARGV[1])
end
return 1
"""
_SETTLE_KEY = "psp:settlements"
_REFUND_SETTLE_KEY = "psp:refund_settlements"


@dataclass
class PspConfig:
    fail_5xx_rate: float = 0.0
    timeout_rate: float = 0.0
    delay_ms: int = 0
    webhook_dup_rate: float = 0.0
    webhook_reorder_delay_ms: int = 0
    webhook_loss_rate: float = 0.0
    decline_rate: float = 0.0
    webhook_url: str = ""
    webhook_secret: str = ""


@dataclass
class ChargeRecord:
    charge_id: str
    transaction_id: UUID
    account_id: str
    amount: Decimal
    status: str
    provider_event_id: str
    created_at: datetime
    request_body: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "charge_id": self.charge_id,
            "transaction_id": str(self.transaction_id),
            "account_id": self.account_id,
            "amount": str(self.amount),
            "status": self.status,
            "provider_event_id": self.provider_event_id,
            "created_at": self.created_at.isoformat(),
            "request_body": self.request_body,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ChargeRecord:
        return cls(
            charge_id=str(data["charge_id"]),
            transaction_id=UUID(str(data["transaction_id"])),
            account_id=str(data["account_id"]),
            amount=Decimal(str(data["amount"])),
            status=str(data["status"]),
            provider_event_id=str(data["provider_event_id"]),
            created_at=datetime.fromisoformat(str(data["created_at"])),
            request_body=dict(data["request_body"]),
        )


@dataclass
class RefundRecord:
    refund_id: str
    provider_refund_id: str
    transaction_id: UUID
    account_id: str
    amount: Decimal
    status: str
    provider_event_id: str
    created_at: datetime
    request_body: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "refund_id": self.refund_id,
            "provider_refund_id": self.provider_refund_id,
            "transaction_id": str(self.transaction_id),
            "account_id": self.account_id,
            "amount": str(self.amount),
            "status": self.status,
            "provider_event_id": self.provider_event_id,
            "created_at": self.created_at.isoformat(),
            "request_body": self.request_body,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RefundRecord:
        return cls(
            refund_id=str(data["refund_id"]),
            provider_refund_id=str(data["provider_refund_id"]),
            transaction_id=UUID(str(data["transaction_id"])),
            account_id=str(data["account_id"]),
            amount=Decimal(str(data["amount"])),
            status=str(data["status"]),
            provider_event_id=str(data["provider_event_id"]),
            created_at=datetime.fromisoformat(str(data["created_at"])),
            request_body=dict(data["request_body"]),
        )


@dataclass
class PspStore:
    config: PspConfig
    redis: Redis
    webhook_queue: asyncio.Queue[dict[str, Any]] = field(
        default_factory=lambda: asyncio.Queue(maxsize=50000)
    )
    webhook_workers: list[asyncio.Task[None]] = field(default_factory=list)
    _delayed_tasks: set[asyncio.Task[None]] = field(default_factory=set)
    http: httpx.AsyncClient = field(
        default_factory=lambda: httpx.AsyncClient(
            timeout=5.0,
            limits=httpx.Limits(max_connections=256, max_keepalive_connections=0),
        )
    )

    def start_webhook_workers(self, n: int = 4) -> None:
        for _ in range(n):
            self.webhook_workers.append(asyncio.create_task(self._webhook_worker()))

    async def stop_webhook_workers(self) -> None:
        for task in list(self._delayed_tasks):
            task.cancel()
        if self._delayed_tasks:
            await asyncio.gather(*self._delayed_tasks, return_exceptions=True)
        self._delayed_tasks.clear()
        for task in self.webhook_workers:
            task.cancel()
        if self.webhook_workers:
            await asyncio.gather(*self.webhook_workers, return_exceptions=True)
        self.webhook_workers.clear()

    async def create_charge(
        self,
        *,
        idempotency_key: str,
        transaction_id: UUID,
        account_id: str,
        amount: Decimal,
        body: dict[str, Any],
    ) -> tuple[ChargeRecord, bool]:
        key = f"psp:idem:charge:{idempotency_key}"
        existing_raw = await self.redis.get(key)
        if existing_raw is not None:
            existing = ChargeRecord.from_dict(json.loads(existing_raw))
            if not _same_request(existing.request_body, body):
                raise ValueError("idempotency_key_conflict")
            return existing, False

        charge_id = f"ch_{new_uuid7()}"
        declined = random.random() < self.config.decline_rate
        status = "failed" if declined else "succeeded"
        event_id = f"evt_charge_{transaction_id}"
        record = ChargeRecord(
            charge_id=charge_id,
            transaction_id=transaction_id,
            account_id=account_id,
            amount=amount,
            status=status,
            provider_event_id=event_id,
            created_at=datetime.now(UTC),
            request_body=body,
        )
        payload = json.dumps(record.to_dict(), separators=(",", ":"))
        created = await self.redis.eval(
            _CREATE_LUA,
            4,
            key,
            f"psp:charge:{charge_id}",
            f"psp:tx:{transaction_id}",
            _SETTLE_KEY,
            payload,
            _CHARGE_TTL_S,
            record.created_at.timestamp(),
            "1" if status == "succeeded" else "0",
        )
        if not created:
            existing_raw = await self.redis.get(key)
            assert existing_raw is not None
            existing = ChargeRecord.from_dict(json.loads(existing_raw))
            if not _same_request(existing.request_body, body):
                raise ValueError("idempotency_key_conflict")
            return existing, False
        return record, True

    async def create_refund(
        self,
        *,
        idempotency_key: str,
        transaction_id: UUID,
        account_id: str,
        refund_id: UUID,
        amount: Decimal,
        body: dict[str, Any],
    ) -> tuple[RefundRecord, bool]:
        key = f"psp:idem:refund:{idempotency_key}"
        existing_raw = await self.redis.get(key)
        if existing_raw is not None:
            existing = RefundRecord.from_dict(json.loads(existing_raw))
            if not _same_request(existing.request_body, body):
                raise ValueError("idempotency_key_conflict")
            return existing, False

        provider_refund_id = f"rf_{new_uuid7()}"
        event_id = f"evt_refund_{refund_id}"
        record = RefundRecord(
            refund_id=str(refund_id),
            provider_refund_id=provider_refund_id,
            transaction_id=transaction_id,
            account_id=account_id,
            amount=amount,
            status="succeeded",
            provider_event_id=event_id,
            created_at=datetime.now(UTC),
            request_body=body,
        )
        payload = json.dumps(record.to_dict(), separators=(",", ":"))
        created = await self.redis.eval(
            _CREATE_LUA,
            4,
            key,
            f"psp:refund:{refund_id}",
            f"psp:refund_provider:{provider_refund_id}",
            _REFUND_SETTLE_KEY,
            payload,
            _CHARGE_TTL_S,
            record.created_at.timestamp(),
            "1",
        )
        if not created:
            existing_raw = await self.redis.get(key)
            assert existing_raw is not None
            existing = RefundRecord.from_dict(json.loads(existing_raw))
            if not _same_request(existing.request_body, body):
                raise ValueError("idempotency_key_conflict")
            return existing, False
        return record, True

    async def get_charge(self, charge_id: str) -> ChargeRecord | None:
        raw = await self.redis.get(f"psp:charge:{charge_id}")
        if raw is None:
            raw = await self.redis.get(f"psp:tx:{charge_id}")
        if raw is None:
            return None
        return ChargeRecord.from_dict(json.loads(raw))

    async def get_refund(self, refund_id: str) -> RefundRecord | None:
        raw = await self.redis.get(f"psp:refund:{refund_id}")
        if raw is None:
            raw = await self.redis.get(f"psp:refund_provider:{refund_id}")
        if raw is None:
            return None
        return RefundRecord.from_dict(json.loads(raw))

    async def settlements_since(self, since: datetime) -> list[dict[str, Any]]:
        score = since.timestamp()
        charges = await self.redis.zrangebyscore(_SETTLE_KEY, min=score, max="+inf")
        refunds = await self.redis.zrangebyscore(_REFUND_SETTLE_KEY, min=score, max="+inf")
        rows: list[dict[str, Any]] = []
        for raw in charges:
            charge = ChargeRecord.from_dict(json.loads(str(raw)))
            rows.append(
                {
                    "kind": "charge",
                    "transaction_id": str(charge.transaction_id),
                    "account_id": charge.account_id,
                    "amount": str(charge.amount),
                    "provider_charge_id": charge.charge_id,
                    "provider_event_id": charge.provider_event_id,
                    "occurred_at": charge.created_at.isoformat(),
                }
            )
        for raw in refunds:
            refund = RefundRecord.from_dict(json.loads(str(raw)))
            rows.append(
                {
                    "kind": "refund",
                    "transaction_id": str(refund.transaction_id),
                    "account_id": refund.account_id,
                    "amount": str(refund.amount),
                    "refund_id": refund.refund_id,
                    "provider_refund_id": refund.provider_refund_id,
                    "provider_event_id": refund.provider_event_id,
                    "occurred_at": refund.created_at.isoformat(),
                }
            )
        return rows

    def sign(self, body: bytes, ts: int | None = None) -> str:
        t = int(time.time()) if ts is None else ts
        mac = hmac.new(
            self.config.webhook_secret.encode(),
            f"{t}.".encode() + body,
            hashlib.sha256,
        ).hexdigest()
        return f"t={t},v1={mac}"

    def _enqueue_webhook(self, event_type: str, payload: dict[str, Any]) -> None:
        item = {"event_type": event_type, **payload}
        try:
            self.webhook_queue.put_nowait(item)
        except asyncio.QueueFull:
            log.info("psp_webhook_shed", event_type=event_type)

    def _schedule_after(self, delay: float, event_type: str, payload: dict[str, Any]) -> None:
        if delay <= 0:
            self._enqueue_webhook(event_type, payload)
            return

        async def _deferred() -> None:
            try:
                await asyncio.sleep(delay)
                self._enqueue_webhook(event_type, payload)
            except asyncio.CancelledError:
                return

        task = asyncio.create_task(_deferred())
        self._delayed_tasks.add(task)
        task.add_done_callback(self._delayed_tasks.discard)

    async def schedule_webhook(self, event_type: str, payload: dict[str, Any]) -> None:
        if not self.config.webhook_url:
            return
        if random.random() < self.config.webhook_loss_rate:
            log.info("psp_webhook_lost", event_type=event_type)
            return
        delay = self.config.delay_ms / 1000.0
        if self.config.webhook_reorder_delay_ms > 0 and random.random() < 0.5:
            delay += self.config.webhook_reorder_delay_ms / 1000.0
        self._schedule_after(delay, event_type, payload)
        if random.random() < self.config.webhook_dup_rate:
            self._schedule_after(delay + 0.05 + random.random() * 0.2, event_type, payload)

    async def _webhook_worker(self) -> None:
        batch_url = self.config.webhook_url.rstrip("/") + ":batch"
        while True:
            item = await self.webhook_queue.get()
            batch = [item]
            self.webhook_queue.task_done()
            await asyncio.sleep(0.002)
            try:
                while len(batch) < 100:
                    batch.append(self.webhook_queue.get_nowait())
                    self.webhook_queue.task_done()
            except asyncio.QueueEmpty:
                pass
            body = json.dumps({"items": batch}, default=str).encode()
            headers = {
                "Content-Type": "application/json",
                "X-PSP-Signature": self.sign(body),
            }
            try:
                resp = await self.http.post(batch_url, content=body, headers=headers)
                log.debug("psp_webhook_batch_sent", status=resp.status_code, n=len(batch))
            except Exception as exc:
                log.warning("psp_webhook_failed", error=repr(exc))

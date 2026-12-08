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

from txguard.common.ids import new_uuid7
from txguard.common.logging import get_logger

log = get_logger(__name__)


@dataclass
class PspConfig:
    fail_5xx_rate: float = 0.0
    timeout_rate: float = 0.0
    delay_ms: int = 0
    webhook_dup_rate: float = 0.0
    webhook_reorder_delay_ms: int = 0
    webhook_loss_rate: float = 0.0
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


@dataclass
class PspStore:
    config: PspConfig
    charges_by_key: dict[str, ChargeRecord] = field(default_factory=dict)
    charges_by_id: dict[str, ChargeRecord] = field(default_factory=dict)
    refunds_by_key: dict[str, RefundRecord] = field(default_factory=dict)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    http: httpx.AsyncClient = field(
        default_factory=lambda: httpx.AsyncClient(
            timeout=5.0, limits=httpx.Limits(max_connections=200)
        )
    )

    async def create_charge(
        self,
        *,
        idempotency_key: str,
        transaction_id: UUID,
        account_id: str,
        amount: Decimal,
        body: dict[str, Any],
    ) -> tuple[ChargeRecord, bool]:
        async with self.lock:
            existing = self.charges_by_key.get(idempotency_key)
            if existing is not None:
                if existing.request_body != body:
                    raise ValueError("idempotency_key_conflict")
                return existing, False
            charge_id = f"ch_{new_uuid7()}"
            event_id = f"evt_charge_{transaction_id}"
            record = ChargeRecord(
                charge_id=charge_id,
                transaction_id=transaction_id,
                account_id=account_id,
                amount=amount,
                status="succeeded",
                provider_event_id=event_id,
                created_at=datetime.now(UTC),
                request_body=body,
            )
            self.charges_by_key[idempotency_key] = record
            self.charges_by_id[charge_id] = record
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
        async with self.lock:
            existing = self.refunds_by_key.get(idempotency_key)
            if existing is not None:
                if existing.request_body != body:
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
            self.refunds_by_key[idempotency_key] = record
            return record, True

    def settlements_since(self, since: datetime) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for charge in self.charges_by_id.values():
            if charge.created_at >= since and charge.status == "succeeded":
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
        for refund in self.refunds_by_key.values():
            if refund.created_at >= since and refund.status == "succeeded":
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

    async def schedule_webhook(self, event_type: str, payload: dict[str, Any]) -> None:
        if not self.config.webhook_url:
            return
        if random.random() < self.config.webhook_loss_rate:
            log.info("psp_webhook_lost", event_type=event_type)
            return
        delay = self.config.delay_ms / 1000.0
        if self.config.webhook_reorder_delay_ms > 0 and random.random() < 0.5:
            delay += self.config.webhook_reorder_delay_ms / 1000.0
        asyncio.create_task(self._deliver(event_type, payload, delay))
        if random.random() < self.config.webhook_dup_rate:
            asyncio.create_task(
                self._deliver(event_type, payload, delay + 0.05 + random.random() * 0.2)
            )

    async def _deliver(self, event_type: str, payload: dict[str, Any], delay: float) -> None:
        if delay > 0:
            await asyncio.sleep(delay)
        body = json.dumps({"event_type": event_type, **payload}, default=str).encode()
        headers = {
            "Content-Type": "application/json",
            "X-PSP-Signature": self.sign(body),
        }
        try:
            resp = await self.http.post(self.config.webhook_url, content=body, headers=headers)
            log.debug("psp_webhook_sent", event_type=event_type, status=resp.status_code)
        except Exception as exc:
            log.warning("psp_webhook_failed", error=repr(exc))

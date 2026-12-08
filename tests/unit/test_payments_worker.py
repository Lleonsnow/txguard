from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pytest

from txguard.common.config import Settings
from txguard.common.errors import InfrastructureError, PermanentError
from txguard.common.ids import new_uuid7
from txguard.events.payments import RefundRequested
from txguard.services.payments_service import worker

Handler = Callable[[httpx.Request], httpx.Response]


@pytest.fixture
def psp(monkeypatch: pytest.MonkeyPatch) -> Iterator[Callable[[Handler], list[httpx.Request]]]:
    clients: list[httpx.AsyncClient] = []

    def install(handler: Handler) -> list[httpx.Request]:
        seen: list[httpx.Request] = []

        def record(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            return handler(request)

        client = httpx.AsyncClient(transport=httpx.MockTransport(record))
        clients.append(client)
        monkeypatch.setattr(worker, "_http", client)
        monkeypatch.setattr(worker, "_settings", Settings(psp_base_url="http://psp"))
        monkeypatch.setattr(worker, "_psp_sem", asyncio.Semaphore(1))
        return seen

    yield install
    for client in clients:
        asyncio.run(client.aclose())


def _status(code: int) -> Handler:
    return lambda _: httpx.Response(code, json={})


def _timeout(request: httpx.Request) -> httpx.Response:
    raise httpx.ReadTimeout("timeout", request=request)


def _refund_payload() -> RefundRequested:
    return RefundRequested(
        transaction_id=new_uuid7(),
        account_id="acc-u",
        refund_id=new_uuid7(),
        amount=Decimal("5.00"),
        idempotency_key="rk-1",
        occurred_at=datetime.now(UTC),
    )


@pytest.mark.parametrize(
    ("handler", "error"),
    [
        (_status(503), InfrastructureError),
        (_timeout, InfrastructureError),
        (_status(422), PermanentError),
    ],
)
@pytest.mark.asyncio
async def test_psp_error_mapping(
    psp: Callable[[Handler], list[httpx.Request]], handler: Handler, error: type[Exception]
) -> None:
    psp(handler)
    with pytest.raises(error):
        await worker._charge(new_uuid7(), "acc-u", Decimal("5.00"))
    with pytest.raises(error):
        await worker._refund(_refund_payload())


@pytest.mark.asyncio
async def test_psp_idempotency_keys(psp: Callable[[Handler], list[httpx.Request]]) -> None:
    seen = psp(_status(200))
    tx_id = new_uuid7()
    await worker._charge(tx_id, "acc-u", Decimal("5.00"))
    await worker._refund(_refund_payload())
    assert seen[0].url.path == "/charges"
    assert seen[0].headers["Idempotency-Key"] == str(tx_id)
    assert seen[1].url.path == "/refunds"
    assert seen[1].headers["Idempotency-Key"] == "rk-1"

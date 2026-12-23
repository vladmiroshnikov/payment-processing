import asyncio
from uuid import uuid4

import httpx
from sqlalchemy import func, select

from payments.api import app
from payments.db import Session
from payments.models import Outbox, Payment

HEADERS = {"X-API-Key": "development-only-key", "Idempotency-Key": "test-key"}
BODY = {
    "amount": "10.00",
    "currency": "RUB",
    "description": "test",
    "metadata": {"a": 1},
    "webhook_url": "https://example.com/hook",
}


async def test_concurrent_idempotent_creation():
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        responses = await asyncio.gather(
            *[client.post("/api/v1/payments", headers=HEADERS, json=BODY) for _ in range(12)]
        )
        assert {r.status_code for r in responses} == {202}
        assert len({r.json()["payment_id"] for r in responses}) == 1
        conflict = await client.post(
            "/api/v1/payments", headers=HEADERS, json={**BODY, "amount": "11"}
        )
        assert conflict.status_code == 409
        typed_conflict = await client.post(
            "/api/v1/payments", headers=HEADERS, json={**BODY, "metadata": {"a": True}}
        )
        assert typed_conflict.status_code == 409
        detail = await client.get(
            f"/api/v1/payments/{responses[0].json()['payment_id']}", headers=HEADERS
        )
        assert detail.status_code == 200
        assert detail.json()["metadata"] == {"a": 1}
        assert (await client.get(f"/api/v1/payments/{uuid4()}", headers=HEADERS)).status_code == 404
    async with Session() as session:
        assert await session.scalar(select(func.count()).select_from(Payment)) == 1
        assert await session.scalar(select(func.count()).select_from(Outbox)) == 1


async def test_authentication_and_validation():
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        assert (
            await client.post("/api/v1/payments", headers={"Idempotency-Key": "x"}, json=BODY)
        ).status_code == 401
        assert (
            await client.post("/api/v1/payments", headers=HEADERS, json={**BODY, "amount": "0.001"})
        ).status_code == 422
        assert (
            await client.post(
                "/api/v1/payments",
                headers=HEADERS,
                json={**BODY, "webhook_url": "http://user:pass@example.com/"},
            )
        ).status_code == 422


async def test_description_nul_rejected():
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/v1/payments", headers=HEADERS, json={**BODY, "description": "a\x00b"}
        )
        assert response.status_code == 422


async def test_amount_does_not_round_json_float():
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        body = {**BODY, "amount": 1234567890123456.78}
        assert (
            await client.post("/api/v1/payments", headers=HEADERS, json=body)
        ).status_code == 422
        body["amount"] = "1234567890123456.78"
        response = await client.post("/api/v1/payments", headers=HEADERS, json=body)
        assert response.status_code == 202
        payment = await client.get(
            f"/api/v1/payments/{response.json()['payment_id']}", headers=HEADERS
        )
        assert payment.json()["amount"] == "1234567890123456.78"


async def test_documentation_requires_api_key():
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        for path in ("/docs", "/redoc", "/openapi.json"):
            assert (await client.get(path)).status_code == 401
            assert (
                await client.get(path, headers={"X-API-Key": "development-only-key"})
            ).status_code == 200


async def test_nonfinite_metadata_rejected():
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        payload = b'{"amount":"1.00","currency":"USD","description":"x","metadata":{"x":NaN},"webhook_url":"https://example.com"}'
        response = await client.post(
            "/api/v1/payments",
            headers={**HEADERS, "Content-Type": "application/json"},
            content=payload,
        )
        assert response.status_code == 422

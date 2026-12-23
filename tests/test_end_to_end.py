import asyncio
from uuid import uuid4

import httpx
import pytest
from aio_pika.exceptions import DeliveryError
from aiohttp import web
from sqlalchemy import select

from payments.api import app
from payments.config import get_settings
from payments.db import Session
from payments.messaging import DLQ, NEW_QUEUE
from payments.models import Outbox, Payment
from payments.outbox import publish_one
from payments.worker import app as worker_app
from payments.worker import broker


async def test_real_broker_and_webhook(unused_tcp_port, monkeypatch):
    settings = get_settings()
    monkeypatch.setattr(settings, "webhook_allow_private", True)
    monkeypatch.setattr(settings, "retry_base_seconds", 0.05)
    received = []

    async def webhook(request):
        received.append(await request.json())
        return web.Response(status=500 if request.path == "/fail" else 204)

    server = web.Application()
    server.router.add_post("/{path}", webhook)
    runner = web.AppRunner(server)
    await runner.setup()
    port = unused_tcp_port
    await web.TCPSite(runner, "127.0.0.1", port).start()
    await worker_app.start()
    try:
        dlq = await broker.declare_queue(DLQ)
        await dlq.purge()
        with pytest.raises(DeliveryError):
            await broker.publish({"test": True}, routing_key="no.such.queue", mandatory=True)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            ids = []
            for path in ("success", "fail"):
                response = await client.post(
                    "/api/v1/payments",
                    headers={"X-API-Key": "development-only-key", "Idempotency-Key": str(uuid4())},
                    json={
                        "amount": "10.00",
                        "currency": "RUB",
                        "description": path,
                        "metadata": {},
                        "webhook_url": f"http://127.0.0.1:{port}/{path}",
                    },
                )
                assert response.status_code == 202
                ids.append(response.json()["payment_id"])
            for _ in range(150):
                await publish_one(broker)
                await asyncio.sleep(0.03)
                async with Session() as session:
                    events = (
                        (
                            await session.execute(
                                select(Outbox).where(
                                    Outbox.routing_key == "payments.dlq",
                                    Outbox.published_at.is_not(None),
                                )
                            )
                        )
                        .scalars()
                        .all()
                    )
                    payment = await session.get(Payment, ids[0])
                    if payment and payment.webhook_delivered and events:
                        break
            else:
                raise AssertionError("Webhook delivery or DLQ publication did not complete")
        delivery = await dlq.get(timeout=2)
        assert delivery is not None
        assert ids[1] in delivery.body.decode()
        await delivery.ack()
        for malformed in (b"{broken", b"[]"):
            await broker.publish(
                malformed, routing_key="payments.new", content_type="application/json", persist=True
            )
            for _ in range(100):
                poison = await dlq.get(fail=False, timeout=3)
                if poison:
                    break
                await asyncio.sleep(0.03)
            assert poison is not None
            assert poison.body == malformed
            await poison.ack()
        await dlq.delete(if_unused=False, if_empty=False)
        async with Session.begin() as session:
            session.add(Outbox(routing_key="payments.dlq", payload={"recreated": True}))
        assert await publish_one(broker)
        recreated = await dlq.get(fail=False, timeout=2)
        assert recreated is not None
        assert b"recreated" in recreated.body
        await recreated.ack()
        assert len([p for p in received if p["payment_id"] == ids[0]]) == 1
        failures = [p for p in received if p["payment_id"] == ids[1]]
        assert len(failures) == 3
        assert len({(p["event_id"], p["status"], p["processed_at"]) for p in failures}) == 1

        # A deleted work queue cancels the subscriber: keep new events in outbox.
        work_queue = await broker.declare_queue(NEW_QUEUE)
        await work_queue.delete(if_unused=False, if_empty=False)
        async with Session.begin() as session:
            session.add(Outbox(routing_key="payments.new", payload={"probe": True}))
        assert await publish_one(broker)
        async with Session() as session:
            probe = (
                await session.execute(
                    select(Outbox).where(Outbox.payload["probe"].as_boolean().is_(True))
                )
            ).scalar_one()
            assert probe.published_at is None
    finally:
        await worker_app.stop()
        await runner.cleanup()


async def test_processing_failure_sends_notification_through_broker(unused_tcp_port, monkeypatch):
    settings = get_settings()
    monkeypatch.setattr(settings, "webhook_allow_private", True)
    monkeypatch.setattr(settings, "retry_base_seconds", 0.02)
    received = []

    async def webhook(request):
        received.append(await request.json())
        return web.Response(status=204)

    def fail_gateway(*args):
        raise RuntimeError("gateway unavailable")

    monkeypatch.setattr("payments.processing.random.uniform", fail_gateway)
    server = web.Application()
    server.router.add_post("/hook", webhook)
    runner = web.AppRunner(server)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", unused_tcp_port).start()
    await worker_app.start()
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/api/v1/payments",
                headers={"X-API-Key": "development-only-key", "Idempotency-Key": str(uuid4())},
                json={
                    "amount": "10.00",
                    "currency": "RUB",
                    "description": "gateway failure",
                    "metadata": {},
                    "webhook_url": f"http://127.0.0.1:{unused_tcp_port}/hook",
                },
            )
            assert response.status_code == 202
            for _ in range(200):
                await publish_one(broker)
                if received:
                    break
                await asyncio.sleep(0.03)
            else:
                raise AssertionError("Failure notification was not delivered")
            assert len(received) == 1
            assert received[0]["status"] == "failed"
            assert received[0]["payment_id"] == response.json()["payment_id"]
    finally:
        await worker_app.stop()
        await runner.cleanup()

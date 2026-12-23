from decimal import Decimal
from uuid import uuid4

from sqlalchemy import select

from payments.db import Session
from payments.models import Outbox, Payment
from payments.processing import process_payment


async def create_payment():
    payment_id = uuid4()
    async with Session.begin() as session:
        session.add(
            Payment(
                id=payment_id,
                amount=Decimal("12.00"),
                currency="USD",
                description="x",
                metadata_json={},
                idempotency_key="process-test",
                webhook_url="https://example.com/hook",
            )
        )
    return payment_id


async def test_retries_preserve_result_and_dead_letter(monkeypatch):
    sent = []

    async def fail(url, payload):
        sent.append(payload)
        raise TimeoutError()

    monkeypatch.setattr("payments.processing.send_webhook", fail)
    payment_id = await create_payment()
    for attempt in (1, 1, 2, 2, 3, 3):
        await process_payment(payment_id, attempt)
    assert len(sent) == 3
    assert len({(p["event_id"], p["status"], p["processed_at"]) for p in sent}) == 1
    async with Session() as session:
        payment = await session.get(Payment, payment_id)
        events = (
            (await session.execute(select(Outbox).order_by(Outbox.available_at))).scalars().all()
        )
        assert payment.attempts_completed == 3
        assert not payment.webhook_delivered
        assert [e.routing_key for e in events].count("payments.dlq") == 1
        retries = sorted(
            (e for e in events if e.routing_key == "payments.new"), key=lambda e: e.available_at
        )
        assert [e.payload["attempt"] for e in retries] == [2, 3]
        assert (retries[1].available_at - retries[0].available_at).total_seconds() > 1


async def test_duplicate_after_success_does_not_send_again(monkeypatch):
    sent = []

    async def succeed(url, payload):
        sent.append(payload)

    monkeypatch.setattr("payments.processing.send_webhook", succeed)
    payment_id = await create_payment()
    await process_payment(payment_id, 1)
    await process_payment(payment_id, 1)
    assert len(sent) == 1


async def test_processing_failures_stop_after_three_attempts():
    from payments.processing import record_processing_failure

    payment_id = await create_payment()
    for attempt in (1, 1, 2, 3, 3):
        await record_processing_failure(payment_id, attempt)
    async with Session() as session:
        payment = await session.get(Payment, payment_id)
        events = (await session.execute(select(Outbox))).scalars().all()
        assert payment.status == "failed"
        assert payment.processed_at is not None
        assert payment.attempts_completed == 3
        assert sum(event.routing_key == "payments.dlq" for event in events) == 1


async def test_terminal_processing_failure_notifies_with_separate_retries(monkeypatch):
    from payments.processing import record_processing_failure

    sent = []

    async def succeed(url, payload):
        sent.append(payload)

    monkeypatch.setattr("payments.processing.send_webhook", succeed)
    payment_id = await create_payment()
    for attempt in (1, 2, 3, 3):
        await record_processing_failure(payment_id, attempt)
    await process_payment(payment_id, 1, notify_only=True)
    await process_payment(payment_id, 1, notify_only=True)
    assert len(sent) == 1
    assert sent[0]["status"] == "failed"
    async with Session() as session:
        payment = await session.get(Payment, payment_id)
        assert payment.attempts_completed == 3
        assert payment.notification_attempts == 1
        assert payment.webhook_delivered


async def test_many_concurrent_duplicates_do_not_exhaust_pool(monkeypatch):
    import asyncio

    received = []

    async def succeed(url, payload):
        received.append(payload)
        await asyncio.sleep(0.01)

    monkeypatch.setattr("payments.processing.send_webhook", succeed)
    payment_id = await create_payment()
    await asyncio.wait_for(
        asyncio.gather(*(process_payment(payment_id, 1) for _ in range(20))), timeout=10
    )
    assert len(received) == 1


async def test_cancellation_after_gateway_result_preserves_status_and_releases_lock(monkeypatch):
    import asyncio

    received = []

    async def interrupted(url, payload):
        received.append(payload)
        raise asyncio.CancelledError

    monkeypatch.setattr("payments.processing.send_webhook", interrupted)
    payment_id = await create_payment()
    try:
        await process_payment(payment_id, 1)
    except asyncio.CancelledError:
        pass
    else:
        raise AssertionError("Expected simulated cancellation")

    async def succeeds(url, payload):
        received.append(payload)

    monkeypatch.setattr("payments.processing.send_webhook", succeeds)
    await asyncio.wait_for(process_payment(payment_id, 1), timeout=5)
    assert len(received) == 2
    assert received[0] == received[1]

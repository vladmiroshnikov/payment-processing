import asyncio
import logging
import random
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import async_sessionmaker

from payments.config import get_settings
from payments.db import Session, engine
from payments.models import Outbox, Payment
from payments.webhook import send_webhook

log = logging.getLogger(__name__)
MAX_ATTEMPTS = 3


class InvalidPaymentEvent(Exception):
    pass


class PaymentNotFound(Exception):
    pass


async def process_payment(payment_id: UUID, attempt: int, notify_only: bool = False) -> None:
    # Session-level advisory lock serializes duplicates without holding a transaction over I/O.
    lock_key = int.from_bytes(payment_id.bytes[:8], "big", signed=True)
    async with engine.connect() as connection:
        try:
            await connection.execute(text("SELECT pg_advisory_lock(:key)"), {"key": lock_key})
            await connection.commit()
            await _process_locked(
                payment_id,
                attempt,
                notify_only,
                async_sessionmaker(connection, expire_on_commit=False),
            )
            await connection.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": lock_key})
            await connection.commit()
        except BaseException:
            # Discard the connection so a cancelled task cannot return a held lock to the pool.
            await connection.invalidate()
            raise


async def _process_locked(
    payment_id: UUID, attempt: int, notify_only: bool, session_factory
) -> None:
    # Read state and emulate outside an open database transaction.
    async with session_factory() as session:
        payment = await require_payment(session, payment_id)
        count = payment.notification_attempts if notify_only else payment.attempts_completed
        if payment.webhook_delivered or attempt <= count:
            return
        if attempt != count + 1:
            raise InvalidPaymentEvent("Out-of-order attempt")
        pending = payment.status == "pending"

    if pending and not notify_only:
        settings = get_settings()
        await asyncio.sleep(
            random.uniform(settings.gateway_min_seconds, settings.gateway_max_seconds)
        )
        async with session_factory.begin() as session:
            payment = await require_payment(session, payment_id, lock=True)
            if payment.status == "pending":
                payment.status = "succeeded" if random.random() < 0.9 else "failed"
                payment.processed_at = datetime.now(UTC)

    async with session_factory() as session:
        payment = await require_payment(session, payment_id)
        if payment.webhook_delivered:
            return
        if payment.processed_at is None:
            raise InvalidPaymentEvent("Payment has no processing result")
        payload = {
            "event_id": str(payment.id),
            "payment_id": str(payment.id),
            "status": payment.status,
            "processed_at": payment.processed_at.isoformat(),
        }
        url = payment.webhook_url
    try:
        await send_webhook(url, payload)
    except Exception as exc:
        log.warning(
            "Webhook attempt %s failed for payment %s (%s)", attempt, payment_id, type(exc).__name__
        )
        async with session_factory.begin() as session:
            payment = await require_payment(session, payment_id, lock=True)
            schedule_retry(session, payment, attempt, "webhook_delivery_failed", notify_only)
    else:
        async with session_factory.begin() as session:
            payment = await require_payment(session, payment_id, lock=True)
            if notify_only:
                payment.notification_attempts = attempt
            else:
                payment.attempts_completed = attempt
            payment.webhook_delivered = True


def schedule_retry(
    session, payment: Payment, attempt: int, reason: str, notify_only: bool = False
) -> None:
    if notify_only:
        payment.notification_attempts = attempt
    else:
        payment.attempts_completed = attempt
    if attempt < MAX_ATTEMPTS:
        delay = get_settings().retry_base_seconds * (2 ** (attempt - 1))
        payload = {"payment_id": str(payment.id), "attempt": attempt + 1}
        if notify_only:
            payload["notify_only"] = True
        session.add(
            Outbox(
                routing_key="payments.new",
                payload=payload,
                available_at=datetime.now(UTC) + timedelta(seconds=delay),
            )
        )
    else:
        if payment.status == "pending":
            payment.status = "failed"
            payment.processed_at = datetime.now(UTC)
        if reason == "processing_failed" and not notify_only:
            session.add(
                Outbox(
                    routing_key="payments.new",
                    payload={"payment_id": str(payment.id), "attempt": 1, "notify_only": True},
                )
            )
        session.add(
            Outbox(
                routing_key="payments.dlq",
                payload={"payment_id": str(payment.id), "attempt": attempt, "reason": reason},
            )
        )


async def record_processing_failure(
    payment_id: UUID, attempt: int, notify_only: bool = False
) -> None:
    async with Session.begin() as session:
        payment = (
            await session.execute(select(Payment).where(Payment.id == payment_id).with_for_update())
        ).scalar_one()
        count = payment.notification_attempts if notify_only else payment.attempts_completed
        if payment.webhook_delivered or attempt <= count:
            return
        if attempt != count + 1:
            raise InvalidPaymentEvent("Out-of-order attempt")
        schedule_retry(session, payment, attempt, "processing_failed", notify_only)


async def require_payment(session, payment_id: UUID, lock: bool = False) -> Payment:
    payment = await session.get(Payment, payment_id, with_for_update=lock)
    if payment is None:
        raise PaymentNotFound("Payment missing")
    return payment

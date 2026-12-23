import json
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from payments.db import Session
from payments.models import Outbox, Payment
from payments.schemas import CreatePayment


class IdempotencyConflict(Exception):
    pass


async def create_payment_record(body: CreatePayment, idempotency_key: str) -> Payment:
    payment_id = uuid4()
    values = dict(
        amount=body.amount,
        currency=body.currency,
        description=body.description,
        metadata_json=body.metadata,
        webhook_url=str(body.webhook_url),
    )
    async with Session.begin() as session:
        result = await session.execute(
            insert(Payment)
            .values(id=payment_id, idempotency_key=idempotency_key, **values)
            .on_conflict_do_nothing(index_elements=[Payment.idempotency_key])
            .returning(Payment.id)
        )
        inserted_id = result.scalar_one_or_none()
        if inserted_id is not None:
            session.add(
                Outbox(
                    routing_key="payments.new",
                    payload={"payment_id": str(payment_id), "attempt": 1},
                )
            )
            payment = await session.get(Payment, inserted_id)
        else:
            payment = (
                await session.execute(
                    select(Payment).where(Payment.idempotency_key == idempotency_key)
                )
            ).scalar_one()
            metadata_matches = json.dumps(payment.metadata_json, sort_keys=True) == json.dumps(
                values["metadata_json"], sort_keys=True
            )
            if not metadata_matches or any(
                getattr(payment, name) != value
                for name, value in values.items()
                if name != "metadata_json"
            ):
                raise IdempotencyConflict
        if payment is None:
            raise RuntimeError("Inserted payment missing")
        return payment


async def get_payment_record(payment_id):
    async with Session() as session:
        return await session.get(Payment, payment_id)

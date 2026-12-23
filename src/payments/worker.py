import asyncio
import logging
from typing import Annotated
from uuid import UUID

from faststream import FastStream
from faststream.exceptions import RejectMessage
from faststream.middlewares import AckPolicy
from faststream.rabbit import RabbitMessage
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy.exc import NoResultFound

from payments.config import get_settings
from payments.messaging import NEW_QUEUE, make_broker
from payments.processing import (
    InvalidPaymentEvent,
    PaymentNotFound,
    process_payment,
    record_processing_failure,
)


class PaymentEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")
    payment_id: UUID
    attempt: Annotated[int, Field(ge=1, le=3)]
    notify_only: bool = False


log = logging.getLogger(__name__)

broker = make_broker()
app = FastStream(broker)


async def raw_decoder(message: RabbitMessage) -> bytes:
    return message.body


@broker.subscriber(NEW_QUEUE, ack_policy=AckPolicy.NACK_ON_ERROR, decoder=raw_decoder)
async def handle_payment(raw: bytes) -> None:
    try:
        event = PaymentEvent.model_validate_json(raw)
    except ValidationError as exc:
        raise RejectMessage() from exc
    try:
        await process_payment(event.payment_id, event.attempt, event.notify_only)
    except (InvalidPaymentEvent, PaymentNotFound, NoResultFound) as exc:
        raise RejectMessage() from exc
    except Exception:
        log.exception("Processing failed for payment %s", event.payment_id)
        # If the database is unavailable this raises, so RabbitMQ retains the original.
        try:
            await record_processing_failure(event.payment_id, event.attempt, event.notify_only)
        except Exception:
            # Keep the delivery unacknowledged during backoff when persistence is unavailable.
            await asyncio.sleep(get_settings().infrastructure_retry_seconds)
            raise


if __name__ == "__main__":
    asyncio.run(app.run())

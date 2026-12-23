import asyncio
import logging
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select

from payments.config import get_settings
from payments.db import Session
from payments.messaging import DLQ, make_broker
from payments.models import Outbox

log = logging.getLogger(__name__)


async def publish_one(broker) -> bool:
    async with Session.begin() as session:
        event = (
            await session.execute(
                select(Outbox)
                .where(Outbox.published_at.is_(None), Outbox.available_at <= func.now())
                .order_by(Outbox.created_at, Outbox.id)
                .limit(1)
                .with_for_update(skip_locked=True)
            )
        ).scalar_one_or_none()
        if event is None:
            return False
        try:
            if event.routing_key == "payments.dlq":
                queue = await broker.declare_queue(DLQ)
                await queue.declare()
            elif event.routing_key != "payments.new":
                raise ValueError("Unknown outbox routing key")
            # Only the consumer declares its queue; recreation cannot restore its subscriber.
            # A crash after confirmation and before commit can duplicate delivery.
            await broker.publish(
                event.payload,
                routing_key=event.routing_key,
                persist=True,
                mandatory=True,
                message_id=str(event.id),
                timeout=5,
            )
        except Exception:
            log.exception("Outbox event %s could not be published", event.id)
            # Postpone this event so a bad route cannot block unrelated events.
            event.available_at = datetime.now(UTC) + timedelta(seconds=5)
        else:
            event.published_at = func.now()
        return True


async def main():
    logging.basicConfig(level=logging.INFO)
    broker = make_broker()
    async with broker:
        await broker.declare_queue(DLQ)
        while True:
            try:
                if not await publish_one(broker):
                    await asyncio.sleep(get_settings().outbox_poll_seconds)
            except Exception:
                log.exception("Outbox publication failed; will retry")
                await asyncio.sleep(get_settings().outbox_poll_seconds)


if __name__ == "__main__":
    asyncio.run(main())

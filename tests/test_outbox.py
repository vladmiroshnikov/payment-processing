from datetime import UTC, datetime

from sqlalchemy import select

from payments.db import Session
from payments.models import Outbox
from payments.outbox import publish_one


async def test_publish_failure_leaves_event_pending_then_confirms():
    class Broker:
        fail = True
        calls = []

        async def declare_queue(self, queue):
            class Queue:
                async def declare(self):
                    pass

            return Queue()

        async def publish(self, payload, **kwargs):
            self.calls.append((payload, kwargs))
            if self.fail:
                raise ConnectionError("broker unavailable")

    async with Session.begin() as session:
        session.add(Outbox(routing_key="payments.new", payload={"payment_id": "x", "attempt": 1}))
    broker = Broker()
    assert await publish_one(broker)
    async with Session.begin() as session:
        event = (await session.execute(select(Outbox))).scalar_one()
        assert event.published_at is None
        assert event.available_at > datetime.now(UTC)
        event.available_at = datetime.now(UTC)
    broker.fail = False
    assert await publish_one(broker)
    assert not await publish_one(broker)
    assert broker.calls[1][1]["mandatory"] is True
    assert broker.calls[1][1]["persist"] is True
    async with Session() as session:
        assert (await session.execute(select(Outbox))).scalar_one().published_at is not None


async def test_bad_route_does_not_block_other_events():
    class Broker:
        async def declare_queue(self, queue):
            class Queue:
                async def declare(self):
                    pass

            return Queue()

        async def publish(self, payload, **kwargs):
            pass

    from datetime import timedelta

    async with Session.begin() as session:
        now = datetime.now(UTC)
        session.add_all(
            [
                Outbox(
                    routing_key="unknown",
                    payload={},
                    created_at=now - timedelta(seconds=2),
                    available_at=now - timedelta(seconds=2),
                ),
                Outbox(
                    routing_key="payments.new",
                    payload={},
                    created_at=now - timedelta(seconds=1),
                    available_at=now - timedelta(seconds=1),
                ),
            ]
        )
    assert await publish_one(Broker())
    assert await publish_one(Broker())
    async with Session() as session:
        events = (await session.execute(select(Outbox))).scalars().all()
        assert next(e for e in events if e.routing_key == "unknown").published_at is None
        assert next(e for e in events if e.routing_key == "payments.new").published_at is not None

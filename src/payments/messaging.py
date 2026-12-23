from faststream.rabbit import RabbitBroker, RabbitQueue
from faststream.rabbit.schemas import Channel
from faststream.rabbit.schemas.queue import QueueType

from payments.config import get_settings

NEW_QUEUE = RabbitQueue(
    "payments.new",
    queue_type=QueueType.QUORUM,
    durable=True,
    arguments={
        "x-dead-letter-exchange": "",
        "x-dead-letter-routing-key": "payments.dlq",
        "x-dead-letter-strategy": "at-least-once",
        "x-overflow": "reject-publish",
        "x-delivery-limit": 20,
    },
)
DLQ = RabbitQueue("payments.dlq", queue_type=QueueType.QUORUM, durable=True)


def make_broker() -> RabbitBroker:
    return RabbitBroker(
        get_settings().rabbit_url, default_channel=Channel(prefetch_count=1, on_return_raises=True)
    )

import os

# Integration tests must use an isolated database, never the running application's database.
os.environ.setdefault(
    "PAYMENTS_DATABASE_URL", "postgresql+asyncpg://payments:payments@127.0.0.1:54329/payments_test"
)
os.environ.setdefault(
    "PAYMENTS_RABBIT_URL", "amqp://payments:payments@127.0.0.1:56729/payments_test"
)
os.environ.setdefault("PAYMENTS_GATEWAY_MIN_SECONDS", "0")
os.environ.setdefault("PAYMENTS_GATEWAY_MAX_SECONDS", "0")

from urllib.parse import urlsplit

import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.engine import make_url

if not (make_url(os.environ["PAYMENTS_DATABASE_URL"]).database or "").endswith("_test"):
    raise RuntimeError("Tests require a database whose name ends with _test")

if urlsplit(os.environ["PAYMENTS_RABBIT_URL"]).path != "/payments_test":
    raise RuntimeError("Tests require the dedicated RabbitMQ vhost payments_test")

from payments.db import Session


@pytest_asyncio.fixture(autouse=True)
async def clean_database():
    async with Session.begin() as session:
        await session.execute(text("TRUNCATE outbox, payments"))
    yield

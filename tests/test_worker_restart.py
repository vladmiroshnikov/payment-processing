import asyncio
import os
import sys
from uuid import uuid4

import httpx
from aiohttp import web

from payments.api import app
from payments.db import Session
from payments.messaging import DLQ, make_broker
from payments.models import Payment
from payments.outbox import publish_one


async def test_worker_crash_during_webhook_redelivers(unused_tcp_port):
    received = []
    first = asyncio.Event()
    second = asyncio.Event()
    release = asyncio.Event()

    async def webhook(request):
        received.append(await request.json())
        if len(received) == 1:
            first.set()
            await release.wait()
        else:
            second.set()
        return web.Response(status=204)

    application = web.Application()
    application.router.add_post("/hook", webhook)
    runner = web.AppRunner(application)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", unused_tcp_port).start()
    env = {**os.environ, "PAYMENTS_WEBHOOK_ALLOW_PRIVATE": "true"}
    workers = []
    broker = make_broker()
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
                    "description": "restart test",
                    "metadata": {},
                    "webhook_url": f"http://127.0.0.1:{unused_tcp_port}/hook",
                },
            )
            assert response.status_code == 202
            payment_id = response.json()["payment_id"]
        async with broker:
            await broker.declare_queue(DLQ)
            worker = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "payments.worker",
                env=env,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            workers.append(worker)
            for _ in range(150):
                await publish_one(broker)
                if first.is_set():
                    break
                await asyncio.sleep(0.05)
            await asyncio.wait_for(first.wait(), timeout=1)
            worker.kill()
            await worker.wait()
            worker = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "payments.worker",
                env=env,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            workers.append(worker)
            await asyncio.wait_for(second.wait(), timeout=15)
            for _ in range(100):
                async with Session() as session:
                    payment = await session.get(Payment, payment_id)
                    if payment.webhook_delivered:
                        break
                await asyncio.sleep(0.05)
            else:
                raise AssertionError("Webhook delivery was not committed after restart")
            assert received[0] == received[1]
    finally:
        release.set()
        for worker in workers:
            if worker.returncode is None:
                worker.kill()
                await worker.wait()
        await runner.cleanup()

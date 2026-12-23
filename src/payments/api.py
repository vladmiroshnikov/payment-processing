import secrets
from typing import Annotated
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, status
from fastapi.exceptions import RequestValidationError
from fastapi.security import APIKeyHeader
from starlette.responses import JSONResponse

from payments.config import get_settings
from payments.models import Payment
from payments.schemas import CreatedPayment, CreatePayment, PaymentDetails
from payments.service import IdempotencyConflict, create_payment_record, get_payment_record

api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


def require_key(key: Annotated[str | None, Depends(api_key_header)]) -> None:
    if key is None or not secrets.compare_digest(key.encode(), get_settings().api_key.encode()):
        raise HTTPException(status_code=401, detail="Invalid API key")


app = FastAPI(title="Payment processing", dependencies=[Depends(require_key)])


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request, exc):
    # Invalid request values may themselves be impossible to serialize as JSON.
    errors = [
        {"loc": error["loc"], "msg": error["msg"], "type": error["type"]} for error in exc.errors()
    ]
    return JSONResponse({"detail": errors}, status_code=422)


@app.middleware("http")
async def protect_documentation(request, call_next):
    if request.url.path in {"/docs", "/redoc", "/openapi.json", "/docs/oauth2-redirect"}:
        key = request.headers.get("X-API-Key")
        if key is None or not secrets.compare_digest(key.encode(), get_settings().api_key.encode()):
            return JSONResponse({"detail": "Invalid API key"}, status_code=401)
    return await call_next(request)


def created(payment: Payment) -> CreatedPayment:
    return CreatedPayment(
        payment_id=payment.id, status=payment.status, created_at=payment.created_at
    )


@app.post("/api/v1/payments", status_code=status.HTTP_202_ACCEPTED, response_model=CreatedPayment)
async def create_payment(
    body: CreatePayment,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=255)],
) -> CreatedPayment:
    try:
        payment = await create_payment_record(body, idempotency_key)
    except IdempotencyConflict as exc:
        raise HTTPException(
            status_code=409, detail="Idempotency key already used with different data"
        ) from exc
    return created(payment)


@app.get("/api/v1/payments/{payment_id}", response_model=PaymentDetails)
async def get_payment(payment_id: UUID) -> PaymentDetails:
    payment = await get_payment_record(payment_id)
    if payment is None:
        raise HTTPException(status_code=404, detail="Payment not found")
    return PaymentDetails(
        **created(payment).model_dump(),
        amount=payment.amount,
        currency=payment.currency,
        description=payment.description,
        metadata=payment.metadata_json,
        webhook_url=payment.webhook_url,
        processed_at=payment.processed_at,
    )

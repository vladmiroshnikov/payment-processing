import json
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, field_validator


class CreatePayment(BaseModel):
    model_config = ConfigDict(extra="forbid")
    amount: Annotated[Decimal, Field(gt=0, max_digits=18, decimal_places=2)]
    currency: Literal["RUB", "USD", "EUR"]
    description: Annotated[str, Field(max_length=1000)]
    metadata: dict = Field(default_factory=dict)
    webhook_url: HttpUrl

    @field_validator("amount", mode="before", json_schema_input_type=str | int)
    @classmethod
    def reject_float_amount(cls, value):
        if isinstance(value, float):
            raise ValueError("amount must be a decimal string or integer")
        return value

    @field_validator("metadata")
    @classmethod
    def valid_metadata(cls, value: dict) -> dict:
        try:
            json.dumps(value, allow_nan=False, ensure_ascii=False).encode("utf-8")
        except (ValueError, TypeError, UnicodeError) as exc:
            raise ValueError("metadata must contain valid JSON") from exc
        return value

    @field_validator("description")
    @classmethod
    def no_nul_in_description(cls, value: str) -> str:
        if "\x00" in value:
            raise ValueError("description cannot contain NUL")
        return value

    @field_validator("webhook_url")
    @classmethod
    def no_url_credentials(cls, url: HttpUrl) -> HttpUrl:
        if url.username or url.password or url.fragment:
            raise ValueError("webhook URL must not contain credentials or a fragment")
        return url


class CreatedPayment(BaseModel):
    payment_id: UUID
    status: str
    created_at: datetime


class PaymentDetails(CreatedPayment):
    amount: Decimal
    currency: str
    description: str
    metadata: dict
    webhook_url: str
    processed_at: datetime | None

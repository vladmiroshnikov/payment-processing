from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="PAYMENTS_", extra="ignore")

    database_url: str = "postgresql+asyncpg://payments:payments@localhost:5432/payments"
    rabbit_url: str = "amqp://payments:payments@localhost:5672/"
    api_key: str = Field(min_length=1, default="development-only-key")
    webhook_allow_private: bool = False
    infrastructure_retry_seconds: float = Field(default=5, gt=0)
    webhook_timeout: float = Field(default=5, gt=0)
    retry_base_seconds: float = Field(default=2, gt=0)
    outbox_poll_seconds: float = Field(default=0.5, gt=0)
    gateway_min_seconds: float = Field(default=2, ge=0)
    gateway_max_seconds: float = Field(default=5, ge=0)


@lru_cache
def get_settings() -> Settings:
    return Settings()

from functools import lru_cache

from pydantic import SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "pastebin"
    log_level: str = "INFO"

    database_url: str = "postgresql+asyncpg://pastebin:pastebin@localhost:5432/pastebin"
    redis_url: str = "redis://localhost:6379/0"

    cache_ttl_seconds: int = 300
    cache_ttl_jitter_seconds: int = 30
    body_max_bytes: int = 1_048_576

    public_id_length: int = 8
    public_id_max_attempts: int = 5

    jwt_secret: SecretStr = SecretStr("")
    jwt_ttl_seconds: int = 1800

    kafka_bootstrap_servers: str = "localhost:29092"

    @field_validator("log_level")
    @classmethod
    def valid_log_level(cls, v: str) -> str:
        upper = v.upper()
        if upper not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError(f"invalid log level: {v}")
        return upper


@lru_cache
def get_settings() -> Settings:
    return Settings()

from datetime import datetime
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

CONTENT_MAX_BYTES = 524_288
LANGUAGE_PATTERN = r"^[a-z0-9+#.\-]{1,32}$"

WritableVisibility = Literal["public", "unlisted", "private"]


class ExpiresIn(StrEnum):
    TEN_MINUTES = "10m"
    ONE_HOUR = "1h"
    ONE_DAY = "1d"
    ONE_WEEK = "1w"
    NEVER = "never"


class Visibility(StrEnum):
    PUBLIC = "public"
    UNLISTED = "unlisted"
    PRIVATE = "private"


def _reject_nul(value: str) -> str:
    # PostgreSQL TEXT cannot store 0x00; reject at the edge instead of a 500 from the driver.
    if "\x00" in value:
        raise ValueError("NUL characters are not allowed")
    return value


def _validate_content_bytes(value: str) -> str:
    _reject_nul(value)
    if len(value.encode("utf-8")) > CONTENT_MAX_BYTES:
        raise ValueError(f"content exceeds {CONTENT_MAX_BYTES} bytes")
    return value


class PasteCreate(BaseModel):
    title: str = Field(default="", max_length=200)
    content: str = Field(min_length=1)
    language: str | None = Field(default=None, pattern=LANGUAGE_PATTERN)
    visibility: WritableVisibility = "unlisted"
    expires_in: ExpiresIn = ExpiresIn.ONE_WEEK

    @field_validator("content")
    @classmethod
    def content_size(cls, v: str) -> str:
        return _validate_content_bytes(v)

    @field_validator("title")
    @classmethod
    def title_no_nul(cls, v: str) -> str:
        return _reject_nul(v)


class PasteUpdate(BaseModel):
    title: str | None = Field(default=None, max_length=200)
    content: str | None = Field(default=None, min_length=1)
    language: str | None = Field(default=None, pattern=LANGUAGE_PATTERN)
    visibility: WritableVisibility | None = None
    expires_in: ExpiresIn | None = None

    @model_validator(mode="after")
    def at_least_one_field(self) -> "PasteUpdate":
        if not self.model_fields_set:
            raise ValueError("at least one field must be provided")
        return self

    @field_validator("content")
    @classmethod
    def content_size(cls, v: str | None) -> str | None:
        if v is None:
            raise ValueError("content cannot be null; omit the field to keep it unchanged")
        return _validate_content_bytes(v)

    @field_validator("title")
    @classmethod
    def title_no_nul(cls, v: str | None) -> str | None:
        return _reject_nul(v) if v is not None else v

    @field_validator("visibility", "expires_in")
    @classmethod
    def no_explicit_null(cls, v: object) -> object:
        if v is None:
            raise ValueError("explicit null is not accepted; omit the field to keep it unchanged")
        return v


class PasteRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    public_id: str
    title: str
    content: str
    language: str | None
    visibility: Visibility
    expires_at: datetime | None
    view_count: int
    created_at: datetime
    updated_at: datetime


class PasteSummary(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    public_id: str
    title: str
    language: str | None
    visibility: Visibility
    expires_at: datetime | None
    view_count: int
    created_at: datetime
    updated_at: datetime

from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel

SCHEMA_VERSION = 1

PASTE_CREATED = "paste.created"
PASTE_UPDATED = "paste.updated"
PASTE_DELETED = "paste.deleted"
PASTE_VIEWED = "paste.viewed"


class EventEnvelope(BaseModel):
    event_id: UUID
    event_type: str
    schema_version: int = SCHEMA_VERSION
    occurred_at: datetime
    aggregate_id: str
    payload: dict[str, Any]


class PasteCreatedPayload(BaseModel):
    public_id: str
    owner_id: int
    visibility: str
    language: str | None
    expires_at: datetime | None
    created_at: datetime
    content_bytes: int


class PasteUpdatedPayload(BaseModel):
    public_id: str
    changed_fields: list[str]
    updated_at: datetime


class PasteDeletedPayload(BaseModel):
    public_id: str
    owner_id: int
    deleted_at: datetime


class PasteViewedPayload(BaseModel):
    public_id: str
    viewer_id: int | None
    request_id: str | None = None


SUPPORTED_EVENT_TYPES = frozenset({PASTE_CREATED, PASTE_UPDATED, PASTE_DELETED, PASTE_VIEWED})

PAYLOAD_MODELS: dict[str, type[BaseModel]] = {
    PASTE_CREATED: PasteCreatedPayload,
    PASTE_UPDATED: PasteUpdatedPayload,
    PASTE_DELETED: PasteDeletedPayload,
    PASTE_VIEWED: PasteViewedPayload,
}


def build_envelope(event_type: str, aggregate_id: str, payload: BaseModel) -> EventEnvelope:
    return EventEnvelope(
        event_id=uuid4(),
        event_type=event_type,
        occurred_at=datetime.now(UTC),
        aggregate_id=aggregate_id,
        payload=payload.model_dump(mode="json"),
    )

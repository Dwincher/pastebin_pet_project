from sqlalchemy import func, select

from pastebin.outbox.models import OutboxEvent
from pastebin.pastes.models import Paste
from tests.helpers import create_paste


async def outbox_rows(session) -> list[OutboxEvent]:
    return list((await session.execute(select(OutboxEvent).order_by(OutboxEvent.id))).scalars())


async def test_create_stages_created_event_atomically(client, auth_headers, session) -> None:
    created = await create_paste(client, auth_headers, content="evented")
    rows = await outbox_rows(session)
    assert len(rows) == 1
    row = rows[0]
    assert row.event_type == "paste.created"
    assert row.aggregate_id == created["public_id"]
    assert row.published_at is None
    assert row.payload["owner_id"] > 0
    assert row.payload["content_bytes"] == len(b"evented")
    assert "content" not in row.payload


async def test_update_and_delete_stage_events(client, auth_headers, session) -> None:
    created = await create_paste(client, auth_headers)
    pid = created["public_id"]
    await client.patch(f"/api/v1/pastes/{pid}", json={"title": "new"}, headers=auth_headers)
    await client.delete(f"/api/v1/pastes/{pid}", headers=auth_headers)

    rows = await outbox_rows(session)
    assert [r.event_type for r in rows] == ["paste.created", "paste.updated", "paste.deleted"]
    assert rows[1].payload["changed_fields"] == ["title"]
    assert rows[2].payload["public_id"] == pid


async def test_failed_create_leaves_no_paste_and_no_event(
    client, auth_headers, session, monkeypatch
) -> None:
    def boom(session, envelope):
        raise RuntimeError("simulated failure after paste insert")

    monkeypatch.setattr("pastebin.pastes.service.stage_event", boom)
    response = await client.post("/api/v1/pastes", json={"content": "doomed"}, headers=auth_headers)
    assert response.status_code == 500

    paste_count = (await session.execute(select(func.count()).select_from(Paste))).scalar_one()
    assert paste_count == 0
    assert len(await outbox_rows(session)) == 0


async def test_view_event_emitted_after_response(client, app, auth_headers) -> None:
    created = await create_paste(client, auth_headers)
    response = await client.get(f"/api/v1/pastes/{created['public_id']}")
    assert response.status_code == 200
    events = app.state.event_producer.events
    assert len(events) == 1
    topic, envelope = events[0]
    assert topic == "paste-views"
    assert envelope.event_type == "paste.viewed"
    assert envelope.aggregate_id == created["public_id"]
    assert envelope.payload["request_id"]

from tests.helpers import create_paste, record, viewed_event


async def test_stats_reflect_processed_events(client, app, auth_headers) -> None:
    created = await create_paste(client, auth_headers, visibility="public")
    pid = created["public_id"]

    async def dlq_send(value, reason):
        raise AssertionError("unexpected DLQ")

    from pastebin.analytics.processor import process_records

    await process_records(
        [record(viewed_event(pid), i) for i in range(2)],
        app.state.session_factory,
        dlq_send,
    )

    response = await client.get("/api/v1/stats")
    assert response.status_code == 200
    body = response.json()
    assert body["views_total"] == 2
    assert body["today"]["views"] == 2

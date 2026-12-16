from sqlalchemy import text

from tests.helpers import create_paste


async def test_list_only_public_and_active(client, auth_headers, session) -> None:
    p1 = await create_paste(client, auth_headers, visibility="public", title="first")
    await create_paste(client, auth_headers, visibility="unlisted", title="hidden")
    p2 = await create_paste(client, auth_headers, visibility="public", title="second")
    expired = await create_paste(client, auth_headers, visibility="public", title="expired")
    await session.execute(
        text("UPDATE pastes SET expires_at = now() - interval '1 minute' WHERE public_id = :pid"),
        {"pid": expired["public_id"]},
    )
    await session.commit()

    response = await client.get("/api/v1/pastes")
    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 2
    ids = [item["public_id"] for item in body["items"]]
    assert ids == [p2["public_id"], p1["public_id"]]
    assert all("content" not in item for item in body["items"])


async def test_pagination(client, auth_headers) -> None:
    for i in range(5):
        await create_paste(client, auth_headers, visibility="public", title=f"p{i}")

    page1 = (await client.get("/api/v1/pastes", params={"page": 1, "page_size": 2})).json()
    page2 = (await client.get("/api/v1/pastes", params={"page": 2, "page_size": 2})).json()
    page3 = (await client.get("/api/v1/pastes", params={"page": 3, "page_size": 2})).json()
    assert page1["total"] == page2["total"] == page3["total"] == 5
    assert len(page1["items"]) == 2
    assert len(page2["items"]) == 2
    assert len(page3["items"]) == 1
    all_ids = [i["public_id"] for i in page1["items"] + page2["items"] + page3["items"]]
    assert len(set(all_ids)) == 5


async def test_empty_listing(client) -> None:
    body = (await client.get("/api/v1/pastes")).json()
    assert body == {"items": [], "page": 1, "page_size": 20, "total": 0}

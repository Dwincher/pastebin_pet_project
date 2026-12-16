from datetime import UTC, datetime, timedelta

from sqlalchemy import text

from tests.helpers import create_paste


async def test_create_defaults(client, auth_headers) -> None:
    response = await client.post("/api/v1/pastes", json={"content": "hello"}, headers=auth_headers)
    assert response.status_code == 201
    data = response.json()
    assert len(data["public_id"]) == 8
    assert data["visibility"] == "unlisted"
    assert data["title"] == ""
    assert data["language"] is None
    assert data["view_count"] == 0
    assert response.headers["Location"] == f"/api/v1/pastes/{data['public_id']}"
    expires_at = datetime.fromisoformat(data["expires_at"])
    expected = datetime.now(UTC) + timedelta(weeks=1)
    assert abs((expires_at - expected).total_seconds()) < 10


async def test_create_never_expires(client, auth_headers) -> None:
    data = await create_paste(
        client,
        auth_headers,
        expires_in="never",
        visibility="public",
        title="t",
        language="python",
    )
    assert data["expires_at"] is None
    assert data["visibility"] == "public"
    assert data["title"] == "t"
    assert data["language"] == "python"


async def test_get_roundtrip(client, auth_headers) -> None:
    created = await create_paste(
        client, auth_headers, content="line1\nline2\ttab", title="my paste"
    )
    response = await client.get(f"/api/v1/pastes/{created['public_id']}")
    assert response.status_code == 200
    assert response.json()["content"] == "line1\nline2\ttab"
    assert response.json()["title"] == "my paste"


async def test_get_missing_returns_404_envelope(client) -> None:
    response = await client.get("/api/v1/pastes/doesnotexist")
    assert response.status_code == 404
    body = response.json()
    assert body["error"]["code"] == "paste_not_found"
    assert set(body["error"]) == {"code", "message", "details"}


async def test_patch_partial_update(client, auth_headers) -> None:
    created = await create_paste(
        client, auth_headers, content="old", title="old title", language="python"
    )
    response = await client.patch(
        f"/api/v1/pastes/{created['public_id']}", json={"content": "new"}, headers=auth_headers
    )
    assert response.status_code == 200
    data = response.json()
    assert data["content"] == "new"
    assert data["title"] == "old title"
    assert data["language"] == "python"
    assert data["updated_at"] >= created["updated_at"]


async def test_patch_expires_in_recomputes_from_now(client, auth_headers) -> None:
    created = await create_paste(client, auth_headers, expires_in="1w")
    response = await client.patch(
        f"/api/v1/pastes/{created['public_id']}",
        json={"expires_in": "10m"},
        headers=auth_headers,
    )
    assert response.status_code == 200
    expires_at = datetime.fromisoformat(response.json()["expires_at"])
    expected = datetime.now(UTC) + timedelta(minutes=10)
    assert abs((expires_at - expected).total_seconds()) < 10


async def test_patch_visibility_and_title_null(client, auth_headers) -> None:
    created = await create_paste(client, auth_headers, title="keep or clear")
    response = await client.patch(
        f"/api/v1/pastes/{created['public_id']}",
        json={"visibility": "public", "title": None, "language": None},
        headers=auth_headers,
    )
    assert response.status_code == 200
    data = response.json()
    assert data["visibility"] == "public"
    assert data["title"] == ""
    assert data["language"] is None


async def test_patch_and_delete_missing_return_404(client, auth_headers) -> None:
    assert (
        await client.patch("/api/v1/pastes/nope1234", json={"title": "x"}, headers=auth_headers)
    ).status_code == 404
    assert (await client.delete("/api/v1/pastes/nope1234", headers=auth_headers)).status_code == 404


async def test_delete_then_gone(client, auth_headers) -> None:
    created = await create_paste(client, auth_headers)
    pid = created["public_id"]
    assert (await client.delete(f"/api/v1/pastes/{pid}", headers=auth_headers)).status_code == 204
    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 404
    assert (await client.delete(f"/api/v1/pastes/{pid}", headers=auth_headers)).status_code == 404


async def test_expired_paste_inaccessible_everywhere(client, auth_headers, session) -> None:
    created = await create_paste(client, auth_headers, expires_in="10m", visibility="public")
    pid = created["public_id"]
    await session.execute(
        text("UPDATE pastes SET expires_at = now() - interval '1 hour' WHERE public_id = :pid"),
        {"pid": pid},
    )
    await session.commit()

    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 404
    assert (
        await client.patch(f"/api/v1/pastes/{pid}", json={"title": "x"}, headers=auth_headers)
    ).status_code == 404
    assert (await client.delete(f"/api/v1/pastes/{pid}", headers=auth_headers)).status_code == 404
    listing = (await client.get("/api/v1/pastes")).json()
    assert all(item["public_id"] != pid for item in listing["items"])


async def test_validation_errors(client, auth_headers) -> None:
    cases = [
        {"content": ""},
        {"content": "x" * 524_289},
        {"content": "x", "language": "Bad Language"},
        {"content": "x", "visibility": "secret"},
        {"content": "x", "expires_in": "2h"},
        {"content": "x", "title": "t" * 201},
        {},
    ]
    for payload in cases:
        response = await client.post("/api/v1/pastes", json=payload, headers=auth_headers)
        assert response.status_code == 422, payload
        assert response.json()["error"]["code"] == "validation_error"


async def test_validation_error_does_not_echo_content(client, auth_headers) -> None:
    secret = "s" * 1000
    response = await client.post(
        "/api/v1/pastes",
        json={"content": secret, "expires_in": "bad"},
        headers=auth_headers,
    )
    assert response.status_code == 422
    assert secret not in response.text


async def test_empty_patch_rejected(client, auth_headers) -> None:
    created = await create_paste(client, auth_headers)
    response = await client.patch(
        f"/api/v1/pastes/{created['public_id']}", json={}, headers=auth_headers
    )
    assert response.status_code == 422


async def test_nul_byte_rejected_with_422(client, auth_headers) -> None:
    response = await client.post(
        "/api/v1/pastes", json={"content": "bad\x00byte"}, headers=auth_headers
    )
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


async def test_body_over_limit_rejected(client) -> None:
    response = await client.post("/api/v1/pastes", json={"content": "x" * 1_100_000})
    assert response.status_code == 413
    assert response.json()["error"]["code"] == "payload_too_large"


async def test_pagination_params_validated(client) -> None:
    assert (await client.get("/api/v1/pastes", params={"page": 0})).status_code == 422
    assert (await client.get("/api/v1/pastes", params={"page_size": 101})).status_code == 422

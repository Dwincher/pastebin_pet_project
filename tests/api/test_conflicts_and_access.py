from pastebin.pastes.models import Paste
from pastebin.users.models import User
from tests.helpers import create_paste


async def test_public_id_collision_retries_and_succeeds(client, auth_headers, monkeypatch) -> None:
    existing = await create_paste(client, auth_headers)
    ids = iter([existing["public_id"], "fresh123"])
    monkeypatch.setattr("pastebin.pastes.service.generate_public_id", lambda length=8: next(ids))

    response = await client.post("/api/v1/pastes", json={"content": "second"}, headers=auth_headers)
    assert response.status_code == 201
    assert response.json()["public_id"] == "fresh123"


async def test_public_id_collision_exhausted_returns_409(client, auth_headers, monkeypatch) -> None:
    existing = await create_paste(client, auth_headers)
    monkeypatch.setattr(
        "pastebin.pastes.service.generate_public_id", lambda length=8: existing["public_id"]
    )

    response = await client.post("/api/v1/pastes", json={"content": "doomed"}, headers=auth_headers)
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "conflict"


async def test_private_paste_of_deleted_owner_context(client, session, other_auth_headers) -> None:
    user = User(email="owner@example.com", password_hash="x")
    session.add(user)
    await session.flush()
    paste = Paste(public_id="priv0001", content="secret", visibility="private", owner_id=user.id)
    session.add(paste)
    await session.commit()

    response = await client.get("/api/v1/pastes/priv0001")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "paste_not_found"
    assert (
        await client.patch(
            "/api/v1/pastes/priv0001", json={"title": "x"}, headers=other_auth_headers
        )
    ).status_code == 404
    assert (
        await client.delete("/api/v1/pastes/priv0001", headers=other_auth_headers)
    ).status_code == 404

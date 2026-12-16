from tests.helpers import create_paste


async def test_private_paste_owner_only(client, auth_headers, other_auth_headers) -> None:
    created = await create_paste(client, auth_headers, visibility="private", content="secret")
    pid = created["public_id"]

    owner = await client.get(f"/api/v1/pastes/{pid}", headers=auth_headers)
    assert owner.status_code == 200
    assert owner.json()["content"] == "secret"

    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 404
    stranger = await client.get(f"/api/v1/pastes/{pid}", headers=other_auth_headers)
    assert stranger.status_code == 404
    assert stranger.json()["error"]["code"] == "paste_not_found"


async def test_private_paste_not_in_public_listing(client, auth_headers) -> None:
    await create_paste(client, auth_headers, visibility="private")
    body = (await client.get("/api/v1/pastes")).json()
    assert body["total"] == 0


async def test_modify_others_public_paste_403(client, auth_headers, other_auth_headers) -> None:
    created = await create_paste(client, auth_headers, visibility="public")
    pid = created["public_id"]
    response = await client.patch(
        f"/api/v1/pastes/{pid}", json={"content": "hacked"}, headers=other_auth_headers
    )
    assert response.status_code == 403
    assert response.json()["error"]["code"] == "permission_denied"
    assert (
        await client.delete(f"/api/v1/pastes/{pid}", headers=other_auth_headers)
    ).status_code == 403
    assert (await client.get(f"/api/v1/pastes/{pid}")).json()["content"] == "hello world"


async def test_modify_others_private_paste_404(client, auth_headers, other_auth_headers) -> None:
    created = await create_paste(client, auth_headers, visibility="private")
    pid = created["public_id"]
    assert (
        await client.patch(
            f"/api/v1/pastes/{pid}", json={"content": "x"}, headers=other_auth_headers
        )
    ).status_code == 404
    assert (
        await client.delete(f"/api/v1/pastes/{pid}", headers=other_auth_headers)
    ).status_code == 404


async def test_anonymous_cannot_create_or_modify(client, auth_headers) -> None:
    assert (await client.post("/api/v1/pastes", json={"content": "x"})).status_code == 401
    created = await create_paste(client, auth_headers)
    pid = created["public_id"]
    assert (await client.patch(f"/api/v1/pastes/{pid}", json={"title": "x"})).status_code == 401
    assert (await client.delete(f"/api/v1/pastes/{pid}")).status_code == 401


async def test_owner_can_update_and_delete_private(client, auth_headers) -> None:
    created = await create_paste(client, auth_headers, visibility="private")
    pid = created["public_id"]
    response = await client.patch(
        f"/api/v1/pastes/{pid}", json={"content": "updated"}, headers=auth_headers
    )
    assert response.status_code == 200
    assert (await client.delete(f"/api/v1/pastes/{pid}", headers=auth_headers)).status_code == 204


async def test_invalid_token_on_optional_route_401(client) -> None:
    response = await client.get(
        "/api/v1/pastes/whatever", headers={"Authorization": "Bearer garbage"}
    )
    assert response.status_code == 401


async def test_owner_listing_and_search(client, auth_headers, other_auth_headers) -> None:
    await create_paste(client, auth_headers, title="nginx config", visibility="private")
    await create_paste(client, auth_headers, title="python script", visibility="public")
    await create_paste(client, other_auth_headers, title="nginx other")

    body = (await client.get("/api/v1/users/me/pastes", headers=auth_headers)).json()
    assert body["total"] == 2

    body = (
        await client.get("/api/v1/users/me/pastes", params={"q": "nginx"}, headers=auth_headers)
    ).json()
    assert body["total"] == 1
    assert body["items"][0]["title"] == "nginx config"

    assert (await client.get("/api/v1/users/me/pastes")).status_code == 401


async def test_search_like_metacharacters_escaped(client, auth_headers) -> None:
    await create_paste(client, auth_headers, title="100% done")
    await create_paste(client, auth_headers, title="anything")
    body = (
        await client.get("/api/v1/users/me/pastes", params={"q": "%"}, headers=auth_headers)
    ).json()
    assert body["total"] == 1
    assert body["items"][0]["title"] == "100% done"

async def test_unknown_route_404_envelope(client) -> None:
    response = await client.get("/api/v1/unknown")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"


async def test_method_not_allowed_envelope(client) -> None:
    response = await client.put("/api/v1/pastes")
    assert response.status_code == 405
    assert response.json()["error"]["code"] == "method_not_allowed"


async def test_security_headers_and_request_id(client) -> None:
    response = await client.get("/api/v1/health")
    assert response.headers["Cache-Control"] == "no-store"
    assert response.headers["X-Content-Type-Options"] == "nosniff"
    assert response.headers["X-Request-ID"]


async def test_request_id_propagated(client) -> None:
    response = await client.get("/api/v1/health", headers={"X-Request-ID": "test-rid-123"})
    assert response.headers["X-Request-ID"] == "test-rid-123"


async def test_openapi_available(client) -> None:
    response = await client.get("/openapi.json")
    assert response.status_code == 200
    paths = response.json()["paths"]
    assert "/api/v1/pastes" in paths
    assert "/api/v1/pastes/{public_id}" in paths
    assert "/api/v1/health" in paths

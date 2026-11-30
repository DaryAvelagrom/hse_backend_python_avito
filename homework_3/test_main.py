import os
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient

from main import DATABASE_URL, app, get_connection
from repository import ItemRepository, UserRepository


@pytest_asyncio.fixture
async def connection():
    connection = await asyncpg.connect(os.getenv("TEST_DATABASE_URL", DATABASE_URL))
    transaction = connection.transaction()
    await transaction.start()
    try:
        schema = "test_" + uuid4().hex
        await connection.execute(f'CREATE SCHEMA "{schema}"')
        await connection.execute(f'SET LOCAL search_path TO "{schema}"')
        migration = Path(__file__).parent / "db/migrations/V001__create_tables.sql"
        await connection.execute(migration.read_text())
        yield connection
    finally:
        await transaction.rollback()
        await connection.close()


@pytest_asyncio.fixture
async def client(connection):
    async def override_connection():
        yield connection

    app.dependency_overrides[get_connection] = override_connection
    try:
        transport = ASGITransport(app=app, raise_app_exceptions=False)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            yield client
    finally:
        app.dependency_overrides.clear()


@pytest.fixture
def payload():
    return {
        "seller_id": 1,
        "is_verified_seller": False,
        "item_id": 1,
        "name": "Велосипед",
        "description": "Городской велосипед",
        "category": 2,
        "images_qty": 0,
    }


@pytest_asyncio.fixture
async def user(connection):
    return await UserRepository(connection).create("Иван", "Иванов", False)


@pytest_asyncio.fixture
async def item(connection, user):
    return await ItemRepository(connection).create(
        user["id"], "Велосипед", "Городской велосипед", 2, 0
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("verified,images,expected", [
    (True, 0, False), (True, 1, False), (True, 5, False),
    (False, 0, True), (False, 1, False), (False, 5, False),
])
async def test_predictions(client, connection, item, verified, images, expected):
    await connection.execute(
        "UPDATE users SET is_verified = $1 WHERE id = $2", verified, item["seller_id"]
    )
    await connection.execute(
        "UPDATE items SET images_qty = $1 WHERE id = $2", images, item["id"]
    )
    response = await client.post("/simple_predict", params={"item_id": item["id"]})
    assert response.status_code == 200
    assert response.json() is expected
    data = await ItemRepository(connection).get_for_prediction(item["id"])
    response = await client.post("/predict", json=dict(data))
    assert response.status_code == 200
    assert response.json() is expected


@pytest.mark.asyncio
async def test_missing_item(client):
    response = await client.post("/simple_predict", params={"item_id": 1})
    assert response.status_code == 404
    assert response.json() == {"detail": "Item not found"}


@pytest.mark.asyncio
@pytest.mark.parametrize("item_id", [0, -1, "abc", "1.5", "true", "", 2147483648])
async def test_invalid_item_id(client, item_id):
    response = await client.post("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_required_item_id(client):
    response = await client.post("/simple_predict")
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_create_user(connection, user):
    result = await UserRepository(connection).get(user["id"])
    assert dict(result) == {
        "id": user["id"], "first_name": "Иван", "last_name": "Иванов",
        "is_verified": False, "violations_qty": 0,
    }


@pytest.mark.asyncio
async def test_missing_user(connection):
    assert await UserRepository(connection).get(1) is None


@pytest.mark.asyncio
async def test_create_item(connection, user, item):
    result = await ItemRepository(connection).get_for_prediction(item["id"])
    assert dict(result) == {
        "seller_id": user["id"], "is_verified_seller": False,
        "item_id": item["id"], "name": "Велосипед",
        "description": "Городской велосипед", "category": 2, "images_qty": 0,
    }


@pytest.mark.asyncio
async def test_correct_seller_is_joined(client, connection, item):
    other_user = await UserRepository(connection).create("Анна", "Иванова", True)
    other_item = await ItemRepository(connection).create(
        other_user["id"], "Книга", "Учебник", 1, 0
    )
    response = await client.post("/simple_predict", params={"item_id": other_item["id"]})
    assert response.json() is False
    response = await client.post("/simple_predict", params={"item_id": item["id"]})
    assert response.json() is True


@pytest.mark.asyncio
async def test_prediction_uses_one_query(client, item):
    connection = AsyncMock()
    connection.fetchrow.return_value = {
        "seller_id": item["seller_id"], "is_verified_seller": False,
        "item_id": item["id"], "name": item["name"],
        "description": item["description"], "category": item["category"],
        "images_qty": item["images_qty"],
    }

    async def override_connection():
        yield connection

    app.dependency_overrides[get_connection] = override_connection
    response = await client.post("/simple_predict", params={"item_id": item["id"]})
    assert response.status_code == 200
    assert response.json() is True
    connection.fetchrow.assert_awaited_once()
    assert "JOIN users" in connection.fetchrow.call_args.args[0]
    assert connection.fetchrow.call_args.args[1] == item["id"]


@pytest.mark.asyncio
async def test_repository_error(client, monkeypatch):
    monkeypatch.setattr(
        ItemRepository, "get_for_prediction", AsyncMock(side_effect=RuntimeError("error"))
    )
    response = await client.post("/simple_predict", params={"item_id": 1})
    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


@pytest.mark.asyncio
async def test_unknown_seller(connection):
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await ItemRepository(connection).create(1, "Книга", "Учебник", 1, 0)


@pytest.mark.asyncio
async def test_negative_violations(connection):
    with pytest.raises(asyncpg.CheckViolationError):
        await UserRepository(connection).create("Иван", "Иванов", False, -1)


@pytest.mark.asyncio
@pytest.mark.parametrize("category,images", [(0, 0), (1, -1)])
async def test_invalid_item_values(connection, user, category, images):
    with pytest.raises(asyncpg.CheckViolationError):
        await ItemRepository(connection).create(
            user["id"], "Книга", "Учебник", category, images
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("field", [
    "seller_id", "is_verified_seller", "item_id", "name",
    "description", "category", "images_qty",
])
async def test_required_predict_fields(client, payload, field):
    del payload[field]
    response = await client.post("/predict", json=payload)
    assert response.status_code == 400


@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [
    ("seller_id", "1"), ("seller_id", True), ("seller_id", 0),
    ("item_id", "1"), ("item_id", -1),
    ("is_verified_seller", "false"), ("is_verified_seller", 1),
    ("name", 123), ("name", ""), ("description", "   "),
    ("category", "2"), ("category", 0),
    ("images_qty", -1), ("images_qty", 1.5), ("images_qty", None),
])
async def test_invalid_predict_fields(client, payload, field, value):
    payload[field] = value
    response = await client.post("/predict", json=payload)
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_invalid_json(client):
    response = await client.post(
        "/predict", content="{", headers={"Content-Type": "application/json"}
    )
    assert response.status_code == 400


def test_pool_lifecycle(payload):
    with TestClient(app) as client:
        response = client.post("/predict", json=payload)
        assert response.status_code == 200
        assert response.json() is True
        assert not app.state.pool.is_closing()
    assert app.state.pool.is_closing()

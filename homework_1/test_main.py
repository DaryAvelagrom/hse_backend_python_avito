from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from repository import ModerationRepository
from main import app, get_moderation_service
from schemas import PredictRequest
from service import ModerationService


@pytest.fixture
def client():
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client
    app.dependency_overrides.clear()


@pytest.fixture
def payload():
    return {
        "seller_id": 1,
        "is_verified_seller": False,
        "item_id": 10,
        "name": "Велосипед",
        "description": "Городской велосипед в хорошем состоянии",
        "category": 2,
        "images_qty": 0,
    }


@pytest.mark.parametrize(
    "verified,images,expected",
    [(True, 0, False), (True, 1, False), (True, 5, False),
     (False, 0, True), (False, 1, False), (False, 5, False)],
)
def test_predict(client, payload, verified, images, expected):
    payload.update(is_verified_seller=verified, images_qty=images)
    response = client.post("/predict", json=payload)
    assert response.status_code == 200
    assert response.json() is expected


@pytest.mark.parametrize("field", [
    "seller_id", "is_verified_seller", "item_id", "name",
    "description", "category", "images_qty",
])
def test_required_fields(client, payload, field):
    del payload[field]
    response = client.post("/predict", json=payload)
    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["body", field]


@pytest.mark.parametrize("field,value", [
    ("seller_id", "1"), ("seller_id", True), ("seller_id", 1.5),
    ("item_id", "10"), ("is_verified_seller", "false"),
    ("is_verified_seller", 1), ("name", 123), ("description", []),
    ("category", "2"), ("images_qty", "0"), ("images_qty", 1.5),
    ("seller_id", 0), ("item_id", -1), ("category", 0),
    ("images_qty", -1), ("name", ""), ("description", "   "),
])
def test_invalid_values(client, payload, field, value):
    payload[field] = value
    response = client.post("/predict", json=payload)
    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["body", field]


@pytest.mark.parametrize("field", [
    "seller_id", "is_verified_seller", "item_id", "name",
    "description", "category", "images_qty",
])
def test_null_is_invalid(client, payload, field):
    payload[field] = None
    assert client.post("/predict", json=payload).status_code == 400


def test_extra_field(client, payload):
    payload["unexpected"] = 1
    assert client.post("/predict", json=payload).status_code == 400


@pytest.mark.parametrize("body", ["{", "[]", "null", ""])
def test_invalid_body(client, body):
    response = client.post("/predict", content=body, headers={"Content-Type": "application/json"})
    assert response.status_code == 400


def test_business_logic_error(client, payload):
    service = Mock(spec=ModerationService)
    service.predict.side_effect = RuntimeError("private internal details")
    app.dependency_overrides[get_moderation_service] = lambda: service
    response = client.post("/predict", json=payload)
    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


def test_repository_error(client, payload):
    repository = Mock(spec=ModerationRepository)
    repository.get_min_images_for_unverified_seller.side_effect = RuntimeError("unavailable")
    app.dependency_overrides[get_moderation_service] = lambda: ModerationService(repository)
    assert client.post("/predict", json=payload).status_code == 500


def test_service_uses_repository_rule(payload):
    repository = Mock(spec=ModerationRepository)
    repository.get_min_images_for_unverified_seller.return_value = 3
    service = ModerationService(repository)
    payload["images_qty"] = 2
    assert service.predict(PredictRequest(**payload)) is True
    repository.get_min_images_for_unverified_seller.assert_called_once_with()


def test_verified_seller_does_not_need_repository(payload):
    repository = Mock(spec=ModerationRepository)
    payload["is_verified_seller"] = True
    assert ModerationService(repository).predict(PredictRequest(**payload)) is False
    repository.get_min_images_for_unverified_seller.assert_not_called()


def test_root(client):
    response = client.get("/")
    assert response.status_code == 200
    assert response.json() == {"message": "Hello World"}

import json
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from database import get_connection
from main import app
from repositories.advertisements import AdvertisementRepository
from routers.predict import get_moderation_service
from schemas import Advertisement
from services import audit
from services.moderation import ModerationService


pytestmark = pytest.mark.usefixtures("fast_model")


@pytest.fixture
def payload():
    return {
        "seller_id": 1,
        "is_verified_seller": False,
        "item_id": 10,
        "name": "Велосипед",
        "description": "Городской велосипед",
        "category": 2,
        "images_qty": 0,
    }


@pytest.fixture
def client():
    service = ModerationService(AdvertisementRepository())
    app.dependency_overrides[get_moderation_service] = lambda: service
    app.dependency_overrides[get_connection] = lambda: Mock()
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()


def test_root(client):
    response = client.get("/")
    assert response.status_code == 200
    assert response.json() == {"message": "Hello World"}


@pytest.mark.parametrize("method, path", [
    ("post", "/predict"), ("post", "/simple_predict"), ("post", "/async_predict"),
    ("get", "/moderation_result/{task_id}"), ("post", "/close"),
])
def test_documented_validation_status(client, method, path):
    responses = client.get("/openapi.json").json()["paths"][path][method]["responses"]
    response = client.request(method, path.replace("{task_id}", "0"))
    assert response.status_code == 400
    assert "400" in responses and "422" not in responses


def test_background_audit_keeps_request_id(client, payload, tmp_path, monkeypatch):
    log = tmp_path / "predictions.jsonl"
    monkeypatch.setattr(audit, "AUDIT_PATH", log)
    response = client.post("/predict", json=payload, headers={"X-Request-ID": "audit-10"})
    assert response.status_code == 200
    entry = json.loads(log.read_text())
    assert entry["trace_id"] == response.headers["X-Request-ID"] == "audit-10"
    assert entry["endpoint"] == "/predict" and entry["item_id"] == payload["item_id"]
    assert entry["is_violation"] == response.json()


@pytest.mark.parametrize(
    ("verified", "images_qty", "expected"),
    [(True, 0, False), (True, 1, False), (False, 0, True), (False, 1, False),
     (False, 5, False)],
)
def test_predict(client, payload, verified, images_qty, expected):
    payload.update(is_verified_seller=verified, images_qty=images_qty)
    response = client.post("/predict", json=payload)
    assert response.status_code == 200
    assert response.json() is expected


@pytest.mark.parametrize(
    "field",
    ["seller_id", "is_verified_seller", "item_id", "name", "description",
     "category", "images_qty"],
)
def test_missing_required_field(client, payload, field):
    del payload[field]
    response = client.post("/predict", json=payload)
    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["body", field]


@pytest.mark.parametrize(
    ("field", "value"),
    [("seller_id", "1"), ("seller_id", True), ("item_id", 1.5),
     ("is_verified_seller", "false"), ("is_verified_seller", 0),
     ("name", 123), ("description", []), ("category", "2"),
     ("images_qty", "1"), ("images_qty", True), ("images_qty", -1)],
)
def test_invalid_field(client, payload, field, value):
    payload[field] = value
    response = client.post("/predict", json=payload)
    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["body", field]


@pytest.mark.parametrize(
    "field",
    ["seller_id", "is_verified_seller", "item_id", "name", "description",
     "category", "images_qty"],
)
def test_null_field(client, payload, field):
    payload[field] = None
    assert client.post("/predict", json=payload).status_code == 400


def test_missing_body(client):
    assert client.post("/predict").status_code == 400


def test_invalid_json(client):
    response = client.post(
        "/predict", content='{"seller_id":',
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 400


def test_business_error(client, payload):
    service = Mock(spec=ModerationService)
    service.predict.side_effect = RuntimeError("test failure")
    app.dependency_overrides[get_moderation_service] = lambda: service
    response = client.post("/predict", json=payload)
    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


def test_repository_error(client, payload):
    repository = Mock(spec=AdvertisementRepository)
    repository.save.side_effect = RuntimeError("storage failure")
    service = ModerationService(repository)
    app.dependency_overrides[get_moderation_service] = lambda: service
    response = client.post("/predict", json=payload)
    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


def test_service_saves_advertisement(payload):
    repository = AdvertisementRepository()
    advertisement = Advertisement(**payload)
    service = ModerationService(repository)
    assert service.predict(advertisement) is True
    assert repository.get(advertisement.item_id) == advertisement

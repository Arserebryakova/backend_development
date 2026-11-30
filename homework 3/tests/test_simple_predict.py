from unittest.mock import Mock

import pytest

from dependencies import get_moderation_service
from main import app
from schemas import PredictionRequest
from services.moderation import ModerationService


@pytest.mark.parametrize(
    "is_verified,images_qty,expected",
    [(True, 0, False), (True, 2, False), (False, 0, True), (False, 2, False)],
)
def test_simple_predict(
    client,
    advertisement_repository,
    repository,
    valid_payload,
    is_verified,
    images_qty,
    expected,
):
    valid_payload.update(is_verified_seller=is_verified, images_qty=images_qty)
    advertisement_repository.get_prediction_data.return_value = PredictionRequest(
        **valid_payload
    )

    response = client.post("/simple_predict", params={"item_id": 10})

    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json() is expected
    assert repository.get(10) is expected
    advertisement_repository.get_prediction_data.assert_awaited_once_with(10)


def test_simple_predict_returns_404(client, advertisement_repository, repository):
    advertisement_repository.get_prediction_data.return_value = None

    response = client.post("/simple_predict", params={"item_id": 10})

    assert response.status_code == 404
    assert response.json() == {"detail": "Advertisement not found"}
    assert repository.get(10) is None


@pytest.mark.parametrize(
    "params",
    [
        {}, {"item_id": ""}, {"item_id": "null"}, {"item_id": "true"},
        {"item_id": "false"}, {"item_id": "abc"}, {"item_id": "1.5"},
        {"item_id": 0}, {"item_id": -1}, {"item_id": 2**31},
        {"item_id": "9" * 100},
    ],
)
def test_simple_predict_rejects_invalid_id(client, advertisement_repository, params):
    response = client.post("/simple_predict", params=params)

    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["query", "item_id"]
    advertisement_repository.get_prediction_data.assert_not_awaited()


def test_simple_predict_requires_id_in_query(client, advertisement_repository):
    response = client.post("/simple_predict", json={"item_id": 10})

    assert response.status_code == 400
    advertisement_repository.get_prediction_data.assert_not_awaited()


def test_simple_predict_accepts_largest_id(client, advertisement_repository):
    advertisement_repository.get_prediction_data.return_value = None

    response = client.post("/simple_predict", params={"item_id": 2**31 - 1})

    assert response.status_code == 404
    advertisement_repository.get_prediction_data.assert_awaited_once_with(2**31 - 1)


def test_simple_predict_handles_database_failure(
    client, advertisement_repository, caplog,
):
    advertisement_repository.get_prediction_data.side_effect = RuntimeError("db secret")

    response = client.post("/simple_predict", params={"item_id": 10})

    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}
    assert "Unhandled error for POST /simple_predict" in caplog.text


def test_simple_predict_calls_existing_prediction(
    client, advertisement_repository, valid_payload,
):
    advertisement = PredictionRequest(**valid_payload)
    advertisement_repository.get_prediction_data.return_value = advertisement
    service = Mock(spec=ModerationService)
    service.predict.return_value = False
    app.dependency_overrides[get_moderation_service] = lambda: service

    response = client.post("/simple_predict", params={"item_id": 10})

    assert response.status_code == 200
    assert response.json() is False
    service.predict.assert_called_once_with(advertisement)


@pytest.mark.parametrize("invalid_result", ["false", 1, None])
def test_simple_predict_validates_result(
    client, advertisement_repository, valid_payload, invalid_result,
):
    advertisement_repository.get_prediction_data.return_value = PredictionRequest(
        **valid_payload
    )
    service = Mock(spec=ModerationService)
    service.predict.return_value = invalid_result
    app.dependency_overrides[get_moderation_service] = lambda: service

    response = client.post("/simple_predict", params={"item_id": 10})

    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


def test_simple_predict_handles_prediction_failure(
    client, advertisement_repository, valid_payload,
):
    advertisement_repository.get_prediction_data.return_value = PredictionRequest(
        **valid_payload
    )
    service = Mock(spec=ModerationService)
    service.predict.side_effect = RuntimeError("prediction failed")
    app.dependency_overrides[get_moderation_service] = lambda: service

    response = client.post("/simple_predict", params={"item_id": 10})

    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


def test_simple_predict_openapi(client):
    operation = client.get("/openapi.json").json()["paths"]["/simple_predict"]["post"]

    assert set(operation["responses"]) == {"200", "400", "404", "500"}
    assert "requestBody" not in operation
    assert operation["parameters"][0]["name"] == "item_id"
    assert operation["parameters"][0]["in"] == "query"
    assert operation["parameters"][0]["required"] is True
    success_schema = operation["responses"]["200"]["content"]["application/json"]["schema"]
    assert success_schema["type"] == "boolean"

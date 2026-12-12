import json
from datetime import datetime
from unittest.mock import Mock

import pytest

from dependencies import get_moderation_task_repository
from main import app
from repositories.moderation_tasks import ModerationTaskRepository
from schemas import PredictionRequest
from services import prediction_audit


@pytest.fixture
def tasks(client):
    repository = Mock(spec=ModerationTaskRepository)
    app.dependency_overrides[get_moderation_task_repository] = lambda: repository
    return repository


@pytest.mark.parametrize(
    "payload",
    [{}, {"item_id": 0}, {"item_id": -1}, {"item_id": 2**31}, {"item_id": True},
     {"item_id": "1"}, {"item_id": 1.5}, {"item_id": 1, "extra": 1}],
)
def test_async_predict_rejects_invalid_item_id(client, tasks, payload):
    response = client.post("/async_predict", json=payload)

    assert response.status_code == 400
    assert response.json()["detail"]
    tasks.enqueue.assert_not_awaited()


@pytest.mark.parametrize("task_id", ["-1", "0", str(2**31), "1.5", "abc", "true"])
def test_moderation_result_rejects_invalid_task_id(client, tasks, task_id):
    response = client.get(f"/moderation_result/{task_id}")

    assert response.status_code == 400
    tasks.get_result.assert_not_awaited()


@pytest.mark.parametrize("endpoint", ["/simple_predict", "/predict"])
def test_successful_prediction_is_audited(
    client, advertisement_repository, valid_payload, audit_log, endpoint
):
    if endpoint == "/simple_predict":
        advertisement_repository.get_prediction_data.return_value = PredictionRequest(
            **valid_payload
        )
        response = client.post(endpoint, params={"item_id": valid_payload["item_id"]})
    else:
        response = client.post(endpoint, json=valid_payload)

    assert response.json() is False
    line, = audit_log.read_text(encoding="utf-8").splitlines()
    entry = json.loads(line)
    assert datetime.fromisoformat(entry.pop("timestamp")).utcoffset().total_seconds() == 0
    assert entry == {
        "endpoint": endpoint, "item_id": valid_payload["item_id"], "is_violation": False,
    }


def test_audit_failure_preserves_prediction_response(client, valid_payload, monkeypatch, caplog):
    write = Mock(side_effect=PermissionError("read-only directory"))
    monkeypatch.setattr(prediction_audit, "append_json_line", write)

    response = client.post("/predict", json=valid_payload)

    assert response.status_code == 200
    assert response.json() is False
    write.assert_called_once()
    assert "Could not write prediction audit" in caplog.text

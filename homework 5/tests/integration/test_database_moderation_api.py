import json
from datetime import datetime

import pytest

from moderation_events import REQUESTS_TOPIC

pytestmark = pytest.mark.integration


async def test_async_predict_creates_task_and_event(db_client, db_advertisement, db_connection):
    response = await db_client.post("/async_predict", json={"item_id": db_advertisement.id})

    assert response.status_code == 202
    task_id = response.json()["task_id"]
    assert response.json()["status"] == "pending"
    task = await db_connection.fetchrow(
        "SELECT item_id, status, created_at FROM moderation_results WHERE id = $1",
        task_id,
    )
    assert (task["item_id"], task["status"]) == (db_advertisement.id, "pending")
    event = await db_connection.fetchrow("SELECT event_id, topic, key, payload FROM outbox")
    assert event["topic"] == REQUESTS_TOPIC
    assert event["key"] == str(db_advertisement.id)
    payload = json.loads(event["payload"])
    assert payload["event_id"] == str(event["event_id"])
    assert payload["task_id"] == task_id
    assert payload["item_id"] == db_advertisement.id
    assert datetime.fromisoformat(payload["created_at"]) == task["created_at"]


async def test_async_predict_returns_404_for_missing_advertisement(db_client, db_connection):
    response = await db_client.post("/async_predict", json={"item_id": 1})

    assert response.status_code == 404
    assert await db_connection.fetchval("SELECT count(*) FROM moderation_results") == 0
    assert await db_connection.fetchval("SELECT count(*) FROM outbox") == 0


async def test_async_predict_rolls_back_task_if_outbox_insert_fails(
    db_client, db_advertisement, db_connection
):
    await db_connection.execute(
        "ALTER TABLE outbox ADD CONSTRAINT reject_moderation CHECK (topic <> 'moderation.requests')"
    )

    response = await db_client.post("/async_predict", json={"item_id": db_advertisement.id})

    assert response.status_code == 500
    assert await db_connection.fetchval("SELECT count(*) FROM moderation_results") == 0
    assert await db_connection.fetchval("SELECT count(*) FROM outbox") == 0


@pytest.mark.parametrize(
    ("status", "is_violation", "error"),
    [("pending", None, None), ("completed", False, None), ("failed", None, "model unavailable")],
)
async def test_moderation_result(db_client, db_connection, status, is_violation, error):
    task_id = await db_connection.fetchval(
        """
        INSERT INTO moderation_results (item_id, status, is_violation, error_message, processed_at)
        VALUES (1, $1, $2, $3, CASE WHEN $1 = 'pending' THEN NULL ELSE now() END)
        RETURNING id
        """,
        status, is_violation, error,
    )

    response = await db_client.get(f"/moderation_result/{task_id}")

    assert response.status_code == 200
    assert response.json() == {
        "task_id": task_id, "status": status, "is_violation": is_violation, "error_message": error,
    }


async def test_moderation_result_returns_404_for_missing_task(db_client):
    response = await db_client.get("/moderation_result/1")

    assert response.status_code == 404

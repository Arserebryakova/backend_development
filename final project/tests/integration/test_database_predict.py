import asyncio
import os

import pytest
from httpx import ASGITransport, AsyncClient

from main import app
from repositories.advertisements import AdvertisementRepository
from storage.advertisements import AdvertisementStorage

pytestmark = pytest.mark.integration


@pytest.mark.parametrize(
    "is_verified,images_qty,expected",
    [(True, 0, False), (True, 2, False), (False, 0, True), (False, 2, False)],
)
async def test_simple_predict_from_database(
    db_client,
    db_connection,
    db_advertisement,
    cache,
    is_verified,
    images_qty,
    expected,
):
    await db_connection.execute(
        "UPDATE users SET is_verified = $1 WHERE id = $2",
        is_verified, db_advertisement.seller_id,
    )
    await db_connection.execute(
        "UPDATE advertisements SET images_qty = $1 WHERE id = $2",
        images_qty, db_advertisement.id,
    )

    response = await db_client.post(
        "/simple_predict", params={"item_id": db_advertisement.id},
    )

    assert response.status_code == 200
    assert response.json() is expected
    assert (await cache.get_item(db_advertisement.id)).is_violation is expected


async def test_simple_predict_missing_item(db_client):
    response = await db_client.post("/simple_predict", params={"item_id": 2**31 - 1})

    assert response.status_code == 404
    assert response.json() == {"detail": "Advertisement not found"}


async def test_simple_predict_reloads_changed_inputs_on_cache_miss(
    db_client, db_connection, db_advertisement, cache,
):
    params = {"item_id": db_advertisement.id}
    first = await db_client.post("/simple_predict", params=params)
    await db_connection.execute(
        "UPDATE users SET is_verified = true WHERE id = $1",
        db_advertisement.seller_id,
    )

    await cache.delete_item(db_advertisement.id)
    second = await db_client.post("/simple_predict", params=params)

    assert first.json() is True
    assert second.json() is False


async def test_prediction_fetches_data_with_one_query(db_connection, db_advertisement):
    queries = []
    with db_connection.query_logger(queries.append):
        result = await AdvertisementRepository(AdvertisementStorage(db_connection)).get_prediction_data(
            db_advertisement.id
        )
    # asyncpg schedules logger callbacks on the event loop.
    await asyncio.sleep(0)

    assert result.item_id == db_advertisement.id
    assert len(queries) == 1
    assert "JOIN users" in queries[0].query


async def test_application_opens_and_closes_pool(test_database_url, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", test_database_url)
    monkeypatch.setenv("REDIS_URL", os.getenv("TEST_REDIS_URL", "redis://localhost:6379/0"))

    async with app.router.lifespan_context(app):
        pool = app.state.db_pool
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test",
        ) as client:
            response = await client.post(
                "/simple_predict", params={"item_id": 2**31 - 1},
            )
        assert response.status_code == 404
        assert not pool.is_closing()

    assert pool.is_closing()

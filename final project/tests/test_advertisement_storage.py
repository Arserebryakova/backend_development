from unittest.mock import AsyncMock

import pytest

from repositories.advertisements import AdvertisementRepository
from schemas import PredictionRequest
from storage.advertisements import AdvertisementStorage


async def test_prediction_data_uses_one_parameterized_join(valid_payload):
    connection = AsyncMock()
    connection.fetchrow.return_value = valid_payload

    result = await AdvertisementRepository(AdvertisementStorage(connection)).get_prediction_data(10)

    assert result == PredictionRequest(**valid_payload)
    connection.fetchrow.assert_awaited_once()
    query, item_id = connection.fetchrow.call_args.args
    assert "JOIN users" in query
    assert "WHERE a.id = $1" in query
    assert item_id == 10


async def test_prediction_data_returns_none_for_missing_item():
    connection = AsyncMock()
    connection.fetchrow.return_value = None

    assert await AdvertisementRepository(AdvertisementStorage(connection)).get_prediction_data(10) is None


async def test_prediction_data_propagates_database_failure():
    connection = AsyncMock()
    connection.fetchrow.side_effect = RuntimeError("database unavailable")

    with pytest.raises(RuntimeError, match="database unavailable"):
        await AdvertisementRepository(AdvertisementStorage(connection)).get_prediction_data(10)

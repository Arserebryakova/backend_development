from unittest.mock import Mock

import pytest

from services import moderation
from schemas import PredictionRequest
from services.moderation import ModerationService


@pytest.mark.parametrize(
    "is_verified,images_qty,expected",
    [(True, 0, False), (True, 2, False), (False, 0, True), (False, 2, False)],
)
async def test_model_prediction_and_delay(valid_payload, model_sleep, monkeypatch, is_verified, images_qty, expected):
    uniform = Mock(return_value=2.5)
    monkeypatch.setattr(moderation, 'uniform', uniform)
    service = ModerationService()
    valid_payload.update(is_verified_seller=is_verified, images_qty=images_qty)

    result = await service.predict(PredictionRequest(**valid_payload))

    assert result is expected
    uniform.assert_called_once_with(0.1, 6.0)
    model_sleep.assert_awaited_once_with(2.5)


async def test_settings_disable_limit_and_inject_failure(monkeypatch, valid_payload):
    monkeypatch.setenv("MODEL_MAX_CONCURRENCY", "0")
    monkeypatch.setenv("MODEL_DELAY_MIN_S", "0")
    monkeypatch.setenv("MODEL_DELAY_MAX_S", "0")
    monkeypatch.setenv("MODEL_FAILURE_RATE", "1")
    service = moderation.SyncModerationService()
    assert service.slots is None
    with pytest.raises(moderation.ModelError):
        await service.predict(PredictionRequest(**valid_payload))

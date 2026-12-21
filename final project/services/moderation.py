import asyncio
from asyncio import sleep
from random import random, uniform

from observability import metrics
from schemas import PredictionRequest
from settings import ModelSettings


class ModelError(Exception):
    pass


class ModelBusy(Exception):
    pass


class ModelTimeout(TimeoutError):
    pass


class ModerationService:
    def __init__(self, settings: ModelSettings | None = None) -> None:
        self.settings = settings or ModelSettings()

    async def predict(self, advertisement: PredictionRequest) -> bool:
        async with asyncio.timeout(self.settings.timeout_s):
            await sleep(uniform(self.settings.delay_min_s, self.settings.delay_max_s))
            if random() < self.settings.failure_rate:
                raise ModelError("Model unavailable")
            return not advertisement.is_verified_seller and advertisement.images_qty == 0


class SyncModerationService(ModerationService):
    """One instance for both synchronous routes. Cache hits bypass the semaphore."""

    def __init__(self, settings: ModelSettings | None = None) -> None:
        super().__init__(settings)
        limit = self.settings.max_concurrency
        self.slots = asyncio.Semaphore(limit) if limit else None

    async def predict(self, advertisement: PredictionRequest) -> bool:
        if self.slots is not None:
            try:
                async with asyncio.timeout(self.settings.queue_timeout_s):
                    await self.slots.acquire()
            except TimeoutError as exc:
                metrics.rejected.inc()
                raise ModelBusy from exc

        try:
            with metrics.model_in_flight.track_inprogress(), metrics.prediction_duration.time():
                result = await super().predict(advertisement)
        except TimeoutError as exc:
            metrics.predictions.labels("timeout").inc()
            raise ModelTimeout from exc
        except Exception:
            metrics.predictions.labels("error").inc()
            raise
        else:
            metrics.predictions.labels("violation" if result else "ok").inc()
            return result
        finally:
            if self.slots is not None:
                self.slots.release()

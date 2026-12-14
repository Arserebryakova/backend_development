from asyncio import sleep
from random import uniform

from schemas import PredictionRequest


class ModerationService:
    async def predict(self, advertisement: PredictionRequest) -> bool:
        await sleep(uniform(0.1, 6.0))
        return not advertisement.is_verified_seller and advertisement.images_qty == 0

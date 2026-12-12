import random
from asyncio import sleep

from repository import ItemRepository
from schemas import PredictRequest


class ModerationService:
    def __init__(self, repository: ItemRepository):
        self.repository = repository

    async def predict(self, advertisement: PredictRequest) -> bool:
        await sleep(random.uniform(0.1, 6.0))
        return not advertisement.is_verified_seller and advertisement.images_qty == 0

    async def simple_predict(self, item_id: int) -> bool:
        advertisement = await self.repository.get_for_prediction(item_id)
        if advertisement is None:
            raise LookupError("Item not found")
        return await self.predict(PredictRequest(**advertisement))

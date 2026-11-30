from repository import ItemRepository
from schemas import PredictRequest


class ModerationService:
    def __init__(self, repository: ItemRepository):
        self.repository = repository

    def predict(self, advertisement: PredictRequest) -> bool:
        return not advertisement.is_verified_seller and advertisement.images_qty == 0

    async def simple_predict(self, item_id: int) -> bool:
        advertisement = await self.repository.get_for_prediction(item_id)
        if advertisement is None:
            raise LookupError("Item not found")
        return self.predict(PredictRequest(**advertisement))

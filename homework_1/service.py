from repository import ModerationRepository
from schemas import PredictRequest


class ModerationService:
    def __init__(self, repository: ModerationRepository):
        self.repository = repository

    def predict(self, advertisement: PredictRequest) -> bool:
        return (
            not advertisement.is_verified_seller
            and advertisement.images_qty
            < self.repository.get_min_images_for_unverified_seller()
        )

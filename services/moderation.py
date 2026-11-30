from repositories.advertisements import AdvertisementRepository
from schemas import Advertisement


class ModerationService:
    def __init__(self, repository: AdvertisementRepository) -> None:
        self._repository = repository

    def predict(self, advertisement: Advertisement) -> bool:
        self._repository.save(advertisement)
        return self.has_violation(advertisement)

    @staticmethod
    def has_violation(advertisement: Advertisement) -> bool:
        return not advertisement.is_verified_seller and advertisement.images_qty == 0

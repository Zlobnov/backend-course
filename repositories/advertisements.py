from schemas import Advertisement


class AdvertisementRepository:
    def __init__(self) -> None:
        self._items: dict[int, Advertisement] = {}

    def save(self, advertisement: Advertisement) -> None:
        self._items[advertisement.item_id] = advertisement.model_copy()

    def get(self, item_id: int) -> Advertisement | None:
        advertisement = self._items.get(item_id)
        return advertisement.model_copy() if advertisement is not None else None

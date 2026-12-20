from repositories.cache import ResultCache, item_key, task_key
from repositories.postgres import ItemRepository
from repositories.tasks import TaskRepository
from services import moderation


class PredictionRepository:
    def __init__(self, cache: ResultCache, connect):
        self.cache = cache
        self.connect = connect

    async def get_task(self, task_id: int) -> dict | None:
        key = task_key(task_id)
        cached = await self.cache.get(key)
        if cached is not None:
            return cached
        async with self.connect() as conn, conn.transaction():
            # FOR SHARE держится до заполнения кэша: воркер сбросит ключ уже после SET.
            row = await TaskRepository(conn).get(task_id)
            if row is None:
                return None
            result = dict(row)
            await self.cache.set(key, result)
            return result

    async def predict_item(self, item_id: int) -> bool | None:
        key = item_key(item_id)
        cached = await self.cache.get(key)
        if cached is not None:
            return cached
        async with self.connect() as conn:
            ad = await ItemRepository(conn).get_for_prediction(item_id)
        if ad is None:
            return None

        result = await moderation.run_model(lambda: moderation.ModerationService.has_violation(ad))

        # /close мог выполниться, пока работала модель. Проверяем ещё раз
        # под блокировкой, чтобы не записать результат после удаления ключа.
        async with self.connect() as conn, conn.transaction():
            if await ItemRepository(conn).get_for_prediction(item_id, lock=True) is None:
                return None
            await self.cache.set(key, result)
            return result

    async def close(self, item_id: int) -> bool:
        async with self.connect() as conn, conn.transaction():
            item = await conn.fetchval(
                "UPDATE advertisements SET is_closed = true WHERE id = $1 RETURNING id", item_id
            )
            if item is None:
                return False
            tasks = await conn.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id
            )
            await self.cache.delete(item_key(item_id), *(task_key(t["id"]) for t in tasks))
            return True

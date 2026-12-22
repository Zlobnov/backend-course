from contextlib import asynccontextmanager

from repositories.cache import ResultCache
from repositories.postgres import ItemRepository
from repositories.tasks import TaskRepository
from services import moderation


class PredictionRepository:
    def __init__(self, cache: ResultCache, connect):
        self.cache = cache
        self.connect = connect

    @asynccontextmanager
    async def task_transaction(self):
        async with self.connect() as conn, conn.transaction():
            yield TaskRepository(conn)

    async def get_task(self, task_id: int) -> dict | None:
        cached = await self.cache.get_task(task_id)
        if cached is not None:
            return cached
        async with self.task_transaction() as tasks:
            # FOR SHARE держится до заполнения кэша: воркер сбросит ключ уже после SET.
            row = await tasks.get(task_id)
            if row is None:
                return None
            result = dict(row)
            await self.cache.set_task(task_id, result)
            return result

    async def complete_task(
        self, tasks: TaskRepository, task_id: int, item_id: int, result: bool
    ) -> float | None:
        elapsed = await tasks.complete(task_id, item_id, result)
        if elapsed is not None:
            await self.cache.delete_task(task_id)
        return elapsed

    async def fail_task(self, tasks: TaskRepository, task_id: int, error_message: str) -> float | None:
        elapsed = await tasks.fail(task_id, error_message)
        if elapsed is not None:
            await self.cache.delete_task(task_id)
        return elapsed

    async def predict_item(self, item_id: int) -> bool | None:
        cached = await self.cache.get_item(item_id)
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
            await self.cache.set_item(item_id, result)
            return result

    async def close(self, item_id: int) -> bool:
        async with self.connect() as conn, conn.transaction():
            if not await ItemRepository(conn).close(item_id):
                return False
            task_ids = await TaskRepository(conn).delete_for_item(item_id)
            await self.cache.delete_item(item_id, task_ids)
            return True

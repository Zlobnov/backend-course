import json
import logging
import os
from contextlib import asynccontextmanager, contextmanager

from prometheus_client import Counter
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)
requests = Counter("cache_requests_total", "Cache lookups and operation errors", ["result"])
for outcome in ("hit", "miss", "error"):
    requests.labels(outcome)

# Статус сбрасывается сразу при записи. Пять минут ограничивают время хранения редко читаемых ключей.
TTL_SECONDS = 300


@contextmanager
def tolerate_errors(operation: str):
    try:
        yield
    except (RedisError, OSError, ValueError) as error:
        requests.labels("error").inc()
        logger.warning("Redis %s недоступен: %s", operation, error)


class ResultCache:
    def __init__(self, client: Redis):
        self.client = client

    @staticmethod
    def _task_key(task_id: int) -> str:
        return f"moderation:task:{task_id}"

    @staticmethod
    def _item_key(item_id: int) -> str:
        return f"moderation:item:{item_id}"

    async def get_task(self, task_id: int) -> dict | None:
        return await self._get(self._task_key(task_id))

    async def set_task(self, task_id: int, value: dict) -> None:
        await self._set(self._task_key(task_id), value)

    async def delete_task(self, task_id: int) -> None:
        with tolerate_errors("DEL"):
            await self.client.delete(self._task_key(task_id))

    async def get_item(self, item_id: int) -> bool | None:
        return await self._get(self._item_key(item_id))

    async def set_item(self, item_id: int, value: bool) -> None:
        await self._set(self._item_key(item_id), value)

    async def delete_item(self, item_id: int, task_ids: list[int]) -> None:
        with tolerate_errors("DEL"):
            await self.client.delete(self._item_key(item_id), *(self._task_key(t) for t in task_ids))

    async def _get(self, key: str):
        with tolerate_errors("GET"):
            raw = await self.client.get(key)
            value = json.loads(raw) if raw is not None else None
            requests.labels("hit" if raw is not None else "miss").inc()
            return value
        return None

    async def _set(self, key: str, value):
        with tolerate_errors("SET"):
            await self.client.set(key, json.dumps(value, ensure_ascii=False), ex=TTL_SECONDS)


@asynccontextmanager
async def open_cache():
    url = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
    async with Redis.from_url(
        url, socket_timeout=0.15, socket_connect_timeout=0.15, retry=Retry(NoBackoff(), 0)
    ) as client:
        yield ResultCache(client)

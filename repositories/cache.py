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


def task_key(task_id: int) -> str:
    return f"moderation:task:{task_id}"


def item_key(item_id: int) -> str:
    return f"moderation:item:{item_id}"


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

    async def get(self, key: str):
        with tolerate_errors("GET"):
            raw = await self.client.get(key)
            value = json.loads(raw) if raw is not None else None
            requests.labels("hit" if raw is not None else "miss").inc()
            return value
        return None

    async def set(self, key: str, value):
        with tolerate_errors("SET"):
            await self.client.set(key, json.dumps(value, ensure_ascii=False), ex=TTL_SECONDS)

    async def delete(self, *keys: str):
        with tolerate_errors("DEL"):
            await self.client.delete(*keys)


@asynccontextmanager
async def open_cache():
    url = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
    async with Redis.from_url(
        url, socket_timeout=0.15, socket_connect_timeout=0.15, retry=Retry(NoBackoff(), 0)
    ) as client:
        yield ResultCache(client)

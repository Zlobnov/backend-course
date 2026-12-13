import json
import os
from contextlib import asynccontextmanager

from redis.asyncio import Redis

# Статус сбрасывается сразу при записи. Пять минут ограничивают время хранения редко читаемых ключей.
TTL_SECONDS = 300


def task_key(task_id: int) -> str:
    return f"moderation:task:{task_id}"


def item_key(item_id: int) -> str:
    return f"moderation:item:{item_id}"


class ResultCache:
    def __init__(self, client: Redis):
        self.client = client

    async def get(self, key: str):
        raw = await self.client.get(key)
        return json.loads(raw) if raw is not None else None

    async def set(self, key: str, value):
        await self.client.set(key, json.dumps(value, ensure_ascii=False), ex=TTL_SECONDS)

    async def delete(self, *keys: str):
        await self.client.delete(*keys)


@asynccontextmanager
async def open_cache():
    url = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
    async with Redis.from_url(url, socket_timeout=2, socket_connect_timeout=2) as client:
        yield ResultCache(client)

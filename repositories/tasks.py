import json
from uuid import uuid4

import asyncpg

from jobs.kafka import REQUESTS
from services.tracing import trace_id


class TaskRepository:
    def __init__(self, connection: asyncpg.Connection):
        self.connection = connection

    async def create(self, item_id: int) -> int | None:
        async with self.connection.transaction():
            # Параллельные запросы по одному объявлению попадают в outbox по очереди.
            item = await self.connection.fetchval(
                "SELECT id FROM advertisements WHERE id = $1 AND NOT is_closed FOR NO KEY UPDATE", item_id
            )
            if item is None:
                return None
            task = await self.connection.fetchrow(
                "INSERT INTO moderation_results (item_id) VALUES ($1) RETURNING id, created_at",
                item_id,
            )
            event_id = uuid4()
            payload = {
                "event_id": str(event_id), "task_id": task["id"],
                "item_id": item_id, "created_at": task["created_at"].isoformat(),
            }
            await self.connection.execute(
                "INSERT INTO outbox (event_id, topic, key, payload, trace_id) "
                "VALUES ($1, $2, $3, $4, $5)",
                event_id, REQUESTS, str(item_id), json.dumps(payload), trace_id.get(),
            )
            return task["id"]

    async def get(self, task_id: int) -> asyncpg.Record | None:
        return await self.connection.fetchrow(
            "SELECT id AS task_id, status, is_violation, error_message "
            "FROM moderation_results WHERE id = $1 FOR SHARE", task_id,
        )

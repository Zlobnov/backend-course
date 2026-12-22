import json
from uuid import UUID, uuid4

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

    async def delete_for_item(self, item_id: int) -> list[int]:
        rows = await self.connection.fetch(
            "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id
        )
        return [row["id"] for row in rows]

    async def is_processed(self, event_id: UUID) -> bool:
        return await self.connection.fetchval(
            "SELECT EXISTS(SELECT 1 FROM processed_events WHERE event_id = $1)", event_id,
        )

    async def claim_event(self, event_id: UUID) -> bool:
        inserted = await self.connection.fetchval(
            "INSERT INTO processed_events (event_id) VALUES ($1) "
            "ON CONFLICT DO NOTHING RETURNING event_id", event_id,
        )
        return inserted is not None

    async def get_for_worker(self, task_id: int) -> asyncpg.Record | None:
        return await self.connection.fetchrow(
            "SELECT item_id, status FROM moderation_results WHERE id = $1", task_id,
        )

    async def complete(self, task_id: int, item_id: int, result: bool) -> float | None:
        return await self.connection.fetchval(
            "UPDATE moderation_results SET status = 'completed', "
            "is_violation = $2, processed_at = clock_timestamp() "
            "WHERE id = $1 AND status = 'pending' AND item_id = $3 "
            "RETURNING extract(epoch FROM processed_at - created_at)::float8",
            task_id, result, item_id,
        )

    async def fail(self, task_id: int, error_message: str) -> float | None:
        return await self.connection.fetchval(
            "UPDATE moderation_results SET status = 'failed', error_message = $2, "
            "processed_at = clock_timestamp() WHERE id = $1 AND status = 'pending' "
            "RETURNING extract(epoch FROM processed_at - created_at)::float8",
            task_id, error_message,
        )

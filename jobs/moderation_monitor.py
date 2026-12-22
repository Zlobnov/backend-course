import asyncio
import fcntl
import json
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg

from database import get_database_url


async def collect(connection) -> dict:
    row = await connection.fetchrow("""
        SELECT count(*) FILTER (WHERE status = 'pending') AS pending_count,
               coalesce(extract(epoch FROM now() - min(created_at)
                   FILTER (WHERE status = 'pending')), 0)::float8 AS oldest_pending_seconds,
               count(*) FILTER (WHERE status = 'failed'
                   AND processed_at >= now() - interval '1 hour') AS failed_last_hour,
               (SELECT count(*) FROM outbox WHERE published_at IS NULL) AS outbox_count,
               (SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8
                FROM outbox WHERE published_at IS NULL) AS oldest_outbox_seconds
        FROM moderation_results
    """)
    return {**dict(row), "alert": row["oldest_pending_seconds"] > 600, "ok": True}


async def run(log_path=Path("logs/moderation_monitor.log"), lock_path=Path("logs/monitor.lock")):
    log_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        try:
            connection = await asyncpg.connect(get_database_url(), timeout=5)
            try:
                record = await collect(connection)
            finally:
                await connection.close()
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            record = {"ok": False, "error": str(error) or type(error).__name__}
        record["time"] = datetime.now(timezone.utc).isoformat()
        record["trace_id"] = uuid4().hex
        with log_path.open("a", encoding="utf-8") as log:
            log.write(json.dumps(record, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    asyncio.run(run())

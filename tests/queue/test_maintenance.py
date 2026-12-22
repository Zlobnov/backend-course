import fcntl
import json
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

from database import get_database_url
from jobs import moderation_monitor as monitor
from jobs import outbox_cleanup
from jobs.outbox_cleanup import cleanup


pytestmark = pytest.mark.anyio


@pytest.mark.integration
async def test_queue_age_and_failure_window(connection, client, item_id):
    for _ in range(4):
        response = await client.post("/async_predict", json={"item_id": item_id})
        assert response.status_code in (200, 202)
    ids = await connection.fetch("SELECT id FROM moderation_results ORDER BY id")
    await connection.execute(
        """UPDATE moderation_results SET created_at = now() - interval '11 minutes' WHERE id = $1""",
        ids[0]["id"],
    )
    for task, age in [(ids[2], "30 minutes"), (ids[3], "2 hours")]:
        await connection.execute(
            """UPDATE moderation_results SET status = 'failed', error_message = 'missing item',
                      processed_at = now() - $2::text::interval WHERE id = $1""",
            task["id"], age,
        )
    await connection.execute(
        """UPDATE outbox SET published_at = now() WHERE payload->>'task_id' = $1""",
        str(ids[0]["id"]),
    )
    await connection.execute(
        """UPDATE outbox SET created_at = now() - interval '8 minutes'
           WHERE payload->>'task_id' = $1""",
        str(ids[1]["id"]),
    )
    report = await monitor.collect(connection)
    assert report["ok"] and report["alert"]
    assert report["pending_count"] == 2 and report["outbox_count"] == 3
    assert 659 <= report["oldest_pending_seconds"] < 665
    assert 479 <= report["oldest_outbox_seconds"] < 485
    assert report["failed_last_hour"] == 1


@pytest.mark.integration
async def test_empty_queues_do_not_alert(connection):
    report = await monitor.collect(connection)
    assert report["ok"] and not report["alert"]
    assert report["pending_count"] == report["outbox_count"] == report["failed_last_hour"] == 0


async def test_monitor_reports_unavailable_database(tmp_path, monkeypatch):
    monkeypatch.setattr(monitor.asyncpg, "connect", AsyncMock(side_effect=OSError("database unavailable")))
    log = tmp_path / "monitor.log"
    await monitor.run(log, tmp_path / "monitor.lock")
    line, = log.read_text().splitlines()
    report = json.loads(line)
    assert report["trace_id"]
    assert report["ok"] is False
    assert "database unavailable" in report["error"]


async def test_monitor_skips_if_another_process_holds_lock(tmp_path, monkeypatch):
    connect = AsyncMock()
    monkeypatch.setattr(monitor.asyncpg, "connect", connect)
    log = tmp_path / "monitor.log"
    lock = tmp_path / "monitor.lock"
    with lock.open("a") as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        await monitor.run(log, lock)
    connect.assert_not_awaited()
    assert not log.exists() or not log.read_text()


@pytest.mark.integration
async def test_cleanup_retains_recent_and_unpublished_events(connection, client, item_id):
    for _ in range(3):
        response = await client.post("/async_predict", json={"item_id": item_id})
        assert response.status_code in (200, 202)
    first, second, third = [r["event_id"] for r in await connection.fetch("SELECT event_id FROM outbox")]
    await connection.execute(
        """UPDATE outbox SET published_at = now() - interval '25 hours' WHERE event_id = $1""", first
    )
    await connection.execute("UPDATE outbox SET published_at = now() WHERE event_id = $1", second)
    await connection.execute(
        """UPDATE outbox SET created_at = now() - interval '2 days' WHERE event_id = $1""", third
    )
    old_id, recent_id = uuid4(), uuid4()
    await connection.execute(
        """INSERT INTO processed_events(event_id, processed_at)
           VALUES ($1, now() - interval '8 days'), ($2, now() - interval '6 days')""",
        old_id, recent_id,
    )
    assert await cleanup(connection)
    assert {r["event_id"] for r in await connection.fetch("SELECT event_id FROM outbox")} == {second, third}
    assert [r["event_id"] for r in await connection.fetch("SELECT event_id FROM processed_events")] == [recent_id]


@pytest.mark.integration
async def test_cleanup_skips_while_another_session_owns_lock(connection, monkeypatch):
    lock_key = uuid4().int % (2**63 - 1)
    monkeypatch.setattr(outbox_cleanup, "CLEANUP_LOCK", lock_key)
    owner = await asyncpg.connect(get_database_url())
    try:
        assert await owner.fetchval("SELECT pg_try_advisory_lock($1::bigint)", lock_key)
        assert not await cleanup(connection)
    finally:
        await owner.close()
    assert await cleanup(connection)

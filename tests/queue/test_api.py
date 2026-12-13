import json
from datetime import datetime
from uuid import UUID

import asyncpg
import pytest

from services import audit


pytestmark = [pytest.mark.anyio, pytest.mark.integration, pytest.mark.usefixtures("fast_model")]


async def test_new_task_and_outbox(client, connection, item_id):
    response = await client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code in (200, 202)
    task_id = response.json()["task_id"]
    assert response.json() == {"task_id": task_id, "status": "pending"}
    task = await connection.fetchrow("SELECT * FROM moderation_results WHERE id = $1", task_id)
    assert task["item_id"] == item_id
    assert task["status"] == "pending"
    assert task["is_violation"] is None
    assert task["processed_at"] is None

    row = await connection.fetchrow("SELECT * FROM outbox")
    assert row["topic"] == "moderation.requests"
    assert row["key"] == str(item_id)
    assert row["published_at"] is None
    payload = json.loads(row["payload"])
    assert payload["item_id"] == item_id
    assert payload["task_id"] == task_id
    assert UUID(payload["event_id"]) == row["event_id"]
    assert datetime.fromisoformat(payload["created_at"])


async def test_unknown_item(client, connection, item_id):
    await connection.execute("DELETE FROM advertisements WHERE id = $1", item_id)
    response = await client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 404
    assert await connection.fetchval("SELECT count(*) FROM moderation_results") == 0
    assert await connection.fetchval("SELECT count(*) FROM outbox") == 0


@pytest.mark.parametrize("body", [{}, {"item_id": None}, {"item_id": "abc"},
                                  {"item_id": 0}, {"item_id": -1}, {"item_id": 2**31}])
async def test_invalid_item_id(client, body):
    assert (await client.post("/async_predict", json=body)).status_code == 400


@pytest.mark.parametrize(("status", "result", "error"),
                         [("pending", None, None), ("completed", True, None),
                          ("failed", None, "объявление удалено")])
async def test_result_status(client, connection, event, status, result, error):
    task_id = event["task_id"]
    await connection.execute(
        """UPDATE moderation_results
           SET status = $2, is_violation = $3, error_message = $4
           WHERE id = $1""",
        task_id, status, result, error,
    )
    response = await client.get(f"/moderation_result/{task_id}")
    assert response.status_code == 200
    assert response.json() == {
        "task_id": task_id, "status": status, "is_violation": result, "error_message": error,
    }


@pytest.mark.parametrize(("task_id", "expected"), [("1", 404), ("0", 400), ("abc", 400),
                                                    ("2147483648", 400)])
async def test_unknown_or_invalid_task(client, task_id, expected):
    assert (await client.get(f"/moderation_result/{task_id}")).status_code == expected


async def test_outbox_failure_rolls_back_task(client, connection, item_id):
    await connection.execute("ALTER TABLE outbox ADD CHECK (false)")
    with pytest.raises(asyncpg.CheckViolationError):
        await client.post("/async_predict", json={"item_id": item_id})
    assert await connection.fetchval("SELECT count(*) FROM moderation_results") == 0
    assert await connection.fetchval("SELECT count(*) FROM outbox") == 0


async def test_prediction_audit(client, item_id, tmp_path, monkeypatch):
    path = tmp_path / "predictions.jsonl"
    monkeypatch.setattr(audit, "AUDIT_PATH", path)
    response = await client.post("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 200
    payload = {
        "seller_id": 3, "item_id": 99, "is_verified_seller": True, "name": "Стол",
        "description": "С ящиками", "category": 1, "images_qty": 3,
    }
    assert (await client.post("/predict", json=payload)).status_code == 200
    entries = [json.loads(line) for line in path.read_text().splitlines()]
    assert [(r["endpoint"], r["item_id"], r["is_violation"]) for r in entries] == [
        ("/simple_predict", item_id, True), ("/predict", 99, False),
    ]
    assert all(datetime.fromisoformat(r["time"]) for r in entries)


async def test_audit_error_does_not_change_prediction(client, item_id, tmp_path, monkeypatch):
    monkeypatch.setattr(audit, "AUDIT_PATH", tmp_path)  # Opening a directory as a file fails.
    response = await client.post("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 200
    assert response.json() is True

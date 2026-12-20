import argparse
import asyncio
import json
from pathlib import Path

from database import open_connection

ITEMS = Path(__file__).resolve().parents[1] / "load" / "items.json"


async def seed(count: int) -> None:
    async with open_connection() as connection:
        rows = await connection.fetch(
            """
            WITH seller AS (
                INSERT INTO users (first_name, last_name, is_verified, violations_qty)
                VALUES ('Тестовый', 'Продавец', false, 0)
                RETURNING id
            )
            INSERT INTO advertisements (seller_id, name, description, category, images_qty)
            SELECT seller.id, 'Лот ' || n, 'Нагрузочный тест', 1, n % 4
            FROM seller CROSS JOIN generate_series(1, $1::integer) AS series(n)
            RETURNING id
            """,
            count,
        )
    ITEMS.write_text(json.dumps([row["id"] for row in rows]), encoding="utf-8")
    print(f"Создано объявлений — {len(rows)}. Идентификаторы записаны в {ITEMS}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=1000)
    args = parser.parse_args()
    if args.count < 1:
        parser.error("--count должен быть положительным")
    asyncio.run(seed(args.count))

import argparse
import asyncio
import json
from pathlib import Path

import asyncpg

from database import database_url

ITEMS = Path(__file__).resolve().parents[1] / "load" / "items.json"


async def seed(count: int) -> None:
    connection = await asyncpg.connect(database_url(), timeout=5)
    try:
        rows = await connection.fetch(
            """
            WITH seller AS (
                INSERT INTO users (first_name, last_name, is_verified)
                VALUES ('Анна', 'Иванова', false) RETURNING id
            )
            INSERT INTO advertisements (seller_id, name, description, category, images_qty)
            SELECT seller.id, 'Велосипед ' || n, 'Городской велосипед', 2, (n - 1) % 4
            FROM seller CROSS JOIN generate_series(1, $1::integer) AS n
            RETURNING id
            """,
            count,
        )
    finally:
        await connection.close()
    ids = [row["id"] for row in rows]
    ITEMS.write_text(json.dumps(ids), encoding="utf-8")
    print(f"Создано объявлений: {len(ids)}. Первое item_id = {ids[0]}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=1000)
    args = parser.parse_args()
    if args.count < 1:
        parser.error("--count must be positive")
    asyncio.run(seed(args.count))

import argparse
import asyncio
import json
from pathlib import Path

import asyncpg

from clients.postgres import database_url
from repositories.advertisements import AdvertisementRepository
from repositories.users import UserRepository
from schemas import UserCreate
from storage.advertisements import AdvertisementStorage
from storage.users import UserStorage

ITEMS = Path(__file__).resolve().parents[1] / "load" / "items.json"


async def seed(count: int) -> None:
    connection = await asyncpg.connect(database_url(), timeout=5)
    try:
        async with connection.transaction():
            users = UserRepository(UserStorage(connection))
            ads = AdvertisementRepository(AdvertisementStorage(connection))
            seller = await users.create(UserCreate(
                first_name="Анна", last_name="Иванова", is_verified=False,
            ))
            ids = await ads.create_batch(seller.id, count)
    finally:
        await connection.close()
    ITEMS.write_text(json.dumps(ids), encoding="utf-8")
    print(f"Создано объявлений: {len(ids)}. Первое item_id = {ids[0]}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=1000)
    args = parser.parse_args()
    if args.count < 1:
        parser.error("--count must be positive")
    asyncio.run(seed(args.count))

import os
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from unittest.mock import AsyncMock, Mock
from urllib.parse import urlsplit
from uuid import uuid4

import asyncpg
import psycopg2
import pytest
from httpx import ASGITransport, AsyncClient
from psycopg2 import sql
from redis.asyncio import Redis

from main import app
from repositories.advertisements import AdvertisementRepository
from repositories.users import UserRepository
from schemas import AdvertisementCreate, UserCreate
from settings import DEFAULT_DATABASE_URL
from storage.advertisements import AdvertisementStorage
from storage.redis import PredictionCache
from storage.users import UserStorage

PROJECT_DIR = Path(__file__).resolve().parents[2]


def migrate(database_url: str) -> None:
    result = subprocess.run(
        [
            sys.executable, "-m", "pgmigrate",
            "-d", str(PROJECT_DIR / "db"),
            "-c", database_url, "-t", "latest", "migrate",
        ],
        capture_output=True, text=True, timeout=30,
    )
    assert result.returncode == 0, result.stderr


@pytest.fixture(scope="session")
def test_database_url():
    admin_url = os.getenv("TEST_DATABASE_URL", DEFAULT_DATABASE_URL)
    database_name = f"hw_test_{uuid4().hex}"
    database_url = urlsplit(admin_url)._replace(path=f"/{database_name}").geturl()
    with closing(psycopg2.connect(admin_url, connect_timeout=5)) as admin:
        admin.autocommit = True
        with admin.cursor() as cursor:
            cursor.execute(
                sql.SQL("CREATE DATABASE {} TEMPLATE template0").format(
                    sql.Identifier(database_name)
                )
            )
        try:
            migrate(database_url)
            # pgmigrate tracks applied migrations: a second run must be a no-op.
            migrate(database_url)
            yield database_url
        finally:
            with admin.cursor() as cursor:
                cursor.execute(
                    sql.SQL("DROP DATABASE {} WITH (FORCE)").format(
                        sql.Identifier(database_name)
                    )
                )


@pytest.fixture
async def db_connection(test_database_url):
    connection = await asyncpg.connect(test_database_url, timeout=5)
    transaction = connection.transaction()
    await transaction.start()
    try:
        yield connection
    finally:
        try:
            await transaction.rollback()
        finally:
            await connection.close()


@pytest.fixture
def users(db_connection):
    return UserRepository(UserStorage(db_connection))


@pytest.fixture
def advertisements(db_connection):
    return AdvertisementRepository(AdvertisementStorage(db_connection))


@pytest.fixture
async def db_user(users):
    user = UserCreate(
        first_name="Анна", last_name="Иванова", is_verified=False, violations_qty=2,
    )
    return await users.create(user)


@pytest.fixture
async def db_advertisement(advertisements, db_user):
    advertisement = AdvertisementCreate(
        seller_id=db_user.id,
        name="Велосипед",
        description="Городской велосипед в хорошем состоянии",
        category=2,
        images_qty=0,
    )
    return await advertisements.create(advertisement)


@pytest.fixture
def pool(db_connection):
    pool = Mock(spec=asyncpg.Pool)
    pool.acquire = AsyncMock(return_value=db_connection)
    pool.release = AsyncMock()
    return pool


@pytest.fixture
async def cache():
    url = os.getenv("TEST_REDIS_URL", "redis://localhost:6379/0")
    async with Redis.from_url(url) as client:
        prefix = f"test:{uuid4().hex}"
        try:
            yield PredictionCache(client, prefix)
        finally:
            keys = [key async for key in client.scan_iter(match=f"{prefix}:*")]
            if keys:
                await client.delete(*keys)


@pytest.fixture
async def db_client(pool, cache, monkeypatch):
    monkeypatch.setattr(app.state, "db_pool", pool, raising=False)
    monkeypatch.setattr(app.state, "prediction_cache", cache, raising=False)
    transport = ASGITransport(app=app, raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        yield client

import os
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

import asyncpg
import psycopg2
import pytest
from httpx import ASGITransport, AsyncClient
from psycopg2 import sql

from database import DEFAULT_DATABASE_URL
from dependencies import get_connection, get_prediction_repository
from main import app
from repositories.advertisements import AdvertisementRepository
from repositories.users import UserRepository
from schemas import AdvertisementCreate, UserCreate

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
    return UserRepository(db_connection)


@pytest.fixture
def advertisements(db_connection):
    return AdvertisementRepository(db_connection)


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
async def db_client(db_connection, repository):
    async def connection_override():
        yield db_connection

    previous = app.dependency_overrides.copy()
    app.dependency_overrides[get_connection] = connection_override
    app.dependency_overrides[get_prediction_repository] = lambda: repository
    try:
        # Share the fixture's connection and transaction on the same event loop.
        transport = ASGITransport(app=app, raise_app_exceptions=False)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            yield client
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(previous)

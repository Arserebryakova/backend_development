import asyncpg
import pytest

from schemas import AdvertisementCreate, UserCreate

pytestmark = pytest.mark.integration


async def test_create_and_get_user(users, db_user):
    assert db_user.id > 0
    assert db_user.first_name == "Анна"
    assert db_user.last_name == "Иванова"
    assert db_user.is_verified is False
    assert db_user.violations_qty == 2
    assert await users.get(db_user.id) == db_user


async def test_user_defaults_to_zero_violations(users):
    user = await users.create(UserCreate(
        first_name="Иван", last_name="Петров", is_verified=True,
    ))

    assert user.violations_qty == 0
    assert (await users.get(user.id)).is_verified is True


async def test_get_missing_user(users):
    assert await users.get(2**31 - 1) is None


async def test_create_advertisement(db_connection, db_user, db_advertisement):
    stored = await db_connection.fetchrow(
        "SELECT * FROM advertisements WHERE id = $1", db_advertisement.id,
    )

    assert db_advertisement.id > 0
    assert dict(stored) == db_advertisement.model_dump()
    assert stored["seller_id"] == db_user.id


async def test_get_all_prediction_fields(advertisements, db_user, db_advertisement):
    prediction = await advertisements.get_prediction_data(db_advertisement.id)

    assert prediction.model_dump() == {
        "seller_id": db_user.id,
        "is_verified_seller": False,
        "item_id": db_advertisement.id,
        "name": "Велосипед",
        "description": "Городской велосипед в хорошем состоянии",
        "category": 2,
        "images_qty": 0,
    }


async def test_join_uses_the_correct_seller(users, advertisements, db_advertisement):
    other_user = await users.create(UserCreate(
        first_name="Иван", last_name="Петров", is_verified=True,
    ))
    other_item = await advertisements.create(AdvertisementCreate(
        seller_id=other_user.id, name="Стол", description="Деревянный стол",
        category=1, images_qty=3,
    ))

    first = await advertisements.get_prediction_data(db_advertisement.id)
    second = await advertisements.get_prediction_data(other_item.id)

    assert first.seller_id != second.seller_id
    assert first.is_verified_seller is False
    assert second.seller_id == other_user.id
    assert second.is_verified_seller is True
    assert second.name == "Стол"
    assert second.images_qty == 3


async def test_get_missing_advertisement(advertisements):
    assert await advertisements.get_prediction_data(2**31 - 1) is None


async def test_foreign_key_prevents_advertisement_without_user(advertisements):
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await advertisements.create(AdvertisementCreate(
            seller_id=2**31 - 1, name="Стол", description="Деревянный стол",
            category=1, images_qty=1,
        ))


async def test_foreign_key_prevents_deleting_seller(db_connection, db_advertisement):
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await db_connection.execute(
            "DELETE FROM users WHERE id = $1", db_advertisement.seller_id,
        )


async def test_database_rejects_negative_violations(db_connection):
    with pytest.raises(asyncpg.CheckViolationError):
        await db_connection.execute(
            """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ('Anna', 'Ivanova', false, $1)
            """,
            -1,
        )


@pytest.mark.parametrize("category,images_qty", [(0, 1), (-1, 1), (1, -1)])
async def test_database_rejects_invalid_item_numbers(
    db_connection, db_user, category, images_qty,
):
    with pytest.raises(asyncpg.CheckViolationError):
        await db_connection.execute(
            """
            INSERT INTO advertisements
                (seller_id, name, description, category, images_qty)
            VALUES ($1, 'Table', 'Wooden table', $2, $3)
            """,
            db_user.id, category, images_qty,
        )


@pytest.mark.parametrize("name", ["", "   "])
async def test_database_rejects_blank_item_name(db_connection, db_user, name):
    with pytest.raises(asyncpg.CheckViolationError):
        await db_connection.execute(
            """
            INSERT INTO advertisements
                (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, 'Wooden table', 1, 0)
            """,
            db_user.id, name,
        )


async def test_database_requires_verified_flag(db_connection):
    with pytest.raises(asyncpg.NotNullViolationError):
        await db_connection.execute(
            "INSERT INTO users (first_name, last_name) VALUES ('Anna', 'Ivanova')"
        )

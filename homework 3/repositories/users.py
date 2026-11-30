import asyncpg

from schemas import User, UserCreate


class UserRepository:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self._connection = connection

    async def create(self, user: UserCreate) -> User:
        row = await self._connection.fetchrow(
            """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ($1, $2, $3, $4)
            RETURNING id, first_name, last_name, is_verified, violations_qty
            """,
            user.first_name,
            user.last_name,
            user.is_verified,
            user.violations_qty,
        )
        return User(**dict(row))

    async def get(self, user_id: int) -> User | None:
        row = await self._connection.fetchrow(
            """
            SELECT id, first_name, last_name, is_verified, violations_qty
            FROM users WHERE id = $1
            """,
            user_id,
        )
        return User(**dict(row)) if row is not None else None

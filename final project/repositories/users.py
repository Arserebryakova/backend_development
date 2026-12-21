from schemas import User, UserCreate
from storage.users import UserStorage


class UserRepository:
    def __init__(self, storage: UserStorage) -> None:
        self._storage = storage

    async def create(self, user: UserCreate) -> User:
        return User(**dict(await self._storage.create(user)))

    async def get(self, user_id: int) -> User | None:
        row = await self._storage.get(user_id)
        return User(**dict(row)) if row is not None else None

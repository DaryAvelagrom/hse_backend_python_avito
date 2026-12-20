from contextlib import asynccontextmanager

import asyncpg

from clients.postgres import acquire


class UserRepository:
    def __init__(self, connection: asyncpg.Connection):
        self.connection = connection

    async def create(
        self, first_name: str, last_name: str, is_verified: bool, violations_qty: int = 0
    ):
        return await self.connection.fetchrow(
            """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ($1, $2, $3, $4)
            RETURNING *
            """,
            first_name, last_name, is_verified, violations_qty,
        )

    async def get(self, user_id: int):
        return await self.connection.fetchrow(
            "SELECT * FROM users WHERE id = $1", user_id
        )


class ItemRepository:
    def __init__(self, connection: asyncpg.Connection):
        self.connection = connection

    async def create(
        self, seller_id: int, name: str, description: str, category: int, images_qty: int
    ):
        return await self.connection.fetchrow(
            """
            INSERT INTO advertisements (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING *
            """,
            seller_id, name, description, category, images_qty,
        )

    async def get_for_prediction(self, item_id: int):
        return await self.connection.fetchrow(
            """
            SELECT i.id AS item_id, i.seller_id, i.name, i.description,
                   i.category, i.images_qty, u.is_verified AS is_verified_seller
            FROM advertisements AS i
            JOIN users AS u ON u.id = i.seller_id
            WHERE i.id = $1 AND NOT i.is_closed
            """,
            item_id,
        )


class PooledItems:
    def __init__(self, pool):
        self.pool = pool

    async def get_for_prediction(self, item_id):
        async with acquire(self.pool) as connection:
            return await ItemRepository(connection).get_for_prediction(item_id)


    @asynccontextmanager
    async def guard_cache_write(self, item_id):
        # A concurrent close either wins before this check or invalidates our write.
        async with acquire(self.pool) as conn, conn.transaction():
            yield await conn.fetchval(
                "SELECT true FROM advertisements WHERE id=$1 AND NOT is_closed FOR SHARE",
                item_id,
            )

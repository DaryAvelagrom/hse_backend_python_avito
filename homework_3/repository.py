from uuid import uuid4

import asyncpg

from schemas import ModerationEvent
from settings import MODERATION_TOPIC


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
            INSERT INTO items (seller_id, name, description, category, images_qty)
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
            FROM items AS i
            JOIN users AS u ON u.id = i.seller_id
            WHERE i.id = $1
            """,
            item_id,
        )


class ModerationRepository:
    def __init__(self, connection: asyncpg.Connection):
        self.connection = connection

    async def create_task(self, item_id: int):
        async with self.connection.transaction():
            task = await self.connection.fetchrow(
                """
                INSERT INTO moderation_results (item_id)
                SELECT id FROM items WHERE id = $1 FOR KEY SHARE
                RETURNING id AS task_id, status, created_at
                """,
                item_id,
            )
            if task is None:
                return None

            event = ModerationEvent(
                event_id=uuid4(), task_id=task["task_id"],
                item_id=item_id, created_at=task["created_at"],
            )
            await self.connection.execute(
                "INSERT INTO outbox (event_id, topic, key, payload) VALUES ($1, $2, $3, $4)",
                event.event_id, MODERATION_TOPIC, str(item_id), event.model_dump_json(),
            )
            return task

    async def get_result(self, task_id: int):
        return await self.connection.fetchrow(
            """
            SELECT id AS task_id, status, is_violation, error_message
            FROM moderation_results WHERE id = $1
            """,
            task_id,
        )

import logging
from uuid import uuid4

import asyncpg

from pydantic import ValidationError
from redis.exceptions import RedisError

import metrics
from tracing import trace_id

from prediction_cache import PredictionCache
from schemas import ModerationEvent, ModerationResult
from settings import MODERATION_TOPIC

logger = logging.getLogger(__name__)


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
            WHERE i.id = $1 AND NOT i.is_closed
            """,
            item_id,
        )


class ModerationRepository:
    def __init__(self, acquire, cache: PredictionCache):
        self.acquire = acquire
        self.cache = cache

    async def create_task(self, item_id: int):
        async with self.acquire() as connection, connection.transaction():
            task = await connection.fetchrow(
                """
                INSERT INTO moderation_results (item_id)
                SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR SHARE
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
            await connection.execute(
                "INSERT INTO outbox (event_id, topic, key, payload, trace_id) VALUES ($1, $2, $3, $4, $5)",
                event.event_id, MODERATION_TOPIC, str(item_id), event.model_dump_json(), trace_id.get() or uuid4().hex,
            )
            return task

    async def get_result(self, task_id: int) -> ModerationResult | None:
        try:
            cached = await self.cache.get(task_id)
        except (RedisError, OSError, ValidationError):
            metrics.cache.labels("error").inc()
            logger.warning("Could not read cached result for task %s", task_id, exc_info=True)
        else:
            metrics.cache.labels("hit" if cached is not None else "miss").inc()
            if cached is not None:
                return cached

        async with self.acquire() as connection, connection.transaction():
            # Keep closure from deleting this row between the read and the cache write.
            row = await connection.fetchrow(
                """
                SELECT id AS task_id, status, is_violation, error_message
                FROM moderation_results WHERE id = $1 FOR SHARE
                """,
                task_id,
            )
            if row is None:
                return None
            result = ModerationResult(**row)
            # A pending result can change as soon as the worker completes the task.
            if result.status != "pending":
                try:
                    await self.cache.set(result)
                except (RedisError, OSError):
                    metrics.cache.labels("error").inc()
                    logger.warning("Could not cache result for task %s", task_id, exc_info=True)
            return result

    async def close_item(self, item_id: int) -> bool:
        async with self.acquire() as connection, connection.transaction():
            closed = await connection.fetchval(
                "UPDATE items SET is_closed = TRUE WHERE id = $1 RETURNING id", item_id
            )
            if closed is None:
                return False
            tasks = await connection.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id
            )
            # Roll back closure if invalidation fails, so a deleted result cannot stay cached.
            await self.cache.delete([task["id"] for task in tasks])
            return True

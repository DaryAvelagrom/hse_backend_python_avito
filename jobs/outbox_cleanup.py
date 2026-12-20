import asyncio
import logging

import asyncpg

from settings import DATABASE_URL

logger = logging.getLogger(__name__)
# Reserved PostgreSQL advisory lock key for moderation outbox cleanup.
CLEANUP_LOCK_KEY = 1726047011


async def cleanup(connection) -> bool:
    if not await connection.fetchval("SELECT pg_try_advisory_lock($1::bigint)", CLEANUP_LOCK_KEY):
        logger.info("Outbox cleanup is already running")
        return False

    try:
        async with connection.transaction():
            outbox = await connection.execute(
                "DELETE FROM outbox WHERE published_at < now() - interval '1 day'"
            )
            processed = await connection.execute(
                "DELETE FROM processed_events WHERE processed_at < now() - interval '7 days'"
            )
        logger.info("Outbox cleanup: outbox %s, processed_events %s", outbox, processed)
        return True
    finally:
        await connection.execute("SELECT pg_advisory_unlock($1::bigint)", CLEANUP_LOCK_KEY)


async def main() -> None:
    connection = await asyncpg.connect(DATABASE_URL, timeout=5)
    try:
        await cleanup(connection)
    finally:
        await connection.close()


if __name__ == "__main__":
    from tracing import json_logs
    with json_logs("cleanup"):
        asyncio.run(main())

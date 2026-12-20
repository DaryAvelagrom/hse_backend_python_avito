import asyncio
import logging

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from jobs.kafka import running_client
from settings import DATABASE_URL, KAFKA_BOOTSTRAP_SERVERS

logger = logging.getLogger(__name__)


async def publish_batch(connection, producer, limit: int = 100) -> int:
    async with connection.transaction():
        events = await connection.fetch(
            """
            SELECT event_id, topic, key, payload FROM outbox
            WHERE published_at IS NULL
            ORDER BY created_at, event_id
            LIMIT $1 FOR UPDATE SKIP LOCKED
            """,
            limit,
        )
        for event in events:
            await producer.send_and_wait(
                event["topic"], key=event["key"].encode(), value=event["payload"].encode()
            )
        if not events:
            return 0
        await connection.execute(
            "UPDATE outbox SET published_at = now() WHERE event_id = ANY($1::uuid[])",
            [event["event_id"] for event in events],
        )
        return len(events)


async def main() -> None:
    while True:
        try:
            async with (
                asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=1, timeout=5) as pool,
                running_client(AIOKafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, acks="all",
                )) as producer,
            ):
                while True:
                    async with pool.acquire() as connection:
                        published = await publish_batch(connection, producer)
                    if not published:
                        await asyncio.sleep(1)
        except (KafkaError, asyncpg.PostgresError, OSError) as exc:
            logger.warning("Relay disconnected, retrying in 5 seconds: %s", exc)
            await asyncio.sleep(5)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass

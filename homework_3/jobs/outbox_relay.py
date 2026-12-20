import asyncio
import logging

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from tracing import trace, json_logs
from jobs.kafka import running_client
from settings import DATABASE_URL, KAFKA_BOOTSTRAP_SERVERS

from prometheus_client import Gauge, start_http_server

pending = Gauge("outbox_unpublished", "Unpublished rows")
age = Gauge("outbox_oldest_unpublished_age_seconds", "Oldest unpublished row age")

logger = logging.getLogger(__name__)


async def publish_batch(connection, producer, limit: int = 100) -> int:
    async with connection.transaction():
        events = await connection.fetch(
            """
            SELECT event_id, topic, key, payload, trace_id FROM outbox
            WHERE published_at IS NULL
            ORDER BY created_at, event_id
            LIMIT $1 FOR UPDATE SKIP LOCKED
            """,
            limit,
        )
        for event in events:
            with trace(event["trace_id"]) as value:
                await producer.send_and_wait(
                    event["topic"], key=event["key"].encode(), value=event["payload"].encode(),
                    headers=[("trace_id", value.encode())],
                )
                logger.info("Published event %s", event["event_id"])
        if not events:
            return 0
        await connection.execute(
            "UPDATE outbox SET published_at = now() WHERE event_id = ANY($1::uuid[])",
            [event["event_id"] for event in events],
        )
        return len(events)


async def monitor_outbox():
    # Keep observing the queue even when Kafka is unavailable.
    async with asyncpg.create_pool(DATABASE_URL, min_size=0, max_size=1) as pool:
        while True:
            try:
                async with pool.acquire(timeout=3) as connection:
                    count, seconds = await connection.fetchrow("""
                        SELECT count(*), coalesce(extract(epoch FROM now()-min(created_at)),0)
                        FROM outbox WHERE published_at IS NULL
                    """, timeout=3)
                pending.set(count)
                age.set(float(seconds))
            except (asyncpg.PostgresError, OSError):
                logger.warning("Outbox metrics unavailable", exc_info=True)
                pending.set(float("nan"))
                age.set(float("nan"))
            await asyncio.sleep(2)


async def main() -> None:
    start_http_server(8002)
    async with asyncio.TaskGroup() as group:
        group.create_task(monitor_outbox())
        group.create_task(relay())


async def relay() -> None:
    while True:
        try:
            async with (
                asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=1, timeout=5) as pool,
                running_client(AIOKafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, acks="all",
                )) as producer,
            ):
                while True:
                    async with pool.acquire(timeout=5) as connection:
                        published = await publish_batch(connection, producer)
                    if not published:
                        await asyncio.sleep(1)
        except (KafkaError, asyncpg.PostgresError, OSError) as exc:
            logger.warning("Relay disconnected, retrying in 5 seconds: %s", exc)
            await asyncio.sleep(5)


if __name__ == "__main__":
    try:
        with json_logs("relay"):
            asyncio.run(main())
    except KeyboardInterrupt:
        pass

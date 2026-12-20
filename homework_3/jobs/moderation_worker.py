import asyncio
import base64
import json
import logging
import os
import random
import signal
from datetime import datetime, timezone
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError
from pydantic import ValidationError

from tracing import trace, json_logs
from jobs.kafka import running_client
from repository import ItemRepository
from schemas import ModerationEvent, PredictRequest
from service import ModerationService, ModelError
from prometheus_client import Counter, Histogram, start_http_server

messages = Counter("moderation_messages_total", "Message outcomes", ["status"])
retries = Counter("moderation_retries_total", "Temporary retries")
dlq = Counter("moderation_dlq_total", "Acknowledged DLQ messages")
e2e = Histogram("moderation_task_e2e_seconds", "Creation to commit",
                buckets=(.1,.25,.5,1,2,3,5,10,20,30,60,120,300,600,3600))
from settings import DATABASE_URL, KAFKA_BOOTSTRAP_SERVERS, MODERATION_DLQ_TOPIC, MODERATION_TOPIC

logger = logging.getLogger(__name__)

MAX_ATTEMPTS = 3
BACKOFF_BASE = 0.5
BACKOFF_CAP = 10.0
BACKOFF_JITTER = 0.5


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


def backoff_delay(attempt: int) -> float:
    return min(BACKOFF_BASE * 2 ** attempt, BACKOFF_CAP) + random.uniform(0, BACKOFF_JITTER)


async def claim_event(connection, event_id) -> bool:
    claimed = await connection.fetchval(
        """
        INSERT INTO processed_events (event_id) VALUES ($1)
        ON CONFLICT DO NOTHING RETURNING event_id
        """,
        event_id,
    )
    if claimed is None:
        logger.info("Skipping duplicate event %s", event_id)
    return claimed is not None


async def handle_event(pool, event: ModerationEvent) -> None:
    try:
        async with pool.acquire(timeout=5) as connection:
            status = await connection.fetchval(
                "SELECT status FROM moderation_results WHERE id = $1 AND item_id = $2",
                event.task_id, event.item_id,
            )
            if status is None:
                if not await connection.fetchval("SELECT is_closed FROM items WHERE id = $1", event.item_id):
                    raise PermanentModerationError("Task not found for item")
            if status != "pending":
                messages.labels("duplicate").inc()
                return
            row = await ItemRepository(connection).get_for_prediction(event.item_id)

        # No connection or row lock while the model runs.
        try:
            if row is None:
                raise LookupError("Item not found")
            result = await ModerationService(None).predict(PredictRequest(**row))
        except (LookupError, ValidationError) as exc:
            raise PermanentModerationError(str(exc)) from exc

        async with pool.acquire(timeout=5) as connection, connection.transaction():
            if not await claim_event(connection, event.event_id):
                messages.labels("duplicate").inc()
                return
            created = await connection.fetchval(
                """
                UPDATE moderation_results
                SET status = 'completed', is_violation = $2, processed_at = now()
                WHERE id = $1 AND status = 'pending' RETURNING created_at
                """, event.task_id, result,
            )
        messages.labels("completed" if created else "duplicate").inc()
        if created:
            logger.info("Completed task %s event %s", event.task_id, event.event_id)
            e2e.observe((datetime.now(timezone.utc) - created).total_seconds())
    except (
        ModelError, OSError, asyncpg.PostgresConnectionError, asyncpg.CannotConnectNowError,
        asyncpg.TooManyConnectionsError, asyncpg.QueryCanceledError,
        asyncpg.TransactionRollbackError,
    ) as exc:
        raise TemporaryModerationError(str(exc)) from exc


async def handle_with_retry(pool, event: ModerationEvent):
    """Return (error, attempts) on failure, or None after successful processing."""
    for attempt in range(MAX_ATTEMPTS):
        try:
            await handle_event(pool, event)
            return
        except PermanentModerationError as exc:
            return exc, attempt + 1
        except TemporaryModerationError as exc:
            if attempt + 1 == MAX_ATTEMPTS:
                return exc, attempt + 1
            logger.warning("Temporary error on event %s: %s", event.event_id, exc)
            retries.inc()
            await asyncio.sleep(backoff_delay(attempt))


async def send_to_dlq(producer, message, error: Exception, attempts: int) -> None:
    try:
        original = json.loads(message.value)
    except (ValueError, TypeError):
        original = None
        if message.value is not None:
            original = {"base64": base64.b64encode(message.value).decode("ascii")}
    payload = {
        "original": original,
        "error_type": type(error).__name__,
        "error": str(error),
        "attempts": attempts,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "source": {"topic": message.topic, "partition": message.partition, "offset": message.offset},
    }
    await producer.send_and_wait(MODERATION_DLQ_TOPIC, key=message.key, value=json.dumps(payload).encode())
    dlq.inc()
    messages.labels("failed").inc()


async def find_original_event(pool, raw: bytes | None) -> ModerationEvent | None:
    try:
        event_id = UUID(json.loads(raw)["event_id"])
    except (ValueError, KeyError, TypeError, AttributeError):
        return None

    async with pool.acquire(timeout=5) as connection:
        payload = await connection.fetchval(
            "SELECT payload FROM outbox WHERE event_id = $1 AND topic = $2",
            event_id, MODERATION_TOPIC,
        )
    if payload is None:
        return None
    try:
        return ModerationEvent.model_validate_json(payload)
    except ValidationError:
        return None


async def process_message(pool, producer, message) -> None:
    raw = dict(message.headers or ()).get("trace_id")
    with trace(raw.decode(errors="replace") if raw else None):
        logger.info("Received partition=%s offset=%s", message.partition, message.offset)
        await process_traced_message(pool, producer, message)


async def process_traced_message(pool, producer, message) -> None:
    try:
        event = ModerationEvent.model_validate_json(message.value)
    except ValidationError as exc:
        error = PermanentModerationError(str(exc))
        # Recover task identifiers from the original outbox row when possible.
        event = await find_original_event(pool, message.value)
        if event is None:
            await send_to_dlq(producer, message, error, 1)
            return
        failure = error, 1
    else:
        failure = await handle_with_retry(pool, event)
        if failure is None:
            return

    error, attempts = failure
    async with pool.acquire(timeout=5) as connection, connection.transaction():
        if not await claim_event(connection, event.event_id):
            messages.labels("duplicate").inc()
            return
        # The offset stays uncommitted if publishing or saving the failure fails.
        await send_to_dlq(producer, message, error, attempts)
        created = await connection.fetchval(
            """
            UPDATE moderation_results
            SET status = 'failed', error_message = $3, processed_at = now()
            WHERE id = $1 AND item_id = $2 AND status = 'pending' RETURNING created_at
            """,
            event.task_id, event.item_id, str(error),
        )
    if created:
        e2e.observe((datetime.now(timezone.utc) - created).total_seconds())


async def consume(pool, producer, consumer, stopping: asyncio.Event) -> None:
    while not stopping.is_set():
        batches = await consumer.getmany(timeout_ms=500, max_records=1)
        for partition, messages in batches.items():
            for message in messages:
                if stopping.is_set():
                    return
                await process_message(pool, producer, message)
                await consumer.commit({partition: message.offset + 1})


async def run_worker(stopping: asyncio.Event) -> None:
    while not stopping.is_set():
        try:
            async with (
                asyncpg.create_pool(DATABASE_URL, min_size=0, max_size=1, timeout=5) as pool,
                running_client(AIOKafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, acks="all",
                )) as producer,
                running_client(AIOKafkaConsumer(
                    MODERATION_TOPIC, bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                    group_id="moderation-worker", enable_auto_commit=False,
                    auto_offset_reset="earliest",
                )) as consumer,
            ):
                await consume(pool, producer, consumer, stopping)
        except (KafkaError, asyncpg.PostgresError, OSError) as exc:
            if stopping.is_set():
                return
            logger.warning("Worker disconnected, retrying in 5 seconds: %s", exc)
            try:
                await asyncio.wait_for(stopping.wait(), timeout=5)
            except TimeoutError:
                pass


async def main() -> None:
    start_http_server(int(os.getenv("WORKER_METRICS_PORT", "8001")))
    stopping = asyncio.Event()
    loop = asyncio.get_running_loop()
    signals = (signal.SIGTERM, signal.SIGINT)
    for received_signal in signals:
        loop.add_signal_handler(received_signal, stopping.set)
    try:
        await run_worker(stopping)
    finally:
        for received_signal in signals:
            loop.remove_signal_handler(received_signal)


if __name__ == "__main__":
    with json_logs("worker"):
        asyncio.run(main())

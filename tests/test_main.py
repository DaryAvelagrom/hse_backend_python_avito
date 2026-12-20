import asyncio
import fcntl
import json
import os
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio
from aiokafka import ConsumerRecord, TopicPartition
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient
from prometheus_client import REGISTRY
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError

import audit
from services import moderation as service
from jobs import moderation_monitor as monitor
from workers import moderation_worker as worker
from jobs.outbox_cleanup import CLEANUP_LOCK_KEY, cleanup
from workers.outbox_relay import publish_batch
from main import app
from settings import DATABASE_URL
from routes.moderation import get_items, get_moderation_repository
from clients.redis_cache import PredictionCache
from models.schemas import ModerationResult
from settings import REDIS_URL
from repositories.catalog import ItemRepository, UserRepository
from repositories.moderation import ModerationRepository
from settings import MODERATION_DLQ_TOPIC, MODERATION_TOPIC


@pytest_asyncio.fixture
async def connection():
    connection = await asyncpg.connect(os.getenv("TEST_DATABASE_URL", DATABASE_URL))
    transaction = connection.transaction()
    await transaction.start()
    try:
        schema = "test_" + uuid4().hex
        await connection.execute(f'CREATE SCHEMA "{schema}"')
        await connection.execute(f'SET LOCAL search_path TO "{schema}"')
        migrations = Path(__file__).parents[1] / "db/migrations"
        for migration in sorted(migrations.glob("V*.sql")):
            await connection.execute(migration.read_text())
        yield connection
    finally:
        await transaction.rollback()
        await connection.close()


@pytest.fixture(autouse=True)
def audit_path(monkeypatch, tmp_path):
    path = tmp_path / "predictions.jsonl"
    monkeypatch.setattr(audit, "AUDIT_PATH", path)
    return path


@pytest.fixture(autouse=True)
def skip_model_delay(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(service, "sleep", sleep)
    return sleep


@pytest.fixture
def repository(connection):
    @asynccontextmanager
    async def acquire():
        yield connection

    cache = AsyncMock(spec=PredictionCache)
    cache.get.return_value = None
    return ModerationRepository(acquire, cache)


@pytest_asyncio.fixture
async def client(connection, repository):
    async def override_connection():
        yield ItemRepository(connection)

    app.dependency_overrides[get_items] = override_connection
    app.dependency_overrides[get_moderation_repository] = lambda: repository
    try:
        transport = ASGITransport(app=app, raise_app_exceptions=False)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            yield client
    finally:
        app.dependency_overrides.clear()


@pytest.fixture
def payload():
    return {
        "seller_id": 1,
        "is_verified_seller": False,
        "item_id": 1,
        "name": "Велосипед",
        "description": "Городской велосипед",
        "category": 2,
        "images_qty": 0,
    }


@pytest_asyncio.fixture
async def user(connection):
    return await UserRepository(connection).create("Иван", "Иванов", False)


@pytest_asyncio.fixture
async def item(connection, user):
    return await ItemRepository(connection).create(
        user["id"], "Велосипед", "Городской велосипед", 2, 0
    )


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize("verified,images,expected", [
    (True, 0, False), (True, 1, False), (True, 5, False),
    (False, 0, True), (False, 1, False), (False, 5, False),
])
async def test_predictions(client, connection, item, verified, images, expected):
    await connection.execute(
        "UPDATE users SET is_verified = $1 WHERE id = $2", verified, item["seller_id"]
    )
    await connection.execute(
        "UPDATE advertisements SET images_qty = $1 WHERE id = $2", images, item["id"]
    )
    response = await client.post("/simple_predict", params={"item_id": item["id"]})
    assert response.status_code == 200
    assert response.json() is expected
    data = await ItemRepository(connection).get_for_prediction(item["id"])
    response = await client.post("/predict", json=dict(data))
    assert response.status_code == 200
    assert response.json() is expected


@pytest.mark.integration
@pytest.mark.asyncio
async def test_missing_item(client):
    response = await client.post("/simple_predict", params={"item_id": 1})
    assert response.status_code == 404
    assert response.json() == {"detail": "Item not found"}


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize("item_id", [0, -1, "abc", "1.5", "true", "", 2147483648])
async def test_invalid_item_id(client, item_id):
    response = await client.post("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 400


@pytest.mark.integration
@pytest.mark.asyncio
async def test_required_item_id(client):
    response = await client.post("/simple_predict")
    assert response.status_code == 400


@pytest.mark.integration
@pytest.mark.asyncio
async def test_create_user(connection, user):
    result = await UserRepository(connection).get(user["id"])
    assert dict(result) == {
        "id": user["id"], "first_name": "Иван", "last_name": "Иванов",
        "is_verified": False, "violations_qty": 0,
    }


@pytest.mark.integration
@pytest.mark.asyncio
async def test_missing_user(connection):
    assert await UserRepository(connection).get(1) is None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_create_item(connection, user, item):
    result = await ItemRepository(connection).get_for_prediction(item["id"])
    assert dict(result) == {
        "seller_id": user["id"], "is_verified_seller": False,
        "item_id": item["id"], "name": "Велосипед",
        "description": "Городской велосипед", "category": 2, "images_qty": 0,
    }


@pytest.mark.integration
@pytest.mark.asyncio
async def test_correct_seller_is_joined(client, connection, item):
    other_user = await UserRepository(connection).create("Анна", "Иванова", True)
    other_item = await ItemRepository(connection).create(
        other_user["id"], "Книга", "Учебник", 1, 0
    )
    response = await client.post("/simple_predict", params={"item_id": other_item["id"]})
    assert response.json() is False
    response = await client.post("/simple_predict", params={"item_id": item["id"]})
    assert response.json() is True


@pytest.mark.integration
@pytest.mark.asyncio
async def test_prediction_uses_one_query(client, item):
    connection = AsyncMock()
    connection.fetchrow.return_value = {
        "seller_id": item["seller_id"], "is_verified_seller": False,
        "item_id": item["id"], "name": item["name"],
        "description": item["description"], "category": item["category"],
        "images_qty": item["images_qty"],
    }

    async def override_connection():
        yield ItemRepository(connection)

    app.dependency_overrides[get_items] = override_connection
    response = await client.post("/simple_predict", params={"item_id": item["id"]})
    assert response.status_code == 200
    assert response.json() is True
    connection.fetchrow.assert_awaited_once()
    assert "JOIN users" in connection.fetchrow.call_args.args[0]
    assert connection.fetchrow.call_args.args[1] == item["id"]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_repository_error(client, monkeypatch):
    monkeypatch.setattr(
        ItemRepository, "get_for_prediction", AsyncMock(side_effect=RuntimeError("error"))
    )
    response = await client.post("/simple_predict", params={"item_id": 1})
    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_unknown_seller(connection):
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await ItemRepository(connection).create(1, "Книга", "Учебник", 1, 0)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_negative_violations(connection):
    with pytest.raises(asyncpg.CheckViolationError):
        await UserRepository(connection).create("Иван", "Иванов", False, -1)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize("category,images", [(0, 0), (1, -1)])
async def test_invalid_item_values(connection, user, category, images):
    with pytest.raises(asyncpg.CheckViolationError):
        await ItemRepository(connection).create(
            user["id"], "Книга", "Учебник", category, images
        )


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize("field", [
    "seller_id", "is_verified_seller", "item_id", "name",
    "description", "category", "images_qty",
])
async def test_required_predict_fields(client, payload, field):
    del payload[field]
    response = await client.post("/predict", json=payload)
    assert response.status_code == 400


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [
    ("seller_id", "1"), ("seller_id", True), ("seller_id", 0),
    ("item_id", "1"), ("item_id", -1),
    ("is_verified_seller", "false"), ("is_verified_seller", 1),
    ("name", 123), ("name", ""), ("description", "   "),
    ("category", "2"), ("category", 0),
    ("images_qty", -1), ("images_qty", 1.5), ("images_qty", None),
])
async def test_invalid_predict_fields(client, payload, field, value):
    payload[field] = value
    response = await client.post("/predict", json=payload)
    assert response.status_code == 400


@pytest.mark.integration
@pytest.mark.asyncio
async def test_invalid_json(client):
    response = await client.post(
        "/predict", content="{", headers={"Content-Type": "application/json"}
    )
    assert response.status_code == 400


@pytest.mark.integration
def test_pool_lifecycle(payload):
    with TestClient(app) as client:
        response = client.post("/predict", json=payload)
        assert response.status_code == 200
        assert response.json() is True
        assert not app.state.pool.is_closing()
    assert app.state.pool.is_closing()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_async_predict_creates_task_and_event(client, connection, item):
    response = await client.post("/async_predict", json={"item_id": item["id"]})
    assert response.status_code == 200
    task_id = response.json()["task_id"]
    assert response.json() == {"task_id": task_id, "status": "pending"}

    task = await connection.fetchrow("SELECT * FROM moderation_results WHERE id = $1", task_id)
    event = await connection.fetchrow("SELECT * FROM outbox")
    assert task["item_id"] == item["id"]
    assert event["trace_id"] == response.headers["X-Request-ID"]
    assert event["topic"] == MODERATION_TOPIC
    assert event["key"] == str(item["id"])
    assert event["published_at"] is None
    payload = json.loads(event["payload"])
    assert datetime.fromisoformat(payload.pop("created_at")) == task["created_at"]
    assert payload == {
        "event_id": str(event["event_id"]), "task_id": task_id,
        "item_id": item["id"],
    }


@pytest.mark.integration
@pytest.mark.asyncio
async def test_async_predict_missing_item(client, connection):
    response = await client.post("/async_predict", json={"item_id": 1})
    assert response.status_code == 404
    assert await connection.fetchval("SELECT count(*) FROM outbox") == 0


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize("body", [{}, {"item_id": 0}, {"item_id": -1}, {"item_id": True},
                                 {"item_id": "1"}, {"item_id": 1.5}, {"item_id": 2147483648}])
async def test_async_predict_validation(client, body):
    response = await client.post("/async_predict", json=body)
    assert response.status_code == 400


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize("status,violation,error", [
    ("pending", None, None), ("completed", False, None), ("failed", None, "Item not found"),
])
async def test_moderation_result(client, connection, item, status, violation, error):
    task_id = await connection.fetchval(
        """
        INSERT INTO moderation_results (item_id, status, is_violation, error_message)
        VALUES ($1, $2, $3, $4) RETURNING id
        """,
        item["id"], status, violation, error,
    )
    response = await client.get(f"/moderation_result/{task_id}")
    assert response.status_code == 200
    assert response.json() == {
        "task_id": task_id, "status": status, "is_violation": violation, "error_message": error,
    }


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize("path_id,status", [(1, 404), (0, 400), (-1, 400),
                                           ("abc", 400), (2147483648, 400)])
async def test_moderation_result_missing_or_invalid(client, path_id, status):
    response = await client.get(f"/moderation_result/{path_id}")
    assert response.status_code == status


@pytest.mark.integration
@pytest.mark.asyncio
async def test_task_rolls_back_if_outbox_insert_fails(client, connection, item):
    await connection.execute("ALTER TABLE outbox ADD CHECK (false)")
    response = await client.post("/async_predict", json={"item_id": item["id"]})
    assert response.status_code == 500
    assert await connection.fetchval("SELECT count(*) FROM moderation_results") == 0


@pytest_asyncio.fixture
async def queued_task(connection, item, repository):
    task = await repository.create_task(item["id"])
    event = await connection.fetchrow("SELECT * FROM outbox")
    message = ConsumerRecord(
        topic=MODERATION_TOPIC, partition=1, offset=10, timestamp=0, timestamp_type=0,
        key=event["key"].encode(), value=event["payload"].encode(), checksum=None,
        serialized_key_size=len(event["key"]), serialized_value_size=len(event["payload"]),
        headers=(),
    )
    return task["task_id"], message


@pytest.fixture
def producer():
    return AsyncMock()


@pytest.fixture
def pool(connection):
    # Reuse the fixture connection and its isolated schema instead of taking a new connection.
    class Pool:
        @asynccontextmanager
        async def acquire(self, *, timeout):
            yield connection

    return Pool()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_relay_publishes_only_unpublished_events(connection, queued_task, producer):
    _, message = queued_task
    assert await publish_batch(connection, producer) == 1
    assert await connection.fetchval("SELECT published_at FROM outbox") is not None
    assert await publish_batch(connection, producer) == 0
    producer.send_and_wait.assert_awaited_once_with(
        MODERATION_TOPIC, key=message.key, value=message.value,
        headers=[("trace_id", (await connection.fetchval("SELECT trace_id FROM outbox")).encode())],
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_relay_keeps_event_unpublished_when_send_fails(connection, queued_task, producer):
    producer.send_and_wait.side_effect = TimeoutError("Kafka unavailable")
    with pytest.raises(TimeoutError):
        await publish_batch(connection, producer)
    assert await connection.fetchval("SELECT published_at FROM outbox") is None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_worker_skips_duplicate(connection, repository, pool, queued_task, producer, monkeypatch):
    task_id, message = queued_task
    predict = AsyncMock(return_value=True)
    monkeypatch.setattr(worker.ModerationService, "predict", predict)
    await worker.process_message(pool, producer, message)
    await worker.process_message(pool, producer, message)
    task = await repository.get_result(task_id)
    assert task.status == "completed"
    assert task.is_violation is True
    assert await connection.fetchval("SELECT count(*) FROM processed_events") == 1
    predict.assert_awaited_once()
    producer.send_and_wait.assert_not_awaited()


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize("succeeds", [True, False])
async def test_worker_retries_temporary_error(
    repository, pool, queued_task, producer, monkeypatch, succeeds
):
    task_id, message = queued_task
    error = worker.TemporaryModerationError("Model busy")
    predict = AsyncMock(side_effect=[error, error, True if succeeds else error])
    sleep = AsyncMock()
    monkeypatch.setattr(worker.ModerationService, "predict", predict)
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)

    before = REGISTRY.get_sample_value("moderation_retries_total")
    dead = REGISTRY.get_sample_value("moderation_dlq_total")
    await worker.process_message(pool, producer, message)
    assert REGISTRY.get_sample_value("moderation_retries_total") - before == 2
    assert REGISTRY.get_sample_value("moderation_dlq_total") - dead == int(not succeeds)

    assert predict.await_count == 3
    assert sleep.await_count == 2
    task = await repository.get_result(task_id)
    if succeeds:
        assert task.status == "completed"
        assert task.is_violation is True
        producer.send_and_wait.assert_not_awaited()
    else:
        assert task.status == "failed"
        assert task.error_message == "Model busy"
        producer.send_and_wait.assert_awaited_once()
        assert json.loads(producer.send_and_wait.call_args.kwargs["value"])["attempts"] == 3


@pytest.mark.integration
@pytest.mark.asyncio
async def test_worker_sends_deleted_item_to_dlq_without_retry(
    connection, repository, item, pool, queued_task, producer, monkeypatch
):
    task_id, message = queued_task
    await connection.execute("DELETE FROM advertisements WHERE id = $1", item["id"])
    sleep = AsyncMock()
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)

    await worker.process_message(pool, producer, message)

    sleep.assert_not_awaited()
    task = await repository.get_result(task_id)
    assert task.status == "failed"
    assert task.is_violation is None
    assert task.error_message == "Item not found"
    producer.send_and_wait.assert_awaited_once()
    args, kwargs = producer.send_and_wait.call_args
    assert args == (MODERATION_DLQ_TOPIC,)
    assert kwargs["key"] == message.key
    payload = json.loads(kwargs["value"])
    assert payload["error_type"] == "PermanentModerationError"
    assert payload["error"] == "Item not found"
    assert payload["attempts"] == 1
    assert payload["failed_at"]
    assert payload["original"] == json.loads(message.value)
    assert payload["source"] == {"topic": MODERATION_TOPIC, "partition": 1, "offset": 10}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_worker_commits_offset_after_dlq_ack(
    connection, repository, item, pool, queued_task, producer
):
    task_id, message = queued_task
    await connection.execute("DELETE FROM advertisements WHERE id = $1", item["id"])
    consumer = AsyncMock()
    partition = TopicPartition(message.topic, message.partition)
    consumer.getmany.return_value = {partition: [message]}
    stopping = asyncio.Event()
    consumer.commit.side_effect = lambda offsets: stopping.set()
    producer.send_and_wait.side_effect = TimeoutError("Kafka unavailable")

    with pytest.raises(TimeoutError):
        await worker.consume(pool, producer, consumer, stopping)
    consumer.commit.assert_not_awaited()
    assert await connection.fetchval("SELECT count(*) FROM processed_events") == 0
    assert (await repository.get_result(task_id)).status == "pending"

    producer.send_and_wait.side_effect = None
    await worker.consume(pool, producer, consumer, stopping)
    consumer.commit.assert_awaited_once_with({TopicPartition(MODERATION_TOPIC, 1): 11})


@pytest.mark.parametrize("attempt,base_delay", [(0, 0.5), (1, 1), (2, 2), (4, 8), (5, 10), (6, 10)])
@pytest.mark.parametrize("jitter", [0.0, 0.25, 0.5])
def test_backoff_delay(monkeypatch, attempt, base_delay, jitter):
    uniform = Mock(return_value=jitter)
    monkeypatch.setattr(worker.random, "uniform", uniform)
    assert worker.backoff_delay(attempt) == base_delay + jitter
    uniform.assert_called_once_with(0, worker.BACKOFF_JITTER)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_simple_prediction_audit_log(client, item, audit_path):
    response = await client.post("/simple_predict", params={"item_id": item["id"]})
    assert response.status_code == 200
    record = json.loads(audit_path.read_text())
    assert record["timestamp"]
    assert record["item_id"] == item["id"]
    assert record["is_violation"] is response.json()
    assert record["endpoint"] == "/simple_predict"


@pytest.mark.integration
@pytest.mark.asyncio
async def test_worker_sends_invalid_json_to_dlq(pool, queued_task, producer):
    _, message = queued_task
    await worker.process_message(pool, producer, replace(message, value=b"\xff"))
    producer.send_and_wait.assert_awaited_once()
    payload = json.loads(producer.send_and_wait.call_args.kwargs["value"])
    assert payload["error_type"] == "PermanentModerationError"
    assert payload["original"] == {"base64": "/w=="}
    assert payload["attempts"] == 1


@pytest.fixture
def monitor_paths(tmp_path, monkeypatch):
    log = tmp_path / "moderation_monitor.log"
    lock = tmp_path / "moderation_monitor.lock"
    monkeypatch.setattr(monitor, "LOG_PATH", log)
    monkeypatch.setattr(monitor, "LOCK_PATH", lock)
    return log, lock


@pytest.mark.integration
@pytest.mark.asyncio
async def test_monitor_reports_stuck_task(connection, item, queued_task, monitor_paths, monkeypatch):
    await connection.execute(
        "UPDATE moderation_results SET created_at = now() - interval '11 minutes'"
    )
    await connection.execute(
        "UPDATE outbox SET created_at = now() - interval '11 minutes'"
    )
    await connection.execute(
        "INSERT INTO moderation_results (item_id, status, processed_at) VALUES ($1, 'failed', now())",
        item["id"],
    )

    class MonitorConnection:
        fetchrow = connection.fetchrow
        close = AsyncMock()

    monkeypatch.setattr(monitor.asyncpg, "connect", AsyncMock(return_value=MonitorConnection()))
    await monitor.main()
    log, _ = monitor_paths
    result = json.loads(log.read_text())
    assert result["ok"] is True
    assert result["alert"] is True
    assert result["pending_count"] == 1
    assert result["unpublished_count"] == 1
    assert result["oldest_pending_seconds"] >= 660
    assert result["oldest_unpublished_seconds"] >= 660
    assert result["failed_last_hour"] == 1


@pytest.mark.asyncio
async def test_monitor_reports_db_error(monitor_paths, monkeypatch):
    monkeypatch.setattr(monitor.asyncpg, "connect", AsyncMock(side_effect=OSError("DB offline")))
    await monitor.main()
    log, _ = monitor_paths
    result = json.loads(log.read_text())
    assert result["ok"] is False
    assert result["error"] == "DB offline"


@pytest.mark.asyncio
async def test_monitor_skips_overlapping_run(monitor_paths, monkeypatch):
    collect = AsyncMock()
    monkeypatch.setattr(monitor, "collect_metrics", collect)
    log, lock = monitor_paths
    with lock.open("a") as active_run:
        fcntl.flock(active_run, fcntl.LOCK_EX | fcntl.LOCK_NB)
        await monitor.main()
    collect.assert_not_awaited()
    assert not log.exists()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_worker_marks_known_task_failed_for_invalid_event(repository, pool, queued_task, producer):
    task_id, message = queued_task
    payload = json.loads(message.value)
    payload.pop("task_id")
    invalid_message = replace(message, value=json.dumps(payload).encode())

    await worker.process_message(pool, producer, invalid_message)

    task = await repository.get_result(task_id)
    assert task.status == "failed"
    assert "task_id" in task.error_message
    producer.send_and_wait.assert_awaited_once()
    assert json.loads(producer.send_and_wait.call_args.kwargs["value"])["attempts"] == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_worker_stops_after_committing_current_message(queued_task, producer, monkeypatch):
    _, message = queued_task
    partition = TopicPartition(message.topic, message.partition)
    consumer = AsyncMock()
    consumer.getmany.return_value = {partition: [message, replace(message, offset=message.offset + 1)]}
    stopping = asyncio.Event()

    async def finish_current(*args):
        stopping.set()
        await asyncio.sleep(0)
        consumer.commit.assert_not_awaited()

    process = AsyncMock(side_effect=finish_current)
    monkeypatch.setattr(worker, "process_message", process)
    await worker.consume(None, producer, consumer, stopping)

    process.assert_awaited_once_with(None, producer, message)
    consumer.commit.assert_awaited_once_with({partition: message.offset + 1})


@pytest.mark.integration
@pytest.mark.asyncio
async def test_cleanup_keeps_unpublished_and_recent_rows(connection):
    old_id, recent_id, pending_id = uuid4(), uuid4(), uuid4()
    await connection.execute(
        """
        INSERT INTO outbox (event_id, topic, key, payload, created_at, published_at)
        VALUES ($1, 'topic', 'key', '{}', now() - interval '3 days', now() - interval '2 days'),
               ($2, 'topic', 'key', '{}', now() - interval '3 days', now() - interval '1 hour'),
               ($3, 'topic', 'key', '{}', now() - interval '3 days', NULL)
        """,
        old_id, recent_id, pending_id,
    )
    await connection.execute(
        """
        INSERT INTO processed_events (event_id, processed_at)
        VALUES ($1, now() - interval '8 days'), ($2, now() - interval '6 days')
        """,
        old_id, recent_id,
    )

    assert await cleanup(connection) is True
    assert {row["event_id"] for row in await connection.fetch("SELECT event_id FROM outbox")} == {
        recent_id, pending_id,
    }
    assert await connection.fetchval("SELECT event_id FROM processed_events") == recent_id


@pytest.mark.integration
@pytest.mark.asyncio
async def test_cleanup_skips_locked_job(connection):
    other = await asyncpg.connect(os.getenv("TEST_DATABASE_URL", DATABASE_URL))
    try:
        assert await other.fetchval("SELECT pg_try_advisory_lock($1::bigint)", CLEANUP_LOCK_KEY)
        assert await cleanup(connection) is False
    finally:
        await other.close()


@pytest.mark.asyncio
async def test_model_delay_is_awaited(payload, skip_model_delay, monkeypatch):
    uniform = Mock(return_value=1.5)
    monkeypatch.setattr(service.random, "uniform", uniform)
    await service.ModerationService(None).predict(service.PredictRequest(**payload))
    uniform.assert_called_once_with(0.1, 6.0)
    skip_model_delay.assert_awaited_once_with(1.5)


@pytest.fixture
def mocked_storage():
    connection = AsyncMock()
    connection.transaction = Mock(return_value=AsyncMock())
    manager = AsyncMock()
    manager.__aenter__.return_value = connection
    acquire = Mock(return_value=manager)
    cache = AsyncMock(spec=PredictionCache)
    cache.get.return_value = None
    return ModerationRepository(acquire, cache), acquire, connection, cache


@pytest.mark.asyncio
async def test_repository_returns_cached_false_result_without_postgres(mocked_storage):
    repository, acquire, _, cache = mocked_storage
    result = ModerationResult(task_id=7, status="completed", is_violation=False, error_message=None)
    cache.get.return_value = result

    assert await repository.get_result(7) == result

    cache.get.assert_awaited_once_with(7)
    acquire.assert_not_called()
    cache.set.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["pending", "completed", "failed", None])
async def test_repository_cache_miss(mocked_storage, status):
    repository, _, connection, cache = mocked_storage
    result = None if status is None else ModerationResult(
        task_id=7, status=status, is_violation=True if status == "completed" else None,
        error_message="failed" if status == "failed" else None,
    )
    connection.fetchrow.return_value = result.model_dump() if result else None

    assert await repository.get_result(7) == result

    cache.get.assert_awaited_once_with(7)
    assert connection.fetchrow.call_args.args[1] == 7
    if status in ("completed", "failed"):
        cache.set.assert_awaited_once_with(result)
    else:
        cache.set.assert_not_awaited()


@pytest.mark.asyncio
async def test_repository_read_falls_back_when_redis_unavailable(mocked_storage):
    repository, _, connection, cache = mocked_storage
    result = ModerationResult(task_id=7, status="completed", is_violation=True, error_message=None)
    cache.get.side_effect = RedisConnectionError("offline")
    cache.set.side_effect = RedisConnectionError("offline")
    connection.fetchrow.return_value = result.model_dump()

    assert await repository.get_result(7) == result


@pytest.mark.asyncio
async def test_repository_close_invalidates_deleted_task_ids(mocked_storage):
    repository, _, connection, cache = mocked_storage
    connection.fetchval.return_value = 10
    connection.fetch.return_value = [{"id": 7}, {"id": 8}]

    assert await repository.close_item(10) is True

    assert connection.fetch.call_args.args[1] == 10
    cache.delete.assert_awaited_once_with([7, 8], item_id=10)


@pytest_asyncio.fixture
async def redis_cache():
    async with Redis.from_url(os.getenv("TEST_REDIS_URL", REDIS_URL)) as redis:
        cache = PredictionCache(redis, prefix=f"test:{uuid4()}:")
        try:
            yield cache
        finally:
            keys = [key async for key in redis.scan_iter(match=f"{cache.prefix}*")]
            if keys:
                await redis.delete(*keys)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_redis_storage_round_trip_ttl_and_deletion(redis_cache):
    result = ModerationResult(task_id=7, status="completed", is_violation=False, error_message=None)
    assert await redis_cache.get(7) is None
    await redis_cache.set(result)
    assert await redis_cache.get(7) == result
    assert 0 < await redis_cache.client.ttl(f"{redis_cache.prefix}7") <= redis_cache.TTL_SECONDS
    await redis_cache.delete([7])
    assert await redis_cache.get(7) is None


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize("invalid_item_id,expected", [(0, 400), (-1, 400), ("abc", 400), (1, 404)])
async def test_close_rejects_missing_or_invalid_item(client, invalid_item_id, expected):
    response = await client.post("/close", params={"item_id": invalid_item_id})
    assert response.status_code == expected


@pytest.mark.integration
@pytest.mark.asyncio
async def test_closure_invalidates_redis_and_removes_predictions(
    client, connection, repository, item, user, redis_cache, pool, producer, queued_task
):
    repository.cache = redis_cache
    item_id = item["id"]
    task_id, message = queued_task
    other_item = await ItemRepository(connection).create(user["id"], "Book", "Used", 1, 2)
    other_task = await repository.create_task(other_item["id"])

    url = f"/moderation_result/{task_id}"
    assert (await client.get(url)).json()["status"] == "pending"
    assert await redis_cache.get(task_id) is None
    await worker.process_message(pool, producer, message)
    assert (await client.get(url)).json()["status"] == "completed"
    assert (await redis_cache.get(task_id)).is_violation is True
    pending = await repository.create_task(item_id)

    for _ in range(2):
        response = await client.post("/close", params={"item_id": item_id})
        assert response.status_code == 204

    assert await connection.fetchval("SELECT is_closed FROM advertisements WHERE id = $1", item_id)
    assert await redis_cache.get(task_id) is None
    assert (await client.get(url)).status_code == 404
    assert (await client.get(f'/moderation_result/{pending["task_id"]}')).status_code == 404
    assert (await client.get(f'/moderation_result/{other_task["task_id"]}')).status_code == 200
    assert (await client.post("/async_predict", json={"item_id": item_id})).status_code == 404
    assert (await client.post("/simple_predict", params={"item_id": item_id})).status_code == 404


@pytest.mark.integration
@pytest.mark.asyncio
async def test_close_rolls_back_if_redis_invalidation_fails(client, connection, item, repository):
    task = await repository.create_task(item["id"])
    repository.cache.delete.side_effect = RedisConnectionError("offline")

    response = await client.post("/close", params={"item_id": item["id"]})

    assert response.status_code == 503
    assert not await connection.fetchval("SELECT is_closed FROM advertisements WHERE id = $1", item["id"])
    assert await repository.get_result(task["task_id"]) is not None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_worker_discards_queued_task_for_closed_item(
    repository, item, pool, producer, queued_task
):
    task_id, message = queued_task
    await repository.close_item(item["id"])
    await worker.process_message(pool, producer, message)
    assert await repository.get_result(task_id) is None
    producer.send_and_wait.assert_not_awaited()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_worker_timeout_is_temporary(monkeypatch, pool, queued_task):
    import settings

    _, message = queued_task
    event = worker.ModerationEvent.model_validate_json(message.value)
    monkeypatch.setattr(service, "sleep", asyncio.sleep)
    monkeypatch.setattr(settings, "MODEL_DELAY_MIN_S", 0.05)
    monkeypatch.setattr(settings, "MODEL_DELAY_MAX_S", 0.05)
    monkeypatch.setattr(settings, "MODEL_TIMEOUT_S", 0.001)
    with pytest.raises(worker.TemporaryModerationError, match="timed out"):
        await worker.handle_event(pool, event)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_worker_trace(pool, producer, queued_task, monkeypatch):
    from tracing import trace_id

    _, message = queued_task
    seen = []

    async def predict(self, ad):
        seen.append(trace_id.get())
        return False

    monkeypatch.setattr(worker.ModerationService, "predict", predict)
    await worker.process_message(pool, producer, replace(message, headers=(("trace_id", b"test-42"),)))
    assert seen == ["test-42"]
    assert trace_id.get() is None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_item_cache_close_during_prediction(connection, item, repository, redis_cache, monkeypatch):
    from repositories.catalog import PooledItems

    async def close_before_result(ad):
        assert await repository.close_item(ad.item_id)
        return True

    repository.cache = redis_cache
    pool = AsyncMock()
    pool.acquire.return_value = connection
    model = service.ModerationService(PooledItems(pool), redis_cache)
    monkeypatch.setattr(model, "predict", close_before_result)
    assert await model.simple_predict(item["id"]) is True
    assert await redis_cache.get_item(item["id"]) is None
    with pytest.raises(LookupError):
        await model.simple_predict(item["id"])


@pytest.mark.integration
@pytest.mark.asyncio
async def test_item_cache_invalidation(item, repository, redis_cache, connection):
    from repositories.catalog import PooledItems

    repository.cache = redis_cache
    pool = AsyncMock()
    pool.acquire.return_value = connection
    model = service.ModerationService(PooledItems(pool), redis_cache)
    assert await model.simple_predict(item["id"]) is True
    assert await redis_cache.get_item(item["id"]) is True
    assert await repository.close_item(item["id"])
    assert await redis_cache.get_item(item["id"]) is None

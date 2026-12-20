import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

import main
from routes import moderation as routes
from clients.redis_cache import PredictionCache
import settings

pytestmark = pytest.mark.asyncio


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0


@pytest_asyncio.fixture
async def api(monkeypatch):
    pool = AsyncMock()
    redis = AsyncMock()
    redis.get.return_value = None
    state = SimpleNamespace(pool=pool, prediction_cache=PredictionCache(redis))
    monkeypatch.setattr(main.app, "state", state)
    monkeypatch.setattr(routes, "write_prediction", AsyncMock())
    items = AsyncMock()
    items.guard_cache_write = MagicMock()
    items.guard_cache_write.return_value.__aenter__.return_value = True
    items.get_for_prediction.return_value = dict(
        seller_id=1,
        item_id=1,
        name="item",
        description="test",
        category=1,
        images_qty=0,
        is_verified_seller=False,
    )
    tasks = AsyncMock()
    tasks.get_result.return_value = None

    async def get_items():
        return items

    async def get_tasks():
        return tasks

    monkeypatch.setitem(main.app.dependency_overrides, routes.get_items, get_items)
    monkeypatch.setitem(
        main.app.dependency_overrides, routes.get_moderation_repository, get_tasks
    )
    monkeypatch.setattr(settings, "MODEL_DELAY_MIN_S", 0)
    monkeypatch.setattr(settings, "MODEL_DELAY_MAX_S", 0)
    monkeypatch.setattr(settings, "MODEL_FAILURE_RATE", 0)
    transport = ASGITransport(app=main.app, raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        yield client, pool, redis, tasks


async def test_http_metrics(api):
    client, _, _, tasks = api

    def count(path, status="404"):
        return sample("http_requests_total", method="GET", path=path, status=status)

    route = "/moderation_result/{task_id}"
    before = count(route)
    for i in [1, 2]:
        assert (await client.get(f"/moderation_result/{i}")).status_code == 404
    assert count(route) - before == 2
    before = count("unmatched")
    assert (await client.get("/missing")).status_code == 404
    assert count("unmatched") - before == 1
    tasks.get_result.side_effect = RuntimeError()
    before = count(route, "500")
    active = sample("http_in_flight_requests")
    assert (await client.get("/moderation_result/3")).status_code == 500
    assert count(route, "500") - before == 1
    assert sample("http_in_flight_requests") == active


@pytest.mark.parametrize("result", ["timeout", "error"])
async def test_model_failure(api, monkeypatch, result):
    client, *_ = api
    if result == "timeout":
        monkeypatch.setattr(settings, "MODEL_TIMEOUT_S", 0.001)
        monkeypatch.setattr(settings, "MODEL_DELAY_MIN_S", 0.05)
        monkeypatch.setattr(settings, "MODEL_DELAY_MAX_S", 0.05)
    else:
        monkeypatch.setattr(settings, "MODEL_FAILURE_RATE", 1)
    before = sample("model_predictions_total", result=result)
    response = await client.post("/simple_predict?item_id=1")
    assert response.status_code == 503
    assert "/async_predict" in response.text
    assert sample("model_predictions_total", result=result) - before == 1


@pytest.mark.parametrize("method", ["get", "set"])
async def test_cache_error(api, method):
    client, _, redis, _ = api
    getattr(redis, method).side_effect = ConnectionError()
    before = sample("cache_requests_total", result="error")
    response = await client.post("/simple_predict?item_id=1")
    assert response.status_code == 200 and response.json() is True
    assert sample("cache_requests_total", result="error") - before == 1


@pytest.mark.parametrize(
    "dependency,code,status",
    [(None, 200, "ok"), ("postgres", 503, "unavailable"), ("redis", 200, "degraded")],
)
async def test_health(api, dependency, code, status):
    client, pool, redis, _ = api
    if dependency == "postgres":
        pool.fetchval.side_effect = TimeoutError()
    if dependency == "redis":
        redis.ping.side_effect = ConnectionError()
    assert (await client.get("/health/live")).status_code == 200
    pool.fetchval.assert_not_awaited()
    redis.ping.assert_not_awaited()
    response = await client.get("/health/ready")
    assert response.status_code == code
    assert response.json()["status"] == status
    assert response.json().get("dependency") == dependency


async def test_pool_timeout(api, monkeypatch):
    client, pool, *_ = api
    monkeypatch.delitem(main.app.dependency_overrides, routes.get_items)
    pool.acquire.side_effect = TimeoutError()
    assert (await client.post("/simple_predict?item_id=1")).status_code == 503
    pool.acquire.assert_awaited_once_with(timeout=0.3)


async def test_trace_header(api):
    client, _, _, tasks = api
    first = await client.get("/health/live")
    second = await client.get("/health/live")
    assert first.headers["X-Request-ID"] != second.headers["X-Request-ID"]
    tasks.get_result.side_effect = RuntimeError()
    failed = await client.get("/moderation_result/1", headers={"X-Request-ID": "req-42"})
    assert failed.status_code == 500
    assert failed.headers["X-Request-ID"] == "req-42"


async def test_bulkhead_shared_across_routes(api, monkeypatch):
    from services import moderation as service

    client, _, redis, _ = api
    main.app.state.slots = asyncio.Semaphore(1)
    monkeypatch.setattr(settings, "MODEL_QUEUE_TIMEOUT_S", .01)
    entered, finish = asyncio.Event(), asyncio.Event()

    async def block(delay):
        entered.set()
        await finish.wait()

    monkeypatch.setattr(service, "sleep", block)
    before = sample("model_rejected_total")
    active = sample("model_in_flight")
    payload = dict(item_id=1, seller_id=1, category=1, images_qty=0,
                   name="a", description="b", is_verified_seller=False)
    first = asyncio.create_task(client.post("/predict", json=payload))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        assert sample("model_in_flight") == active + 1
        refused = await client.post("/simple_predict?item_id=1")
        assert refused.status_code == 503
        assert refused.headers["Retry-After"] == "1"
        assert sample("model_rejected_total") == before + 1
        redis.get.return_value = b"0"
        assert (await client.post("/simple_predict?item_id=1")).status_code == 200
    finally:
        finish.set()
        response = await first
    assert response.status_code == 200
    assert sample("model_in_flight") == active
    assert not main.app.state.slots.locked()

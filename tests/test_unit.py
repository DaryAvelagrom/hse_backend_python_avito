import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from models.schemas import PredictRequest
from services import moderation
from tracing import trace_id
from workers import moderation_worker as worker

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize("verified,images,expected", [
    (False, 0, True), (False, 1, False), (True, 0, False),
])
async def test_moderation_rule(monkeypatch, verified, images, expected):
    monkeypatch.setattr(moderation, "sleep", AsyncMock())
    monkeypatch.setattr(moderation.settings, "MODEL_FAILURE_RATE", 0)
    ad = PredictRequest(item_id=1, seller_id=2, is_verified_seller=verified,
                        name="Book", description="New", category=1, images_qty=images)
    assert await moderation.ModerationService(None).predict(ad) is expected


async def test_false_prediction_skips_database():
    items, cache = AsyncMock(), AsyncMock()
    cache.get_item.return_value = False
    assert await moderation.ModerationService(items, cache).simple_predict(42) is False
    items.get_for_prediction.assert_not_awaited()


async def test_temporary_failure_retries(monkeypatch):
    handle = AsyncMock(side_effect=[worker.TemporaryModerationError("busy"), None])
    pause = AsyncMock()
    monkeypatch.setattr(worker, "handle_event", handle)
    monkeypatch.setattr(worker.asyncio, "sleep", pause)
    assert await worker.handle_with_retry(None, SimpleNamespace(event_id="test")) is None
    assert handle.await_count == 2
    pause.assert_awaited_once()


async def test_corrupt_message_goes_to_dlq():
    producer = AsyncMock()
    message = SimpleNamespace(value=b"broken", key=b"1", topic="requests",
                              partition=0, offset=7, headers=[("trace_id", b"sample")])
    await worker.process_message(None, producer, message)
    producer.send_and_wait.assert_awaited_once()
    call = producer.send_and_wait.call_args
    assert call.args == (worker.MODERATION_DLQ_TOPIC,)
    assert call.kwargs["headers"] == [("trace_id", b"sample")]
    assert json.loads(call.kwargs["value"])["source"]["offset"] == 7
    assert trace_id.get() is None


async def test_connection_reset_timeout():
    from clients.postgres import PoolUnavailable, acquire

    pool = AsyncMock()
    pool.release.side_effect = TimeoutError()
    with pytest.raises(PoolUnavailable):
        async with acquire(pool):
            pass
    pool.release.assert_awaited_once()

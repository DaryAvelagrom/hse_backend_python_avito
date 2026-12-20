import asyncio
import logging
import random
from asyncio import sleep

from redis.exceptions import RedisError

import metrics
import settings
from schemas import PredictRequest

logger = logging.getLogger(__name__)


class ModelError(Exception):
    pass


class ModelBusy(Exception):
    pass


class ModerationService:
    def __init__(self, repository, redis=None, slots=None):
        self.repository = repository
        self.redis = redis
        self.slots = slots

    async def predict(self, advertisement: PredictRequest) -> bool:
        if self.slots is not None:
            try:
                async with asyncio.timeout(settings.MODEL_QUEUE_TIMEOUT_S):
                    await self.slots.acquire()
            except TimeoutError as exc:
                metrics.model_rejected.inc()
                raise ModelBusy from exc
        try:
            with metrics.model_in_flight.track_inprogress():
                return await self._run_model(advertisement)
        finally:
            if self.slots is not None:
                self.slots.release()

    async def _run_model(self, advertisement: PredictRequest) -> bool:
        with metrics.model_time.time():
            try:
                async with asyncio.timeout(settings.MODEL_TIMEOUT_S):
                    await sleep(
                        random.uniform(settings.MODEL_DELAY_MIN_S, settings.MODEL_DELAY_MAX_S)
                    )
                    if random.random() < settings.MODEL_FAILURE_RATE:
                        raise ModelError("Model failure")
                    result = not advertisement.is_verified_seller and advertisement.images_qty == 0
            except TimeoutError as exc:
                metrics.predictions.labels("timeout").inc()
                raise ModelError("Model timed out") from exc
            except Exception:
                metrics.predictions.labels("error").inc()
                raise
            metrics.predictions.labels("violation" if result else "ok").inc()
            return result

    async def simple_predict(self, item_id: int) -> bool:
        row = await self.repository.get_for_prediction(item_id)
        if row is None:
            raise LookupError("Item not found")
        ad = PredictRequest(**row)
        if self.redis is None:
            return await self.predict(ad)

        # Check visibility first. Version the key by the features used by the model.
        key = f"prediction:v1:{item_id}:{int(ad.is_verified_seller)}:{ad.images_qty}"
        try:
            value = await self.redis.get(key)
        except (RedisError, OSError):
            metrics.cache.labels("error").inc()
            logger.warning("Cache read failed", exc_info=True)
            return await self.predict(ad)
        if value in (b"0", b"1"):
            metrics.cache.labels("hit").inc()
            return value == b"1"
        metrics.cache.labels("miss").inc()
        result = await self.predict(ad)
        try:
            await self.redis.set(key, int(result), ex=300)
        except (RedisError, OSError):
            metrics.cache.labels("error").inc()
            logger.warning("Cache write failed", exc_info=True)
        return result

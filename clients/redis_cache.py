from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from models.schemas import ModerationResult


def redis_client(url):
    return Redis.from_url(
        url, socket_connect_timeout=0.15, socket_timeout=0.15, retry=Retry(NoBackoff(), 0)
    )


class PredictionCache:
    # Completed results are immutable until an item closes. Five minutes covers repeated
    # reads after polling finishes and expires entries that are no longer requested.
    TTL_SECONDS = 300

    def __init__(self, client: Redis, prefix: str = "moderation:result:"):
        self.client = client
        self.prefix = prefix

    async def get(self, task_id: int) -> ModerationResult | None:
        value = await self.client.get(f"{self.prefix}{task_id}")
        return ModerationResult.model_validate_json(value) if value is not None else None

    async def set(self, result: ModerationResult) -> None:
        await self.client.set(
            f"{self.prefix}{result.task_id}", result.model_dump_json(), ex=self.TTL_SECONDS
        )

    async def get_item(self, item_id: int) -> bool | None:
        raw = await self.client.get(f"{self.prefix}item:{item_id}")
        return raw == b"1" if raw in (b"0", b"1") else None

    async def set_item(self, item_id: int, result: bool) -> None:
        await self.client.set(f"{self.prefix}item:{item_id}", int(result), ex=self.TTL_SECONDS)

    async def delete(self, task_ids: list[int], *, item_id: int | None = None) -> None:
        keys = [f"{self.prefix}{task_id}" for task_id in task_ids]
        if item_id is not None:
            keys.append(f"{self.prefix}item:{item_id}")
        if keys:
            await self.client.delete(*keys)

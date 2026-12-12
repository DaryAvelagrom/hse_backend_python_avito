from redis.asyncio import Redis

from schemas import ModerationResult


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

    async def delete(self, task_ids: list[int]) -> None:
        if task_ids:
            await self.client.delete(*(f"{self.prefix}{task_id}" for task_id in task_ids))

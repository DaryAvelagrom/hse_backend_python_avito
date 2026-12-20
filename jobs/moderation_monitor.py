import asyncio
import fcntl
import json
from datetime import datetime, timezone

import asyncpg

from settings import DATABASE_URL, LOG_DIR

LOG_PATH = LOG_DIR / "moderation_monitor.log"
LOCK_PATH = LOG_DIR / "moderation_monitor.lock"


async def collect_metrics() -> dict:
    connection = await asyncpg.connect(DATABASE_URL, timeout=5, command_timeout=5)
    try:
        metrics = await connection.fetchrow(
            """
            SELECT
                (SELECT count(*) FROM moderation_results WHERE status = 'pending')
                    AS pending_count,
                (SELECT extract(epoch FROM now() - min(created_at))::double precision
                    FROM moderation_results WHERE status = 'pending') AS oldest_pending_seconds,
                (SELECT count(*) FROM outbox WHERE published_at IS NULL)
                    AS unpublished_count,
                (SELECT extract(epoch FROM now() - min(created_at))::double precision
                    FROM outbox WHERE published_at IS NULL) AS oldest_unpublished_seconds,
                (SELECT count(*) FROM moderation_results
                    WHERE status = 'failed' AND processed_at >= now() - interval '1 hour')
                    AS failed_last_hour
            """
        )
        return dict(metrics)
    finally:
        await connection.close()


async def main() -> None:
    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    with LOCK_PATH.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return

        record = {"trace_id": None, "timestamp": datetime.now(timezone.utc).isoformat()}
        try:
            metrics = await collect_metrics()
        except (asyncpg.PostgresError, OSError) as exc:
            record.update(ok=False, error=str(exc))
        else:
            record.update(metrics, ok=True, alert=(metrics["oldest_pending_seconds"] or 0) > 600)

        with LOG_PATH.open("a", encoding="utf-8") as log:
            log.write(json.dumps(record) + "\n")


if __name__ == "__main__":
    asyncio.run(main())

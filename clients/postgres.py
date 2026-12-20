from contextlib import asynccontextmanager

import asyncpg


class PoolUnavailable(Exception):
    pass


@asynccontextmanager
async def acquire(pool):
    try:
        connection = await pool.acquire(timeout=0.3)
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        raise PoolUnavailable() from exc
    try:
        yield connection
    finally:
        try:
            await pool.release(connection)
        except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
            raise PoolUnavailable() from exc

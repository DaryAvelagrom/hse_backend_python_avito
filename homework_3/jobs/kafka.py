from contextlib import asynccontextmanager


@asynccontextmanager
async def running_client(client):
    try:
        await client.start()
        yield client
    finally:
        await client.stop()

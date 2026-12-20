import asyncio
import json
from pathlib import Path

import asyncpg

from settings import DATABASE_URL


async def main():
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        async with conn.transaction():
            seller = await conn.fetchval(
                "INSERT INTO users(first_name,last_name) VALUES ('Load','Test') RETURNING id"
            )
            rows = await conn.fetch(
                """
                INSERT INTO advertisements(seller_id,name,description,category,images_qty)
                SELECT $1, 'Item ' || i, 'Load test', 1, i % 3
                FROM generate_series(1,1000) i RETURNING id
            """,
                seller,
            )
        Path("load/items.json").write_text(json.dumps([r["id"] for r in rows]))
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())

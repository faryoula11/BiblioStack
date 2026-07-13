import asyncio
from app.database import engine, Base
from app.models import Book

async def init():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

asyncio.run(init())
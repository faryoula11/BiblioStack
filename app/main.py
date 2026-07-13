from fastapi import FastAPI, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
import redis.asyncio as redis
from aiokafka import AIOKafkaProducer
from elasticsearch import AsyncElasticsearch, NotFoundError
import json

from app.database import get_db
from app.models import Book

app = FastAPI()
redis_client = redis.Redis(host="localhost", port=6379, decode_responses=True)
es_client = AsyncElasticsearch("http://localhost:9200")
kafka_producer: AIOKafkaProducer = None


@app.on_event("startup")
async def startup_event():
    global kafka_producer
    kafka_producer = AIOKafkaProducer(bootstrap_servers="localhost:9092")
    await kafka_producer.start()


@app.on_event("shutdown")
async def shutdown_event():
    if kafka_producer:
        await kafka_producer.stop()
    await redis_client.aclose()
    await es_client.close()


class BookCreate(BaseModel):
    title: str
    author: str
    summary: str | None = None
    genre: str | None = None
    year: int | None = None
    available: bool = True


class BookUpdate(BaseModel):
    title: str | None = None
    author: str | None = None
    summary: str | None = None
    genre: str | None = None
    year: int | None = None
    available: bool | None = None


@app.post("/books", status_code=201)
async def create_book(book: BookCreate, db: AsyncSession = Depends(get_db)):
    new_book = Book(**book.dict())
    db.add(new_book)
    await db.commit()
    await db.refresh(new_book)

    event = {
        "event_type": "book_created",
        "id": new_book.id,
        "title": new_book.title,
        "author": new_book.author,
        "summary": new_book.summary,
        "genre": new_book.genre,
        "year": new_book.year,
        "available": new_book.available,
    }
    await kafka_producer.send_and_wait("books", json.dumps(event).encode())

    return {"id": new_book.id, "status": "created"}


@app.get("/books/{book_id}")
async def get_book(book_id: int, db: AsyncSession = Depends(get_db)):
    cache_key = f"book:{book_id}"
    cached = await redis_client.get(cache_key)
    if cached:
        print("CACHE HIT")
        return json.loads(cached)

    print("CACHE MISS")
    result = await db.execute(select(Book).where(Book.id == book_id))
    book = result.scalar_one_or_none()
    if not book:
        raise HTTPException(status_code=404, detail="Book not found")

    data = {
        "id": book.id, "title": book.title, "author": book.author,
        "summary": book.summary, "genre": book.genre,
        "year": book.year, "available": book.available
    }
    await redis_client.set(cache_key, json.dumps(data), ex=300)
    return data


@app.put("/books/{book_id}")
async def replace_book(book_id: int, book: BookCreate, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Book).where(Book.id == book_id))
    existing = result.scalar_one_or_none()
    if not existing:
        raise HTTPException(status_code=404, detail="Book not found")

    for key, value in book.dict().items():
        setattr(existing, key, value)

    await db.commit()
    await redis_client.delete(f"book:{book_id}")
    return {"id": existing.id, "status": "replaced"}


@app.patch("/books/{book_id}")
async def update_book(book_id: int, update: BookUpdate, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Book).where(Book.id == book_id))
    existing = result.scalar_one_or_none()
    if not existing:
        raise HTTPException(status_code=404, detail="Book not found")

    updates = update.dict(exclude_unset=True)
    if not updates:
        raise HTTPException(status_code=400, detail="No fields to update")

    for key, value in updates.items():
        setattr(existing, key, value)

    await db.commit()
    await db.refresh(existing)
    await redis_client.delete(f"book:{book_id}")
    return {
        "id": existing.id,
        "title": existing.title,
        "author": existing.author,
        "summary": existing.summary,
        "genre": existing.genre,
        "year": existing.year,
        "available": existing.available,
    }


@app.delete("/books/{book_id}", status_code=204)
async def delete_book(book_id: int, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Book).where(Book.id == book_id))
    existing = result.scalar_one_or_none()
    if not existing:
        raise HTTPException(status_code=404, detail="Book not found")

    await db.delete(existing)
    await db.commit()
    await redis_client.delete(f"book:{book_id}")
    return None


@app.get("/search/books")
async def search_books(q: str):
    try:
        response = await es_client.search(
            index="books",
            query={
                "multi_match": {
                    "query": q,
                    "fields": ["title^3", "author^2", "summary", "genre"],
                }
            },
        )
    except NotFoundError:
        return []

    return [
        {
            "id": int(hit["_id"]),
            "score": hit["_score"],
            **hit["_source"],
        }
        for hit in response["hits"]["hits"]
    ]

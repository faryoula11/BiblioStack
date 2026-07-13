import asyncio
import json

from aiokafka import AIOKafkaConsumer
from elasticsearch import AsyncElasticsearch


KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "books"
ELASTICSEARCH_URL = "http://localhost:9200"
BOOKS_INDEX = "books"


async def ensure_books_index(es_client: AsyncElasticsearch) -> None:
    exists = await es_client.indices.exists(index=BOOKS_INDEX)
    if exists:
        return

    await es_client.indices.create(
        index=BOOKS_INDEX,
        mappings={
            "properties": {
                "title": {"type": "text"},
                "author": {"type": "text"},
                "summary": {"type": "text"},
                "genre": {"type": "keyword"},
                "year": {"type": "integer"},
                "available": {"type": "boolean"},
            }
        },
    )


async def consume_books() -> None:
    es_client = AsyncElasticsearch(ELASTICSEARCH_URL)
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id="bibliostack-indexer",
        auto_offset_reset="earliest",
    )

    await ensure_books_index(es_client)
    await consumer.start()

    try:
        async for message in consumer:
            event = json.loads(message.value.decode("utf-8"))
            if event.get("event_type") != "book_created":
                continue

            book_id = event["id"]
            document = {
                "title": event["title"],
                "author": event["author"],
                "summary": event.get("summary"),
                "genre": event.get("genre"),
                "year": event.get("year"),
                "available": event.get("available", True),
            }

            await es_client.index(index=BOOKS_INDEX, id=book_id, document=document)
            print(f"Indexed book {book_id}: {document['title']}")
    finally:
        await consumer.stop()
        await es_client.close()


if __name__ == "__main__":
    asyncio.run(consume_books())

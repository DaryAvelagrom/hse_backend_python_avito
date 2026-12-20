from contextlib import asynccontextmanager

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from settings import KAFKA_BOOTSTRAP_SERVERS, KAFKA_GROUP, MODERATION_TOPIC


@asynccontextmanager
async def running_client(client):
    try:
        await client.start()
        yield client
    finally:
        await client.stop()


def producer_client():
    return running_client(AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, acks="all",
    ))


def consumer_client():
    return running_client(AIOKafkaConsumer(
        MODERATION_TOPIC, bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_GROUP, enable_auto_commit=False, auto_offset_reset="earliest",
    ))

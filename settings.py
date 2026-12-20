import os
from pathlib import Path

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw"
)
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_GROUP = os.getenv("KAFKA_GROUP", "moderation-worker")
MODERATION_TOPIC = os.getenv("MODERATION_TOPIC", "moderation.requests")
MODERATION_DLQ_TOPIC = os.getenv("MODERATION_DLQ_TOPIC", "moderation.requests.dlq")
LOG_DIR = Path(__file__).resolve().parent / "logs"
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

MODEL_DELAY_MIN_S = float(os.getenv("MODEL_DELAY_MIN_S", "0.1"))
MODEL_DELAY_MAX_S = float(os.getenv("MODEL_DELAY_MAX_S", "6"))
MODEL_FAILURE_RATE = float(os.getenv("MODEL_FAILURE_RATE", "0"))
MODEL_TIMEOUT_S = float(os.getenv("MODEL_TIMEOUT_S", "3"))
MODEL_MAX_CONCURRENCY = int(os.getenv("MODEL_MAX_CONCURRENCY", "64"))
MODEL_QUEUE_TIMEOUT_S = float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.025"))
if MODEL_MAX_CONCURRENCY < 0 or not 0 <= MODEL_QUEUE_TIMEOUT_S < float("inf"):
    raise ValueError("Invalid model concurrency or queue timeout")

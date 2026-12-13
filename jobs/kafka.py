import os

BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
REQUESTS = "moderation.requests"
DLQ = "moderation.requests.dlq"

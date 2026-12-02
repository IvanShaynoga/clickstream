import os

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://clickstream:clickstream@localhost:5432/clickstream")
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "clicks")
KAFKA_GROUP_ID = os.environ.get("KAFKA_GROUP_ID", "analytics-worker")
BATCH_MAX_RECORDS = int(os.environ.get("BATCH_MAX_RECORDS", "500"))
METRICS_PORT = int(os.environ.get("METRICS_PORT", "9100"))
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO")

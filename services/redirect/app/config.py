import os

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://clickstream:clickstream@localhost:5432/clickstream")
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "clicks")
CACHE_TTL_SECONDS = int(os.environ.get("CACHE_TTL_SECONDS", "3600"))
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO")

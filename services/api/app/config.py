import os

# Вся конфигурация только из переменных окружения (12-factor).
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://clickstream:clickstream@localhost:5432/clickstream")
BASE_URL = os.environ.get("BASE_URL", "http://localhost:8001")
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO")
CODE_LENGTH = int(os.environ.get("CODE_LENGTH", "7"))

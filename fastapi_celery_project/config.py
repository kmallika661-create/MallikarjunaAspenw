import os


# =========================================================
# DATABASE CONFIG
# =========================================================
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+psycopg2://postgres:root@localhost:5432/mydatabase")
DB_POOL_SIZE = int(os.getenv("DB_POOL_SIZE", 5))
DB_MAX_OVERFLOW = int(os.getenv("DB_MAX_OVERFLOW", 10))

# =========================================================
# CELERY CONFIG
# =========================================================
CELERY_BROKER_URL = os.getenv("CELERY_BROKER_URL", "redis://localhost:6379/0")
CELERY_BACKEND_URL = os.getenv("CELERY_BACKEND_URL", "redis://localhost:6379/1")

# =========================================================
# RATE LIMIT CONFIG
# =========================================================
GLOBAL_RATE_LIMIT = int(os.getenv("GLOBAL_RATE_LIMIT", 10))
PROVIDER_LIMITS = {
    "api1": int(os.getenv("API1_RATE_LIMIT", 5)),
    "api2": int(os.getenv("API2_RATE_LIMIT", 3)),
    "api3": int(os.getenv("API3_RATE_LIMIT", 2)),
}

# =========================================================
# API ENDPOINTS
# =========================================================
API_ENDPOINTS = {
    "api1": os.getenv("API1_URL", "https://jsonplaceholder.typicode.com/posts"),
    "api2": os.getenv("API2_URL", "https://jsonplaceholder.typicode.com/comments"),
    "api3": os.getenv("API3_URL", "https://jsonplaceholder.typicode.com/albums"),
}

# =========================================================
# FETCH CONFIG
# =========================================================
FETCH_RETRIES = int(os.getenv("FETCH_RETRIES", 3))
FETCH_TIMEOUT = int(os.getenv("FETCH_TIMEOUT", 5))

# =========================================================
# THREAD CONFIG
# =========================================================
THREADPOOL_MAX_WORKERS = int(os.getenv("THREADPOOL_MAX_WORKERS", 5))

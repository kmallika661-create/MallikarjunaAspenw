from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, validator
from sqlalchemy import create_engine, text ,select, desc
from sqlalchemy.exc import SQLAlchemyError
from celery import Celery
from concurrent.futures import ThreadPoolExecutor, as_completed
import uuid
import hashlib
import threading
import time
import requests
import json
import config
import urls

# =========================================================
# DATABASE CONFIG
# =========================================================


DATABASE_URL = config.DATABASE_URL

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    pool_size=config.DB_POOL_SIZE,
    max_overflow=config.DB_MAX_OVERFLOW ,
)

# =========================================================
# CELERY CONFIG
# =========================================================

#celery -A main.celery_app worker --loglevel=info --pool=
celery_app = Celery(
    "ingestion",
    broker=config.CELERY_BROKER_URL,
    backend=config.CELERY_BACKEND_URL,
)

# =========================================================
# THREAD-SAFE 
# =========================================================
class TokenBucket:
    def __init__(self, rate: int):
        self.capacity = rate
        self.tokens = rate
        self.rate = rate
        self.last_refill = time.monotonic()
        self.lock = threading.Lock()

    def consume(self):
        while True:
            with self.lock:
                now = time.monotonic()
                elapsed = now - self.last_refill
                refill = elapsed * self.rate
                if refill > 0:
                    self.tokens = min(self.capacity, self.tokens + refill)
                    self.last_refill = now
                if self.tokens >= 1:
                    self.tokens -= 1
                    return
                wait_time = (1 - self.tokens) / self.rate
            time.sleep(wait_time)

provider_limits = {"api1": 5, "api2": 3, "api3": 2}
provider_buckets = {p: TokenBucket(r) for p, r in provider_limits.items()}
global_bucket = TokenBucket(rate=10)

def rate_limit(provider: str):
    global_bucket.consume()
    provider_buckets[provider].consume()

# =========================================================
# Pydantic Schema
# =========================================================
class Entity(BaseModel):
    provider: str
    external_id: str
    name: str
    derived_field: str | None = None

    @validator("provider", "external_id", "name")
    def not_empty(cls, v, field):
        if not v or not str(v).strip():
            raise ValueError(f"{field.name} cannot be empty")
        return v

# =========================================================
# API FETCH
# =========================================================
def fetch_api(provider: str, url: str, retries=3, timeout=5):
    for attempt in range(retries):
        try:
            rate_limit(provider)
            response = requests.get(url, timeout=timeout)
            response.raise_for_status()
            data = response.json()
            return data
        except Exception as e:
            if attempt < retries - 1:
                time.sleep(2 ** attempt)
            else:
                raise e

# =========================================================
# DATA PROCESSING
# =========================================================
def process_data(provider: str, data):
    normalized = []
    for item in data:
        try:
            external_id = str(item.get("id") or "")
            name_value = item.get("title") or item.get("name") or "unknown"
            if not external_id:
                continue

            entity = Entity(
                provider=provider,
                external_id=external_id,
                name=name_value,
                derived_field=f"len_{len(name_value)}",
            )
            normalized.append(entity)
        except Exception:
            continue
    return normalized

# =========================================================
# CELERY TASK
# =========================================================
@celery_app.task(bind=True, max_retries=3)
def run_ingestion(self, job_id: str):
   
    apis =urls.API_URLS

    # Mark job RUNNING
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE jobs SET state='RUNNING', updated_at=NOW() WHERE id=:id"),
            {"id": job_id},
        )

    try:
        results = []

        # Parallel fetch
        with ThreadPoolExecutor(max_workers=5) as executor:
            futures = {executor.submit(fetch_api, provider, url): provider for provider, url in apis.items()}
            for future in as_completed(futures):
                provider = futures[future]
                data = future.result()

                # Store raw events
                with engine.begin() as conn:
                    for item in data:
                        conn.execute(
                            text("""
                                INSERT INTO raw_events
                                (job_id, provider, external_id, raw_json, created_at)
                                VALUES (:job_id, :provider, :external_id, :raw_json, NOW())
                            """),
                            {
                                "job_id": job_id,
                                "provider": provider,
                                "external_id": str(item.get("id") or ""),
                                "raw_json": json.dumps(item),
                            },
                        )

                results.extend(process_data(provider, data))

        inserted_count = 0

        # Idempotent insert with deduplication
        with engine.begin() as conn:
            for e in results:
                key = hashlib.md5((e.provider + e.external_id).encode()).hexdigest()
                result = conn.execute(
                    text("""
                        INSERT INTO entities
                        (provider, external_id, name, derived_field, idempotency_key)
                        VALUES (:provider, :external_id, :name, :derived_field, :key)
                        ON CONFLICT (idempotency_key) DO NOTHING
                    """),
                    {
                        "provider": e.provider,
                        "external_id": e.external_id,
                        "name": e.name,
                        "derived_field": e.derived_field,
                        "key": key,
                    },
                )
                if result.rowcount > 0:
                    inserted_count += 1

        # Mark job COMPLETED
        with engine.begin() as conn:
            conn.execute(
                text("""
                    UPDATE jobs
                    SET state='COMPLETED',
                        entities_count=:count,
                        updated_at=NOW()
                    WHERE id=:id
                """),
                {"id": job_id, "count": inserted_count},
            )

    except Exception as e:
        # Update job FAILED
        with engine.begin() as conn:
            conn.execute(
                text("""
                    UPDATE jobs
                    SET state='FAILED',
                        error=:error,
                        updated_at=NOW()
                    WHERE id=:id
                """),
                {"id": job_id, "error": str(e)},
            )
        raise self.retry(exc=e, countdown=5)

# =========================================================
# FASTAPI APP
# =========================================================
app = FastAPI()

@app.get("/jobs")
def start_job():
    job_id = str(uuid.uuid4())
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO jobs (id, state, entities_count) VALUES (:id, 'PENDING', 0)"),
            {"id": job_id},
        )
    run_ingestion.delay(job_id)
    return {"job_id": job_id, "status": "PENDING"}

@app.get("/jobs/{job_id}")
def get_job_status(job_id: str):
    try:
        uuid.UUID(job_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid Job ID format")
    with engine.connect() as conn:
        result = conn.execute(text("SELECT * FROM jobs WHERE id=:id"), {"id": job_id}).mappings().fetchone()
    if not result:
        raise HTTPException(status_code=404, detail="Job not found")
    return dict(result)

@app.get("/entities")
def get_entities(provider: str | None = None):
    with engine.connect() as conn:
        if provider:
            result = conn.execute(
                text("SELECT * FROM entities WHERE provider=:provider"),
                {"provider": provider},
            ).mappings().all()
        else:
            result = conn.execute(text("SELECT * FROM entities")).mappings().all()
    return {"count": len(result), "entities": result}

@app.get("/raw_events")
def get_raw_events(provider: str | None = None):
    with engine.connect() as conn:
        if provider:
            result = conn.execute(
                text("SELECT job_id, provider, external_id, raw_json, created_at FROM raw_events WHERE provider=:provider ORDER BY created_at DESC"),
                {"provider": provider},
            ).mappings().all()
        else:
            result = conn.execute(
                text("SELECT job_id, provider, external_id, raw_json, created_at FROM raw_events ORDER BY created_at DESC")
            ).mappings().all()
            

    # Convert raw_json from string to dict
    events = []
    for row in result:
        events.append({
            "job_id": row["job_id"],
            "provider": row["provider"],
            "external_id": row["external_id"],
            "raw_json": row["raw_json"] if isinstance(row["raw_json"], dict) else json.loads(row["raw_json"]),
            "created_at": row["created_at"].isoformat() if row["created_at"] else None
        })

    return {"count": len(events), "raw_events": events}

@app.get("/health")
def health_check():
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        db_status = "ok"
    except SQLAlchemyError:
        db_status = "down"
    return {
        "status": "ok",
        "redis": "ok",
        "postgres": db_status
    }
from sqlalchemy import create_engine, MetaData, Table, Column, String, Integer, Text, JSON, TIMESTAMP, UniqueConstraint
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.sql import func

# Database URL
DATABASE_URL = "postgresql+psycopg2://postgres:root@localhost:5432/mydatabase"

# Engine and metadata
engine = create_engine(DATABASE_URL)
metadata = MetaData()

# =========================================================
# Jobs table
# =========================================================
jobs = Table(
    "jobs",
    metadata,
    Column("id", UUID(as_uuid=True), primary_key=True),
    Column("state", String(50)),
    Column("entities_count", Integer, default=0),
    Column("error", Text),
    Column("created_at", TIMESTAMP(timezone=True), server_default=func.now()),
    Column("updated_at", TIMESTAMP(timezone=True), server_default=func.now(), onupdate=func.now()),
)

# =========================================================
# Entities table
# =========================================================
entities = Table(
    "entities",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("provider", String(50)),
    Column("external_id", String(50)),
    Column("name", Text),
    Column("derived_field", Text),
    Column("idempotency_key", String(64), unique=True),
)

# =========================================================
# Raw events table
# =========================================================
raw_events = Table(
    "raw_events",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("job_id", UUID(as_uuid=True), nullable=False),
    Column("provider", String(50), nullable=False),
    Column("external_id", String(255), nullable=False),
    Column("raw_json", JSONB, nullable=False),
    Column("created_at", TIMESTAMP(timezone=True), server_default=func.now()),
    UniqueConstraint("provider", "external_id", "job_id", name="uq_raw_events_provider_external_job"),
)

# =========================================================
# Create all tables
# =========================================================
metadata.create_all(engine)

print("Tables created successfully!")
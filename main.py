from __future__ import annotations

import asyncio
import io
import json
import logging
import random
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi import FastAPI
from minio import Minio
from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorCollection
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import JSON, DateTime, String, desc, select
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

logger = logging.getLogger("test-system")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    postgres_host: str = "postgres"
    postgres_port: int = 5432
    postgres_db: str = "app_db"
    postgres_user: str = "app_user"
    postgres_password: str = "app_password"

    mongo_uri: str = "mongodb://mongo:27017"
    mongo_db: str = "app_db"
    mongo_collection: str = "events_mirror"

    minio_endpoint: str = "minio:9000"
    minio_access_key: str = "minioadmin"
    minio_secret_key: str = "minioadmin"
    minio_secure: bool = False
    minio_bucket: str = "test-data"

    scheduler_interval_sec: int = 1

    @property
    def postgres_dsn(self) -> str:
        return (
            "postgresql+asyncpg://"
            f"{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


settings = Settings()


class Base(DeclarativeBase):
    pass


class EventRecord(Base):
    __tablename__ = "events"

    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    object_name: Mapped[str] = mapped_column(String(255), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class AppState:
    def __init__(self) -> None:
        self.engine: AsyncEngine | None = None
        self.sessionmaker: async_sessionmaker[AsyncSession] | None = None
        self.mongo_client: AsyncIOMotorClient | None = None
        self.mongo_collection: AsyncIOMotorCollection | None = None
        self.minio_client: Minio | None = None
        self.scheduler = AsyncIOScheduler()


state = AppState()


def generate_random_payload() -> dict[str, Any]:
    return {
        "campaign": random.choice(["alpha", "beta", "gamma", "delta"]),
        "clicks": random.randint(10, 2000),
        "ctr": round(random.uniform(0.1, 12.0), 2),
        "budget_usd": round(random.uniform(50.0, 1500.0), 2),
        "active": random.choice([True, False]),
    }


def _ensure_minio_bucket_sync() -> None:
    assert state.minio_client is not None

    if not state.minio_client.bucket_exists(settings.minio_bucket):
        state.minio_client.make_bucket(settings.minio_bucket)
        logger.info("Created MinIO bucket: %s", settings.minio_bucket)


async def ensure_schema() -> None:
    assert state.engine is not None
    async with state.engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)


async def upload_event_file_to_minio(event_id: str, payload: dict[str, Any], created_at: str) -> str:
    object_name = f"events/{event_id}.json"
    content = json.dumps(
        {"id": event_id, "created_at": created_at, "payload": payload},
        ensure_ascii=False,
    ).encode("utf-8")
    file_obj = io.BytesIO(content)

    assert state.minio_client is not None
    await asyncio.to_thread(
        state.minio_client.put_object,
        settings.minio_bucket,
        object_name,
        file_obj,
        len(content),
        "application/json",
    )
    return object_name


async def scheduler_job() -> None:
    assert state.sessionmaker is not None
    assert state.mongo_collection is not None

    event_id = str(uuid.uuid4())
    created_at = datetime.now(UTC)
    payload = generate_random_payload()
    created_at_iso = created_at.isoformat()

    object_name = await upload_event_file_to_minio(event_id, payload, created_at_iso)

    async with state.sessionmaker() as session:
        session.add(
            EventRecord(
                id=event_id,
                payload=payload,
                object_name=object_name,
                created_at=created_at,
            )
        )
        await session.commit()

    await state.mongo_collection.insert_one(
        {
            "_id": event_id,
            "payload": payload,
            "object_name": object_name,
            "created_at": created_at_iso,
        }
    )

    logger.info("Generated event: %s", event_id)


async def initialize_services() -> None:
    state.engine = create_async_engine(settings.postgres_dsn, echo=False)
    state.sessionmaker = async_sessionmaker(state.engine, expire_on_commit=False)
    state.mongo_client = AsyncIOMotorClient(settings.mongo_uri)
    state.mongo_collection = state.mongo_client[settings.mongo_db][settings.mongo_collection]
    state.minio_client = Minio(
        endpoint=settings.minio_endpoint,
        access_key=settings.minio_access_key,
        secret_key=settings.minio_secret_key,
        secure=settings.minio_secure,
    )

    await ensure_schema()
    await asyncio.to_thread(_ensure_minio_bucket_sync)


@asynccontextmanager
async def lifespan(_: FastAPI):
    await initialize_services()
    state.scheduler.add_job(
        scheduler_job,
        "interval",
        seconds=settings.scheduler_interval_sec,
        id="random-event-producer",
        max_instances=1,
        coalesce=True,
    )
    state.scheduler.start()
    try:
        yield
    finally:
        state.scheduler.shutdown(wait=False)
        if state.mongo_client is not None:
            state.mongo_client.close()
        if state.engine is not None:
            await state.engine.dispose()


app = FastAPI(title="Test System API", lifespan=lifespan)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/events/latest")
async def latest_events(limit: int = 10) -> dict[str, list[dict[str, Any]]]:
    assert state.sessionmaker is not None
    safe_limit = min(max(limit, 1), 100)

    async with state.sessionmaker() as session:
        result = await session.execute(
            select(EventRecord).order_by(desc(EventRecord.created_at)).limit(safe_limit)
        )
        rows = result.scalars().all()

    return {
        "items": [
            {
                "id": row.id,
                "payload": row.payload,
                "object_name": row.object_name,
                "created_at": row.created_at.isoformat(),
            }
            for row in rows
        ]
    }

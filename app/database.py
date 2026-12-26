import ssl
from collections.abc import AsyncGenerator
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.config import get_settings


def prepare_asyncpg_connection(raw_url: str) -> tuple[str, dict[str, Any]]:
    """Normalize Postgres URLs (Neon/Vercel Marketplace) for SQLAlchemy + asyncpg."""
    normalized = raw_url
    if normalized.startswith("postgres://"):
        normalized = "postgresql+asyncpg://" + normalized[len("postgres://") :]
    elif normalized.startswith("postgresql://"):
        normalized = "postgresql+asyncpg://" + normalized[len("postgresql://") :]

    parts = urlsplit(normalized)
    query_params = dict(parse_qsl(parts.query, keep_blank_values=True))

    connect_args: dict[str, Any] = {
        # Required for Neon PgBouncer (-pooler) transaction pooling
        "statement_cache_size": 0,
    }

    sslmode = query_params.pop("sslmode", None)
    query_params.pop("channel_binding", None)
    if sslmode and sslmode not in ("disable", "allow", "prefer"):
        connect_args["ssl"] = ssl.create_default_context()

    clean_url = urlunsplit(
        (parts.scheme, parts.netloc, parts.path, urlencode(query_params), parts.fragment)
    )
    return clean_url, connect_args


def _create_engine() -> AsyncEngine:
    settings = get_settings()
    url, connect_args = prepare_asyncpg_connection(settings.database_url)
    return create_async_engine(
        url,
        connect_args=connect_args,
        pool_size=settings.db_pool_size,
        max_overflow=settings.db_max_overflow,
        pool_pre_ping=True,
    )


engine = _create_engine()
AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
)


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    async with AsyncSessionLocal() as session:
        yield session
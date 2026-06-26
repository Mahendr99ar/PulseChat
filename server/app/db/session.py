"""
Async SQLAlchemy engine + session factory.

Using the async engine (not sync) end-to-end matters here: this is a
WebSocket server handling many concurrent long-lived connections, so any
blocking DB call would stall the event loop for every other connected
client. asyncpg + SQLAlchemy's async engine keep DB I/O non-blocking.
"""
from __future__ import annotations

from collections.abc import AsyncGenerator

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase

from app.core.config import get_settings

settings = get_settings()

engine = create_async_engine(
    settings.database_url,
    pool_size=20,
    max_overflow=10,
    pool_pre_ping=True,  # avoids using a dead connection after DB restarts/network blips
    echo=False,
)

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,  # so objects stay usable after commit, no surprise re-fetch
    autoflush=False,
)


class Base(DeclarativeBase):
    pass


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """FastAPI dependency: yields a session, guarantees close() on exit."""
    async with AsyncSessionLocal() as session:
        yield session

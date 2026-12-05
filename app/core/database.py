"""Async SQLAlchemy engine, session factory, and base model class."""
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase

from app.core.config import settings

engine = create_async_engine(
    settings.database_url,
    echo=settings.debug,
    # aiosqlite requires check_same_thread=False equivalent via connect_args
    connect_args={"check_same_thread": False} if "sqlite" in settings.database_url else {},
)

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
    autocommit=False,
)


class Base(DeclarativeBase):
    """Shared declarative base for all ORM models."""
    pass


async def get_db() -> AsyncSession:  # type: ignore[return]
    """FastAPI dependency that yields a DB session and closes it after the request."""
    async with AsyncSessionLocal() as session:
        yield session


async def init_db() -> None:
    """Create all tables that do not yet exist. Called at application startup."""
    # Import models here so SQLAlchemy sees them before create_all
    import app.models.monitoring  # noqa: F401
    import app.models.sentinel    # noqa: F401
    import app.models.log_entry   # noqa: F401
    import app.models.learning_record  # noqa: F401

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    # Reset stale demo state from previous runs so the dashboard starts clean.
    from app.models.sentinel import DemoScenarioState, Incident
    from sqlalchemy import update
    async with AsyncSessionLocal() as session:
        await session.execute(update(DemoScenarioState).values(injected=False, injected_at=None))
        await session.execute(
            update(Incident)
            .where(Incident.status.notin_(["resolved", "escalated"]))
            .values(status="resolved")
        )
        await session.commit()

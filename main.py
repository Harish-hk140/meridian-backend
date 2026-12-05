"""
Sentinel FastAPI application entry point.

Start with:
    cd backend
    uvicorn main:app --reload --port 8000
"""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api import monitoring, sentinel, websocket, detection, log_analysis, root_cause, impact_analysis, solution_recommendation, recovery, verification, learning, orchestrator, error_reporting, demo_fix
from app.core.config import settings
from app.core.database import init_db
from app.services.monitoring_engine import monitoring_engine

logging.basicConfig(
    level=logging.DEBUG if settings.debug else logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup: initialise DB, seed agents, start monitoring engine."""
    logger.info("Sentinel backend starting up …")
    await init_db()

    # Seed the agent roster if the table is empty
    from app.core.database import AsyncSessionLocal
    from app.services.sentinel_service import SentinelService
    async with AsyncSessionLocal() as db:
        await SentinelService.list_agents(db)  # triggers seeding

    # Start the monitoring engine background scheduler
    await monitoring_engine.start()
    logger.info("Sentinel backend ready on port %d", settings.port)
    yield
    # Shutdown
    await monitoring_engine.stop()
    logger.info("Sentinel backend shut down")


app = FastAPI(
    title="Sentinel Backend",
    description="Autonomous operations backend for the Meridian storefront.",
    version="0.1.0",
    lifespan=lifespan,
)

# CORS — allow the Vite dev server and any localhost origin
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "https://meridian-frontend-inky.vercel.app",
        "http://localhost:5173",
        "http://localhost:5174",
        "http://localhost:8080",
        "http://localhost:8081",
        "http://127.0.0.1:5173",
        "http://127.0.0.1:5174",
        "http://127.0.0.1:8080",
        "http://127.0.0.1:8081",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Register routers
app.include_router(sentinel.router)
app.include_router(monitoring.router)
app.include_router(detection.router)
app.include_router(log_analysis.router)
app.include_router(root_cause.router)
app.include_router(impact_analysis.router)
app.include_router(solution_recommendation.router)
app.include_router(recovery.router)
app.include_router(verification.router)
app.include_router(learning.router)
app.include_router(orchestrator.router)
app.include_router(error_reporting.router)
app.include_router(demo_fix.router)
app.include_router(websocket.router)


@app.get("/", include_in_schema=False)
async def root():
    return {"service": "Sentinel", "status": "running", "docs": "/docs"}

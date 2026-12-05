"""
WebSocket endpoint: /ws/events
Clients (the frontend realtime.ts hook) connect here and receive
JSON-serialised SentinelEvent messages pushed by agents.
"""
from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

logger = logging.getLogger(__name__)
router = APIRouter(tags=["websocket"])


class ConnectionManager:
    def __init__(self) -> None:
        self._active: list[WebSocket] = []

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self._active.append(ws)
        logger.info("WS client connected. Active: %d", len(self._active))

    def disconnect(self, ws: WebSocket) -> None:
        if ws in self._active:
            self._active.remove(ws)
        logger.info("WS client disconnected. Active: %d", len(self._active))

    async def broadcast(self, event_type: str, payload: Any) -> None:
        """Broadcast a SentinelEvent to all connected clients."""
        message = json.dumps({"type": event_type, "payload": payload})
        dead: list[WebSocket] = []
        for ws in list(self._active):
            try:
                await ws.send_text(message)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


manager = ConnectionManager()


@router.websocket("/ws/events")
async def ws_events(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        # Send a connected acknowledgement
        await websocket.send_text(
            json.dumps({"type": "connected", "payload": {"message": "Sentinel backend connected."}})
        )
        # Keep alive — agents push events via manager.broadcast()
        while True:
            try:
                # We just keep the connection open; client may send pings
                data = await asyncio.wait_for(websocket.receive_text(), timeout=30)
                _ = data  # ignore client messages for now
            except asyncio.TimeoutError:
                # Send a heartbeat
                await websocket.send_text(json.dumps({"type": "ping", "payload": {}}))
    except WebSocketDisconnect:
        pass
    finally:
        manager.disconnect(websocket)

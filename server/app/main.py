from __future__ import annotations

import logging

from fastapi import FastAPI, Query, WebSocket
from fastapi.middleware.cors import CORSMiddleware

from app.api.auth_routes import router as auth_router
from app.api.room_routes import router as room_router
from app.core.config import get_settings
from app.ws.handler import handle_connection
from app.ws.registry import registry

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

settings = get_settings()

app = FastAPI(title="PulseChat", version="0.1.0-phase1")

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_allow_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(auth_router)
app.include_router(room_router)


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "instance_id": settings.instance_id,
        "local_connections": registry.local_connection_count(),
        "local_users": registry.local_user_count(),
    }


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket, token: str = Query(...)):
    """
    Auth via query param (`?token=...`) because browsers cannot set
    custom headers during the WebSocket handshake. See
    app/core/auth.py docstring for the security tradeoff/mitigation.
    """
    await handle_connection(websocket, token)

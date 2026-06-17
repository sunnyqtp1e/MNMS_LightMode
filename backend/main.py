"""
MNMS — MMCM Noise Monitoring System
backend/main.py — Phase 2: FastAPI Backend + WebSocket Gateway

Responsibilities:
  - REST API for zone CRUD, analytics, logs, device enumeration, and config
  - WebSocket hub that fans out ZoneReading events from the engine's asyncio.Queue
  - Static file serving for the compiled React frontend (../frontend/dist)
  - Shared SQLite connection pool managed via application lifespan
  - In-process launch of the audio engine (engine.main) so a single
    `python -m backend.main` command starts the complete system

Deployment:
    # Standalone API + engine (normal mode)
    python backend\\main.py

    # API only — engine running separately or not at all
    python backend\\main.py --no-engine

    # Custom paths
    python backend\\main.py --db data\\mnms.db --host 0.0.0.0 --port 8000
"""

from __future__ import annotations

# ---------------------------------------------------------------------------
# sys.path fix — must happen before ANY local imports
# ---------------------------------------------------------------------------
# When Python runs  `python backend\main.py`  it adds  backend\  to sys.path,
# NOT the project root.  engine\  lives in the project root, so
# `import engine.main` fails with "No module named 'engine'".
# Inserting the project root (parent of this file's directory) fixes it.
import sys
from pathlib import Path as _Path
_PROJECT_ROOT = str(_Path(__file__).resolve().parent.parent)
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)
# ---------------------------------------------------------------------------

import argparse
import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from dataclasses import asdict
from pathlib import Path
from typing import Any, AsyncGenerator, Optional

import aiosqlite
from fastapi import (
    FastAPI,
    File,
    HTTPException,
    Query,
    Request,
    UploadFile,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, field_validator

# ---------------------------------------------------------------------------
# Paths & defaults
# ---------------------------------------------------------------------------

ROOT_DIR = Path(__file__).parent.parent
DB_DEFAULT_PATH = ROOT_DIR / "data" / "mnms.db"
FRONTEND_DIST = ROOT_DIR / "frontend" / "dist"

# ---------------------------------------------------------------------------
# Inline database schema
# ---------------------------------------------------------------------------
# Defined here so the backend can always create tables — even if engine.main
# cannot be imported yet (e.g. missing dependency, wrong sys.path at startup).
# All statements are idempotent (CREATE TABLE IF NOT EXISTS / INSERT OR IGNORE).

SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous  = NORMAL;
PRAGMA cache_size   = -16000;
PRAGMA temp_store   = MEMORY;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS zones (
    id                              INTEGER PRIMARY KEY AUTOINCREMENT,
    name                            TEXT    NOT NULL UNIQUE,
    description                     TEXT,
    mic_device_index                INTEGER NOT NULL DEFAULT -1,
    speaker_device_index            INTEGER NOT NULL DEFAULT -1,
    speaker_sink_id                 TEXT,
    threshold_acceptable_db         REAL    NOT NULL DEFAULT 45.0,
    threshold_moderate_db           REAL    NOT NULL DEFAULT 55.0,
    threshold_excessive_db          REAL    NOT NULL DEFAULT 70.0,
    threshold_alarming_db           REAL    NOT NULL DEFAULT 85.0,
    announcement_acceptable_path    TEXT,
    announcement_moderate_path      TEXT,
    announcement_excessive_path     TEXT,
    announcement_alarming_path      TEXT,
    announcement_cooldown_seconds   REAL    NOT NULL DEFAULT 60.0,
    is_active                       INTEGER NOT NULL DEFAULT 1
                                    CHECK(is_active IN (0, 1)),
    created_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
    updated_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
);

CREATE TABLE IF NOT EXISTS db_readings (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    zone_id         INTEGER NOT NULL REFERENCES zones(id) ON DELETE CASCADE,
    db_level        REAL    NOT NULL,
    classification  TEXT    NOT NULL
                    CHECK(classification IN
                          ('acceptable','moderate','excessive','alarming')),
    sampled_at      TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS db_hourly_agg (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    zone_id         INTEGER NOT NULL REFERENCES zones(id) ON DELETE CASCADE,
    hour_bucket     TEXT    NOT NULL,
    avg_db          REAL    NOT NULL,
    max_db          REAL    NOT NULL,
    sample_count    INTEGER NOT NULL,
    pct_acceptable  REAL    NOT NULL DEFAULT 0.0,
    pct_moderate    REAL    NOT NULL DEFAULT 0.0,
    pct_excessive   REAL    NOT NULL DEFAULT 0.0,
    pct_alarming    REAL    NOT NULL DEFAULT 0.0,
    UNIQUE(zone_id, hour_bucket)
);

CREATE TABLE IF NOT EXISTS announcement_log (
    id                     INTEGER PRIMARY KEY AUTOINCREMENT,
    zone_id                INTEGER NOT NULL REFERENCES zones(id) ON DELETE CASCADE,
    peak_db                REAL    NOT NULL,
    audio_file_path        TEXT    NOT NULL,
    classification_trigger TEXT    NOT NULL,
    played_at              TEXT    NOT NULL
                           DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
);

CREATE TABLE IF NOT EXISTS system_config (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    key         TEXT    NOT NULL UNIQUE,
    value       TEXT    NOT NULL,
    updated_at  TEXT    NOT NULL
                DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
);

INSERT OR IGNORE INTO system_config (key, value) VALUES
    ('library_open_hour',         '8'),
    ('library_close_hour',        '20'),
    ('sample_interval_ms',        '50'),
    ('ws_broadcast_interval_ms',  '500'),
    ('db_batch_interval_seconds', '2'),
    ('version',                   '1.0.0-windows');

CREATE INDEX IF NOT EXISTS idx_readings_zone_time
    ON db_readings(zone_id, sampled_at DESC);
CREATE INDEX IF NOT EXISTS idx_readings_time
    ON db_readings(sampled_at DESC);
CREATE INDEX IF NOT EXISTS idx_hourly_zone_bucket
    ON db_hourly_agg(zone_id, hour_bucket DESC);
CREATE INDEX IF NOT EXISTS idx_ann_log_played_at
    ON announcement_log(played_at DESC);
"""

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

log = logging.getLogger("mnms.backend")


def configure_logging(level: str = "INFO") -> None:
    logging.basicConfig(
        stream=sys.stdout,
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s  %(levelname)-8s  %(name)s — %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


# ---------------------------------------------------------------------------
# Application state container
# ---------------------------------------------------------------------------

class AppState:
    """
    Mutable singleton attached to app.state.
    Holds the shared DB connection, WebSocket registry, and the engine
    EngineState reference (when running in-process).
    """
    def __init__(self) -> None:
        self.db: Optional[aiosqlite.Connection] = None
        self.ws_clients: set[WebSocket] = set()
        # Set to the engine's EngineState when launched in-process
        self.engine_state: Any = None
        # asyncio.Task handle for the WS broadcaster background task
        self.broadcaster_task: Optional[asyncio.Task] = None


# ---------------------------------------------------------------------------
# Pydantic models
# ---------------------------------------------------------------------------

class ZoneCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    description: Optional[str] = None
    mic_device_index: int = Field(-1, ge=-1)
    speaker_device_index: int = Field(-1, ge=-1)
    speaker_sink_id: Optional[str] = None
    threshold_acceptable_db: float = Field(45.0, ge=-90.0, le=140.0)
    threshold_moderate_db: float = Field(55.0, ge=-90.0, le=140.0)
    threshold_excessive_db: float = Field(70.0, ge=-90.0, le=140.0)
    threshold_alarming_db: float = Field(85.0, ge=-90.0, le=140.0)
    announcement_acceptable_path: Optional[str] = None
    announcement_moderate_path: Optional[str] = None
    announcement_excessive_path: Optional[str] = None
    announcement_alarming_path: Optional[str] = None
    announcement_cooldown_seconds: float = Field(60.0, ge=5.0, le=3600.0)
    is_active: bool = True

    @field_validator(
        "announcement_acceptable_path",
        "announcement_moderate_path",
        "announcement_excessive_path",
        "announcement_alarming_path",
        mode="before",
    )
    @classmethod
    def validate_audio_path(cls, v: Optional[str]) -> Optional[str]:
        if v is None or v.strip() == "":
            return None
        p = Path(v)
        if not p.suffix.lower() in {".wav", ".mp3", ".ogg", ".flac", ".aiff"}:
            raise ValueError(f"Unsupported audio format: {p.suffix}")
        return str(p)

    @field_validator("threshold_moderate_db", mode="after")
    @classmethod
    def moderate_above_acceptable(cls, v: float, info: Any) -> float:
        acc = info.data.get("threshold_acceptable_db", 45.0)
        if v <= acc:
            raise ValueError("threshold_moderate_db must be > threshold_acceptable_db")
        return v

    @field_validator("threshold_excessive_db", mode="after")
    @classmethod
    def excessive_above_moderate(cls, v: float, info: Any) -> float:
        mod = info.data.get("threshold_moderate_db", 55.0)
        if v <= mod:
            raise ValueError("threshold_excessive_db must be > threshold_moderate_db")
        return v

    @field_validator("threshold_alarming_db", mode="after")
    @classmethod
    def alarming_above_excessive(cls, v: float, info: Any) -> float:
        exc = info.data.get("threshold_excessive_db", 70.0)
        if v <= exc:
            raise ValueError("threshold_alarming_db must be > threshold_excessive_db")
        return v


class ZoneUpdate(ZoneCreate):
    """All fields optional for PATCH semantics."""
    name: Optional[str] = Field(None, min_length=1, max_length=120)
    mic_device_index: Optional[int] = Field(None, ge=-1)
    speaker_device_index: Optional[int] = Field(None, ge=-1)
    threshold_acceptable_db: Optional[float] = Field(None, ge=-90.0, le=140.0)
    threshold_moderate_db: Optional[float] = Field(None, ge=-90.0, le=140.0)
    threshold_excessive_db: Optional[float] = Field(None, ge=-90.0, le=140.0)
    threshold_alarming_db: Optional[float] = Field(None, ge=-90.0, le=140.0)
    announcement_cooldown_seconds: Optional[float] = Field(None, ge=5.0, le=3600.0)
    is_active: Optional[bool] = None


class SystemConfigUpdate(BaseModel):
    library_open_hour: Optional[int] = Field(None, ge=0, le=23)
    library_close_hour: Optional[int] = Field(None, ge=0, le=23)
    sample_interval_ms: Optional[int] = Field(None, ge=10, le=5000)
    ws_broadcast_interval_ms: Optional[int] = Field(None, ge=100, le=10000)
    db_batch_interval_seconds: Optional[float] = Field(None, ge=0.5, le=60.0)
    announcement_cooldown_seconds: Optional[float] = Field(None, ge=5.0, le=3600.0)


# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------

async def get_db(request: Request) -> aiosqlite.Connection:
    """Dependency-style helper — returns the shared connection from app state."""
    return request.app.state.mnms.db


async def fetch_system_config(db: aiosqlite.Connection) -> dict[str, str]:
    rows = await db.execute_fetchall("SELECT key, value FROM system_config")
    return {r["key"]: r["value"] for r in rows}


async def row_to_dict(row: aiosqlite.Row) -> dict:
    return dict(row)


# ---------------------------------------------------------------------------
# WebSocket connection manager
# ---------------------------------------------------------------------------

class ConnectionManager:
    """Thread-safe (asyncio-safe) set of active WebSocket connections."""

    def __init__(self) -> None:
        self._clients: set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self._clients.add(ws)
        log.info("WS client connected (%d total)", len(self._clients))

    def disconnect(self, ws: WebSocket) -> None:
        self._clients.discard(ws)
        log.info("WS client disconnected (%d remaining)", len(self._clients))

    async def broadcast(self, payload: dict) -> None:
        """
        Send *payload* to every connected client.
        Stale / closed connections are silently pruned.
        """
        if not self._clients:
            return
        message = json.dumps(payload, default=str)
        dead: list[WebSocket] = []
        for ws in list(self._clients):
            try:
                await ws.send_text(message)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self._clients.discard(ws)

    @property
    def count(self) -> int:
        return len(self._clients)


ws_manager = ConnectionManager()


# ---------------------------------------------------------------------------
# WebSocket broadcaster background task
# ---------------------------------------------------------------------------

async def ws_broadcaster(app_state: AppState) -> None:
    """
    Drains the engine's ws_queue (asyncio.Queue[ZoneReading]) and broadcasts
    each batch to all connected WebSocket clients.

    Message envelope:
        {
            "type": "db_update",
            "payload": [
                {
                    "zone_id": 1,
                    "zone_name": "Reading Area",
                    "db_level": 62.4,
                    "classification": "moderate",
                    "sampled_at": 1718000000.123
                },
                ...
            ]
        }

    Alert envelope (classification ≥ excessive):
        { "type": "alert", "payload": { ...single ZoneReading... } }
    """
    log.info("WS broadcaster started")
    # Accumulate readings for up to 500 ms before broadcasting as a batch
    BROADCAST_WINDOW = 0.5

    while True:
        batch: list[dict] = []
        deadline = asyncio.get_event_loop().time() + BROADCAST_WINDOW

        # Drain queue until the broadcast window expires
        while asyncio.get_event_loop().time() < deadline:
            if app_state.engine_state is None:
                await asyncio.sleep(0.1)
                break
            q: asyncio.Queue = app_state.engine_state.ws_queue
            try:
                reading = q.get_nowait()
                d = asdict(reading)
                batch.append(d)
                # Immediately emit alert messages for urgent levels
                if d["classification"] in ("excessive", "alarming"):
                    await ws_manager.broadcast({"type": "alert", "payload": d})
            except asyncio.QueueEmpty:
                remaining = deadline - asyncio.get_event_loop().time()
                await asyncio.sleep(min(0.05, max(0.0, remaining)))

        if batch and ws_manager.count > 0:
            await ws_manager.broadcast({"type": "db_update", "payload": batch})

        # If engine not yet attached, sleep briefly
        if app_state.engine_state is None:
            await asyncio.sleep(0.5)


# ---------------------------------------------------------------------------
# Application lifespan
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """
    Startup:  open DB, configure pragmas, start WS broadcaster.
    Shutdown: cancel broadcaster, flush and close DB.
    """
    mnms: AppState = app.state.mnms
    db_path: Path = app.state.db_path

    # Open shared SQLite connection
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = await aiosqlite.connect(str(db_path))
    conn.row_factory = aiosqlite.Row
    for pragma in (
        "PRAGMA journal_mode = WAL",
        "PRAGMA synchronous  = NORMAL",
        "PRAGMA cache_size   = -16000",
        "PRAGMA temp_store   = MEMORY",
        "PRAGMA foreign_keys = ON",
    ):
        await conn.execute(pragma)
    await conn.commit()

    # ── Create all tables unconditionally using inline schema ────────────────
    # This runs every startup but is fully idempotent (IF NOT EXISTS / OR IGNORE).
    # We no longer import from engine.main here — that import was failing when
    # Python couldn't find the engine module, leaving the DB with no tables.
    for _stmt in SCHEMA_SQL.split(";"):
        _s = _stmt.strip()
        if _s:
            await conn.execute(_s)
    await conn.commit()
    log.info("Database schema verified OK")

    mnms.db = conn
    log.info("Database opened: %s", db_path)

    # Start WS broadcaster
    mnms.broadcaster_task = asyncio.create_task(
        ws_broadcaster(mnms), name="ws-broadcaster"
    )

    yield  # --- application serves requests here ---

    # Shutdown
    log.info("Shutting down backend...")
    if mnms.broadcaster_task:
        mnms.broadcaster_task.cancel()
        try:
            await mnms.broadcaster_task
        except asyncio.CancelledError:
            pass
    if mnms.db:
        await mnms.db.close()
    log.info("Backend stopped cleanly.")


# ---------------------------------------------------------------------------
# FastAPI application factory
# ---------------------------------------------------------------------------

def create_app(db_path: Path = DB_DEFAULT_PATH) -> FastAPI:
    mnms_state = AppState()

    application = FastAPI(
        title="MNMS — MMCM Noise Monitoring System",
        version="1.0.0",
        description=(
            "Backend API and WebSocket gateway for real-time library noise monitoring."
        ),
        lifespan=lifespan,
        docs_url="/api/docs",
        redoc_url="/api/redoc",
        openapi_url="/api/openapi.json",
    )

    # Attach shared state before lifespan fires
    application.state.mnms = mnms_state
    application.state.db_path = db_path

    # CORS — restrict to LAN in production; wide-open for dev convenience
    application.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # Register all routers
    _register_routes(application)

    # Serve static frontend — must be LAST so API routes take precedence
    if FRONTEND_DIST.exists():
        application.mount(
            "/", StaticFiles(directory=str(FRONTEND_DIST), html=True), name="frontend"
        )
        log.info("Serving frontend from %s", FRONTEND_DIST)
    else:
        log.warning(
            "Frontend dist directory not found at %s — "
            "API-only mode. Run `npm run build` inside frontend/ to enable the dashboard.",
            FRONTEND_DIST,
        )

    return application


# ---------------------------------------------------------------------------
# Route handlers
# ---------------------------------------------------------------------------

def _register_routes(app: FastAPI) -> None:

    # ------------------------------------------------------------------ #
    # GET /api/health                                                      #
    # ------------------------------------------------------------------ #

    @app.get("/api/health", tags=["system"])
    async def health_check(request: Request) -> dict:
        db: aiosqlite.Connection = await get_db(request)
        try:
            row = await db.execute_fetchall("SELECT COUNT(*) AS n FROM zones")
            zone_count = row[0]["n"] if row else 0
        except Exception:
            zone_count = -1
        mnms: AppState = request.app.state.mnms
        engine_attached = mnms.engine_state is not None
        return {
            "status": "ok",
            "zone_count": zone_count,
            "ws_clients": ws_manager.count,
            "engine_attached": engine_attached,
        }

    # ------------------------------------------------------------------ #
    # GET /api/devices — enumerate live audio input devices               #
    # Used by the dashboard "Scan Devices" button                         #
    # ------------------------------------------------------------------ #

    @app.get("/api/devices", tags=["hardware"])
    async def list_devices() -> dict:
        """
        Returns all audio input devices detected by sounddevice.
        Safe to call even when the engine is not running.
        """
        try:
            import sounddevice as sd  # type: ignore
            devices = sd.query_devices()
            inputs = [
                {
                    "index": idx,
                    "name": dev["name"],
                    "max_input_channels": dev["max_input_channels"],
                    "default_samplerate": int(dev["default_samplerate"]),
                }
                for idx, dev in enumerate(devices)
                if dev["max_input_channels"] > 0
            ]
            outputs = [
                {
                    "index": idx,
                    "name": dev["name"],
                    "max_output_channels": dev["max_output_channels"],
                    "default_samplerate": int(dev["default_samplerate"]),
                }
                for idx, dev in enumerate(devices)
                if dev["max_output_channels"] > 0
            ]
            return {"inputs": inputs, "outputs": outputs}
        except Exception as exc:
            log.warning("Device enumeration failed: %s", exc)
            return {"inputs": [], "outputs": [], "error": str(exc)}

    # ------------------------------------------------------------------ #
    # POST /api/audio/upload — file picker upload                         #
    # ------------------------------------------------------------------ #

    @app.post("/api/audio/upload", tags=["audio"])
    async def upload_audio(
        file: UploadFile = File(...),
    ) -> dict:
        """
        Accepts an audio file from the dashboard file picker.
        Saves to ./audio/ and returns the full absolute path for zone config.
        """
        allowed = {".wav", ".mp3", ".ogg", ".flac", ".aiff", ".m4a"}
        suffix = Path(file.filename).suffix.lower()
        if suffix not in allowed:
            raise HTTPException(
                status_code=400,
                detail=f"Unsupported format '{suffix}'. Allowed: {', '.join(sorted(allowed))}",
            )
        audio_dir = Path("audio")
        audio_dir.mkdir(parents=True, exist_ok=True)
        safe_name = Path(file.filename).name   # strip any dir components
        dest = audio_dir / safe_name
        content = await file.read()
        dest.write_bytes(content)
        log.info("Audio uploaded: %s (%d bytes)", dest, len(content))
        return {
            "path":       str(dest.resolve()),
            "filename":   safe_name,
            "size_bytes": len(content),
        }

    # ------------------------------------------------------------------ #
    # GET /api/zones                                                       #
    # ------------------------------------------------------------------ #

    @app.get("/api/zones", tags=["zones"])
    async def get_zones(
        request: Request,
        active_only: bool = Query(True, description="Filter to is_active=1 zones only"),
    ) -> dict:
        db: aiosqlite.Connection = await get_db(request)
        if active_only:
            rows = await db.execute_fetchall(
                "SELECT * FROM zones WHERE is_active = 1 ORDER BY id"
            )
        else:
            rows = await db.execute_fetchall("SELECT * FROM zones ORDER BY id")

        zones = [dict(r) for r in rows]

        # Attach current live dB reading if engine is running
        mnms: AppState = request.app.state.mnms
        if mnms.engine_state is not None:
            latest = mnms.engine_state.latest
            for zone in zones:
                reading = latest.get(zone["id"])
                if reading:
                    zone["current_db"] = reading.db_level
                    zone["current_classification"] = reading.classification
                else:
                    zone["current_db"] = None
                    zone["current_classification"] = None

        return {"zones": zones, "total": len(zones)}

    # ------------------------------------------------------------------ #
    # GET /api/zones/current — snapshot of latest dB per zone             #
    # ------------------------------------------------------------------ #

    @app.get("/api/zones/current", tags=["zones"])
    async def get_zones_current(request: Request) -> dict:
        """
        Returns the most recent ZoneReading for every active zone.
        Used by the dashboard top-bar metrics (avg dB, hot zone, active count).
        """
        db: aiosqlite.Connection = await get_db(request)
        active_rows = await db.execute_fetchall(
            "SELECT id, name FROM zones WHERE is_active = 1"
        )
        mnms: AppState = request.app.state.mnms

        results = []
        for row in active_rows:
            zone_id = row["id"]
            entry: dict = {"zone_id": zone_id, "zone_name": row["name"]}
            if mnms.engine_state is not None:
                reading = mnms.engine_state.latest.get(zone_id)
                if reading:
                    entry["db_level"] = reading.db_level
                    entry["classification"] = reading.classification
                    entry["sampled_at"] = reading.sampled_at
                else:
                    entry["db_level"] = None
                    entry["classification"] = None
                    entry["sampled_at"] = None
            else:
                # Engine not attached — fall back to last DB record
                last = await db.execute_fetchall(
                    """
                    SELECT db_level, classification, sampled_at
                    FROM db_readings
                    WHERE zone_id = ?
                    ORDER BY sampled_at DESC
                    LIMIT 1
                    """,
                    (zone_id,),
                )
                if last:
                    entry["db_level"] = last[0]["db_level"]
                    entry["classification"] = last[0]["classification"]
                    entry["sampled_at"] = last[0]["sampled_at"]
                else:
                    entry["db_level"] = None
                    entry["classification"] = None
                    entry["sampled_at"] = None
            results.append(entry)

        # Compute summary metrics
        live_readings = [r for r in results if r["db_level"] is not None]
        avg_db = (
            round(sum(r["db_level"] for r in live_readings) / len(live_readings), 2)
            if live_readings else None
        )
        hot_zone = (
            max(live_readings, key=lambda r: r["db_level"])
            if live_readings else None
        )

        # Alerts triggered today
        today_start = time.strftime("%Y-%m-%dT00:00:00Z", time.gmtime())
        alert_row = await db.execute_fetchall(
            "SELECT COUNT(*) AS n FROM announcement_log WHERE played_at >= ?",
            (today_start,),
        )
        alerts_today = alert_row[0]["n"] if alert_row else 0

        return {
            "zones": results,
            "summary": {
                "active_zones": len(active_rows),
                "avg_db": avg_db,
                "hot_zone": hot_zone,
                "alerts_today": alerts_today,
            },
        }

    # ------------------------------------------------------------------ #
    # POST /api/zones — create new zone                                   #
    # ------------------------------------------------------------------ #

    @app.post("/api/zones", status_code=status.HTTP_201_CREATED, tags=["zones"])
    async def create_zone(request: Request, body: ZoneCreate) -> dict:
        db: aiosqlite.Connection = await get_db(request)

        # Check name uniqueness
        existing = await db.execute_fetchall(
            "SELECT id FROM zones WHERE name = ?", (body.name,)
        )
        if existing:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"A zone named '{body.name}' already exists.",
            )

        cursor = await db.execute(
            """
            INSERT INTO zones (
                name, description,
                mic_device_index, speaker_device_index, speaker_sink_id,
                threshold_acceptable_db, threshold_moderate_db,
                threshold_excessive_db, threshold_alarming_db,
                announcement_acceptable_path, announcement_moderate_path,
                announcement_excessive_path, announcement_alarming_path,
                announcement_cooldown_seconds, is_active
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                body.name, body.description,
                body.mic_device_index, body.speaker_device_index, body.speaker_sink_id,
                body.threshold_acceptable_db, body.threshold_moderate_db,
                body.threshold_excessive_db, body.threshold_alarming_db,
                body.announcement_acceptable_path, body.announcement_moderate_path,
                body.announcement_excessive_path, body.announcement_alarming_path,
                body.announcement_cooldown_seconds,
                1 if body.is_active else 0,
            ),
        )
        await db.commit()
        zone_id = cursor.lastrowid

        row = await db.execute_fetchall("SELECT * FROM zones WHERE id = ?", (zone_id,))
        return {"zone": dict(row[0]), "created": True}

    # ------------------------------------------------------------------ #
    # PATCH /api/zones/{zone_id} — partial update                         #
    # ------------------------------------------------------------------ #

    @app.patch("/api/zones/{zone_id}", tags=["zones"])
    async def update_zone(
        request: Request, zone_id: int, body: ZoneUpdate
    ) -> dict:
        db: aiosqlite.Connection = await get_db(request)

        existing = await db.execute_fetchall(
            "SELECT * FROM zones WHERE id = ?", (zone_id,)
        )
        if not existing:
            raise HTTPException(status_code=404, detail="Zone not found.")

        # Build dynamic SET clause from non-None fields only
        updates = body.model_dump(exclude_none=True)
        if not updates:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="No fields provided for update.",
            )
        if "is_active" in updates:
            updates["is_active"] = 1 if updates["is_active"] else 0

        set_clause = ", ".join(f"{k} = ?" for k in updates)
        set_clause += ", updated_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')"
        values = list(updates.values()) + [zone_id]

        await db.execute(
            f"UPDATE zones SET {set_clause} WHERE id = ?", values  # noqa: S608
        )
        await db.commit()

        row = await db.execute_fetchall("SELECT * FROM zones WHERE id = ?", (zone_id,))
        return {"zone": dict(row[0]), "updated": True}

    # ------------------------------------------------------------------ #
    # DELETE /api/zones/{zone_id} — soft-delete (deactivate)              #
    # ------------------------------------------------------------------ #

    @app.delete("/api/zones/{zone_id}", tags=["zones"])
    async def deactivate_zone(request: Request, zone_id: int) -> dict:
        db: aiosqlite.Connection = await get_db(request)
        existing = await db.execute_fetchall(
            "SELECT id FROM zones WHERE id = ?", (zone_id,)
        )
        if not existing:
            raise HTTPException(status_code=404, detail="Zone not found.")
        await db.execute(
            """
            UPDATE zones SET is_active = 0,
            updated_at = strftime('%Y-%m-%dT%H:%M:%SZ','now')
            WHERE id = ?
            """,
            (zone_id,),
        )
        await db.commit()
        return {"zone_id": zone_id, "deactivated": True}

    # ------------------------------------------------------------------ #
    # GET /api/analytics/heatmap                                          #
    # ------------------------------------------------------------------ #

    @app.get("/api/analytics/heatmap", tags=["analytics"])
    async def get_heatmap(
        request: Request,
        date: Optional[str] = Query(
            None,
            description="ISO date string YYYY-MM-DD. Defaults to today (UTC).",
        ),
    ) -> dict:
        """
        Returns a 2-D matrix: zones × hours, each cell containing avg_db.
        X-axis (hours) is constrained to the configurable library open/close
        hours stored in system_config.

        Response shape:
        {
            "open_hour": 8,
            "close_hour": 20,
            "zones": ["Reading Area", "Study Hall"],
            "hours": [8, 9, 10, ...],
            "matrix": {
                "Reading Area": {"8": 48.2, "9": null, ...},
                ...
            }
        }
        """
        db: aiosqlite.Connection = await get_db(request)
        cfg = await fetch_system_config(db)
        open_hour = int(cfg.get("library_open_hour", 8))
        close_hour = int(cfg.get("library_close_hour", 20))

        target_date = date or time.strftime("%Y-%m-%d", time.gmtime())

        # Pull hourly aggregates for the requested date, within library hours
        rows = await db.execute_fetchall(
            """
            SELECT
                z.name            AS zone_name,
                agg.hour_bucket,
                agg.avg_db,
                agg.max_db,
                agg.sample_count,
                CAST(strftime('%H', agg.hour_bucket) AS INTEGER) AS hour_int
            FROM db_hourly_agg agg
            JOIN zones z ON z.id = agg.zone_id
            WHERE strftime('%Y-%m-%d', agg.hour_bucket) = ?
              AND CAST(strftime('%H', agg.hour_bucket) AS INTEGER) >= ?
              AND CAST(strftime('%H', agg.hour_bucket) AS INTEGER) <  ?
            ORDER BY z.name, agg.hour_bucket
            """,
            (target_date, open_hour, close_hour),
        )

        # Collect distinct zone names (preserve DB order)
        zone_names: list[str] = []
        seen: set[str] = set()
        for row in rows:
            if row["zone_name"] not in seen:
                zone_names.append(row["zone_name"])
                seen.add(row["zone_name"])

        hours = list(range(open_hour, close_hour))

        # Seed matrix with nulls
        matrix: dict[str, dict[str, Any]] = {
            name: {str(h): None for h in hours}
            for name in zone_names
        }
        for row in rows:
            matrix[row["zone_name"]][str(row["hour_int"])] = round(
                row["avg_db"], 2
            )

        return {
            "date": target_date,
            "open_hour": open_hour,
            "close_hour": close_hour,
            "zones": zone_names,
            "hours": hours,
            "matrix": matrix,
        }

    # ------------------------------------------------------------------ #
    # GET /api/analytics/breakdown                                        #
    # ------------------------------------------------------------------ #

    @app.get("/api/analytics/breakdown", tags=["analytics"])
    async def get_breakdown(
        request: Request,
        date: Optional[str] = Query(
            None, description="ISO date YYYY-MM-DD. Defaults to today (UTC)."
        ),
        zone_id: Optional[int] = Query(
            None, description="Filter to a specific zone. Omit for all zones."
        ),
    ) -> dict:
        """
        Returns the percentage of total logged time in each noise classification
        band for the specified date (defaults to today).

        Uses db_hourly_agg when available (fast), falls back to raw db_readings
        for the current partial hour so today's data is always fresh.

        Response shape:
        {
            "date": "2025-01-15",
            "zone_id": null,
            "total_samples": 14400,
            "breakdown": {
                "acceptable": 61.2,
                "moderate":   24.8,
                "excessive":  10.5,
                "alarming":    3.5
            }
        }
        """
        db: aiosqlite.Connection = await get_db(request)
        target_date = date or time.strftime("%Y-%m-%d", time.gmtime())

        zone_filter = "AND zone_id = ?" if zone_id is not None else ""
        zone_params_agg = (target_date, zone_id) if zone_id else (target_date,)
        zone_params_raw = (
            (f"{target_date}T00:00:00Z", f"{target_date}T23:59:59Z", zone_id)
            if zone_id
            else (f"{target_date}T00:00:00Z", f"{target_date}T23:59:59Z")
        )

        # Aggregate from db_hourly_agg (all complete hours)
        agg_rows = await db.execute_fetchall(
            f"""
            SELECT
                SUM(sample_count)                                         AS total,
                SUM(sample_count * pct_acceptable / 100.0)               AS acc,
                SUM(sample_count * pct_moderate   / 100.0)               AS mod,
                SUM(sample_count * pct_excessive  / 100.0)               AS exc,
                SUM(sample_count * pct_alarming   / 100.0)               AS alm
            FROM db_hourly_agg
            WHERE strftime('%Y-%m-%d', hour_bucket) = ?
            {zone_filter}
            """,
            zone_params_agg,
        )

        # Supplement with raw readings for the current partial hour
        raw_rows = await db.execute_fetchall(
            f"""
            SELECT classification, COUNT(*) AS n
            FROM db_readings
            WHERE sampled_at BETWEEN ? AND ?
              AND sampled_at >= strftime('%Y-%m-%dT%H:00:00Z', 'now')
            {zone_filter}
            GROUP BY classification
            """,
            zone_params_raw,
        )

        raw_counts: dict[str, int] = {
            r["classification"]: r["n"] for r in raw_rows
        }

        agg = agg_rows[0] if agg_rows else None
        agg_total = int(agg["total"] or 0) if agg else 0
        acc = float(agg["acc"] or 0) if agg else 0.0
        mod = float(agg["mod"] or 0) if agg else 0.0
        exc = float(agg["exc"] or 0) if agg else 0.0
        alm = float(agg["alm"] or 0) if agg else 0.0

        # Add raw partial-hour counts
        acc += raw_counts.get("acceptable", 0)
        mod += raw_counts.get("moderate", 0)
        exc += raw_counts.get("excessive", 0)
        alm += raw_counts.get("alarming", 0)
        raw_total = sum(raw_counts.values())

        grand_total = agg_total + raw_total
        if grand_total == 0:
            breakdown = {
                "acceptable": 0.0,
                "moderate": 0.0,
                "excessive": 0.0,
                "alarming": 0.0,
            }
        else:
            breakdown = {
                "acceptable": round(100.0 * acc / grand_total, 2),
                "moderate":   round(100.0 * mod / grand_total, 2),
                "excessive":  round(100.0 * exc / grand_total, 2),
                "alarming":   round(100.0 * alm / grand_total, 2),
            }

        return {
            "date": target_date,
            "zone_id": zone_id,
            "total_samples": grand_total,
            "breakdown": breakdown,
        }

    # ------------------------------------------------------------------ #
    # GET /api/logs — announcement audit trail                            #
    # ------------------------------------------------------------------ #

    @app.get("/api/logs", tags=["logs"])
    async def get_logs(
        request: Request,
        limit: int = Query(100, ge=1, le=1000),
        offset: int = Query(0, ge=0),
        zone_id: Optional[int] = Query(None, description="Filter by zone ID"),
        date: Optional[str] = Query(
            None, description="Filter by date YYYY-MM-DD (UTC)"
        ),
        classification: Optional[str] = Query(
            None,
            description="Filter by trigger classification",
            pattern="^(acceptable|moderate|excessive|alarming)$",
        ),
    ) -> dict:
        """
        Timestamped audit log of every announcement playback event.
        Columns: id, zone_id, zone_name, peak_db, audio_file_path,
                 classification_trigger, played_at.
        Supports pagination, zone filter, date filter, and classification filter.
        """
        db: aiosqlite.Connection = await get_db(request)

        conditions: list[str] = []
        params: list[Any] = []

        if zone_id is not None:
            conditions.append("al.zone_id = ?")
            params.append(zone_id)
        if date:
            conditions.append("strftime('%Y-%m-%d', al.played_at) = ?")
            params.append(date)
        if classification:
            conditions.append("al.classification_trigger = ?")
            params.append(classification)

        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""

        count_row = await db.execute_fetchall(
            f"SELECT COUNT(*) AS n FROM announcement_log al {where}", params  # noqa: S608
        )
        total = count_row[0]["n"] if count_row else 0

        rows = await db.execute_fetchall(
            f"""
            SELECT
                al.id,
                al.zone_id,
                z.name AS zone_name,
                al.peak_db,
                al.audio_file_path,
                al.classification_trigger,
                al.played_at
            FROM announcement_log al
            LEFT JOIN zones z ON z.id = al.zone_id
            {where}
            ORDER BY al.played_at DESC
            LIMIT ? OFFSET ?
            """,
            params + [limit, offset],  # noqa: S608
        )

        return {
            "logs": [dict(r) for r in rows],
            "total": total,
            "limit": limit,
            "offset": offset,
        }

    # ------------------------------------------------------------------ #
    # GET /api/analytics/readings — raw time-series for sparklines        #
    # ------------------------------------------------------------------ #

    @app.get("/api/analytics/readings", tags=["analytics"])
    async def get_readings(
        request: Request,
        zone_id: int = Query(..., description="Zone ID to query"),
        minutes: int = Query(
            60, ge=1, le=1440, description="How many minutes back to fetch"
        ),
        limit: int = Query(500, ge=1, le=5000),
    ) -> dict:
        """
        Returns raw db_readings for one zone over the last N minutes.
        Used by the frontend zone-card sparkline chart.
        """
        db: aiosqlite.Connection = await get_db(request)
        cutoff = time.strftime(
            "%Y-%m-%dT%H:%M:%S.000Z",
            time.gmtime(time.time() - minutes * 60),
        )
        rows = await db.execute_fetchall(
            """
            SELECT db_level, classification, sampled_at
            FROM db_readings
            WHERE zone_id = ? AND sampled_at >= ?
            ORDER BY sampled_at ASC
            LIMIT ?
            """,
            (zone_id, cutoff, limit),
        )
        return {
            "zone_id": zone_id,
            "minutes": minutes,
            "readings": [dict(r) for r in rows],
        }

    # ------------------------------------------------------------------ #
    # GET /api/config — read system configuration                         #
    # POST /api/config — update system configuration                      #
    # ------------------------------------------------------------------ #

    @app.get("/api/config", tags=["system"])
    async def get_config(request: Request) -> dict:
        db: aiosqlite.Connection = await get_db(request)
        return {"config": await fetch_system_config(db)}

    @app.post("/api/config", tags=["system"])
    async def update_config(
        request: Request, body: SystemConfigUpdate
    ) -> dict:
        db: aiosqlite.Connection = await get_db(request)
        updates = body.model_dump(exclude_none=True)
        if not updates:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="No fields provided.",
            )
        for key, value in updates.items():
            await db.execute(
                """
                INSERT INTO system_config (key, value)
                VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value      = excluded.value,
                    updated_at = strftime('%Y-%m-%dT%H:%M:%SZ','now')
                """,
                (key, str(value)),
            )
        await db.commit()
        return {"config": await fetch_system_config(db), "updated": list(updates.keys())}

    # ------------------------------------------------------------------ #
    # WebSocket /ws                                                       #
    # ------------------------------------------------------------------ #

    @app.websocket("/ws")
    async def websocket_endpoint(ws: WebSocket) -> None:
        """
        Persistent WebSocket connection for the dashboard.

        Outbound message types (server → client):
          { "type": "db_update",  "payload": [ ZoneReading, ... ] }
          { "type": "alert",      "payload": ZoneReading }
          { "type": "ping",       "payload": { "ts": <epoch> } }

        Inbound message types (client → server):
          { "type": "ping" }   → server echoes pong
          { "type": "subscribe", "zone_ids": [1, 2] }  → future filtering hook
        """
        await ws_manager.connect(ws)

        # Send an immediate snapshot so the UI isn't blank on first connect
        mnms: AppState = ws.app.state.mnms
        if mnms.engine_state is not None:
            snapshot = [
                asdict(r)
                for r in mnms.engine_state.latest.values()
                if r is not None
            ]
            if snapshot:
                await ws.send_text(
                    json.dumps({"type": "snapshot", "payload": snapshot}, default=str)
                )

        try:
            # Keep the connection alive; handle inbound control messages
            while True:
                try:
                    raw = await asyncio.wait_for(ws.receive_text(), timeout=30.0)
                    msg = json.loads(raw)
                    if msg.get("type") == "ping":
                        await ws.send_text(
                            json.dumps(
                                {"type": "pong", "payload": {"ts": time.time()}}
                            )
                        )
                except asyncio.TimeoutError:
                    # Send a server-side keepalive ping every 30 s
                    await ws.send_text(
                        json.dumps({"type": "ping", "payload": {"ts": time.time()}})
                    )
                except json.JSONDecodeError:
                    pass  # Ignore malformed messages silently

        except WebSocketDisconnect:
            pass
        finally:
            ws_manager.disconnect(ws)

    # ------------------------------------------------------------------ #
    # Global exception handler — return JSON, never HTML                  #
    # ------------------------------------------------------------------ #

    @app.exception_handler(Exception)
    async def global_exception_handler(request: Request, exc: Exception) -> JSONResponse:
        log.error("Unhandled exception on %s: %s", request.url.path, exc, exc_info=True)
        return JSONResponse(
            status_code=500,
            content={"detail": "Internal server error.", "path": str(request.url.path)},
        )


# ---------------------------------------------------------------------------
# In-process engine launcher
# ---------------------------------------------------------------------------

async def launch_engine(app: FastAPI, db_path: Path) -> None:
    """
    Import and start the audio engine inside the same event loop as the API.
    Attaches engine.EngineState to app.state.mnms.engine_state so the
    WebSocket broadcaster can drain ws_queue directly.
    """
    try:
        from engine.main import EngineState, main as engine_main  # noqa: PLC0415

        # Monkey-patch engine main to expose its state before it starts
        # We achieve this by instantiating EngineState ourselves and passing
        # it via a module-level hook.
        import engine.main as _engine_module

        state = EngineState()
        app.state.mnms.engine_state = state
        log.info("Engine state attached to app — WS broadcaster can now drain queue")

        # Run the engine coroutine (it runs indefinitely)
        await _engine_module.main(db_path, _injected_state=state)

    except ImportError as exc:
        log.warning(
            "Could not import engine.main (%s). "
            "API running without audio engine — "
            "start engine separately and it will be detected on next config reload.",
            exc,
        )
    except Exception as exc:
        log.error("Engine crashed: %s", exc, exc_info=True)


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="MNMS backend API server"
    )
    parser.add_argument("--db", type=Path, default=DB_DEFAULT_PATH)
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument(
        "--no-engine",
        action="store_true",
        help="Start API only; do not launch the audio engine in-process.",
    )
    parser.add_argument(
        "--loglevel",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
    )
    return parser.parse_args()


async def _run_all(args: argparse.Namespace) -> None:
    """Run API server and (optionally) the audio engine concurrently."""
    import uvicorn  # noqa: PLC0415

    application = create_app(db_path=args.db)

    config = uvicorn.Config(
        app=application,
        host=args.host,
        port=args.port,
        log_level=args.loglevel.lower(),
        # Use uvloop when available for lower latency on Pi
        loop="uvloop" if _uvloop_available() else "asyncio",
        # Disable uvicorn's default access log — we handle our own
        access_log=False,
        ws_ping_interval=20,
        ws_ping_timeout=30,
    )
    server = uvicorn.Server(config)

    if args.no_engine:
        log.info(
            "Starting MNMS backend on http://%s:%d (API-only mode)",
            args.host, args.port,
        )
        await server.serve()
    else:
        log.info(
            "Starting MNMS backend + audio engine on http://%s:%d",
            args.host, args.port,
        )
        # Launch engine as a background task (not gathered) so uvicorn's own
        # signal handling (SIGINT → server.serve() exits) controls shutdown.
        # If we gather them, our engine's signal.signal() call overwrites
        # uvicorn's SIGINT handler and the whole process hangs/crashes.
        engine_task = asyncio.create_task(
            launch_engine(application, args.db), name="engine"
        )
        try:
            await server.serve()           # blocks until Ctrl+C / SIGTERM
        finally:
            # Server is stopping — signal the engine to shut down cleanly
            eng_state = application.state.mnms.engine_state
            if eng_state is not None:
                log.info("Server stopped — signalling engine shutdown")
                eng_state.shutdown.set()
            # Give the engine up to 4 s to flush DB writes and close streams
            try:
                await asyncio.wait_for(engine_task, timeout=4.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                engine_task.cancel()
                log.warning("Engine did not stop in time — force-cancelled")


def _uvloop_available() -> bool:
    try:
        import uvloop  # noqa: F401, PLC0415
        return True
    except ImportError:
        return False


if __name__ == "__main__":
    args = _parse_args()
    configure_logging(args.loglevel)
    asyncio.run(_run_all(args))

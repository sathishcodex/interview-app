import asyncio
import json
import random
import sqlite3
import threading
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import BackgroundTasks, FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, StreamingResponse
from pydantic import BaseModel, Field

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "pulsegate.db"
INDEX_PATH = BASE_DIR / "index.html"

MAX_ATTEMPTS = 3
BACKOFF_SECONDS = [1, 2]

TARGETS: List[Dict[str, Any]] = [
    {
        "id": "worker-a",
        "name": "Worker-A",
        "role": "Primary",
        "healthy": True,
        "fail_rate": 0.2,
    },
    {
        "id": "worker-b",
        "name": "Worker-B",
        "role": "Secondary",
        "healthy": True,
        "fail_rate": 0.5,
    },
    {
        "id": "worker-c",
        "name": "Worker-C",
        "role": "Canary",
        "healthy": True,
        "fail_rate": 0.8,
    },
]

_db_lock = threading.Lock()
_router_lock = threading.Lock()
_version_lock = threading.Lock()

_target_index = 0
_version_counter = 0


class EventCreate(BaseModel):
    event_type: str = Field(..., min_length=1, max_length=120)
    payload: Any = Field(default_factory=dict)


class TargetToggle(BaseModel):
    healthy: Optional[bool] = None


def utc_now_iso() -> str:
    """Return the current UTC timestamp as an ISO-8601 string."""
    return datetime.now(timezone.utc).isoformat()


def bump_version() -> int:
    """Increment and return the snapshot version counter for SSE listeners."""
    global _version_counter
    with _version_lock:
        _version_counter += 1
        return _version_counter


def get_version() -> int:
    """Return the current snapshot version counter."""
    with _version_lock:
        return _version_counter


def get_connection() -> sqlite3.Connection:
    """Open a SQLite connection configured with row factory and WAL mode."""
    conn = sqlite3.connect(str(DB_PATH), check_same_thread=False, timeout=10.0)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    """Initialize the SQLite database tables if they do not exist."""
    with _db_lock:
        conn = get_connection()
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS events (
                    id TEXT PRIMARY KEY,
                    event_type TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    target_name TEXT,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    max_attempts INTEGER NOT NULL DEFAULT 3,
                    last_error TEXT,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT NOT NULL,
                    target_name TEXT NOT NULL,
                    attempt INTEGER NOT NULL,
                    outcome TEXT NOT NULL,
                    latency_ms INTEGER NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.commit()
        finally:
            conn.close()


def select_target_round_robin() -> Dict[str, Any]:
    """Select the next target using round-robin, skipping unhealthy targets when healthy ones exist."""
    global _target_index
    with _router_lock:
        total = len(TARGETS)
        any_healthy = any(t["healthy"] for t in TARGETS)
        for offset in range(total):
            idx = (_target_index + offset) % total
            candidate = TARGETS[idx]
            if not any_healthy or candidate["healthy"]:
                _target_index = (idx + 1) % total
                return dict(candidate)
        selected = TARGETS[_target_index % total]
        _target_index = (_target_index + 1) % total
        return dict(selected)


def find_target(target_id: str) -> Optional[Dict[str, Any]]:
    """Find an in-memory target by id or name (case-insensitive)."""
    needle = target_id.strip().lower()
    for target in TARGETS:
        if target["id"].lower() == needle or target["name"].lower() == needle:
            return target
    return None


def deserialize_payload(raw_payload: str) -> Any:
    """Parse stored JSON payload text back into Python objects when valid."""
    try:
        return json.loads(raw_payload)
    except (TypeError, ValueError):
        return raw_payload


def row_to_event(row: sqlite3.Row) -> Dict[str, Any]:
    """Convert a SQLite event row into an API-serializable dictionary."""
    return {
        "id": row["id"],
        "event_type": row["event_type"],
        "payload": deserialize_payload(row["payload"]),
        "target_name": row["target_name"],
        "status": row["status"],
        "attempts": row["attempts"],
        "max_attempts": row["max_attempts"],
        "last_error": row["last_error"],
        "updated_at": row["updated_at"],
    }


def row_to_log(row: sqlite3.Row) -> Dict[str, Any]:
    """Convert a SQLite log row into an API-serializable dictionary."""
    return {
        "id": row["id"],
        "event_id": row["event_id"],
        "target_name": row["target_name"],
        "attempt": row["attempt"],
        "outcome": row["outcome"],
        "latency_ms": row["latency_ms"],
        "created_at": row["created_at"],
    }


def get_snapshot() -> Dict[str, Any]:
    """Fetch the latest events, logs, targets snapshot, and aggregate statistics."""
    with _db_lock:
        conn = get_connection()
        try:
            event_rows = conn.execute(
                """
                SELECT id, event_type, payload, target_name, status, attempts,
                       max_attempts, last_error, updated_at
                FROM events
                ORDER BY updated_at DESC, rowid DESC
                LIMIT 30
                """
            ).fetchall()

            log_rows = conn.execute(
                """
                SELECT id, event_id, target_name, attempt, outcome, latency_ms, created_at
                FROM logs
                ORDER BY id DESC
                LIMIT 20
                """
            ).fetchall()

            stats_row = conn.execute(
                """
                SELECT
                    COUNT(*) AS total,
                    COALESCE(SUM(CASE WHEN status = 'delivered' THEN 1 ELSE 0 END), 0) AS delivered,
                    COALESCE(SUM(CASE WHEN status = 'retrying' THEN 1 ELSE 0 END), 0) AS retrying,
                    COALESCE(SUM(CASE WHEN status = 'dead_letter' THEN 1 ELSE 0 END), 0) AS dead_letter
                FROM events
                """
            ).fetchone()
        finally:
            conn.close()

    with _router_lock:
        targets_copy = [dict(t) for t in TARGETS]

    return {
        "events": [row_to_event(r) for r in event_rows],
        "logs": [row_to_log(r) for r in log_rows],
        "targets": targets_copy,
        "stats": {
            "total": int(stats_row["total"]),
            "delivered": int(stats_row["delivered"]),
            "retrying": int(stats_row["retrying"]),
            "dead_letter": int(stats_row["dead_letter"]),
        },
    }


def record_attempt(
    event_id: str,
    target_name: str,
    attempt: int,
    outcome: str,
    latency_ms: int,
    status: str,
    last_error: Optional[str],
) -> None:
    """Persist the outcome of a single delivery attempt and update the parent event."""
    now = utc_now_iso()
    with _db_lock:
        conn = get_connection()
        try:
            conn.execute(
                """
                INSERT INTO logs (event_id, target_name, attempt, outcome, latency_ms, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (event_id, target_name, attempt, outcome, latency_ms, now),
            )
            conn.execute(
                """
                UPDATE events
                SET target_name = ?, status = ?, attempts = ?, last_error = ?, updated_at = ?
                WHERE id = ?
                """,
                (target_name, status, attempt, last_error, now, event_id),
            )
            conn.commit()
        finally:
            conn.close()
    bump_version()


def deliver_event(event_id: str) -> None:
    """Deliver an event in the background with retries and exponential backoff."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        target = select_target_round_robin()
        start = time.perf_counter()
        time.sleep(random.uniform(0.3, 0.7))
        latency_ms = int((time.perf_counter() - start) * 1000)

        succeeded = bool(target["healthy"]) and (random.random() >= float(target["fail_rate"]))
        if succeeded:
            record_attempt(
                event_id=event_id,
                target_name=target["name"],
                attempt=attempt,
                outcome="200 OK",
                latency_ms=latency_ms,
                status="delivered",
                last_error=None,
            )
            return

        error_msg = "503 Upstream Error"
        if attempt < MAX_ATTEMPTS:
            record_attempt(
                event_id=event_id,
                target_name=target["name"],
                attempt=attempt,
                outcome=error_msg,
                latency_ms=latency_ms,
                status="retrying",
                last_error=error_msg,
            )
            backoff = BACKOFF_SECONDS[attempt - 1]
            time.sleep(backoff)
        else:
            record_attempt(
                event_id=event_id,
                target_name=target["name"],
                attempt=attempt,
                outcome=error_msg,
                latency_ms=latency_ms,
                status="dead_letter",
                last_error=error_msg,
            )


@asynccontextmanager
async def lifespan(_: FastAPI):
    """Initialize SQLite storage when the application starts."""
    init_db()
    yield


app = FastAPI(title="PulseGate", lifespan=lifespan)


@app.get("/", response_class=HTMLResponse)
def serve_ui() -> HTMLResponse:
    """Serve the PulseGate dashboard HTML."""
    with open(INDEX_PATH, "r", encoding="utf-8") as f:
        return HTMLResponse(content=f.read())


@app.get("/health")
def health() -> Dict[str, str]:
    """Return service health status."""
    return {"status": "ok"}


@app.get("/api/snapshot")
def snapshot() -> Dict[str, Any]:
    """Return the latest events, logs, targets, and summary stats."""
    return get_snapshot()


@app.post("/api/events", status_code=202)
def create_event(body: EventCreate, background_tasks: BackgroundTasks) -> Dict[str, Any]:
    """Queue a new webhook event as pending and trigger background delivery."""
    event_id = str(uuid.uuid4())[:8]
    now = utc_now_iso()
    payload_str = json.dumps(body.payload)

    with _db_lock:
        conn = get_connection()
        try:
            conn.execute(
                """
                INSERT INTO events (id, event_type, payload, target_name, status, attempts, max_attempts, last_error, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (event_id, body.event_type.strip(), payload_str, None, "pending", 0, MAX_ATTEMPTS, None, now),
            )
            conn.commit()
        finally:
            conn.close()

    bump_version()
    background_tasks.add_task(deliver_event, event_id)

    return {
        "id": event_id,
        "event_type": body.event_type.strip(),
        "payload": body.payload,
        "target_name": None,
        "status": "pending",
        "attempts": 0,
        "max_attempts": MAX_ATTEMPTS,
        "last_error": None,
        "updated_at": now,
    }


@app.post("/api/events/{event_id}/replay", status_code=202)
def replay_event(event_id: str, background_tasks: BackgroundTasks) -> Dict[str, Any]:
    """Reset a dead_letter event back to pending and re-queue background delivery."""
    now = utc_now_iso()
    with _db_lock:
        conn = get_connection()
        try:
            row = conn.execute(
                """
                SELECT id, event_type, payload, target_name, status, attempts,
                       max_attempts, last_error, updated_at
                FROM events
                WHERE id = ?
                """,
                (event_id,),
            ).fetchone()
            if row is None:
                raise HTTPException(status_code=404, detail="Event not found")
            if row["status"] != "dead_letter":
                raise HTTPException(status_code=400, detail="Only dead_letter events can be replayed")

            conn.execute(
                """
                UPDATE events
                SET status = 'pending', attempts = 0, last_error = NULL, updated_at = ?
                WHERE id = ?
                """,
                (now, event_id),
            )
            conn.commit()

            updated_row = conn.execute(
                """
                SELECT id, event_type, payload, target_name, status, attempts,
                       max_attempts, last_error, updated_at
                FROM events
                WHERE id = ?
                """,
                (event_id,),
            ).fetchone()
        finally:
            conn.close()

    bump_version()
    background_tasks.add_task(deliver_event, event_id)
    return row_to_event(updated_row)


@app.patch("/api/targets/{target_id}")
def toggle_target(target_id: str, body: Optional[TargetToggle] = None) -> Dict[str, Any]:
    """Toggle or set the healthy flag for an upstream target."""
    with _router_lock:
        target = find_target(target_id)
        if target is None:
            raise HTTPException(status_code=404, detail="Target not found")
        if body is not None and body.healthy is not None:
            target["healthy"] = bool(body.healthy)
        else:
            target["healthy"] = not bool(target["healthy"])
        updated = dict(target)

    bump_version()
    return updated


@app.get("/api/stream")
async def stream_snapshot(request: Request) -> StreamingResponse:
    """Stream Server-Sent Events whenever the internal version counter increments."""

    async def event_generator():
        last_version = get_version()
        initial = get_snapshot()
        yield f"data: {json.dumps(initial)}\n\n"

        try:
            while True:
                if await request.is_disconnected():
                    break
                await asyncio.sleep(0.5)
                current_version = get_version()
                if current_version != last_version:
                    last_version = current_version
                    data = get_snapshot()
                    yield f"data: {json.dumps(data)}\n\n"
        except asyncio.CancelledError:
            return

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )

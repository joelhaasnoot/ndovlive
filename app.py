import asyncio
import json
import logging
import sqlite3
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from gzip import GzipFile
from io import BytesIO
from pathlib import Path
from typing import Dict, Set

import zmq
import zmq.asyncio
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, PlainTextResponse
from lxml import etree

logger = logging.getLogger("ndov")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

# ── Storage setup ──
DATA_DIR = Path("data/messages")
DB_PATH = Path("data/ndov.db")

def init_db():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS messages (
            id TEXT PRIMARY KEY,
            feed_id TEXT NOT NULL,
            envelope TEXT NOT NULL,
            operator TEXT NOT NULL DEFAULT '',
            message_type TEXT NOT NULL DEFAULT '',
            timestamp TEXT NOT NULL,
            file_path TEXT NOT NULL,
            content_preview TEXT NOT NULL,
            content_length INTEGER NOT NULL
        )
    """)
    # Migrate: add columns if missing (for existing databases)
    existing_cols = {row[1] for row in conn.execute("PRAGMA table_info(messages)").fetchall()}
    if 'operator' not in existing_cols:
        conn.execute("ALTER TABLE messages ADD COLUMN operator TEXT NOT NULL DEFAULT ''")
    if 'message_type' not in existing_cols:
        conn.execute("ALTER TABLE messages ADD COLUMN message_type TEXT NOT NULL DEFAULT ''")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_feed_ts ON messages (feed_id, timestamp DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_feed_op ON messages (feed_id, operator)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_feed_type ON messages (feed_id, message_type)")
    conn.commit()
    conn.close()

def parse_envelope(envelope: str) -> tuple[str, str]:
    parts = [p for p in envelope.split('/') if p]
    operator = parts[0] if len(parts) > 0 else ''
    message_type = parts[1] if len(parts) > 1 else ''
    return operator, message_type

def store_message(feed_id: str, envelope: str, content: str) -> dict:
    msg_id = uuid.uuid4().hex[:12]
    ts = datetime.now(timezone.utc).isoformat()
    operator, message_type = parse_envelope(envelope)
    # Store full content to disk
    feed_dir = DATA_DIR / feed_id
    feed_dir.mkdir(parents=True, exist_ok=True)
    file_path = feed_dir / f"{msg_id}.xml"
    file_path.write_text(content, encoding="utf-8")

    preview = content[:1000]
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "INSERT INTO messages (id, feed_id, envelope, operator, message_type, timestamp, file_path, content_preview, content_length) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (msg_id, feed_id, envelope, operator, message_type, ts, str(file_path), preview, len(content))
    )
    conn.commit()
    conn.close()
    return {"id": msg_id, "timestamp": ts}

# Feed configurations
FEEDS = {
    "bison": {
        "name": "BISON KV6, KV15, KV17",
        "endpoint": "tcp://vid.openov.nl:8702",
    },
    # "bison": {
    #     "name": "BISON KV6, KV15, KV17",
    #     "endpoint": "tcp://pubsub.besteffort.ndovloket.nl:7658",
    #     "subscribe": [],
    # },
    # "kv78turbo": {
    #     "name": "KV78Turbo",
    #     "endpoint": "tcp://pubsub.besteffort.ndovloket.nl:7817",
    #     "subscribe": [],
    # },
    # "infoplus": {
    #     "name": "NS InfoPlus",
    #     "endpoint": "tcp://pubsub.besteffort.ndovloket.nl:7664",
    #     "subscribe": [],
    # },
    # "siri": {
    #     "name": "SIRI",
    #     "endpoint": "tcp://pubsub.besteffort.ndovloket.nl:7666",
    #     "subscribe": [],
    # }
    "govi": {
        "name": "Duitsland SIRI (acceptatie)",
        "endpoint": "tcp://vid.openov.nl:8702",
        "exclude": ["/HTM/VehicleMonitoringDelivery", "/HTM/EstimatedTimetableDelivery", "/RET/EstimatedTimetableDelivery",
                    "/RET/VehicleMonitoringDelivery", "/EBS/VehicleMonitoringDelivery", "/EBS/VehicleMonitoringDelivery",
                    "/QBUZZ/EstimatedTimetableDelivery", "/EBS/EstimatedTimetableDelivery"],
    },
}

# Global state for feed management
active_feeds: Dict[str, asyncio.Task] = {}
feed_subscribers: Dict[str, Set[WebSocket]] = {feed_id: set() for feed_id in FEEDS.keys()}
shutdown_event = asyncio.Event()

async def cleanup_old_messages():
    """Delete messages older than 3 hours, every 6 hours."""
    while not shutdown_event.is_set():
        try:
            cutoff = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat()
            conn = sqlite3.connect(DB_PATH)
            rows = conn.execute("SELECT id, file_path FROM messages WHERE timestamp < ?", (cutoff,)).fetchall()
            for row in rows:
                file_path = Path(row[1])
                if file_path.exists():
                    file_path.unlink()
            conn.execute("DELETE FROM messages WHERE timestamp < ?", (cutoff,))
            conn.commit()
            deleted = len(rows)
            conn.close()
            if deleted:
                logger.info("Cleanup: removed %d messages older than 3h", deleted)
        except Exception as e:
            logger.error("Cleanup error: %s", e)
        # Wait 6 hours or until shutdown
        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=6 * 3600)
            break
        except asyncio.TimeoutError:
            continue

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    # Start all feeds at startup
    for feed_id in FEEDS.keys():
        print(f"Starting feed: {feed_id}")
        task = asyncio.create_task(zmq_subscriber(feed_id))
        active_feeds[feed_id] = task

    # Start cleanup job
    cleanup_task = asyncio.create_task(cleanup_old_messages())

    yield

    shutdown_event.set()
    cleanup_task.cancel()

app = FastAPI(lifespan=lifespan)

def load_template():
    with open("templates/index.html", "r") as f:
        return f.read()

def pretty_print_xml(xml_content: str) -> str:
    """Pretty print XML content using lxml"""
    try:
        # Parse the XML
        root = etree.fromstring(xml_content.encode('utf-8'))
        # Pretty print with indentation
        return etree.tostring(root, pretty_print=True, encoding='unicode')
    except Exception as e:
        # Return original content if parsing fails
        print(f"XML pretty print error: {e}")
        return xml_content




@app.get("/")
async def get():
    return HTMLResponse(load_template())



async def zmq_subscriber(feed_id: str):
    """ZMQ subscriber for a specific feed"""
    feed_config = FEEDS[feed_id]
    context = zmq.asyncio.Context()
    subscriber = context.socket(zmq.SUB)
    subscriber.connect(feed_config["endpoint"])
    subscriptions = feed_config.get("subscribe", [])
    if subscriptions:
        for topic in subscriptions:
            subscriber.setsockopt_string(zmq.SUBSCRIBE, topic)
        print(f"Feed {feed_id}: subscribed to {subscriptions}")
    else:
        subscriber.setsockopt_string(zmq.SUBSCRIBE, "")
        print(f"Feed {feed_id}: subscribed to all topics")

    try:
        while not shutdown_event.is_set():
            try:
                # Use asyncio-compatible recv with timeout
                multipart = await asyncio.wait_for(
                    subscriber.recv_multipart(),
                    timeout=0.1
                )
                try:
                    # Extract envelope/address (first part) and content (remaining parts)
                    envelope = multipart[0].decode('UTF-8') if multipart else ''

                    # Skip excluded envelopes
                    exclude = feed_config.get("exclude", [])
                    if any(envelope.startswith(prefix) for prefix in exclude):
                        continue

                    contents = b''.join(multipart[1:])
                    contents = GzipFile('','r',0,BytesIO(contents)).read()
                    contents = contents.decode('UTF-8')

                    # Pretty print XML for all feeds except kv78turbo
                    if feed_id != 'kv78turbo':
                        contents = pretty_print_xml(contents)

                    # Log and store to disk + SQLite
                    logger.debug("[%s] %s (%d bytes)", feed_id, envelope, len(contents))
                    stored = store_message(feed_id, envelope, contents)

                    # Create message with envelope and content
                    preview = feed_config.get("preview", False)
                    message_data = {
                        'id': stored['id'],
                        'envelope': envelope,
                        'content': contents[:200] if preview else contents,
                        'truncated': preview and len(contents) > 200,
                        'timestamp': stored['timestamp'],
                    }

                    # Broadcast to subscribers of this feed only
                    for websocket in feed_subscribers[feed_id].copy():
                        try:
                            await websocket.send_text(json.dumps(message_data))
                        except:
                            # Remove disconnected websockets
                            feed_subscribers[feed_id].discard(websocket)

                except Exception as e:
                    print(f"Error processing message for {feed_id}: {e}")
            except asyncio.TimeoutError:
                # Timeout allows checking shutdown_event
                continue
            except asyncio.CancelledError:
                print(f"ZMQ subscriber for {feed_id} cancelled")
                break
            except Exception as e:
                if not shutdown_event.is_set():
                    print(f"ZMQ error for {feed_id}: {e}")
                break
    except asyncio.CancelledError:
        print(f"ZMQ subscriber for {feed_id} cancelled during setup")
    finally:
        subscriber.close()
        context.term()
        print(f"ZMQ shut down for {feed_id}")

@app.websocket("/ws/{feed_id}")
async def websocket_endpoint(websocket: WebSocket, feed_id: str):
    if feed_id not in FEEDS:
        await websocket.close(code=4004, reason="Feed not found")
        return

    await websocket.accept()
    feed_subscribers[feed_id].add(websocket)

    try:
        while True:
            # Keep connection alive, but we don't expect client messages
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        # Remove from subscribers
        feed_subscribers[feed_id].discard(websocket)

@app.get("/feeds")
async def get_feeds():
    """Get available feeds"""
    return FEEDS

@app.get("/api/messages/{feed_id}")
async def get_messages(feed_id: str, limit: int = 100):
    """Get recent stored messages for a feed"""
    if feed_id not in FEEDS:
        return {"error": "Feed not found"}
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        "SELECT id, envelope, timestamp, content_preview, content_length FROM messages WHERE feed_id = ? ORDER BY timestamp DESC LIMIT ?",
        (feed_id, limit)
    ).fetchall()
    conn.close()

    preview = FEEDS[feed_id].get("preview", False)
    return [
        {
            "id": row["id"],
            "envelope": row["envelope"],
            "timestamp": row["timestamp"],
            "content": row["content_preview"],
            "truncated": preview and row["content_length"] > 200,
        }
        for row in rows
    ]

@app.get("/api/messages/{feed_id}/{message_id}/content")
async def get_message_content(feed_id: str, message_id: str):
    """Get full content of a stored message"""
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    row = conn.execute(
        "SELECT file_path FROM messages WHERE id = ? AND feed_id = ?",
        (message_id, feed_id)
    ).fetchone()
    conn.close()
    if not row:
        return PlainTextResponse("Not found", status_code=404)
    file_path = Path(row["file_path"])
    if not file_path.exists():
        return PlainTextResponse("File missing", status_code=404)
    return PlainTextResponse(file_path.read_text(encoding="utf-8"), media_type="application/xml")





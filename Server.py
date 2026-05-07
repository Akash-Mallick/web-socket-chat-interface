"""
Real-Time Chat Server
=====================
Uses Python's asyncio + websockets library (no framework needed).
Install deps:  pip install websockets
Run:           python server.py
Then open:     client.html in any browser (multiple tabs / machines)
"""

import asyncio
import json
import sqlite3
import uuid
import hashlib
import time
import logging
from datetime import datetime
from typing import Dict, Set, Optional
import websockets
from websockets.server import WebSocketServerProtocol

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

# ─── Database ────────────────────────────────────────────────────────────────

DB_PATH = "chat.db"

def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.executescript("""
        CREATE TABLE IF NOT EXISTS users (
            id       TEXT PRIMARY KEY,
            username TEXT UNIQUE NOT NULL,
            password TEXT NOT NULL,
            color    TEXT NOT NULL,
            created  REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS rooms (
            id      TEXT PRIMARY KEY,
            name    TEXT UNIQUE NOT NULL,
            created REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS messages (
            id        TEXT PRIMARY KEY,
            room_id   TEXT,
            sender_id TEXT NOT NULL,
            recipient_id TEXT,
            content   TEXT NOT NULL,
            type      TEXT NOT NULL DEFAULT 'room',
            ts        REAL NOT NULL
        );
        INSERT OR IGNORE INTO rooms (id, name, created)
        VALUES ('general', 'general', 0),
               ('random',  'random',  0),
               ('tech',    'tech',    0);
    """)
    conn.commit()
    conn.close()
    log.info("Database initialised ✓")

def db_conn():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

def hash_pw(pw: str) -> str:
    return hashlib.sha256(pw.encode()).hexdigest()

def register_user(username: str, password: str) -> Optional[dict]:
    colors = ["#FF6B6B","#4ECDC4","#45B7D1","#96CEB4","#FFEAA7",
              "#DDA0DD","#98D8C8","#F7DC6F","#BB8FCE","#85C1E9"]
    color = colors[hash(username) % len(colors)]
    uid = str(uuid.uuid4())
    try:
        with db_conn() as conn:
            conn.execute(
                "INSERT INTO users (id,username,password,color,created) VALUES (?,?,?,?,?)",
                (uid, username, hash_pw(password), color, time.time())
            )
        return {"id": uid, "username": username, "color": color}
    except sqlite3.IntegrityError:
        return None

def authenticate(username: str, password: str) -> Optional[dict]:
    with db_conn() as conn:
        row = conn.execute(
            "SELECT id,username,color FROM users WHERE username=? AND password=?",
            (username, hash_pw(password))
        ).fetchone()
    return dict(row) if row else None

def save_message(msg_id, room_id, sender_id, recipient_id, content, msg_type):
    with db_conn() as conn:
        conn.execute(
            "INSERT INTO messages VALUES (?,?,?,?,?,?,?)",
            (msg_id, room_id, sender_id, recipient_id, content, msg_type, time.time())
        )

def get_history(room_id: str, limit=50) -> list:
    with db_conn() as conn:
        rows = conn.execute("""
            SELECT m.id, m.content, m.ts, m.type,
                   u.username, u.color
            FROM messages m JOIN users u ON m.sender_id=u.id
            WHERE m.room_id=? AND m.type='room'
            ORDER BY m.ts DESC LIMIT ?
        """, (room_id, limit)).fetchall()
    return [dict(r) for r in reversed(rows)]

def get_dm_history(uid1: str, uid2: str, limit=50) -> list:
    with db_conn() as conn:
        rows = conn.execute("""
            SELECT m.id, m.content, m.ts, m.type,
                   u.username, u.color
            FROM messages m JOIN users u ON m.sender_id=u.id
            WHERE m.type='dm'
              AND ((m.sender_id=? AND m.recipient_id=?)
                OR (m.sender_id=? AND m.recipient_id=?))
            ORDER BY m.ts DESC LIMIT ?
        """, (uid1, uid2, uid2, uid1, limit)).fetchall()
    return [dict(r) for r in reversed(rows)]

def list_rooms() -> list:
    with db_conn() as conn:
        return [dict(r) for r in conn.execute("SELECT id,name FROM rooms").fetchall()]

# ─── Connection Manager ───────────────────────────────────────────────────────

class ConnectionManager:
    def __init__(self):
        # ws -> user info
        self.clients: Dict[WebSocketServerProtocol, dict] = {}
        # room_id -> set of ws
        self.rooms: Dict[str, Set[WebSocketServerProtocol]] = {}

    def add(self, ws, user):
        self.clients[ws] = user

    def remove(self, ws):
        user = self.clients.pop(ws, None)
        for members in self.rooms.values():
            members.discard(ws)
        return user

    def join_room(self, ws, room_id):
        self.rooms.setdefault(room_id, set()).add(ws)
        self.clients[ws]["room"] = room_id

    def leave_room(self, ws, room_id):
        self.rooms.get(room_id, set()).discard(ws)

    def user_of(self, ws) -> Optional[dict]:
        return self.clients.get(ws)

    def find_ws_by_uid(self, uid) -> Optional[WebSocketServerProtocol]:
        for ws, u in self.clients.items():
            if u["id"] == uid:
                return ws
        return None

    def online_users(self) -> list:
        seen = set()
        result = []
        for u in self.clients.values():
            if u["id"] not in seen:
                seen.add(u["id"])
                result.append({"id": u["id"], "username": u["username"], "color": u["color"]})
        return result

    async def broadcast_room(self, room_id: str, msg: dict, exclude=None):
        data = json.dumps(msg)
        dead = set()
        for ws in list(self.rooms.get(room_id, [])):
            if ws is exclude:
                continue
            try:
                await ws.send(data)
            except Exception:
                dead.add(ws)
        for ws in dead:
            self.remove(ws)

    async def broadcast_all(self, msg: dict, exclude=None):
        data = json.dumps(msg)
        dead = set()
        for ws in list(self.clients):
            if ws is exclude:
                continue
            try:
                await ws.send(data)
            except Exception:
                dead.add(ws)
        for ws in dead:
            self.remove(ws)

    async def send_to(self, ws, msg: dict):
        try:
            await ws.send(json.dumps(msg))
        except Exception:
            pass

mgr = ConnectionManager()

# ─── Message Handlers ─────────────────────────────────────────────────────────

async def handle_auth(ws, payload):
    action = payload.get("action")   # "login" | "register"
    username = (payload.get("username") or "").strip()
    password = payload.get("password") or ""

    if not username or not password:
        return await mgr.send_to(ws, {"type": "error", "msg": "Username and password required."})

    if action == "register":
        user = register_user(username, password)
        if not user:
            return await mgr.send_to(ws, {"type": "error", "msg": "Username already taken."})
    else:
        user = authenticate(username, password)
        if not user:
            return await mgr.send_to(ws, {"type": "error", "msg": "Invalid credentials."})

    user["room"] = "general"
    mgr.add(ws, user)
    mgr.join_room(ws, "general")

    await mgr.send_to(ws, {
        "type": "auth_ok",
        "user": user,
        "rooms": list_rooms(),
        "online": mgr.online_users(),
        "history": get_history("general"),
    })

    await mgr.broadcast_all({"type": "user_joined", "user": user, "online": mgr.online_users()}, exclude=ws)
    log.info(f"✓ {username} connected ({action})")

async def handle_join_room(ws, payload):
    user = mgr.user_of(ws)
    if not user:
        return
    old_room = user.get("room")
    new_room = payload.get("room_id")
    if old_room:
        mgr.leave_room(ws, old_room)
    mgr.join_room(ws, new_room)
    history = get_history(new_room)
    await mgr.send_to(ws, {"type": "room_history", "room_id": new_room, "messages": history})

async def handle_room_message(ws, payload):
    user = mgr.user_of(ws)
    if not user:
        return
    room_id = user.get("room", "general")
    content = (payload.get("content") or "").strip()
    if not content:
        return
    msg_id = str(uuid.uuid4())
    save_message(msg_id, room_id, user["id"], None, content, "room")
    out = {
        "type": "room_message",
        "id": msg_id,
        "room_id": room_id,
        "content": content,
        "username": user["username"],
        "color": user["color"],
        "ts": time.time(),
    }
    await mgr.broadcast_room(room_id, out)

async def handle_dm(ws, payload):
    user = mgr.user_of(ws)
    if not user:
        return
    recipient_id = payload.get("to")
    content = (payload.get("content") or "").strip()
    if not content or not recipient_id:
        return
    msg_id = str(uuid.uuid4())
    save_message(msg_id, None, user["id"], recipient_id, content, "dm")
    out = {
        "type": "dm",
        "id": msg_id,
        "from_id": user["id"],
        "from_username": user["username"],
        "from_color": user["color"],
        "to": recipient_id,
        "content": content,
        "ts": time.time(),
    }
    await mgr.send_to(ws, out)
    target_ws = mgr.find_ws_by_uid(recipient_id)
    if target_ws:
        await mgr.send_to(target_ws, out)

async def handle_dm_history(ws, payload):
    user = mgr.user_of(ws)
    if not user:
        return
    other_id = payload.get("user_id")
    history = get_dm_history(user["id"], other_id)
    await mgr.send_to(ws, {"type": "dm_history", "user_id": other_id, "messages": history})

async def handle_typing(ws, payload):
    user = mgr.user_of(ws)
    if not user:
        return
    room_id = user.get("room", "general")
    await mgr.broadcast_room(room_id, {
        "type": "typing",
        "username": user["username"],
        "color": user["color"],
        "is_typing": payload.get("is_typing", False),
    }, exclude=ws)

# ─── Main WebSocket Handler ────────────────────────────────────────────────────

DISPATCH = {
    "auth":       handle_auth,
    "join_room":  handle_join_room,
    "message":    handle_room_message,
    "dm":         handle_dm,
    "dm_history": handle_dm_history,
    "typing":     handle_typing,
}

async def handler(ws: WebSocketServerProtocol):
    log.info(f"↑ New connection from {ws.remote_address}")
    try:
        async for raw in ws:
            try:
                data = json.loads(raw)
                msg_type = data.get("type")
                fn = DISPATCH.get(msg_type)
                if fn:
                    await fn(ws, data)
                else:
                    log.warning(f"Unknown message type: {msg_type}")
            except json.JSONDecodeError:
                log.warning("Bad JSON received")
            except Exception as e:
                log.exception(f"Handler error: {e}")
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        user = mgr.remove(ws)
        if user:
            await mgr.broadcast_all({
                "type": "user_left",
                "user": user,
                "online": mgr.online_users(),
            })
            log.info(f"↓ {user['username']} disconnected")

# ─── Entry Point ──────────────────────────────────────────────────────────────

HOST = "0.0.0.0"
PORT = 8765

async def main():
    init_db()
    log.info(f"🚀 Chat server listening on ws://{HOST}:{PORT}")
    log.info("   Open client.html in your browser to connect.")
    log.info("   Others on your network can connect to ws://<your-ip>:8765")
    async with websockets.serve(handler, HOST, PORT):
        await asyncio.Future()  # run forever

if __name__ == "__main__":
    asyncio.run(main())
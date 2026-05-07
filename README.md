# Pulse Chat — Real-Time WebSocket Chat App

A production-quality real-time chat system with room messaging, direct messages,
typing indicators, persistent history (SQLite), and a polished web client.

## Tech Stack
- **Backend**: Python asyncio + websockets (no framework)
- **Storage**: SQLite (messages & users persist on disk)
- **Frontend**: Pure HTML/CSS/JS (no build step)

---

## Quick Start (2 steps)

### 1. Install the one dependency

```bash
pip install websockets
```

### 2. Start the server

```bash
python server.py
```

Then open `client.html` in any browser.

---

## Let Others Connect

### Same machine (multiple tabs)
Just open `client.html` in multiple browser tabs — they'll all connect to
`ws://localhost:8765` automatically.

### Other devices on your local network

1. Find your local IP:
   - **macOS / Linux**: `ip addr` or `ifconfig` — look for `192.168.x.x`
   - **Windows**: `ipconfig` — look for IPv4 Address

2. Tell others to open `client.html` and change the **Server URL** field from
   `ws://localhost:8765` to `ws://YOUR_LOCAL_IP:8765`
   
   Example: `ws://192.168.1.42:8765`

3. They can open the HTML file directly from their own machine — no web server
   needed (it's a self-contained file).

### Over the internet (using ngrok)

```bash
# Install ngrok from https://ngrok.com, then:
ngrok tcp 8765
```

Share the resulting address (e.g. `ws://0.tcp.ngrok.io:12345`) in the Server URL field.

---

## Features

| Feature | Details |
|---|---|
| **Accounts** | Register / login with username + password (hashed) |
| **Rooms** | `#general`, `#random`, `#tech` — join any |
| **Direct Messages** | Click any online user to open a private DM thread |
| **Message History** | All messages stored in SQLite, loaded on join |
| **Typing Indicators** | Shows who is typing in real time |
| **Online Presence** | Live list of who's online, instant join/leave notices |
| **Auto-reconnect** | Client reconnects automatically if server restarts |
| **Multiple tabs** | Works across any number of simultaneous connections |

---

## Architecture

```
client.html  ──WS──▶  server.py
                          │
                    ConnectionManager
                    (in-memory routing)
                          │
                       chat.db
                    (SQLite on disk)
```

- Each browser tab is a WebSocket connection
- `ConnectionManager` tracks which users are in which rooms
- All messages are written to SQLite before being broadcast
- No Redis needed — the Python process handles fan-out directly
- Supports upgrading to Redis pub/sub for multi-process scaling

---

## File Structure

```
chat_app/
├── server.py    # WebSocket server (run this)
├── client.html  # Browser client (open this)
├── README.md    # This file
└── chat.db      # Created automatically on first run
```

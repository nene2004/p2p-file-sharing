# TreeOne — P2P File Sharing (Python + Web UI)

TreeOne is a peer-to-peer file sharing system built in Python featuring:

- P2P networking over TCP sockets with peer announcements and metadata propagation
- Content-addressed file IDs (SHA-256) with distributed metadata (owner + peers holding replicas)
- HTTP server exposing a REST-style API used by a web dashboard (upload / download / delete)
- Owner-enforced deletion with propagation to peers that hold a copy
- Observability via `/stats`, `/api/whoami`, `/api/debug/files` and a Rich-powered operator CLI

---

## Run with Docker (recommended)

This is the fastest way to run a 2-peer demo without installing Python locally.

### Requirements
- Docker Desktop (macOS / Windows)

### Start the network
```bash
docker compose up --build
```

### Open the UI
- Peer1: http://127.0.0.1:8100/index.html
- Peer2: http://127.0.0.1:8101/index.html

### Stop the network
```bash
docker compose down
```

---

## Quick Start (2 peers on localhost)

### Install

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Run peer1

```bash
python3 peer.py peer1 127.0.0.1 6100 8100 .
```

### Run peer2 (new terminal)

```bash
python3 peer.py peer2 127.0.0.1 6101 8101 .
```

```bash
Open the UI
	•	Peer1: http://127.0.0.1:8100/index.html
	•	Peer2: http://127.0.0.1:8101/index.html
```

---

## Terminal Commands

| Command | Description |
|--------|-------------|
| `list` | Show all files known in the network metadata |
| `peers` | Show currently tracked peers |
| `push <path>` | Push/upload a file into the P2P network |
| `get <file_id> [destination]` | Download a file by ID |
| `delete <file_id>` | Delete a file (owner-only, propagates to peers) |
| `help` | Show available commands |
| `exit` | Gracefully shut down the peer |

---

## Web API (used by the UI)

| Endpoint | Method | Description |
|--------|--------|-------------|
| `/api/list` | GET | List all files in metadata (includes file IDs) |
| `/api/push?file=<name>` | POST | Upload file bytes |
| `/api/get?id=<file_id>` | GET | Download file by ID |
| `/api/get?file=<filename>` | GET | Download file by name |
| `/api/delete/<id>?name=<filename>` | DELETE | Delete file by ID (with filename fallback) |
| `/api/whoami` | GET | Debug: show peer identity and ports |
| `/api/debug/files` | GET | Debug: show file metadata on this peer |
| `/stats` | GET | Peer statistics dashboard |

---

## Architecture Overview

Each peer runs two servers:

### 1. P2P TCP Server
- Handles peer-to-peer communication
- Shares and updates file metadata (gossip-style)
- Transfers file data between peers

### 2. HTTP Server
- Serves the web dashboard UI (`/index.html`)
- Exposes REST-style API endpoints (`/api/*`)
- Provides runtime observability via `/stats`

### File Identity
- Files are identified using a SHA-256 based `file_id`
- Metadata includes file name, owner peer, size, timestamp, and peers holding a copy

### Ownership Rules
- Only the owner peer may delete a file
- Delete operations are broadcast to peers holding the file

---

### Web Dashboard UI
![](assets/ui-dashboard.png)

### Stats Page
![](assets/stats-page.png)

### Terminal UI
![](assets/terminal-ui.png)

---

## Roadmap

- Encrypted communication (TLS / symmetric encryption)
- Improved peer discovery (mDNS / UDP broadcast)
- Docker & Docker Compose support (one-command demo)
- Smarter replication and consistency rules

---

## License

MIT License — see `LICENSE`

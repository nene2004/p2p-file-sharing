# Architecture Overview

TreeOne runs two servers per peer:

1) P2P TCP server (gossip + file operations)
- Peer discovery: peers learn about each other through gossip/updates.
- File metadata: each peer tracks file owner + which peers have copies.

2) HTTP server (UI + REST endpoints)
- Serves the dashboard UI: /index.html
- Provides REST endpoints: /api/*
- Provides observability: /stats

## File identity
Files are referenced by a SHA-256 based `file_id` derived from content + timestamp.

## Ownership
Deletes are owner-enforced:
- Only the peer who owns a file (owner peer_id) is allowed to delete it
- Delete is broadcast to peers that have the file

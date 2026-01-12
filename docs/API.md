# TreeOne API

## GET /api/list
Returns a list of files in metadata:
- id, name, owner, size, timestamp

## POST /api/push?file=<name>
Uploads raw bytes (request body is the file).

## GET /api/get?id=<file_id>
Downloads file bytes by ID.

## GET /api/get?file=<filename>
Downloads file bytes by filename (if found in metadata).

## DELETE /api/delete/<id>?name=<filename>
Deletes a file by ID (with filename fallback).

## GET /api/whoami
Debug: shows current peer identity, ports, and index.html location.

## GET /api/debug/files
Debug: shows file IDs and metadata stored on the current peer.

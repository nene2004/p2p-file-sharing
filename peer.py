from rich.console import Console
from rich.theme import Theme
from rich.table import Table
from rich.panel import Panel
from rich import box

import os
import sys
import json
import socket
import hashlib
import threading
import time
import random
import uuid
import select
from urllib.parse import urlparse, parse_qs, unquote
from datetime import datetime


_RICH_THEME = Theme({
    "title": "bold magenta",
    "ok": "bold green",
    "warn": "bold yellow",
    "err": "bold red",
    "info": "cyan",
    "accent": "bold hot_pink",
    "muted": "dim"
})
console = Console(theme=_RICH_THEME)


def ui_info(msg: str) -> None:
    console.print(f"[info]→ {msg}[/info]")


def ui_ok(msg: str) -> None:
    console.print(f"[ok]✔ {msg}[/ok]")


def ui_warn(msg: str) -> None:
    console.print(f"[warn]⚠ {msg}[/warn]")


def ui_err(msg: str) -> None:
    console.print(f"[err]✖ {msg}[/err]")


# Constants
WELL_KNOWN_PEERS = [
    ("127.0.0.1", 6100)
]
GOSSIP_INTERVAL = 30
PEER_TIMEOUT = 60
TRACKED_PEERS_COUNT = 10
FILE_DIR = "files"
BUFFER_SIZE = 8192


class Peer:
    def __init__(self, peer_id, host, p2p_port, http_port, base_path="."):
        self.peer_id = peer_id
        # Use our current IP if host is "0.0.0.0"
        self.host = socket.gethostbyname(
            socket.gethostname()) if host == "0.0.0.0" else host
        self.p2p_port = p2p_port
        self.http_port = http_port
        self.base_path = base_path
        self.storage_path = os.path.join(base_path, f"storage_{peer_id}")
        self.running = True

        # Data stores
        # Dictionary: file_id -> metadata (name, size, owner, timestamp, peers_with_file)
        self.files = {}
        self.local_files = set()  # Set of file IDs stored locally
        self.tracked_peers = []   # A list of peer dictionaries that we are actively tracking
        self.known_peers = []     # Full list of peers discovered from gossip
        self.seen_gossips = set()
        self.lock = threading.Lock()

        # Simple in-memory sessions for API login (bonus integration)
        self.sessions = {}

        # Create necessary directories
        os.makedirs(self.storage_path, exist_ok=True)
        os.makedirs(FILE_DIR, exist_ok=True)
        os.makedirs("tmp", exist_ok=True)

        # Start both servers: the P2P server and our HTTP server (which serves /stats and /index.html)
        self.start_p2p_server()
        self.start_http_server()

        # Start network joining and gossip threads
        threading.Thread(target=self.join_network, daemon=True).start()
        threading.Thread(target=self._gossip_loop, daemon=True).start()

        console.print(Panel.fit(
            f"[title]TreeOne P2P File Sharing[/title]\n"
            f"[info]Peer:[/info] [accent]{self.peer_id}[/accent]\n"
            f"[info]P2P:[/info] {self.host}:{self.p2p_port}\n"
            f"[info]HTTP:[/info] http://{self.host}:{self.http_port}/index.html\n"
            f"[info]Stats:[/info] http://{self.host}:{self.http_port}/stats\n"
            f"[info]Storage:[/info] {self.storage_path}",
            border_style="magenta"
        ))
        console.print(Panel(
            "Available commands:\n"
            "  list             - List all files in network\n"
            "  peers            - Show known and tracked peers\n"
            "  push <file_path> - Upload a file to the network\n"
            "  get <file_id> [destination] - Download a file from the network\n"
            "  delete <file_id> - Delete a file (if owner)\n"
            "  help             - Show this help message\n"
            "  exit             - Shutdown the peer",
            title="Commands",
            border_style="magenta"
        ))

    # ----------------- HTTP Server with Bonus Endpoints -----------------

    def start_http_server(self):
        """Start an HTTP server that supports both a stats page and A2 API endpoints."""
        def http_handler(conn, addr):
            try:
                # Read enough to get headers first
                request = b""
                while b"\r\n\r\n" not in request:
                    chunk = conn.recv(BUFFER_SIZE)
                    if not chunk:
                        return
                    request += chunk

                header_bytes, body = request.split(b"\r\n\r\n", 1)
                header_lines = header_bytes.split(b"\r\n")
                if not header_lines:
                    return

                # Decode ONLY the request line + headers (HTTP headers are ISO-8859-1 safe)
                request_line = header_lines[0].decode(
                    "iso-8859-1", errors="replace")
                print(f"[HTTP] Received request from {addr}: {request_line}")
                parts = request_line.split()
                if len(parts) < 2:
                    return

                method = parts[0]
                path = parts[1]

                # Parse headers to find Content-Length
                headers = {}
                for line in header_lines[1:]:
                    if b":" in line:
                        k, v = line.split(b":", 1)
                        headers[k.decode("iso-8859-1", errors="replace").strip().lower()] = v.decode(
                            "iso-8859-1", errors="replace"
                        ).strip()

                content_length = 0
                if "content-length" in headers:
                    try:
                        content_length = int(headers["content-length"])
                    except ValueError:
                        content_length = 0

                # Read the rest of the body if we haven't received it all yet
                while len(body) < content_length:
                    chunk = conn.recv(BUFFER_SIZE)
                    if not chunk:
                        break
                    body += chunk

                parsed_url = urlparse(path)
                endpoint = parsed_url.path
                query_params = parse_qs(parsed_url.query)

                # API endpoints (paths beginning with /api/) are handled by api_handler
                if endpoint.startswith("/api/"):
                    response_body, status_code, content_type = self.api_handler(
                        method, endpoint, query_params, body)
                    response_data = response_body
                # Serve stats page at /stats
                elif method == "GET" and endpoint == "/stats":
                    response_data = self.get_stats().encode('utf-8')
                    status_code = "200 OK"
                    content_type = "text/html"
                # Serve static interface (index.html) at /index.html
                elif endpoint == "/index.html" and method == "GET":
                    static_filepath = os.path.join(os.path.dirname(
                        os.path.abspath(__file__)), "index.html")
                    if os.path.exists(static_filepath) and os.path.isfile(static_filepath):
                        with open(static_filepath, 'rb') as f:
                            response_data = f.read()
                        status_code = "200 OK"
                        content_type = "text/html"
                    else:
                        response_data = b"404 Not Found"
                        status_code = "404 Not Found"
                        content_type = "text/plain"
                else:
                    response_data = b"404 Not Found"
                    status_code = "404 Not Found"
                    content_type = "text/plain"

                header = (
                    f"HTTP/1.1 {status_code}\r\n"
                    f"Content-Type: {content_type}\r\n"
                    f"Content-Length: {len(response_data)}\r\n"
                    "Connection: close\r\n"
                    "\r\n"
                )
                conn.sendall(header.encode('utf-8') + response_data)
            except Exception as e:
                print("Error handling HTTP connection:", e)
            finally:
                conn.close()

        def http_server_thread():
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                try:
                    s.bind(('0.0.0.0', self.http_port))
                    s.listen(5)
                    print(f"HTTP server running on port {self.http_port}")
                except Exception as e:
                    print(f"Failed to start HTTP server: {e}")
                    self.running = False
                    return
                while self.running:
                    try:
                        conn, addr = s.accept()
                        threading.Thread(target=http_handler, args=(
                            conn, addr), daemon=True).start()
                    except Exception as e:
                        print("Error accepting HTTP connection:", e)
                        continue

        threading.Thread(target=http_server_thread, daemon=True).start()

    def api_handler(self, method, endpoint, query_params, body):
        """
        Process API requests. This function handles login, logout, listing files, file get and push, delete.
        Returns a tuple: (response_body (bytes), status_code (str), content_type (str))
        """
        try:
            # Example: /api/login (POST) with JSON: {"username": "user1"}
            if endpoint == "/api/login" and method == "POST":
                data = json.loads(body.decode("utf-8")) if body else {}
                username = data.get("username")
                if username:
                    self.sessions[username] = {"login_time": time.time()}
                    resp = {"status": "success", "message": "Logged in"}
                    return json.dumps(resp).encode("utf-8"), "200 OK", "application/json"
                else:
                    resp = {"status": "error",
                            "message": "Username not provided"}
                    return json.dumps(resp).encode("utf-8"), "400 Bad Request", "application/json"

            elif endpoint == "/api/logout" and method == "DELETE":
                username = query_params.get("username", [None])[0]
                if not username and body:
                    data = json.loads(body.decode("utf-8"))
                    username = data.get("username")
                if username and username in self.sessions:
                    del self.sessions[username]
                    resp = {"status": "success", "message": "Logged out"}
                    return json.dumps(resp).encode("utf-8"), "200 OK", "application/json"
                else:
                    resp = {"status": "error", "message": "Invalid username"}
                    return json.dumps(resp).encode("utf-8"), "400 Bad Request", "application/json"

            elif endpoint == "/api/whoami" and method == "GET":
                resp = {
                    "peer_id": self.peer_id,
                    "host": self.host,
                    "p2p_port": self.p2p_port,
                    "http_port": self.http_port,
                    "cwd": os.getcwd(),
                    "index_path": os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html")
                }
                return json.dumps(resp).encode("utf-8"), "200 OK", "application/json"

            elif endpoint == "/api/debug/files" and method == "GET":
                with self.lock:
                    files = {
                        fid: {
                            "name": m.get("file_name"),
                            "owner": m.get("file_owner"),
                            "has_local_copy": fid in self.local_files,
                            "peers_with_file": m.get("peers_with_file", [])
                        }
                        for fid, m in self.files.items()
                    }
                return json.dumps(files).encode("utf-8"), "200 OK", "application/json"

            elif endpoint == "/api/list" and method == "GET":
                with self.lock:
                    files = [{
                        "id": meta["file_id"],
                        "name": meta["file_name"],
                        "owner": meta["file_owner"],
                        "size": f"{meta['file_size']:.2f} MB",
                        "timestamp": datetime.fromtimestamp(meta['file_timestamp']).isoformat()
                    } for meta in self.files.values()]
                return json.dumps(files).encode("utf-8"), "200 OK", "application/json"

            elif endpoint == "/api/get" and method == "GET":
                requested = query_params.get("file", [None])[0]
                file_id = query_params.get("id", [None])[0]

                if not file_id and not requested:
                    resp = {"status": "error",
                            "message": "Filename or id required"}
                    return json.dumps(resp).encode("utf-8"), "400 Bad Request", "application/json"

                if not file_id and requested:
                    with self.lock:
                        match = next((m for m in self.files.values() if m.get(
                            "file_name") == requested), None)
                    if match:
                        file_id = match.get("file_id")

                if not file_id:
                    resp = {"status": "error", "message": "File not found"}
                    return json.dumps(resp).encode("utf-8"), "404 Not Found", "application/json"

                file_path = os.path.join(FILE_DIR, file_id)
                if not os.path.exists(file_path):
                    resp = {"status": "error", "message": "File not found"}
                    return json.dumps(resp).encode("utf-8"), "404 Not Found", "application/json"

                with open(file_path, 'rb') as f:
                    file_data = f.read()
                return file_data, "200 OK", "application/octet-stream"

            elif endpoint == "/api/push" and method == "POST":
                filename = query_params.get("file", [None])[0]
                if not filename:
                    resp = {"status": "error",
                            "message": "Filename required for push"}
                    return json.dumps(resp).encode("utf-8"), "400 Bad Request", "application/json"
                # Save file to tmp folder then push it
                tmp_path = os.path.join("tmp", filename)
                with open(tmp_path, 'wb') as f:
                    f.write(body)
                success = self.push_file(tmp_path)
                if success:
                    resp = {"status": "success",
                            "message": f"{filename} pushed successfully"}
                    return json.dumps(resp).encode("utf-8"), "200 OK", "application/json"
                else:
                    resp = {"status": "error",
                            "message": "Failed to push file"}
                    return json.dumps(resp).encode("utf-8"), "500 Internal Server Error", "application/json"

            elif endpoint.startswith("/api/delete") and method == "DELETE":
                parts = endpoint.split("/")
                if len(parts) < 3 or not parts[2]:
                    resp = {"status": "error",
                            "message": "Filename or id required"}
                    return json.dumps(resp).encode("utf-8"), "400 Bad Request", "application/json"

                # Decode the path segment so filenames like "My File (2).pdf" match metadata
                requested_raw = parts[2]
                requested = unquote(requested_raw)

                # Optional fallback name can be provided via query string (?name=...)
                fallback_name = query_params.get("name", [None])[0]

                file_id = requested

                # If a filename was provided (or fallback name), resolve to file_id
                name_to_resolve = None
                if fallback_name:
                    name_to_resolve = fallback_name
                elif not (len(requested) == 64 and all(c in '0123456789abcdefABCDEF' for c in requested)):
                    name_to_resolve = requested

                if name_to_resolve:
                    with self.lock:
                        match = next((m for m in self.files.values() if m.get(
                            "file_name") == name_to_resolve), None)
                    if match:
                        file_id = match.get("file_id")

                with self.lock:
                    if file_id not in self.files:
                        resp = {
                            "status": "error", "message": "File not found in metadata on this peer"}
                        return json.dumps(resp).encode("utf-8"), "404 Not Found", "application/json"

                success = self.delete_file(file_id)
                if success:
                    resp = {"status": "success",
                            "message": f"Deleted {requested}"}
                    return json.dumps(resp).encode("utf-8"), "200 OK", "application/json"
                else:
                    resp = {"status": "error",
                            "message": "Failed to delete file"}
                    return json.dumps(resp).encode("utf-8"), "500 Internal Server Error", "application/json"

            else:
                resp = {"status": "error",
                        "message": "Invalid API endpoint or method"}
                return json.dumps(resp).encode("utf-8"), "404 Not Found", "application/json"

        except Exception as e:
            print("Error in api_handler:", e)
            resp = {"status": "error", "message": "Internal server error"}
            return json.dumps(resp).encode("utf-8"), "500 Internal Server Error", "application/json"
    # ------------------ P2P Server and Network Methods ------------------

    def start_p2p_server(self):
        """Start TCP server for P2P connections with improved binding."""
        def server_thread():
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                try:
                    s.bind(('0.0.0.0', self.p2p_port))
                    s.listen()
                    s.settimeout(1)
                    while self.running:
                        try:
                            conn, addr = s.accept()
                            threading.Thread(
                                target=self.handle_p2p_connection,
                                args=(conn,),
                                daemon=True
                            ).start()
                        except socket.timeout:
                            continue
                except Exception as e:
                    print(f"Failed to start P2P server: {e}")
                    self.running = False

        threading.Thread(target=server_thread, daemon=True).start()

    def join_network(self):
        time.sleep(1)
        connected = False
        for peer in WELL_KNOWN_PEERS:
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                    s.settimeout(5)
                    s.connect(peer)
                    self.send_gossip(peer)
                    print(f"Connected to well-known peer {peer[0]}:{peer[1]}")
                    connected = True
            except Exception as e:
                print(f"Could not connect to {peer[0]}:{peer[1]} - {str(e)}")

        if connected:
            threading.Thread(target=self.load_initial_files,
                             daemon=True).start()

    def load_initial_files(self):
        print("\n> Auto-fetching files from the network...")
        time.sleep(8)
        with self.lock:
            candidate_files = [
                fid for fid in self.files
                if fid not in self.local_files and len(self.files[fid]['peers_with_file']) > 0
            ]
        if not candidate_files:
            print("No files available for auto-fetching")
            return
        num_to_load = min(len(candidate_files), random.randint(3, 5))
        selected_files = random.sample(candidate_files, num_to_load)
        for file_id in selected_files:
            file_meta = self.files.get(file_id)
            if not file_meta:
                continue
            with self.lock:
                file_peers = [
                    p for p in self.known_peers
                    if p['peer_name'] in file_meta['peers_with_file']
                ]
            if not file_peers:
                continue
            peer = random.choice(file_peers)
            file_name = file_meta['file_name']
            file_size = f"{file_meta['file_size']:.1f} KB" if file_meta[
                'file_size'] < 1024 else f"{file_meta['file_size']/1024:.1f} MB"
            print(f"Requesting file '{file_name}' from {peer['peer_name']}...")
            print(
                f"Downloading file '{file_name}' - this may take a while for large files...")
            try:
                start_time = time.time()
                success = self.get_file(file_id)
                dl_time = time.time() - start_time
                if success:
                    file_path = os.path.join(FILE_DIR, file_id)
                    actual_size = os.path.getsize(file_path)
                    size_str = f"{actual_size/1024:.1f} KB" if actual_size < 1024 * \
                        1024 else f"{actual_size/(1024*1024):.1f} MB"
                    print(f"Downloaded {size_str}")
                    print("Processing downloaded data...")
                    with self.lock:
                        for p in self.tracked_peers:
                            print(f"Announced file to peer {p['peer_name']}")
                    print(f"Auto-fetched: {file_name}\n")
                else:
                    print(f"Failed to fetch: {file_name}\n")
            except Exception as e:
                continue

    def handle_p2p_connection(self, conn):
        try:
            data = b''
            while True:
                chunk = conn.recv(BUFFER_SIZE)
                if not chunk:
                    break
                data += chunk
                if len(chunk) < BUFFER_SIZE:
                    break
            if not data:
                return
            if data.startswith((b'GET', b'POST', b'HTTP')) or b'\r\n\r\n' in data:
                return
            try:
                message = json.loads(data.decode('utf-8'))
                if not isinstance(message, dict):
                    return
                if 'type' not in message:
                    return
                self.handle_p2p_message(message, conn)
            except json.JSONDecodeError:
                return
        except Exception:
            pass
        finally:
            conn.close()

    def handle_p2p_message(self, message, conn):
        if not isinstance(message, dict):
            return
        msg_type = message.get('type')
        if not msg_type:
            print("Message missing 'type' field")
            return
        handlers = {
            'GOSSIP': self.handle_gossip,
            'GOSSIP_REPLY': self.handle_gossip_reply,
            'GET_FILE': lambda m: self.handle_get_file(m, conn),
            'FILE_DATA': self.handle_file_data,
            'ANNOUNCE': self.handle_announce,
            'DELETE': self.handle_delete,
            'LIST_FILES': lambda m: self.handle_list_files(m, conn)
        }
        if msg_type in handlers:
            handlers[msg_type](message)
        else:
            print(f"Unknown message type: {msg_type}")

    def send_gossip(self, peer):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(5)
                s.connect(peer)
                message = {
                    "type": "GOSSIP",
                    "host": self.host,
                    "port": self.p2p_port,
                    "id": str(uuid.uuid4()),
                    "peerId": self.peer_id,
                    "origin_host": self.host,
                    "origin_port": self.p2p_port
                }
                s.sendall(json.dumps(message).encode())
        except Exception as e:
            pass

    def handle_gossip(self, message):
        if message['id'] in self.seen_gossips:
            return
        self.seen_gossips.add(message['id'])
        self.update_peer_list({
            'peerId': message['peerId'],
            'host': message['host'],
            'port': message['port']
        })
        self.send_gossip_reply({
            'host': message.get('origin_host', message['host']),
            'port': message.get('origin_port', message['port']),
            'peerId': message['peerId']
        })
        if self.tracked_peers:
            forward_count = min(TRACKED_PEERS_COUNT, len(self.tracked_peers))
            for peer in random.sample(self.tracked_peers, forward_count):
                if peer['host'] != message['host'] or peer['port'] != message['port']:
                    try:
                        self.send_message(
                            (peer['host'], peer['port']), message)
                    except Exception as e:
                        print(
                            f"Failed to forward gossip to {peer['peer_name']}: {e}")

    def send_gossip_reply(self, original_message):
        with self.lock:
            our_files = [{
                "file_name": self.files[file_id]['file_name'],
                "file_size": self.files[file_id]['file_size'],
                "file_id": file_id,
                "file_owner": self.files[file_id]['file_owner'],
                "file_timestamp": self.files[file_id]['file_timestamp']
            } for file_id in self.local_files if file_id in self.files]
        reply = {
            "type": "GOSSIP_REPLY",
            "host": self.host,
            "port": self.p2p_port,
            "peerId": self.peer_id,
            "files": our_files
        }
        try:
            self.send_message(
                (original_message['host'], original_message['port']), reply)
        except Exception as e:
            print(f"Failed to send gossip reply: {e}")

    def handle_gossip_reply(self, message):
        self.update_peer_list(message)
        for file_meta in message.get('files', []):
            self.update_file_metadata(file_meta, message['peerId'])

    def update_peer_list(self, message):
        if message['peerId'] == self.peer_id:
            return
        peer_info = {
            "peer_name": message['peerId'],
            "host": message['host'],
            "port": message['port'],
            "last_seen": time.time()
        }
        with self.lock:
            existing = next(
                (p for p in self.known_peers if p['peer_name'] == peer_info['peer_name']), None)
            if existing:
                existing.update(peer_info)
            else:
                self.known_peers.append(peer_info)
            if len(self.tracked_peers) < TRACKED_PEERS_COUNT:
                if not any(p['peer_name'] == peer_info['peer_name'] for p in self.tracked_peers):
                    self.tracked_peers.append(peer_info)
            elif random.random() < 0.3:
                self.tracked_peers = random.sample(
                    self.known_peers, TRACKED_PEERS_COUNT)

    def update_file_metadata(self, file_meta, peer_id):
        file_id = file_meta['file_id']
        with self.lock:
            if file_id in self.files:
                if peer_id not in self.files[file_id]['peers_with_file']:
                    self.files[file_id]['peers_with_file'].append(peer_id)
                if file_meta['file_timestamp'] > self.files[file_id]['file_timestamp']:
                    self.files[file_id]['file_timestamp'] = file_meta['file_timestamp']
            else:
                self.files[file_id] = {
                    "file_name": file_meta['file_name'],
                    "file_size": file_meta['file_size'],
                    "file_id": file_id,
                    "file_owner": file_meta['file_owner'],
                    "file_timestamp": file_meta['file_timestamp'],
                    "peers_with_file": [peer_id]
                }

    def push_file(self, file_path):
        if not os.path.exists(file_path):
            ui_err(f"File not found: {file_path}")
            return False
        ui_info(f"Pushing: {os.path.basename(file_path)}")
        try:
            with open(file_path, 'rb') as f:
                content = f.read()
            timestamp = int(time.time())
            hash_base = hashlib.sha256()
            hash_base.update(content)
            hash_base.update(str(timestamp).encode())
            file_id = hash_base.hexdigest()
            file_size = os.path.getsize(file_path) / (1024 * 1024)  # MB
            file_name = os.path.basename(file_path)
            metadata = {
                "file_name": file_name,
                "file_size": file_size,
                "file_id": file_id,
                "file_owner": self.peer_id,
                "file_timestamp": timestamp,
                "peers_with_file": [self.peer_id]
            }
            local_path = os.path.join(FILE_DIR, file_id)
            with open(local_path, 'wb') as f:
                f.write(content)
            with self.lock:
                self.files[file_id] = metadata
                self.local_files.add(file_id)
            ui_ok(f"Saved locally (id): {file_id}")
            announce_count = 0
            with self.lock:
                for peer in self.tracked_peers:
                    try:
                        self.send_message((peer['host'], peer['port']), {
                            "type": "ANNOUNCE",
                            "from": self.peer_id,
                            "file_name": file_name,
                            "file_size": file_size,
                            "file_id": file_id,
                            "file_owner": self.peer_id,
                            "file_timestamp": timestamp
                        })
                        ui_info(f"Announced to {peer['peer_name']}")
                        announce_count += 1
                    except Exception as e:
                        ui_warn(f"Announce failed to {peer['peer_name']}: {str(e)}")
            ui_ok(f"Pushed '{file_name}' to network (id: {file_id})")
            if announce_count > 0:
                with self.lock:
                    pushed_peer = random.choice(
                        self.tracked_peers[:announce_count])
                    ui_info(f"Replicated to {pushed_peer['peer_name']} ({pushed_peer['host']}:{pushed_peer['port']})")
            return True
        except Exception as e:
            ui_err(f"Upload error: {str(e)}")
            return False

    def send_file_to_peer(self, peer, file_path, metadata):
        try:
            with open(file_path, 'rb') as f:
                content = f.read()
            message = {
                "type": "FILE_DATA",
                "file_name": metadata['file_name'],
                "file_size": metadata['file_size'],
                "file_id": metadata['file_id'],
                "file_owner": metadata['file_owner'],
                "file_timestamp": metadata['file_timestamp'],
                "data": content.hex()
            }
            self.send_message((peer['host'], peer['port']), message)
        except Exception as e:
            print(f"Error sending file to peer: {e}")

    def get_file(self, file_id, dest_path=None):
        if file_id in self.local_files:
            ui_info("File already exists locally; announcing to peers")
            self.announce_file(self.files[file_id])
            return True
        peers_with_file = []
        with self.lock:
            if file_id in self.files:
                peers_with_file = [
                    p for p in self.known_peers
                    if p['peer_name'] in self.files[file_id]['peers_with_file']
                ]
        if not peers_with_file:
            ui_warn("No peers have this file")
            return False
        for peer in peers_with_file:
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                    s.settimeout(15)
                    s.connect((peer['host'], peer['port']))
                    s.sendall(json.dumps(
                        {"type": "GET_FILE", "file_id": file_id}).encode())
                    response_data = b''
                    while True:
                        chunk = s.recv(BUFFER_SIZE)
                        if not chunk:
                            break
                        response_data += chunk
                        try:
                            response = json.loads(
                                response_data.decode('utf-8'))
                            if response.get('type') == 'FILE_DATA':
                                break
                        except json.JSONDecodeError:
                            continue
                    if not response_data:
                        continue
                    try:
                        response = json.loads(response_data.decode('utf-8'))
                        if not response.get('file_id'):
                            continue
                        with self.lock:
                            stored_name = self.files[file_id]['file_name']
                        dest = dest_path if dest_path else os.path.join(
                            FILE_DIR, stored_name)
                        with open(dest, 'wb') as f:
                            f.write(bytes.fromhex(response['data']))
                        file_meta = {
                            'file_name': response['file_name'],
                            'file_size': response['file_size'],
                            'file_id': response['file_id'],
                            'file_owner': response['file_owner'],
                            'file_timestamp': response['file_timestamp']
                        }
                        with self.lock:
                            if response['file_id'] in self.files:
                                self.files[response['file_id']].update(
                                    file_meta)
                                if self.peer_id not in self.files[response['file_id']]['peers_with_file']:
                                    self.files[response['file_id']]['peers_with_file'].append(
                                        self.peer_id)
                            else:
                                file_meta['peers_with_file'] = [self.peer_id]
                                self.files[response['file_id']] = file_meta
                            self.local_files.add(response['file_id'])
                        ui_ok(f"Downloaded to {dest}")
                        self.announce_file(self.files[file_id])
                        return True
                    except (json.JSONDecodeError, KeyError, ValueError) as e:
                        ui_warn(f"Invalid response from {peer['peer_name']}: {e}")
                        continue
            except Exception as e:
                ui_warn(f"Download error from {peer['peer_name']}: {e}")
                continue
        ui_err("Failed to download file from all peers")
        return False

    def handle_get_file(self, message, conn):
        file_id = message['file_id']
        file_path = os.path.join(FILE_DIR, file_id)
        if file_id not in self.files:
            response = {
                "type": "FILE_DATA",
                "file_name": None,
                "file_size": 0,
                "file_id": None,
                "file_owner": None,
                "file_timestamp": 0,
                "data": None
            }
        else:
            try:
                with open(file_path, 'rb') as f:
                    content = f.read()
                metadata = self.files[file_id]
                response = {
                    "type": "FILE_DATA",
                    "file_name": metadata['file_name'],
                    "file_size": metadata['file_size'],
                    "file_id": file_id,
                    "file_owner": metadata['file_owner'],
                    "file_timestamp": metadata['file_timestamp'],
                    "data": content.hex()
                }
            except Exception as e:
                print(f"Error reading file {file_id}: {e}")
                return
        conn.sendall(json.dumps(response).encode())

    def handle_file_data(self, message):
        if not message['file_id']:
            print("File not found on peer")
            return
        try:
            content = bytes.fromhex(message['data'])
            with open(os.path.join(FILE_DIR, message['file_id']), 'wb') as f:
                f.write(content)
            file_meta = {
                'file_name': message['file_name'],
                'file_size': message['file_size'],
                'file_id': message['file_id'],
                'file_owner': message['file_owner'],
                'file_timestamp': message['file_timestamp']
            }
            with self.lock:
                self.local_files.add(message['file_id'])
                self.update_file_metadata(file_meta, self.peer_id)
            self.announce_file(file_meta)
            print(f"Successfully downloaded file: {message['file_name']}")
        except Exception as e:
            print(f"Error saving file: {e}")

    def announce_file(self, metadata):
        message = {
            "type": "ANNOUNCE",
            "from": self.peer_id,
            "file_name": metadata['file_name'],
            "file_size": metadata['file_size'],
            "file_id": metadata['file_id'],
            "file_owner": metadata['file_owner'],
            "file_timestamp": metadata['file_timestamp']
        }
        for peer in self.tracked_peers:
            self.send_message((peer['host'], peer['port']), message)
            ui_info(f"Announced '{metadata['file_name']}' to {peer['peer_name']}")

    def handle_announce(self, message):
        file_id = message['file_id']
        file_name = message['file_name']
        from_peer = message['from']
        ui_info(f"ANNOUNCE from {from_peer}: {file_name} ({file_id})")
        file_meta = {
            "file_name": message['file_name'],
            "file_size": message['file_size'],
            "file_id": message['file_id'],
            "file_owner": message['file_owner'],
            "file_timestamp": message['file_timestamp']
        }
        with self.lock:
            if file_id in self.files:
                if from_peer not in self.files[file_id]['peers_with_file']:
                    self.files[file_id]['peers_with_file'].append(from_peer)
            else:
                file_meta['peers_with_file'] = [from_peer]
                self.files[file_id] = file_meta
        ui_ok(f"Metadata updated: {file_name}")

    def delete_file(self, file_id):
        with self.lock:
            if file_id not in self.files:
                ui_warn("File not found in metadata (expected file_id)")
                return False
            if self.files[file_id]['file_owner'] != self.peer_id:
                ui_warn("Only the owner can delete a file")
                return False
            file_name = self.files[file_id]['file_name']
            peers_with_file = [
                p for p in self.known_peers
                if p['peer_name'] in self.files[file_id]['peers_with_file'] and p['peer_name'] != self.peer_id
            ]
            if file_id in self.local_files:
                try:
                    os.remove(os.path.join(FILE_DIR, file_id))
                    self.local_files.remove(file_id)
                    ui_ok(f"Deleted local copy (id: {file_id})")
                except Exception as e:
                    ui_err(f"Error deleting file: {e}")
                    return False
            del self.files[file_id]
        delete_count = 0
        for peer in peers_with_file:
            try:
                self.send_message((peer['host'], peer['port']), {
                    "type": "DELETE",
                    "from": self.peer_id,
                    "file_id": file_id
                })
                delete_count += 1
            except Exception as e:
                ui_warn(f"Failed to notify {peer['peer_name']}: {e}")
        ui_ok(f"Removed '{file_name}' (id: {file_id}); notified {delete_count} peer(s)")
        return True

    def handle_delete(self, message):
        file_id = message['file_id']
        from_peer = message['from']
        with self.lock:
            if file_id not in self.files:
                return
            if self.files[file_id]['file_owner'] != from_peer:
                return
            if file_id in self.local_files:
                try:
                    os.remove(os.path.join(FILE_DIR, file_id))
                    self.local_files.remove(file_id)
                    print(
                        f"Deleted local copy of file {file_id} as per owner request")
                except Exception as e:
                    print(f"Error deleting file: {e}")
            if file_id in self.files:
                del self.files[file_id]
                print(f"Removed file {file_id} as per owner's request")

    def handle_list_files(self, message, conn):
        with self.lock:
            files = list(self.files.values())
        response = {
            "type": "FILES_REPLY",
            "from": self.peer_id,
            "files": files
        }
        conn.sendall(json.dumps(response).encode())

    def send_message(self, peer, message, max_retries=2):
        try:
            json_message = json.dumps(message).encode('utf-8')
        except Exception as e:
            print(f"Failed to encode message: {e}")
            return False

        for attempt in range(max_retries):
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                    s.settimeout(3)
                    s.connect(peer)
                    s.sendall(json_message)
                    return True
            except Exception as e:
                if attempt == max_retries - 1:
                    self.remove_unresponsive_peer(peer[0], peer[1])
        return False

    def _gossip_loop(self):
        while self.running:
            time.sleep(GOSSIP_INTERVAL)
            self.check_peer_responsiveness()
            with self.lock:
                active_peers = [p for p in self.known_peers if p['host']
                                != self.host or p['port'] != self.p2p_port]
            if active_peers:
                try:
                    peer = random.choice(active_peers)
                    self.send_gossip((peer['host'], peer['port']))
                    with self.lock:
                        if self.tracked_peers:
                            num_forward = min(
                                TRACKED_PEERS_COUNT, len(self.tracked_peers))
                            print(
                                f"Sent gossip to {num_forward} tracked peer(s)")
                except Exception:
                    continue

    def check_peer_responsiveness(self):
        with self.lock:
            peers_to_check = self.tracked_peers.copy()
        for peer in peers_to_check:
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                    s.settimeout(2)
                    s.connect((peer['host'], peer['port']))
            except:
                self.remove_unresponsive_peer(peer['host'], peer['port'])

    def remove_unresponsive_peer(self, peer_host, peer_port):
        with self.lock:
            self.tracked_peers = [
                p for p in self.tracked_peers
                if not (p['host'] == peer_host and p['port'] == peer_port)
            ]

    def get_stats(self):
        with self.lock:
            peers_table = "<table border='1'><tr><th>Peer ID</th><th>Host</th><th>Port</th><th>Last Seen</th></tr>"
            for peer in self.tracked_peers:
                peers_table += f"<tr><td>{peer['peer_name']}</td><td>{peer['host']}</td><td>{peer['port']}</td><td>{int(time.time() - peer['last_seen'])}s ago</td></tr>"
            peers_table += "</table>"
            files_table = "<table border='1'><tr><th>File ID</th><th>Name</th><th>Owner</th><th>Size (MB)</th><th>Timestamp</th><th>Has Copy</th><th>Peers with File</th></tr>"
            for file_id, meta in self.files.items():
                has_copy = "Yes" if file_id in self.local_files else "No"
                peers_with_file = ", ".join(meta['peers_with_file'])
                files_table += f"<tr><td>{file_id}</td><td>{meta['file_name']}</td><td>{meta['file_owner']}</td><td>{meta['file_size']:.2f}</td><td>{datetime.fromtimestamp(meta['file_timestamp'])}</td><td>{has_copy}</td><td>{peers_with_file}</td></tr>"
            files_table += "</table>"
            html = f"""
            <html>
            <head>
                <title>Peer Stats - {self.peer_id}</title>
                <style>
                    body {{ font-family: Arial, sans-serif; margin: 20px; }}
                    table {{ border-collapse: collapse; margin-bottom: 20px; width: 100%; }}
                    th, td {{ border: 1px solid #ccc; padding: 8px; text-align: left; }}
                    th {{ background-color: #f2f2f2; }}
                    .file-id {{ font-family: monospace; font-size: 0.8em; word-break: break-all; }}
                </style>
            </head>
            <body>
                <h1>Peer Stats</h1>
                <h2>Peer ID: {self.peer_id}</h2>
                <h3>Tracked Peers</h3>
                {peers_table}
                <h3>Files</h3>
                {files_table}
            </body>
            </html>
            """
            return html

    # ------------------ CLI Commands ------------------

    def list_files(self):
        with self.lock:
            if not self.files:
                ui_warn("No files in metadata")
                return

            table = Table(title="Available Files", box=box.ROUNDED, header_style="title")
            table.add_column("Name", style="info", overflow="fold")
            table.add_column("Owner", style="accent")
            table.add_column("Size", justify="right")
            table.add_column("ID", style="muted", overflow="fold")
            table.add_column("Peers", justify="right")

            for fid, meta in self.files.items():
                table.add_row(
                    meta.get("file_name", ""),
                    meta.get("file_owner", ""),
                    f"{meta.get('file_size', 0):.2f} MB",
                    fid,
                    str(len(meta.get("peers_with_file", []) or []))
                )

        console.print(table)

    def list_peers(self):
        with self.lock:
            if not self.tracked_peers:
                ui_warn("No tracked peers yet")
                return

            t = Table(title="Tracked Peers", box=box.SIMPLE_HEAVY, header_style="title")
            t.add_column("Peer", style="accent")
            t.add_column("Host")
            t.add_column("Port", justify="right")
            t.add_column("Last Seen", style="muted")

            for p in self.tracked_peers:
                last_seen = datetime.fromtimestamp(p['last_seen']).strftime('%a %b %d %H:%M:%S %Y')
                t.add_row(str(p.get('peer_name','')), str(p.get('host','')), str(p.get('port','')), last_seen)

        console.print(t)

    def stop(self):
        self.running = False


def print_help():
    console.print(Panel(
        "Available commands:\n"
        "  list             - List all files in network\n"
        "  peers            - Show known and tracked peers\n"
        "  push <file_path> - Upload a file to the network\n"
        "  get <file_id> [destination] - Download a file from the network\n"
        "  delete <file_id> - Delete a file (if owner)\n"
        "  help             - Show this help message\n"
        "  exit             - Shutdown the peer",
        title="Commands",
        border_style="magenta"
    ))


def main():
    try:
        if len(sys.argv) < 5:
            print(
                "Usage: python3 peer.py <peer_id> <host> <p2p_port> <http_port> [base_path]")
            print(
                "OR python3 peer.py <peer_id> ssh <hostname> <p2p_port> <http_port> [base_path]")
            print("Examples:")
            print("  python3 peer.py 7913482 0.0.0.0 8170 8995 .")
            print("  python3 peer.py 7913482 ssh pelican.cs.umanitoba.ca 8170 8998")
            return 1

        args = sys.argv[1:]
        ssh_format = len(args) >= 5 and args[1].lower() == "ssh"
        try:
            if ssh_format:
                peer_id = args[0]
                host = args[2]
                p2p_port = int(args[3])
                http_port = int(args[4])
                base_path = args[5] if len(args) > 5 else "."
            else:
                peer_id = args[0]
                host = args[1]
                p2p_port = int(args[2])
                http_port = int(args[3])
                base_path = args[4] if len(args) > 4 else "."

            peer = Peer(peer_id, host, p2p_port, http_port, base_path)

            # Disable interactive CLI if no TTY (e.g., running in Docker)
            if not sys.stdin.isatty():
                ui_warn("No TTY detected (Docker / non-interactive mode). CLI disabled; servers running.")
                try:
                    while True:
                        time.sleep(3600)
                except KeyboardInterrupt:
                    pass
            else:
                print_help()
                while True:
                    try:
                        cmd = console.input(
                            "[accent]treeone[/accent] [info]>[/info] ").strip().lower()
                        if cmd == "list":
                            peer.list_files()
                        elif cmd == "peers":
                            peer.list_peers()
                        elif cmd.startswith("push"):
                            file_path = cmd[5:].strip()
                            if file_path:
                                if peer.push_file(file_path):
                                    ui_ok("File pushed successfully")
                            else:
                                ui_warn("Usage: push <file_path>")
                        elif cmd.startswith("get"):
                            parts = cmd[4:].strip().split()
                            if len(parts) >= 1:
                                file_id = parts[0]
                                dest = parts[1] if len(parts) > 1 else None
                                peer.get_file(file_id, dest)
                            else:
                                ui_warn("Usage: get <file_id> [destination]")
                        elif cmd.startswith("delete"):
                            file_id = cmd[7:].strip()
                            if file_id:
                                peer.delete_file(file_id)
                            else:
                                ui_warn("Usage: delete <file_id>")
                        elif cmd == "help":
                            print_help()
                        elif cmd == "exit":
                            break
                        else:
                            ui_warn("Unknown command. Type 'help' for available commands")
                    except KeyboardInterrupt:
                        ui_warn("Use 'exit' to shutdown properly")
                    except EOFError:
                        ui_warn("EOF on stdin; CLI disabled")
                        break
                    except Exception as e:
                        ui_err(f"Command error: {e}")
            # Ensure peer is stopped on exit
            peer.stop()
            print("Peer shutdown complete")

        except ValueError as e:
            print(f"Error: Invalid argument - {e}")
            return 1
        except Exception as e:
            print(f"Initialization error: {e}")
            return 1

    except Exception as e:
        print(f"Unexpected error: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())

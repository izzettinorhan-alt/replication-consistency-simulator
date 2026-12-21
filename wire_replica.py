"""Loopback-only single-authority replica laboratory; not a production protocol."""
import argparse
import json
import os
import socket
import socketserver
import sqlite3
from contextlib import contextmanager
from pathlib import Path

MAX_FRAME = 8192

def strict_object(pairs):
    """Reject ambiguous duplicate field names, even with identical values."""
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate JSON field")
        obj[key] = value
    return obj


@contextmanager
def database(path):
    conn = sqlite3.connect(path, timeout=2)
    try:
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.execute("PRAGMA synchronous=EXTRA")
        conn.execute("CREATE TABLE IF NOT EXISTS log (position INTEGER PRIMARY KEY, "
                     "request_id TEXT UNIQUE NOT NULL, value TEXT NOT NULL)")
        conn.commit()
        yield conn
    finally:
        conn.close()

def apply(path, message, crash=None):
    if (not isinstance(message, dict) or set(message) != {"position", "request_id", "value"}
            or type(message["position"]) is not int or not 1 <= message["position"] <= 2**63-1
            or not isinstance(message["request_id"], str) or not message["request_id"]
            or not isinstance(message["value"], str)):
        return {"status": "invalid"}
    pos, rid, value = (message[k] for k in ("position", "request_id", "value"))
    # JSON escapes can decode to isolated surrogate code points, which SQLite
    # cannot encode as UTF-8. Reject these before opening a transaction.
    try:
        rid.encode("utf-8")
        value.encode("utf-8")
    except UnicodeEncodeError:
        return {"status": "invalid"}
    with database(path) as conn:
        conn.execute("BEGIN IMMEDIATE")
        prior = conn.execute("SELECT position, request_id, value FROM log WHERE request_id=? OR position=?",
                             (rid, pos)).fetchall()
        if prior:
            return {"status": "duplicate" if prior == [(pos, rid, value)] else "conflict"}
        last = conn.execute("SELECT COALESCE(MAX(position), 0) FROM log").fetchone()[0]
        if pos != last + 1:
            return {"status": "gap", "expected": last + 1}
        conn.execute("INSERT INTO log VALUES (?, ?, ?)", (pos, rid, value))
        if crash == "before":
            os._exit(71)
        conn.commit()
        if crash == "after":
            os._exit(72)
        return {"status": "applied", "position": pos}

def snapshot(path):
    with database(path) as conn:
        return conn.execute("SELECT position, request_id, value FROM log ORDER BY position").fetchall()

class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.request.settimeout(2)
        try:
            frame = self.rfile.readline(MAX_FRAME + 1)
            if not frame or len(frame) > MAX_FRAME or not frame.endswith(b"\n"):
                return
            message = json.loads(frame, object_pairs_hook=strict_object)
        except (ValueError, UnicodeError, OSError, RecursionError):
            return
        answer = apply(self.server.path, message, self.server.crash)
        try:
            self.wfile.write(json.dumps(answer).encode() + b"\n")
        except OSError:
            pass

def serve(path, crash=None):
    # Initialize before advertising readiness.
    snapshot(path)
    with socketserver.TCPServer(("127.0.0.1", 0), Handler) as server:
        server.path = path
        server.crash = crash
        print(server.server_address[1], flush=True)
        server.serve_forever()

def send(port, message):
    frame = json.dumps(message, ensure_ascii=True).encode() + b"\n"
    if len(frame) > MAX_FRAME:
        raise ValueError("frame too large")
    with socket.create_connection(("127.0.0.1", port), timeout=2) as sock:
        sock.sendall(frame)
        with sock.makefile("rb") as reader:
            line = reader.readline(MAX_FRAME + 1)
            if not line:
                return None  # No reply: outcome is unknown, not necessarily aborted.
            return json.loads(line)

def replay_prefix(authoritative, observed, port):
    """Offline audit of a trusted contiguous prefix, followed by TCP replay.

    Caller supplies frozen source and recipient snapshots; no concurrent writer
    or leadership change is allowed. A lost response stops progress and retry
    is safe with an updated observation. No automatic truncation.
    """
    source, target = list(authoritative), list(observed)
    for records in (source, target):
        if any(len(row) != 3 or row[0] != i
               for i, row in enumerate(records, 1)):
            raise ValueError("noncontiguous prefix")
        if len({row[1] for row in records}) != len(records):
            raise ValueError("nonunique request identity")
    if target != source[:len(target)]:
        raise ValueError("divergent prefix")
    confirmed = len(target)
    for pos, rid, value in source[confirmed:]:
        answer = send(port, entry(pos, value, rid))
        if answer is None or answer.get("status") not in {"applied", "duplicate"}:
            return confirmed
        confirmed = pos
    return confirmed

def entry(position, value, request_id=None):
    return {"position": position, "request_id": request_id or f"request-{position}", "value": value}

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("--crash", choices=["before", "after"])
    args = parser.parse_args()
    serve(args.database, args.crash)

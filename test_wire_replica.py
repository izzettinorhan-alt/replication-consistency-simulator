import json
import select
import socket
import subprocess
import sys
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from wire_replica import entry, send, snapshot

@contextmanager
def replica(path, crash=None):
    cmd = [sys.executable, str(Path(__file__).with_name("wire_replica.py")), str(path)]
    if crash:
        cmd += ["--crash", crash]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as proc:
        try:
            if not select.select([proc.stdout], [], [], 5)[0]:
                raise RuntimeError("server readiness timeout")
            port = int(proc.stdout.readline())
            yield proc, port
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=5)

class WireTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "replica.db"

    def test_actual_tcp_duplicate(self):
        with replica(self.path) as (_, port):
            self.assertEqual(send(port, entry(1, "draft"))["status"], "applied")
            self.assertEqual(send(port, entry(1, "draft"))["status"], "duplicate")
        self.assertEqual(snapshot(self.path), [(1, "request-1", "draft")])

    def test_gap_then_replay(self):
        with replica(self.path) as (_, port):
            self.assertEqual(send(port, entry(2, "published")), {"status":"gap","expected":1})
            self.assertEqual(send(port, entry(1, "draft"))["status"], "applied")
            self.assertEqual(send(port, entry(2, "published"))["status"], "applied")
        self.assertEqual(len(snapshot(self.path)), 2)

    def test_position_collision(self):
        with replica(self.path) as (_, port):
            send(port, entry(1, "draft"))
            self.assertEqual(send(port, entry(1, "forged", "other"))["status"], "conflict")

    def test_request_collision(self):
        with replica(self.path) as (_, port):
            send(port, entry(1, "draft"))
            self.assertEqual(send(port, entry(2, "published", "request-1"))["status"], "conflict")

    def test_payload_collision(self):
        with replica(self.path) as (_, port):
            send(port, entry(1, "draft"))
            self.assertEqual(send(port, entry(1, "published"))["status"], "conflict")

    def test_exit_before_commit(self):
        with replica(self.path, "before") as (proc, port):
            self.assertIsNone(send(port, entry(1, "published")))
            self.assertEqual(proc.wait(timeout=5), 71)
        self.assertEqual(snapshot(self.path), [])
        with replica(self.path) as (_, port):
            self.assertEqual(send(port, entry(1, "published"))["status"], "applied")

    def test_exit_after_commit(self):
        with replica(self.path, "after") as (proc, port):
            self.assertIsNone(send(port, entry(1, "published")))
            self.assertEqual(proc.wait(timeout=5), 72)
        self.assertEqual(snapshot(self.path), [(1, "request-1", "published")])
        with replica(self.path) as (_, port):
            self.assertEqual(send(port, entry(1, "published"))["status"], "duplicate")
        self.assertEqual(len(snapshot(self.path)), 1)

    def test_two_independent_replica_processes(self):
        other = self.path.with_name("other.db")
        with replica(self.path) as (_, a), replica(other) as (_, b):
            send(a, entry(1, "draft"))
            send(a, entry(2, "published"))
            self.assertEqual(send(b, entry(2, "published"))["status"], "gap")
            self.assertNotEqual(snapshot(self.path), snapshot(other))
            for pos, rid, value in snapshot(self.path):
                self.assertEqual(send(b, entry(pos, value, rid))["status"], "applied")
            self.assertEqual(snapshot(self.path), snapshot(other))

    def test_invalid_position(self):
        with replica(self.path) as (_, port):
            self.assertEqual(send(port, entry(True, "draft"))["status"], "invalid")
            self.assertEqual(send(port, entry(0, "draft"))["status"], "invalid")

    def test_partial_frame_not_applied(self):
        with replica(self.path) as (_, port):
            with socket.create_connection(("127.0.0.1", port), timeout=2) as sock:
                sock.sendall(json.dumps(entry(1, "draft")).encode())
                sock.shutdown(socket.SHUT_WR)
                self.assertEqual(sock.recv(1), b"")
        self.assertEqual(snapshot(self.path), [])

    def test_unicode_round_trip(self):
        with replica(self.path) as (_, port):
            self.assertEqual(send(port, entry(1, "İzzettin — α"))["status"], "applied")
        self.assertEqual(snapshot(self.path)[0][2], "İzzettin — α")

if __name__ == "__main__":
    unittest.main()

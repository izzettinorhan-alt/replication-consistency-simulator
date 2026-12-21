import socket
import tempfile
import unittest
from pathlib import Path
from wire_replica import entry, send, snapshot, replay_prefix
from test_wire_replica import replica

class PrefixTests(unittest.TestCase):
    def setUp(self):
        td=tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.path=Path(td.name)/"recipient.db"
        self.source=[(1,"r1","draft"),(2,"r2","review"),(3,"r3","published")]

    def test_verified_prefix_replay(self):
        with replica(self.path) as (_,port):
            send(port,entry(1,"draft","r1"))
            self.assertEqual(replay_prefix(self.source,snapshot(self.path),port),3)
            self.assertEqual(snapshot(self.path),self.source)
            self.assertEqual(replay_prefix(self.source,snapshot(self.path),port),3)

    def test_divergence_refuses_without_mutation(self):
        with replica(self.path) as (_,port):
            send(port,entry(1,"different","r1"))
            old=snapshot(self.path)
            with self.assertRaisesRegex(ValueError,"divergent"):
                replay_prefix(self.source,old,port)
            self.assertEqual(snapshot(self.path),old)

    def test_longer_unauthorized_recipient_refused(self):
        with replica(self.path) as (_,port):
            for pos,rid,value in self.source:send(port,entry(pos,value,rid))
            send(port,entry(4,"unauthorized","r4"))
            old=snapshot(self.path)
            with self.assertRaisesRegex(ValueError,"divergent"):
                replay_prefix(self.source,old,port)
            self.assertEqual(snapshot(self.path),old)

    def test_gap_source_rejected(self):
        with self.assertRaisesRegex(ValueError,"noncontiguous"):
            replay_prefix(self.source[1:],[],0)

    def test_identity_collision_source_rejected(self):
        with self.assertRaisesRegex(ValueError,"nonunique"):
            replay_prefix([(1,"x","a"),(2,"x","b")],[],0)

    def test_ambiguous_ack_retry(self):
        with replica(self.path,"after") as (proc,port):
            self.assertEqual(replay_prefix(self.source,[],port),0)
            self.assertEqual(proc.wait(timeout=5),72)
        self.assertEqual(snapshot(self.path),self.source[:1])
        with replica(self.path) as (_,port):
            self.assertEqual(replay_prefix(self.source,[],port),3)
        self.assertEqual(snapshot(self.path),self.source)

    def test_duplicate_json_keys_rejected(self):
        with replica(self.path) as (_,port):
            with socket.create_connection(("127.0.0.1",port),timeout=2) as sock:
                sock.sendall(b'{"position":1,"position":2,"request_id":"r1","value":"draft"}\n')
                self.assertEqual(sock.recv(1),b"")
            self.assertEqual(snapshot(self.path),[])
            self.assertEqual(send(port,entry(1,"draft"))["status"],"applied")

    def test_invalid_unicode_rejected(self):
        with replica(self.path) as (_,port):
            self.assertEqual(send(port,entry(1,"\ud800"))["status"],"invalid")
            self.assertEqual(snapshot(self.path),[])
            self.assertEqual(send(port,entry(1,"valid"))["status"],"applied")

if __name__=="__main__":
    unittest.main()

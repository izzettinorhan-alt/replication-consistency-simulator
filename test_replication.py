import unittest
from replication import ReplicaLab, Operation, linearization, quorum_intersections, demo

class ReplicationTests(unittest.TestCase):
    def test_stale_then_fresh(self):
        lab = ReplicaLab()
        lab.write("published")
        self.assertEqual(lab.read(1).value, "draft")
        self.assertEqual(lab.lag(1), 1)
        lab.deliver()
        self.assertEqual(lab.read(1, 1).value, "published")

    def test_out_of_order(self):
        lab = ReplicaLab(2)
        lab.write("a")
        lab.write("b")
        lab.deliver(1)
        lab.deliver(0)
        self.assertEqual(lab.read(1).value, "b")
        self.assertEqual(lab.lag(1), 0)

    def test_session_guard(self):
        lab = ReplicaLab()
        lab.write("a")
        with self.assertRaises(LookupError):
            lab.read(1, 1)

    def test_offline_delivery_retained(self):
        lab = ReplicaLab(2)
        lab.write("a")
        lab.online.remove(1)
        with self.assertRaises(ConnectionError):
            lab.deliver()
        self.assertEqual(len(lab.pending), 1)
        lab.online.add(1)
        lab.deliver()
        self.assertEqual(lab.read(1).value, "a")

    def test_leader_offline(self):
        lab = ReplicaLab()
        lab.online.remove(0)
        with self.assertRaises(ConnectionError):
            lab.write("a")
        self.assertEqual(lab.sequence, 0)

    def test_all_small_quorums(self):
        for n in range(1, 7):
            for r in range(1, n+1):
                for w in range(1, n+1):
                    with self.subTest(n=n,r=r,w=w):
                        self.assertEqual(quorum_intersections(n,r,w), max(0,r+w-n))

    def test_invalid_quorum(self):
        with self.assertRaises(ValueError):
            quorum_intersections(3, 0, 2)

    def test_stale_history(self):
        self.assertIsNone(linearization([
            Operation("w", 1, 2, "write", "a"),
            Operation("r", 3, 4, "read", "draft")]))

    def test_overlapping_history(self):
        self.assertEqual(linearization([
            Operation("w", 1, 4, "write", "a"),
            Operation("r", 2, 3, "read", "draft")]), ("r","w"))

    def test_fresh_history(self):
        self.assertEqual(linearization([
            Operation("w", 1, 2, "write", "a"),
            Operation("r", 3, 4, "read", "a")]), ("w","r"))

    def test_new_old_inversion(self):
        self.assertIsNone(linearization([
            Operation("w", 1, 6, "write", "a"),
            Operation("r1", 2, 3, "read", "a"),
            Operation("r2", 4, 5, "read", "draft")]))

    def test_empty(self):
        self.assertEqual(linearization([]), ())

    def test_invalid_times(self):
        with self.assertRaises(ValueError):
            linearization([Operation("w", 2, 1, "write", "a")])

    def test_duplicate_event(self):
        with self.assertRaises(ValueError):
            linearization([Operation("w",1,3,"write","a"),Operation("r",3,4,"read","a")])

    def test_demo(self):
        self.assertEqual(demo()["fresh"], "published")

if __name__ == "__main__":
    unittest.main()

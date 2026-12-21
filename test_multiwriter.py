import unittest
from itertools import product
from multiwriter import MultiWriter, Revision, Session, merge, compare, join
from causal import Event, CausalReplica, ClientOp, sequential_witness, freshness_allowed


class MultiWriterTests(unittest.TestCase):
    def test_compare(self):
        self.assertEqual(compare((1,0),(0,1)), "concurrent")
        self.assertEqual(compare((1,1),(0,1)), "after")
        self.assertEqual(compare((0,1),(1,1)), "before")
        self.assertEqual(compare((0,1),(0,1)), "equal")

    def test_invalid_clock(self):
        with self.assertRaises(ValueError):
            join((1,), (1,2))
        with self.assertRaises(ValueError):
            compare((-1,), (-1,))

    def test_siblings(self):
        lab = MultiWriter()
        lab.write(0,"red",[0])
        lab.write(1,"blue",[1])
        lab.repair(0,1)
        self.assertEqual({v.value for v in lab.nodes[0]}, {"red","blue"})

    def test_resolution(self):
        lab = MultiWriter()
        lab.write(0,"red",[0])
        lab.write(1,"blue",[1])
        lab.repair(0,1)
        v = lab.write(0,"merged",[0,1],2)
        self.assertEqual(v.clock,(2,1,0))
        self.assertEqual(lab.nodes[1],frozenset({v}))

    def test_merge_algebra(self):
        revisions = [Revision(c,str(c)) for c in product(range(3),repeat=2)]
        for a,b,c in product(revisions,repeat=3):
            x,y,z = [{v} for v in (a,b,c)]
            self.assertEqual(merge(x,y),merge(y,x))
            self.assertEqual(merge(x,x),merge(x))
            self.assertEqual(merge(merge(x,y),z),merge(x,merge(y,z)))

    def test_identity_collision(self):
        with self.assertRaises(ValueError):
            merge([Revision((1,), "a")],[Revision((1,), "b")])

    def test_quorum_read(self):
        lab = MultiWriter()
        lab.write(0,"published",[0,1],2)
        self.assertEqual({v.value for v in lab.read(2,[1,2],2)},{"published"})

    def test_duplicate_rejected(self):
        lab = MultiWriter()
        with self.assertRaises(ValueError):
            lab.write(0,"a",[0,0],2)

    def test_timeout_partial(self):
        lab = MultiWriter()
        lab.links.remove((1,0))
        with self.assertRaises(TimeoutError):
            lab.write(0,"a",[0,1],2)
        self.assertEqual({v.value for v in lab.nodes[1]},{"a"})

    def test_read_repair(self):
        lab = MultiWriter()
        v = lab.write(0,"a",[0])
        lab.read(0,[0,1],2,repair=True)
        self.assertIn(v,lab.nodes[1])

    def test_hint_retention(self):
        lab = MultiWriter()
        lab.online.remove(1)
        v = lab.write(0,"a",[0,1],1,hints=True)
        with self.assertRaises(ConnectionError):
            lab.handoff(0,1)
        self.assertIn((0,1),lab.hints)
        lab.online.add(1)
        lab.handoff(0,1)
        self.assertIn(v,lab.nodes[1])
        self.assertNotIn((0,1),lab.hints)

    def test_hints_not_quorum(self):
        lab = MultiWriter()
        lab.online.remove(1)
        with self.assertRaises(TimeoutError):
            lab.write(0,"a",[0,1],2,hints=True)

    def test_failed_repair(self):
        lab = MultiWriter()
        lab.links.remove((0,1))
        with self.assertRaises(ConnectionError):
            lab.repair(0,1)

    def test_session_read(self):
        lab = MultiWriter()
        s = Session(lab)
        s.write(0,"a",[0])
        with self.assertRaises(LookupError):
            s.read(1,[1])
        lab.repair(0,1)
        self.assertEqual({v.value for v in s.read(1,[1])},{"a"})

    def test_session_write(self):
        lab = MultiWriter()
        s = Session(lab)
        s.write(0,"a",[0])
        with self.assertRaises(LookupError):
            s.write(1,"b",[1])
        lab.repair(0,1)
        self.assertEqual(s.write(1,"b",[1]).clock,(1,1,0))

    def test_convergence_all_delivery_orders(self):
        from itertools import permutations
        for order in permutations([(0,1),(1,2),(0,2)]):
            lab = MultiWriter()
            for i in range(3):
                lab.write(i,str(i),[i])
            for a,b in order:
                lab.repair(a,b)
            self.assertEqual(lab.nodes[0],lab.nodes[1])
            self.assertEqual(lab.nodes[1],lab.nodes[2])

    def test_coordinator_target_required(self):
        lab = MultiWriter()
        with self.assertRaises(ValueError):
            lab.write(0,"a",[1])

class ModelTests(unittest.TestCase):
    def test_dependency_buffer(self):
        a = Event("a","document","published",frozenset())
        b = Event("b","comment","ready",frozenset({"a"}))
        lab = CausalReplica()
        self.assertFalse(lab.receive(b))
        self.assertTrue(lab.receive(a))
        self.assertEqual(set(lab.visible),{"a","b"})

    def test_transitive_chain(self):
        lab = CausalReplica()
        lab.receive(Event("c","c","c",frozenset({"b"})))
        lab.receive(Event("b","b","b",frozenset({"a"})))
        lab.receive(Event("a","a","a",frozenset()))
        self.assertEqual(len(lab.visible),3)
        self.assertFalse(lab.pending)

    def test_duplicate_event(self):
        lab = CausalReplica()
        e = Event("a","a","a",frozenset())
        lab.receive(e)
        lab.receive(e)
        self.assertEqual(len(lab.visible),1)
        with self.assertRaises(ValueError):
            lab.receive(Event("a","a","b",frozenset()))

    def test_sequential_not_realtime(self):
        self.assertEqual(sequential_witness([
            ClientOp("w","A","write","a"),
            ClientOp("r","B","read","draft")]),("r","w"))

    def test_sequential_same_client(self):
        self.assertIsNone(sequential_witness([
            ClientOp("w","A","write","a"),
            ClientOp("r","A","read","draft")]))

    def test_freshness(self):
        self.assertTrue(freshness_allowed(8,10,2))
        self.assertFalse(freshness_allowed(7,10,2))
        with self.assertRaises(ValueError):
            freshness_allowed(11,10,2)

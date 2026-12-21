import unittest
from multiwriter import MultiWriter, Revision, merge
from recovery import snapshot, load_snapshot, backlog_trace, project


class RecoveryTests(unittest.TestCase):
    def test_snapshot_roundtrip(self):
        lab = MultiWriter()
        lab.write(0,"published",[0])
        lab.write(1,"review",[1])
        lab.repair(0,1)
        payload,digest=snapshot(lab.nodes[0],3)
        self.assertEqual(load_snapshot(payload,digest,3),lab.nodes[0])

    def test_snapshot_order_independent(self):
        a,b = Revision((1,0),"a"),Revision((0,1),"b")
        self.assertEqual(snapshot([a,b],2),snapshot([b,a],2))

    def test_snapshot_tamper(self):
        p,d=snapshot([Revision((1,),"a")],1)
        with self.assertRaises(ValueError):
            load_snapshot(p+b" ",d,1)

    def test_snapshot_dimension(self):
        p,d=snapshot([Revision((1,),"a")],1)
        with self.assertRaises(ValueError):
            load_snapshot(p,d,2)

    def test_snapshot_does_not_erase_concurrent(self):
        a=Revision((1,0),"a")
        b=Revision((0,1),"b")
        p,d=snapshot([a],2)
        self.assertEqual(merge([b],load_snapshot(p,d,2)),{a,b})

    def test_empty_snapshot(self):
        with self.assertRaises(ValueError):
            snapshot([],2)

    def test_backlog_drain(self):
        trace=backlog_trace(500,[100]*20,[125]*20)
        self.assertEqual(trace[-1].backlog,0)
        self.assertEqual(trace[-2].backlog,25)

    def test_backlog_partition(self):
        trace=backlog_trace(0,[5,5,5],[0,0,20])
        self.assertEqual([s.backlog for s in trace],[5,10,0])

    def test_queue_conservation(self):
        t=backlog_trace(3,[0,10,1],[5,2,20])
        self.assertEqual(3+sum(s.arrivals for s in t),
                         sum(s.completed for s in t)+t[-1].backlog)

    def test_invalid_workload(self):
        with self.assertRaises(ValueError):
            backlog_trace(0,[5],[1,2])

    def test_project(self):
        result=project()
        self.assertTrue(result["stale_session_refused"])
        self.assertEqual(result["siblings_before_resolution"],2)
        self.assertTrue(result["replicas_agree"])
        self.assertTrue(result["dependency_blocked"])
        self.assertTrue(result["comment_visible"])
        self.assertEqual(result["final_values"],["approved"])

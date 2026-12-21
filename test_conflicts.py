import unittest
from itertools import product
from conflicts import TimedRevision, lww, three_way, GCounter, ORSet


class ConflictTests(unittest.TestCase):
    def test_lww_skew_counterexample(self):
        self.assertEqual(lww(TimedRevision(200,"A","earlier"),
                             TimedRevision(150,"B","later")).value, "earlier")

    def test_tie_order_independent(self):
        a,b = TimedRevision(1,"A","x"),TimedRevision(1,"B","y")
        self.assertEqual(lww(a,b),lww(b,a))
        self.assertEqual(lww(a,b),b)

    def test_collision(self):
        with self.assertRaises(ValueError):
            lww(TimedRevision(1,"A","x"),TimedRevision(1,"A","y"))

    def test_three_way_disjoint(self):
        self.assertEqual(three_way({"x":0,"y":0},{"x":1,"y":0},{"x":0,"y":2}),
                         ({"x":1,"y":2},{}))

    def test_three_way_conflict(self):
        self.assertEqual(three_way({"x":0},{"x":1},{"x":2}),({},{"x":(1,2)}))

    def test_three_way_same(self):
        self.assertEqual(three_way({"x":0},{"x":1},{"x":1}),({"x":1},{}))

    def test_schema(self):
        with self.assertRaises(ValueError):
            three_way({"x":0},{"x":1},{})

    def test_counter(self):
        base = GCounter((0,0))
        a,b = base.increment(0,3),base.increment(1,2)
        self.assertEqual(a.merge(b).value,5)
        self.assertEqual(a.merge(b).merge(a).value,5)

    def test_counter_algebra(self):
        counters = [GCounter(x) for x in product(range(3),repeat=2)]
        for a,b,c in product(counters,repeat=3):
            self.assertEqual(a.merge(b),b.merge(a))
            self.assertEqual(a.merge(a),a)
            self.assertEqual(a.merge(b).merge(c),a.merge(b.merge(c)))

    def test_bad_counter(self):
        with self.assertRaises(ValueError):
            GCounter((0,0)).increment(1,-1)

    def test_observed_remove(self):
        a = ORSet().add("tag","A:1")
        self.assertFalse(a.remove("tag").merge(a).values)

    def test_concurrent_add_wins(self):
        a = ORSet().add("tag","A:1")
        b = a.add("tag","B:1")
        self.assertEqual(a.remove("tag").merge(b).values,{"tag"})

    def test_readd_new_tag(self):
        a = ORSet().add("tag","A:1").remove("tag")
        self.assertEqual(a.add("tag","A:2").values,{"tag"})
        with self.assertRaises(ValueError):
            a.add("tag","A:1")

    def test_tag_collision(self):
        with self.assertRaises(ValueError):
            ORSet().add("a","A:1").merge(ORSet().add("b","A:1"))

    def test_tombstone_loss_counterexample(self):
        stale = ORSet().add("tag","A:1")
        deleted = stale.remove("tag")
        self.assertFalse(deleted.merge(stale).values)
        self.assertEqual(ORSet().merge(stale).values,{"tag"})

    def test_set_algebra(self):
        a=ORSet().add("x","A:1")
        b=ORSet().add("x","B:1")
        states=[ORSet(),a,b,a.remove("x"),a.merge(b)]
        for x,y,z in product(states,repeat=3):
            self.assertEqual(x.merge(y),y.merge(x))
            self.assertEqual(x.merge(x),x)
            self.assertEqual(x.merge(y).merge(z),x.merge(y.merge(z)))

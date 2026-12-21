import unittest
from leader_log import LeaderLog, experiment


class LeaderLogTests(unittest.TestCase):
    def committed(self):
        lab = LeaderLog()
        ix = lab.append("published", 1)
        lab.persist(0, ix)
        lab.transfer(1, ix, 1)
        lab.persist(1, ix)
        lab.commit(ix, 1)
        return lab

    def test_receive_not_durable(self):
        lab = LeaderLog()
        lab.append("published", 1)
        lab.persist(0, 1)
        lab.transfer(1, 1, 1)
        with self.assertRaises(ConnectionError):
            lab.commit(1, 1)

    def test_crash_discards_volatile(self):
        lab = LeaderLog()
        lab.append("one", 1)
        lab.persist(0, 1)
        lab.append("two", 1)
        lab.crash(0)
        lab.restart(0)
        self.assertEqual(len(lab.nodes[0].log), 1)

    def test_commit_not_visible(self):
        lab = self.committed()
        self.assertEqual(lab.read(1), "draft")
        lab.apply(1, 1)
        self.assertEqual(lab.read(1), "published")

    def test_no_uncommitted_apply(self):
        lab = LeaderLog()
        lab.append("one", 1)
        lab.persist(0, 1)
        with self.assertRaises(ValueError):
            lab.apply(0, 1)

    def test_no_undurable_apply(self):
        lab = self.committed()
        lab.transfer(2, 1, 1)
        with self.assertRaises(ValueError):
            lab.apply(2, 1)

    def test_partition_blocks_transfer(self):
        lab = LeaderLog()
        lab.append("one", 1)
        lab.links.remove((0, 1))
        with self.assertRaises(ConnectionError):
            lab.transfer(1, 1, 1)

    def test_reverse_link_blocks_commit(self):
        lab = LeaderLog()
        lab.append("one", 1)
        lab.persist(0, 1)
        lab.transfer(1, 1, 1)
        lab.persist(1, 1)
        lab.links.remove((1, 0))
        with self.assertRaises(ConnectionError):
            lab.commit(1, 1)

    def test_stale_epoch(self):
        lab = self.committed()
        lab.promote(1)
        with self.assertRaises(PermissionError):
            lab.append("old", 1)

    def test_reject_stale_candidate(self):
        lab = self.committed()
        with self.assertRaises(ValueError):
            lab.promote(2)

    def test_reconcile_uncommitted_suffix(self):
        lab = self.committed()
        lab.append("old branch", 1)
        lab.persist(0, 2)
        ep = lab.promote(1)
        lab.append("new branch", ep)
        with self.assertRaises(ValueError):
            lab.transfer(0, 2, ep)
        self.assertEqual(lab.reconcile(0, ep), 1)
        self.assertEqual(lab.nodes[0].durable, 1)
        lab.transfer(0, 2, ep)
        self.assertEqual(lab.nodes[0].log[1].value, "new branch")

    def test_lag(self):
        lab = self.committed()
        self.assertEqual(lab.lag(1)["commit_to_apply"], 1)
        lab.apply(1, 1)
        self.assertEqual(lab.lag(1)["commit_to_apply"], 0)

    def test_restart_needs_replay(self):
        lab = self.committed()
        lab.apply(1, 1)
        lab.crash(1)
        lab.restart(1)
        self.assertEqual(lab.read(1), "draft")
        lab.apply(1, 1)
        self.assertEqual(lab.read(1), "published")

    def test_experiment(self):
        trace = experiment()
        self.assertEqual(trace["after_apply"], "published")
        self.assertEqual(trace["old_leader_log_size"], 1)

    def test_offline_node_cannot_persist(self):
        lab = LeaderLog()
        lab.crash(1)
        with self.assertRaises(ConnectionError):
            lab.persist(1, 0)

    def test_commit_never_moves_back(self):
        lab = self.committed()
        with self.assertRaises(ValueError):
            lab.commit(0, 1)

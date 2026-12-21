import unittest
from atomic_register import QuorumRegister, inversion, protected_read, quorum_schedule_check
from local_persistence import crash_trial
from independent_checks import compare_histories, random_repairs


class AtomicRegisterTests(unittest.TestCase):
    def test_query_inversion(self):
        self.assertEqual(inversion(),("published","draft"))

    def test_writeback(self):
        self.assertEqual(protected_read(),("published","published"))

    def test_all_quorum_schedules(self):
        self.assertEqual(quorum_schedule_check(), {"tested":1027,"passed":1027})

    def test_writeback_refuses_minority(self):
        lab=QuorumRegister()
        lab.online.remove(2)
        with self.assertRaises(TimeoutError):
            lab.read([0,1],[2])

    def test_stale_message(self):
        lab=QuorumRegister()
        a=lab.write("a",[0,1])
        b=lab.write("b",[0,1])
        lab.deliver(a,[0,1,2])
        self.assertEqual(lab.query([0,2]),b)

    def test_distinct_participants(self):
        with self.assertRaises(ValueError):
            QuorumRegister().query([0,0])

    def test_failed_write_partial(self):
        lab=QuorumRegister()
        with self.assertRaises(TimeoutError):
            lab.write("a",[0])
        self.assertEqual(lab.query([0,1]).value,"a")

class EvidenceTests(unittest.TestCase):
    def test_process_before_replace(self):
        self.assertEqual(crash_trial("before_replace"),
                         {"stage":"before_replace","child_exit":71,"observed":"old"})

    def test_process_after_replace(self):
        self.assertEqual(crash_trial("after_replace"),
                         {"stage":"after_replace","child_exit":72,"observed":"new"})

    def test_normal_replace(self):
        self.assertEqual(crash_trial("normal"),
                         {"stage":"normal","child_exit":0,"observed":"new"})

    def test_independent_oracle(self):
        r=compare_histories()
        self.assertEqual(r["cases"],r["matches"])
        self.assertGreater(r["legal"],0)
        self.assertGreater(r["illegal"],0)

    def test_random_repair(self):
        r=random_repairs()
        self.assertEqual(r["cases"],r["converged_after_full_exchange"])

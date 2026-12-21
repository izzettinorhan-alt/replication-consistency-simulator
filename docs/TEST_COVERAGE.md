# Test coverage

The automated unittest suite includes deterministic in-memory failure schedules
and actual Linux process/TCP/SQLite tests. Consult the named test modules:

- test_replication.py, test_leader_log.py: delayed delivery, stale reads, directed
  partitions, no quorum, modeled crash/restart, authorized promotion, fencing.
- test_multiwriter.py, test_conflicts.py: withheld delivery, duplicate delivery,
  hinted repair, version conflicts, eventual agreement and sessions.
- test_advanced.py: bounded-history oracle, quorum sets, seeded repair, local
  file process-exit cases and majority write-back.
- test_recovery.py: backlog and snapshot integrity, capstone.
- test_wire_replica.py, test_prefix_replay.py: actual loopback connections,
  missing frames, gap/identity validation, child exit before and after commit,
  lost acknowledgment, safe replay and divergent-prefix rejection.

Delay, loss and network partition in deterministic models are logical delivery
schedules, not measured WAN packet loss or physical network disconnection.
Local TCP/SQLite and file tests are not production cluster benchmarks.
Reproduce using `python3 -m unittest discover -v`.

# Model boundaries and engineering contracts

- replication.py: asynchronous fixed-leader register and exact, bounded history search.
- leader_log.py: modeled receipt, persistence, commit, apply, directed partitions and externally authorized fencing. No consensus election.
- atomic_register.py: fixed-membership single-writer majority query/write-back.
- multiwriter.py: concurrent version vectors, hinted delivery, repair and session context.
- causal.py: explicit dependency gating and sequential witnesses.
- conflicts.py: deterministic conflict policies, grow-only counter and observed-remove set.
- recovery.py: snapshot digest, queue evolution and capstone.
- local_persistence.py: Linux local child exit and atomic-file replacement.
- wire_replica.py: actual loopback TCP with SQLite, one static authority, contiguous prefix, idempotent exact record identity, and guarded replay.

The simulator does not implement production Raft/Paxos, membership changes,
authentication, WAN transport, power-loss recovery or performance certification.
The replay helper assumes frozen trusted snapshots and no concurrent authority
change. A timeout cannot establish abort. The receiver must not be exposed to
untrusted networks. Finite history checks do not prove unrestricted correctness.

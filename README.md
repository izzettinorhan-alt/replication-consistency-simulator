# Replication and Consistency Simulator (OEL)
Copyright © 2026 İzzettin Orhan. Release version 1.0.0.
Python 3.12; standard library only. From this directory run:
```sh
python3 -m unittest discover -v
python3 replication.py
```
The example models a fixed leader and an asynchronously updated single register.
One acknowledgment is in-memory, not durable. Deliveries may be reordered manually.
That first model has no election, persistence, network transport, production clock, or consensus.
The bounded exact checker accepts successful, completed operations on one register,
with unique event positions and at most 20 operations. It returns a witness order
or None. A passing trace is not a proof for all histories. Pending/ambiguous
operations are outside this checker's scope. The exhaustive quorum function is
for small fixed membership sizes only.
Licensed under MIT. The license covers this educational software and its accompanying software documentation only. The book Replication and Consistency and its cover retain separate copyright.

The leader_log module adds modeled receipt, persistence, commit, apply,
directed reachability, and externally authorized promotion and reconciliation.
It is a centralized educational model, not a distributed election implementation.
Run `python -c "from leader_log import experiment; print(experiment())"`.

v0.3.0 adds multiwriter, causal, conflicts and recovery modules. These use
fixed actors, in-memory delivery and deterministic schedules. They do not
provide a production database, physical durability or general causal consistency.
Run the integration example with:
```sh
python3 -c 'from recovery import project; import json; print(json.dumps(project(), indent=2))'
```
Snapshot SHA-256 checks detect byte changes relative to a trusted expected
digest; they do not authenticate origin. The observed-remove set has no GC.

The earlier development series adds a single-writer majority read/write-back abstraction, a separate
permutation oracle, seeded repair exploration and a real Linux local-file
process-exit exercise. Run the test suite from this directory. The process-exit
exercise uses temporary local files and child os._exit; not power loss, real
distributed storage, or authenticated snapshot transport.

v0.5.0 adds an actual loopback TCP/SQLite single-authority replica ledger.
Run `python3 -m unittest test_wire_replica -v` on Linux. Two independent
child processes can use separate database files. The lab tests missing frames,
position gaps, immutable identity collisions, and crashes before/after commit.
The server is loopback-only, one request per connection, with bounded frames.
No authentication, remote deployment, production elections or power-loss proof.
Do not expose this teaching server on untrusted networks.

v0.6.0 adds guarded replay of a frozen, known authoritative prefix over TCP,
with explicit refusal of divergent or longer recipient histories and safe retry
after a lost acknowledgment. Malformed duplicate JSON fields and isolated
Unicode surrogates are rejected. Run `python3 -m unittest test_prefix_replay -v`
on Linux. No concurrent writer or leadership transition is supported by replay.

## Documentation

See [Installation](docs/INSTALL.md), [Technical scope](docs/TECHNICAL.md), and [Test coverage](docs/TEST_COVERAGE.md).

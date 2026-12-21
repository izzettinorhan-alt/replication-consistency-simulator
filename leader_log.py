"""Deterministic teaching model with a trusted centralized authority.

Simulated durability is retained Python state, not disk I/O. This is not Raft.
"""
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Entry:
    epoch: int
    value: str


@dataclass
class Node:
    log: list[Entry] = field(default_factory=list)
    durable: int = 0
    applied: int = 0
    online: bool = True


class LeaderLog:
    def __init__(self, n=3):
        if n < 1:
            raise ValueError("positive membership required")
        self.nodes = [Node() for _ in range(n)]
        self.leader = 0
        self.epoch = 1
        self.committed: list[Entry] = []
        self.links = {(i, j) for i in range(n) for j in range(n)}
        self.majority = n // 2 + 1

    def _node(self, i):
        if not 0 <= i < len(self.nodes):
            raise IndexError("invalid replica")
        return self.nodes[i]

    def _up(self, i):
        node = self._node(i)
        if not node.online:
            raise ConnectionError("replica offline")
        return node

    def _authority(self, epoch):
        if epoch != self.epoch:
            raise PermissionError("stale epoch")
        return self._up(self.leader)

    def append(self, value, epoch):
        leader = self._authority(epoch)
        leader.log.append(Entry(epoch, value))
        return len(leader.log)

    def persist(self, i, through):
        node = self._up(i)
        if not node.durable <= through <= len(node.log):
            raise ValueError("invalid durable prefix")
        node.durable = through

    def transfer(self, i, through, epoch):
        src = self._authority(epoch)
        dst = self._up(i)
        if (self.leader, i) not in self.links:
            raise ConnectionError("link unavailable")
        if not len(dst.log) <= through <= len(src.log):
            raise ValueError("invalid transfer bound")
        if dst.log != src.log[:len(dst.log)]:
            raise ValueError("divergent log: reconcile first")
        dst.log = src.log[:through]

    def commit(self, through, epoch):
        src = self._authority(epoch)
        if not len(self.committed) <= through <= src.durable:
            raise ValueError("invalid commit target")
        prefix = src.log[:through]
        if prefix[:len(self.committed)] != self.committed:
            raise ValueError("committed prefix mismatch")
        eligible = sum(
            node.online and (self.leader, i) in self.links
            and (i, self.leader) in self.links
            and node.durable >= through and node.log[:through] == prefix
            for i, node in enumerate(self.nodes)
        )
        if eligible < self.majority:
            raise ConnectionError("no reachable durable majority")
        self.committed = prefix.copy()

    def apply(self, i, through):
        node = self._up(i)
        if not node.applied <= through <= min(node.durable, len(self.committed)):
            raise ValueError("cannot apply beyond durable committed prefix")
        if node.log[:through] != self.committed[:through]:
            raise ValueError("prefix mismatch")
        node.applied = through

    def read(self, i):
        node = self._up(i)
        return node.log[node.applied - 1].value if node.applied else "draft"

    def lag(self, i):
        node = self._up(i)
        return {"commit_to_apply": len(self.committed) - node.applied,
                "local_unflushed": len(node.log) - node.durable}

    def crash(self, i):
        node = self._up(i)
        node.log = node.log[:node.durable]
        node.applied = 0
        node.online = False

    def restart(self, i):
        self._node(i).online = True

    def promote(self, i):
        """Trusted authority chooses a candidate; no election protocol."""
        node = self._up(i)
        cut = len(self.committed)
        if node.durable < cut or node.log[:cut] != self.committed:
            raise ValueError("candidate lacks durable committed prefix")
        node.log = node.log[:cut]
        node.durable = cut
        node.applied = min(node.applied, cut)
        self.leader = i
        self.epoch += 1
        return self.epoch

    def reconcile(self, i, epoch):
        src = self._authority(epoch)
        dst = self._up(i)
        if (self.leader, i) not in self.links:
            raise ConnectionError("link unavailable")
        k = 0
        while k < min(len(src.log), len(dst.log)) and src.log[k] == dst.log[k]:
            k += 1
        if k < dst.applied:
            raise ValueError("would discard applied entries")
        dst.log = dst.log[:k]
        dst.durable = min(dst.durable, k)
        return k


def experiment():
    lab = LeaderLog()
    ix = lab.append("published", 1)
    lab.persist(0, ix)
    lab.transfer(1, ix, 1)
    lab.persist(1, ix)
    lab.commit(ix, 1)
    before = lab.read(1)
    gap = lab.lag(1)
    lab.apply(1, ix)
    after = lab.read(1)
    lab.append("private draft", 1)
    lab.persist(0, 2)
    epoch = lab.promote(1)
    lab.reconcile(0, epoch)
    return {"before_apply": before, "lag_before": gap,
            "after_apply": after, "epoch": epoch,
            "old_leader_log_size": len(lab.nodes[0].log),
            "committed": len(lab.committed)}

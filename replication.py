"""Deterministic, in-memory teaching model; not a database or consensus protocol."""
from dataclasses import dataclass
from functools import lru_cache
from itertools import combinations
import json

@dataclass(frozen=True, order=True)
class Version:
    sequence: int
    value: str

class ReplicaLab:
    """Fixed leader, one register, manually scheduled deliveries, temporary reachability failures."""
    def __init__(self, n=3, initial="draft"):
        if n < 1:
            raise ValueError("n must be positive")
        self.nodes = [Version(0, initial) for _ in range(n)]
        self.online = set(range(n))
        self.pending = []
        self.trace = []
        self.sequence = 0

    def write(self, value):
        if 0 not in self.online:
            raise ConnectionError("fixed leader unavailable")
        self.sequence += 1
        v = Version(self.sequence, value)
        self.nodes[0] = v
        self.pending.extend((i, v) for i in range(1, len(self.nodes)))
        self.trace.append(("ack", 0, v.sequence, v.value))
        return v

    def deliver(self, index=0):
        i, v = self.pending[index]
        if i not in self.online:
            raise ConnectionError("replica unavailable")
        self.pending.pop(index)
        if v.sequence > self.nodes[i].sequence:
            self.nodes[i] = v
        self.trace.append(("deliver", i, v.sequence, v.value))
        return self.nodes[i]

    def read(self, node, minimum=0):
        if node not in self.online:
            raise ConnectionError("replica unavailable")
        v = self.nodes[node]
        if v.sequence < minimum:
            raise LookupError("minimum visible version not reached")
        self.trace.append(("read", node, v.sequence, v.value))
        return v

    def lag(self, node):
        return self.sequence - self.nodes[node].sequence

def quorum_intersections(n, r, w):
    if not (1 <= r <= n and 1 <= w <= n):
        raise ValueError("invalid quorum sizes")
    return min(len(set(a) & set(b))
               for a in combinations(range(n), r)
               for b in combinations(range(n), w))

@dataclass(frozen=True)
class Operation:
    name: str
    start: int
    end: int
    kind: str
    value: str

def linearization(ops, initial="draft"):
    """Exact bounded checker for COMPLETE successful single-register histories.
    Times are unique event positions, not synchronized wall-clock timestamps.
    Returns tuple of operation names (witness) or None (no legal ordering).
    """
    ops = tuple(ops)
    if len(ops) > 20:
        raise ValueError("bounded checker: at most 20 operations")
    if len({o.name for o in ops}) != len(ops):
        raise ValueError("operation IDs must be unique")
    times = [t for o in ops for t in (o.start, o.end)]
    if len(set(times)) != len(times):
        raise ValueError("event positions must be unique")
    if any(o.start >= o.end or o.kind not in ("read", "write") for o in ops):
        raise ValueError("invalid completed operation")
    pred = [sum(1 << j for j, p in enumerate(ops) if p.end < o.start)
            for o in ops]
    full = (1 << len(ops)) - 1

    @lru_cache(None)
    def search(done, value):
        if done == full:
            return ()
        for i, o in enumerate(ops):
            bit = 1 << i
            if done & bit or pred[i] & ~done:
                continue
            if o.kind == "read" and o.value != value:
                continue
            tail = search(done | bit, o.value if o.kind == "write" else value)
            if tail is not None:
                return (o.name,) + tail
        return None

    return search(0, initial)

def demo():
    lab = ReplicaLab()
    lab.write("published")
    stale = lab.read(1)
    history = [Operation("publish", 1, 2, "write", "published"),
               Operation("browse", 3, 4, "read", stale.value)]
    witness = linearization(history)
    assert witness is None
    lab.deliver()
    fresh = lab.read(1, minimum=1)
    return {"stale": stale.value, "linearization": witness,
            "fresh": fresh.value, "lag_after_delivery": lab.lag(1),
            "quorum_min_intersection_3_2_2": quorum_intersections(3, 2, 2),
            "trace": lab.trace}

if __name__ == "__main__":
    print(json.dumps(demo(), indent=2))

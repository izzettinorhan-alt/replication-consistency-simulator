"""Fixed-membership, in-memory multi-writer register with explicit repair.

A coordinator writes from its local knowledge. No clock synchronization,
durability, automatic gossip, sloppy quorums, or network transport.
"""
from dataclasses import dataclass
from itertools import product


def join(*clocks):
    if not clocks:
        raise ValueError("clock dimension required")
    n = len(clocks[0])
    if not n or any(len(c) != n or any(type(x) is not int or x < 0 for x in c)
                    for c in clocks):
        raise ValueError("invalid clock")
    return tuple(max(c[i] for c in clocks) for i in range(n))


def covers(a, b):
    return join(a, b) == a


def compare(a, b):
    if a == b:
        join(a, b)  # validate even equal clocks
        return "equal"
    if covers(a, b):
        return "after"
    if covers(b, a):
        return "before"
    return "concurrent"


@dataclass(frozen=True)
class Revision:
    clock: tuple[int, ...]
    value: str


def merge(*sets):
    unique = {}
    for versions in sets:
        for v in versions:
            join(v.clock)
            if v.clock in unique and unique[v.clock] != v:
                raise ValueError("same version identity, different value")
            unique[v.clock] = v
    all_versions = tuple(unique.values())
    return frozenset(v for v in all_versions
                     if not any(compare(v.clock, u.clock) == "before"
                                for u in all_versions))


class MultiWriter:
    def __init__(self, n=3):
        if not 1 <= n:
            raise ValueError("positive membership required")
        self.n = n
        self.zero = (0,) * n
        self.nodes = [frozenset({Revision(self.zero, "draft")}) for _ in range(n)]
        self.online = set(range(n))
        self.links = set(product(range(n), repeat=2))
        self.hints = {}

    def _node(self, i):
        if not 0 <= i < self.n:
            raise IndexError("invalid replica")
        return i

    def _up(self, i):
        self._node(i)
        if i not in self.online:
            raise ConnectionError("replica unavailable")

    def reachable(self, a, b):
        self._node(a)
        self._node(b)
        return a in self.online and b in self.online and (a == b or (a, b) in self.links)

    def _roundtrip(self, a, b):
        return self.reachable(a, b) and self.reachable(b, a)

    def context(self, versions):
        return join(self.zero, *(v.clock for v in versions))

    def _targets(self, targets, threshold):
        targets = tuple(targets)
        if len(set(targets)) != len(targets):
            raise ValueError("duplicate replica")
        for i in targets:
            self._node(i)
        if not 1 <= threshold <= self.n:
            raise ValueError("invalid quorum threshold")
        return targets

    def write(self, actor, value, targets, w=1, hints=False):
        targets = self._targets(targets, w)
        self._up(actor)
        if actor not in targets:
            raise ValueError("coordinator must be a target")
        base = list(self.context(self.nodes[actor]))
        base[actor] += 1
        revision = Revision(tuple(base), value)
        acks = 0
        for i in targets:
            if self.reachable(actor, i):
                self.nodes[i] = merge(self.nodes[i], [revision])
                acks += self._roundtrip(actor, i)
            elif hints:
                k = (actor, i)
                self.hints[k] = merge(self.hints.get(k, ()), [revision])
        if acks < w:
            raise TimeoutError("insufficient acknowledgments; effects possible")
        return revision

    def read(self, coordinator, targets, r=1, repair=False, minimum=None):
        targets = self._targets(targets, r)
        self._up(coordinator)
        responders = [i for i in targets if self._roundtrip(coordinator, i)]
        if len(responders) < r:
            raise TimeoutError("insufficient responses")
        result = merge(*(self.nodes[i] for i in responders))
        if minimum is not None and not covers(self.context(result), minimum):
            raise LookupError("session context unavailable")
        if repair:
            for i in responders:
                self.nodes[i] = merge(self.nodes[i], result)
        return result

    def repair(self, a, b):
        self._up(a)
        self._up(b)
        if not self._roundtrip(a, b):
            raise ConnectionError("bidirectional link unavailable")
        self.nodes[a] = self.nodes[b] = merge(self.nodes[a], self.nodes[b])

    def handoff(self, actor, target):
        self._up(actor)
        self._node(target)
        if not self._roundtrip(actor, target):
            raise ConnectionError("handoff not acknowledged")
        k = (actor, target)
        if k in self.hints:
            self.nodes[target] = merge(self.nodes[target], self.hints[k])
            del self.hints[k]


@dataclass
class Session:
    """One-register context, not a general cross-key causal session."""
    lab: MultiWriter

    def __post_init__(self):
        self.minimum = self.lab.zero

    def read(self, coordinator, targets, r=1):
        result = self.lab.read(coordinator, targets, r, minimum=self.minimum)
        self.minimum = join(self.minimum, self.lab.context(result))
        return result

    def write(self, actor, value, targets, w=1):
        if not covers(self.lab.context(self.lab.nodes[self.lab._node(actor)]),
                      self.minimum):
            raise LookupError("session dependencies missing")
        result = self.lab.write(actor, value, targets, w)
        self.minimum = join(self.minimum, result.clock)
        return result

"""Explicit causal dependency delivery and bounded sequential history checking."""
from dataclasses import dataclass
from functools import lru_cache


@dataclass(frozen=True)
class Event:
    id: str
    key: str
    value: str
    dependencies: frozenset[str]


class CausalReplica:
    def __init__(self):
        self.visible = {}
        self.pending = {}

    def receive(self, event):
        known = self.visible.get(event.id, self.pending.get(event.id))
        if known is not None and known != event:
            raise ValueError("conflicting event identity")
        if event.id in event.dependencies:
            raise ValueError("self dependency")
        if event.id not in self.visible:
            self.pending[event.id] = event
        while True:
            ready = [e for e in self.pending.values()
                     if e.dependencies <= self.visible.keys()]
            if not ready:
                break
            for e in ready:
                self.visible[e.id] = self.pending.pop(e.id)
        return event.id in self.visible


@dataclass(frozen=True)
class ClientOp:
    name: str
    client: str
    kind: str
    value: str


def sequential_witness(ops, initial="draft"):
    """Input is a list in per-client program order; inter-client order ignored.
    Complete successful single-register operations only. Limit 20 operations.
    """
    ops = tuple(ops)
    if len(ops) > 20 or len({o.name for o in ops}) != len(ops):
        raise ValueError("at most 20 unique operations")
    if any(o.kind not in ("read", "write") for o in ops):
        raise ValueError("unsupported operation")
    pred = [sum(1 << j for j, p in enumerate(ops[:i])
                if p.client == o.client) for i, o in enumerate(ops)]
    full = (1 << len(ops)) - 1

    @lru_cache(None)
    def visit(done, value):
        if done == full:
            return ()
        for i, o in enumerate(ops):
            bit = 1 << i
            if done & bit or pred[i] & ~done:
                continue
            if o.kind == "read" and o.value != value:
                continue
            result = visit(done | bit, o.value if o.kind == "write" else value)
            if result is not None:
                return (o.name,) + result
        return None
    return visit(0, initial)


def freshness_allowed(observed, reference, maximum_gap):
    """Comparable positions in one lineage, nonnegative integer bounds."""
    if any(type(x) is not int or x < 0
           for x in (observed, reference, maximum_gap)) or observed > reference:
        raise ValueError("invalid comparable positions")
    return reference - observed <= maximum_gap

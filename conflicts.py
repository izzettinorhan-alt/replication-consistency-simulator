"""Explicit conflict policies and state-based teaching CRDTs."""
from dataclasses import dataclass
from multiwriter import join


@dataclass(frozen=True)
class TimedRevision:
    timestamp: int
    actor: str
    value: str


def lww(*revisions):
    if not revisions:
        raise ValueError("empty revision set")
    known = {}
    for r in revisions:
        key = (r.timestamp, r.actor)
        if key in known and known[key] != r:
            raise ValueError("ambiguous revision identity")
        known[key] = r
    return known[max(known)]


def three_way(base, left, right):
    """Fixed schema, values compared by equality; conflicts left unresolved."""
    if base.keys() != left.keys() or base.keys() != right.keys():
        raise ValueError("fixed schema required")
    merged = {}
    conflicts = {}
    for key in base:
        if left[key] == right[key]:
            merged[key] = left[key]
        elif left[key] == base[key]:
            merged[key] = right[key]
        elif right[key] == base[key]:
            merged[key] = left[key]
        else:
            conflicts[key] = (left[key], right[key])
    return merged, conflicts


@dataclass(frozen=True)
class GCounter:
    components: tuple[int, ...]

    def __post_init__(self):
        join(self.components)

    def increment(self, actor, amount=1):
        if not 0 <= actor < len(self.components) or type(amount) is not int or amount < 0:
            raise ValueError("invalid increment")
        c = list(self.components)
        c[actor] += amount
        return GCounter(tuple(c))

    def merge(self, other):
        return GCounter(join(self.components, other.components))

    @property
    def value(self):
        return sum(self.components)


@dataclass(frozen=True)
class ORSet:
    """Observed-remove, add-wins set; externally unique tags, no GC."""
    adds: frozenset[tuple[str, str]] = frozenset()
    removed: frozenset[str] = frozenset()

    def __post_init__(self):
        if len({tag for _, tag in self.adds}) != len(self.adds):
            raise ValueError("tag reused for different element")

    def add(self, value, tag):
        if tag in self.removed or any(t == tag for _, t in self.adds):
            raise ValueError("tag must be new")
        return ORSet(self.adds | {(value, tag)}, self.removed)

    def remove(self, value):
        return ORSet(self.adds, self.removed | {tag for v, tag in self.adds if v == value})

    def merge(self, other):
        return ORSet(self.adds | other.adds, self.removed | other.removed)

    @property
    def values(self):
        return frozenset(v for v, tag in self.adds if tag not in self.removed)

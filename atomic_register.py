"""Single-writer quorum register, explicit phase scheduling.

An abstraction of the read write-back principle; no actual network or
durability, no elections, no concurrent writers, and no automatic retry.
"""
from dataclasses import dataclass


@dataclass(frozen=True, order=True)
class Cell:
    version: int
    value: str


class QuorumRegister:
    def __init__(self, count=3):
        if type(count) is not int or count < 1:
            raise ValueError("positive membership required")
        self.count = count
        self.majority = count // 2 + 1
        self.cells = [Cell(0, "draft") for _ in range(count)]
        self.online = set(range(count))
        self.last = 0

    def _targets(self, targets):
        targets = tuple(targets)
        if len(set(targets)) != len(targets) or any(
                type(i) is not int or not 0 <= i < self.count for i in targets):
            raise ValueError("invalid replica set")
        return [i for i in targets if i in self.online]

    def propose(self, value):
        self.last += 1
        return Cell(self.last, value)

    def deliver(self, cell, targets):
        acks = 0
        for i in self._targets(targets):
            current = self.cells[i]
            if cell.version == current.version and cell.value != current.value:
                raise ValueError("version collision")
            if cell.version > current.version:
                self.cells[i] = cell
            acks += 1
        return acks

    def write(self, value, targets):
        cell = self.propose(value)
        if self.deliver(cell, targets) < self.majority:
            raise TimeoutError("write outcome uncertain")
        return cell

    def query(self, targets):
        seen = self._targets(targets)
        if len(seen) < self.majority:
            raise TimeoutError("insufficient query responses")
        return max((self.cells[i] for i in seen), key=lambda c:c.version)

    def finish_read(self, candidate, targets):
        if self.deliver(candidate, targets) < self.majority:
            raise TimeoutError("write-back did not complete")
        return candidate

    def read(self, query_targets, writeback_targets):
        return self.finish_read(self.query(query_targets), writeback_targets)


def inversion():
    lab = QuorumRegister()
    pending = lab.propose("published")
    lab.deliver(pending, [0])
    first = lab.query([0,1])
    second = lab.query([1,2])
    return first.value, second.value


def protected_read():
    lab = QuorumRegister()
    pending = lab.propose("published")
    lab.deliver(pending, [0])
    first = lab.read([0,1],[0,1])
    second = lab.read([1,2],[1,2])
    return first.value, second.value


def quorum_schedule_check():
    """Enumerate fixed query/writeback/query triples."""
    from itertools import combinations, product
    tested = passed = 0
    for n in (3,5):
        q=n//2+1
        sets=list(combinations(range(n),q))
        for a,b,c in product(sets,repeat=3):
            lab=QuorumRegister(n)
            lab.deliver(lab.propose("published"),[a[0]])
            first=lab.read(a,b).value
            second=lab.query(c).value
            tested += 1
            passed += first == second == "published"
    return {"tested":tested,"passed":passed}

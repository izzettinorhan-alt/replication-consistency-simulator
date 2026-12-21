"""Small independent checkers and deterministic randomized tests."""
from itertools import permutations
from random import Random
from replication import Operation, linearization
from multiwriter import MultiWriter, merge


def brute_linearizable(ops, initial="draft"):
    """Permutation oracle, only complete valid histories of at most 7 ops."""
    if len(ops) > 7:
        raise ValueError("oracle limit")
    for order in permutations(ops):
        pos = {o.name:i for i,o in enumerate(order)}
        if any(a.end < b.start and pos[a.name] > pos[b.name]
               for a in ops for b in ops):
            continue
        value = initial
        for o in order:
            if o.kind == "read":
                if o.value != value:
                    break
            else:
                value = o.value
        else:
            return True
    return False


def compare_histories(seed=67, count=200):
    rng = Random(seed)
    matches = valid = invalid = 0
    for _ in range(count):
        n = rng.randint(1,6)
        positions = list(range(2*n))
        rng.shuffle(positions)
        ops = []
        for i in range(n):
            start,end = sorted(positions[2*i:2*i+2])
            ops.append(Operation(str(i),start,end,rng.choice(["read","write"]),
                                 rng.choice(["draft","a","b"])))
        verdict = brute_linearizable(ops)
        other = linearization(ops) is not None
        matches += verdict == other
        valid += verdict
        invalid += not verdict
    return {"seed":seed, "cases":count,"matches":matches,
            "legal":valid,"illegal":invalid}


def random_repairs(seed=67, count=100):
    rng = Random(seed)
    converged = 0
    for k in range(count):
        lab = MultiWriter(4)
        for i in range(4):
            lab.write(i, f"value-{k}-{i}", [i])
        expected = merge(*lab.nodes)
        for _ in range(20):
            a,b = rng.sample(range(4),2)
            lab.repair(a,b)
        # Guarantee a full gather and broadcast independently of random progress.
        for i in range(1,4):
            lab.repair(0,i)
        for i in range(1,4):
            lab.repair(0,i)
        converged += all(v == expected for v in lab.nodes)
    return {"seed":seed,"cases":count,"converged_after_full_exchange":converged}

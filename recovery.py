"""Deterministic recovery exercises; no real persistence or authentication."""
from dataclasses import dataclass
import hashlib
import json
from multiwriter import Revision, merge, join, MultiWriter, Session
from causal import Event, CausalReplica


def snapshot(versions, dimension):
    if type(dimension) is not int or dimension < 1:
        raise ValueError("invalid dimension")
    versions = merge(versions)
    if not versions:
        raise ValueError("empty register snapshot")
    if any(len(v.clock) != dimension or not isinstance(v.value, str) for v in versions):
        raise ValueError("snapshot scope mismatch")
    payload = json.dumps({"dimension": dimension,
                          "versions": [[list(v.clock), v.value]
                                       for v in sorted(versions, key=lambda v:v.clock)]},
                         sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    return payload, hashlib.sha256(payload).hexdigest()


def load_snapshot(payload, digest, dimension):
    if hashlib.sha256(payload).hexdigest() != digest:
        raise ValueError("snapshot checksum mismatch")
    obj = json.loads(payload)
    if obj["dimension"] != dimension:
        raise ValueError("snapshot dimension mismatch")
    versions = frozenset(Revision(tuple(c), v) for c,v in obj["versions"])
    expected, _ = snapshot(versions, dimension)
    if expected != payload:
        raise ValueError("snapshot not canonical")
    return versions


@dataclass(frozen=True)
class QueueSample:
    tick: int
    arrivals: int
    capacity: int
    completed: int
    backlog: int


def backlog_trace(initial, arrivals, capacities):
    arrivals, capacities = tuple(arrivals), tuple(capacities)
    if len(arrivals) != len(capacities) or any(type(x) is not int or x < 0
            for x in (initial, *arrivals, *capacities)):
        raise ValueError("invalid workload")
    backlog = initial
    trace = []
    for i,(a,c) in enumerate(zip(arrivals, capacities),1):
        available = backlog + a
        done = min(available,c)
        backlog = available-done
        trace.append(QueueSample(i,a,c,done,backlog))
    return trace


def project():
    """One fixed membership, one register, explicit conflict resolution;
    dependency transport is a separate educational gate."""
    lab = MultiWriter()
    session = Session(lab)
    session.write(0,"published",[0])
    refused = False
    try:
        session.read(1,[1])
    except LookupError:
        refused = True
    lab.write(1,"needs review",[1])
    lab.repair(0,1)
    conflict_count = len(lab.nodes[0])
    resolved = session.write(0,"approved",[0,1],2)
    # Transfer a checked snapshot then merge, never overwrite a live sibling.
    payload,digest = snapshot(lab.nodes[0],3)
    rebuilt = load_snapshot(payload,digest,3)
    lab.nodes[2] = merge(lab.nodes[2],rebuilt)
    gate = CausalReplica()
    gate.receive(Event("comment","comment","approved",frozenset({"revision"})))
    blocked = "comment" not in gate.visible
    gate.receive(Event("revision","document",resolved.value,frozenset()))
    return {"stale_session_refused": refused, "siblings_before_resolution": conflict_count,
            "replicas_agree": all(v == lab.nodes[0] for v in lab.nodes),
            "resolution_clock": list(resolved.clock),
            "dependency_blocked": blocked, "comment_visible": "comment" in gate.visible,
            "snapshot_sha256": digest,
            "final_values": sorted(v.value for v in lab.nodes[0])}

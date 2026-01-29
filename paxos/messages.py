from __future__ import annotations
from dataclasses import dataclass, field, asdict
from typing import List, Dict, Optional, Any, Tuple, Literal
import json, time, hashlib

# using Tuple for ballot numbers because Tuples are immutable

StatusLetter = Literal["X","A","C","E"]  # unknown/none, accepted, committed, executed

# -------- Client-level messages --------

@dataclass
class Txn:
    sender: str
    receiver: str
    amount: int
    client_id: str
    ts: int  # client logical timestamp (monotonic per client)

    def key(self) -> Tuple[str, int]:
        return (self.client_id, self.ts)


@dataclass
class ClientReply:
    ballot: Tuple[int, int]
    ts: int
    result: str  # "ok" or "failed" or reason


# -------- Paxos RPC payloads --------

@dataclass
class Prepare:
    ballot: Tuple[int, int]


# Promise functionality using ack
@dataclass
class Ack:
    ballot: Tuple[int, int]
    accept_log: List[Tuple[int, int, Optional[dict]]]  # (acc_ballot_n, seq, value-or-None)
    # 🆕 Include latest checkpoint for fast recovery & elections
    checkpoint_seq: int = 0


@dataclass
class Accept:
    ballot: Tuple[int, int]
    seq: int
    request: Optional[dict]  # None for no-op


@dataclass
class Accepted:
    ballot: Tuple[int, int]
    seq: int
    node_id: int


@dataclass
class Commit:
    ballot: Tuple[int, int]
    seq: int
    request: Optional[dict]


@dataclass
class NewViewEntry:
    seq: int
    request: Optional[dict]


@dataclass
class NewView:
    ballot: Tuple[int, int]
    entries: List[NewViewEntry]


# -------- Checkpointing --------

@dataclass
class Checkpoint:
    upto_seq: int
    snapshot_balances: Dict[str, int]
    last_reply: Dict[str, Tuple[int, str]]  # client_id -> (ts, result)
    digest: Optional[str] = None  # 🆕 SHA-256 hash of snapshot for validation


def compute_digest(state_dict: dict) -> str:
    """Compute a deterministic SHA-256 digest for a given dictionary snapshot."""
    s = json.dumps(state_dict, sort_keys=True)
    return hashlib.sha256(s.encode()).hexdigest()


# -------- Transport helpers --------

def to_json(obj: Any) -> str:
    if hasattr(obj, "__dict__") or hasattr(obj, "__dataclass_fields__"):
        return json.dumps(asdict(obj))
    return json.dumps(obj)


def now_ms() -> int:
    return int(time.time() * 1000)

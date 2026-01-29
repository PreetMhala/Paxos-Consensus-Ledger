from __future__ import annotations
from dataclasses import dataclass, field
from typing import Dict, Optional, Tuple, List, Any, Literal
import asyncio
from collections import defaultdict

StatusLetter = Literal["X","A","C","E"]

@dataclass
class LogEntry:
    ballot: Tuple[int,int] | None = None
    request: Optional[dict] = None  # None = no-op
    status: StatusLetter = "X"
    replayed: bool = False  # ✅ new persistent field to mark if already replayed

@dataclass
class NodeState:
    node_id: int
    peers: Dict[int, Tuple[str,int]]  # node_id -> (host,port)
    current_ballot: Tuple[int,int] = (0,0)  # (n,self_id when proposer)
    known_max_ballot: Tuple[int,int] = (0,0)
    leader_id: Optional[int] = None

    # logs
    accept_log: Dict[int, LogEntry] = field(default_factory=lambda: defaultdict(LogEntry))
    commit_index: int = 0
    exec_index: int = 0

    # client exactly-once tracking
    last_reply: Dict[str, Tuple[int,str]] = field(default_factory=dict)  # client_id -> (ts,result)

    # bank balances
    balances: Dict[str,int] = field(default_factory=dict)

    # timers
    election_task: Optional[asyncio.Task] = None
    heartbeat_task: Optional[asyncio.Task] = None

    #Chekpoint
    last_checkpoint_seq: int = 0
    checkpoints: Dict[int, dict] = field(default_factory=dict)  # seq→snapshot

    # settings
    # these are the predefined parameters which we set for our paxos protocoln1, p1 > n2, p2
    # •
    # If n1 > n2
    # •
    # Or n1=n2 and p1 > p2

    f: int = 2
    quorum: int = 3
    node_timer_ms: int = 1500
    prepare_suppress_ms: int = 350
    client_timeout_ms: int = 600
    checkpoint_interval: int = 100

    # misc
    last_prepare_seen_ms: int = 0
    last_activity_ms: int = 0

    def __post_init__(self):
        # initialize 10 accounts A..J with 10 each
        if not self.balances:
            for ch in "ABCDEFGHIJ":
                self.balances[ch] = 10

    # ------ helpers ------

    def bump_ballot(self):
        round_num = getattr(self, "ballot_counter", 0)
        round_num += 1
        self.ballot_counter = round_num
        self.current_ballot = (round_num, self.node_id)
        self.known_max_ballot = max(self.known_max_ballot, self.current_ballot)

    def set_leader(self, nid: Optional[int]):
        self.leader_id = nid

    def record_activity(self, ms:int):
        self.last_activity_ms = ms

    def next_seq(self)->int:
        # propose next sequence number (may leave holes; execution is ordered)
        if self.accept_log:
            return max(self.accept_log.keys() or [0]) + 1
        return 1

    def ensure_entry(self, seq:int)->LogEntry:
        e = self.accept_log.get(seq)
        if e is None:
            e = LogEntry()
            self.accept_log[seq] = e
        return e

    def commit(self, seq:int, request: Optional[dict]):
        entry = self.ensure_entry(seq)
        # Do not downgrade already executed entries; keep request if present
        if entry.status != "E":
            entry.status = "C"
        if entry.request is None:
            entry.request = request
        # commit_index is monotonic
        self.commit_index = max(self.commit_index, seq)

    def execute_up_to(self):
        # execute in order
        while self.exec_index < self.commit_index:
            next_seq = self.exec_index + 1
            e = self.accept_log.get(next_seq)
            if not e or e.status not in ("C","E"):
                break
            if e.status == "C":
                # run operation (no-op safe)
                if e.request is not None:
                    # use duplicate guard to avoid reapplying the same client op
                    self.apply_txn(e.request, force=False)
                e.status = "E"
            self.exec_index = next_seq

    def apply_txn(self, req: dict, force: bool = False) -> str:
        """
        Execute a transaction if it has not been processed before (by client_id, ts).
        This guards against duplicate replays after leader failover/recovery.
        """
        cid = req.get("client_id")
        ts = req.get("ts")
        prev = self.last_reply.get(cid) if cid is not None else None
        if not force and prev and ts is not None and ts <= prev[0]:
            # Already processed — return previous outcome without mutating balances.
            return prev[1]

        s = req["sender"];
        r = req["receiver"];
        amt = int(req["amount"])
        before_s = self.balances.get(s, 0)
        before_r = self.balances.get(r, 0)

        if before_s >= amt:
            self.balances[s] = before_s - amt
            self.balances[r] = before_r + amt
            result = "ok"
        else:
            result = "failed"

        # Record exactly-once marker after applying
        if cid is not None and ts is not None:
            self.last_reply[cid] = (ts, result)

        print(f"[EXEC node {self.node_id}] {s}->{r}:{amt} | "
              f"before=({before_s},{before_r}) | after=({self.balances[s]},{self.balances[r]}) | result={result}")
        return result

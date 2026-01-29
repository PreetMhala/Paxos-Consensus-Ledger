from __future__ import annotations
import argparse, asyncio
import random
from typing import Dict, Tuple, Optional, List
from dataclasses import asdict
from .transport import JSONRPCClient
from .transport import JSONRPCServer, Directory
from .state import NodeState, LogEntry
from .messages import *
from .messages import Checkpoint, compute_digest
import time
import hashlib  # add at the top of node.py if not already imported


def cmp_ballot(a: Tuple[int, int], b: Tuple[int, int]) -> int:
    return (a > b) - (a < b)

def compute_digest(snapshot: dict) -> str:
    """Compute SHA256 digest for checkpoint consistency."""
    import json, hashlib
    data = json.dumps(snapshot, sort_keys=True).encode()
    return hashlib.sha256(data).hexdigest()


class Node:
    def __init__(
        self,
        node_id: int,
        host: str,
        port: int,
        peer_addrs: List[str],
        node_timer_ms: int = 1500,
        prepare_suppress_ms: int = 350,
        client_timeout_ms: int = 600,
        checkpoint_interval: int = 100,

    ):
        peers: Dict[int, Tuple[str, int]] = {}
        all_ports = sorted(int(a.split(":")[1]) for a in peer_addrs + [f"{host}:{port}"])
        id_by_port = {port_: i + 1 for i, port_ in enumerate(all_ports)}
        my_id = id_by_port[port]

        for addr in peer_addrs:
            h, p = addr.split(":")
            p = int(p)
            pid = id_by_port[p]
            peers[pid] = (h, p)

        self.state = NodeState(
            node_id=my_id,
            peers=peers,
            node_timer_ms=node_timer_ms,
            prepare_suppress_ms=prepare_suppress_ms,
            client_timeout_ms=client_timeout_ms,
            checkpoint_interval=checkpoint_interval,
        )
        self.host, self.port = host, port
        self.dir = Directory(my_id, (host, port), peers)
        self.srv = JSONRPCServer(host, port)

        # RPC registrations
        self.srv.method("rpc_prepare")(self.rpc_prepare)
        self.srv.method("rpc_accept")(self.rpc_accept)
        self.srv.method("rpc_commit")(self.rpc_commit)
        self.srv.method("rpc_newview")(self.rpc_newview)
        self.srv.method("rpc_checkpoint")(self.rpc_checkpoint)
        self.srv.method("rpc_client_request")(self.rpc_client_request)
        self.srv.method("rpc_printdb")(self.rpc_printdb)
        self.srv.method("rpc_printlog")(self.rpc_printlog)
        self.srv.method("rpc_printstatus")(self.rpc_printstatus)
        self.srv.method("rpc_printview")(self.rpc_printview)
        self.srv.method("rpc_who_is_leader")(self.rpc_who_is_leader)
        self.srv.method("rpc_fail_leader")(self.rpc_fail_leader)
        self.srv.method("rpc_ping")(self.rpc_ping)
        self.srv.method("rpc_begin_set")(self.rpc_begin_set)
        self.srv.method("rpc_trigger_election")(self.rpc_trigger_election)
        self.srv.method("rpc_announce_leader")(self.rpc_announce_leader)
        # 🆕 follower-leader sync RPC
        self.srv.method("rpc_sync_request")(self.rpc_sync_request)
        self.srv.method("rpc_get_latest_checkpoint")(self.rpc_get_latest_checkpoint)
        self.last_applied_tx: dict[Tuple[str, int], bool] = {}  # ✅ NEW


        # Background
        self.newview_history: List[dict] = []
        self.bg_tasks: List[asyncio.Task] = []
        self.failed = False
        self.failed_until_set_end = False
        self.paused_tasks: List[asyncio.Task] = []

        # 🆕 Sequence tracking
        self.next_seq_num = 1          # Next sequence number to assign when leader
        self.last_executed_seq = 0     # Last executed transaction sequence
        # 🕒 Heartbeat timeout tracking
        self.state.last_heartbeat_ms = now_ms()

        # 🔁 Election backoff tracking
        self.election_base_backoff_ms = 1000  # start with 1 second
        self.election_max_backoff_ms = 8000  # cap at 8 seconds
        self.failed_elections = 0  # consecutive failed election counter
        # Track live nodes for quorum checks (updated per set)
        self.current_live: set[int] = set([my_id, *peers.keys()])
        # Track whether a returning node still needs to catch up with leader state
        self.needs_catchup: bool = False
        # View sync (NEWVIEW) tracking
        self.view_sync_in_progress: bool = False
        self.view_synced: bool = False
        self.view_sync_ballot: Tuple[int, int] | None = None
        self.expected_view_acks: set[int] = set()
        self.received_view_acks: set[int] = set()
        # Force full resync flag for rejoining nodes without checkpoints
        self.force_full_sync: bool = False

    # ---------------- RPC handlers ----------------
    def _is_tx_already_processed(self, req: Optional[dict]) -> bool:
        """Check if a txn (by client_id, ts) was already executed/answered."""
        if not req:
            return False
        cid = req.get("client_id")
        ts = req.get("ts")
        if cid is None or ts is None:
            return False
        prev = self.state.last_reply.get(cid)
        return bool(prev and ts <= prev[0])

    def _seen_keys_from_log(self) -> set:
        """Collect all (client_id, ts) pairs present in the log (any status)."""
        seen = set()
        for _, e in self.state.accept_log.items():
            if e.request:
                cid = e.request.get("client_id")
                ts = e.request.get("ts")
                if cid is not None and ts is not None:
                    seen.add((cid, ts))
        return seen

    def _commit_with_gap_fill(self, seq: int, request: Optional[dict], ballot: Optional[Tuple[int, int]] = None):
        """
        Ensure contiguous log up to seq. Fill any missing slots <= seq with committed no-ops,
        then commit the provided request at seq.
        """
        # Fill gaps from exec_index+1 up to seq-1
        start = max(self.state.exec_index + 1, 1)
        for s in range(start, seq):
            e_gap = self.state.ensure_entry(s)
            if e_gap.status not in ("C", "E"):
                if e_gap.ballot is None:
                    e_gap.ballot = ballot or self.state.current_ballot
                if e_gap.request is None:
                    e_gap.request = None  # explicit no-op
                e_gap.status = "C"
                self.state.commit_index = max(self.state.commit_index, s)

        # Commit the actual entry
        e = self.state.ensure_entry(seq)
        if ballot and (e.ballot is None or cmp_ballot(ballot, e.ballot) >= 0):
            e.ballot = ballot
        if e.request is None:
            e.request = request
        self.state.commit(seq, e.request)
        self.state.execute_up_to()
        self.last_executed_seq = self.state.exec_index

    async def create_and_broadcast_checkpoint(self, upto_seq: int):
        """
        Create a checkpoint up to upto_seq (inclusive) and broadcast to peers.
        Only the leader should call this, and only when progress passes the
        configured checkpoint interval.
        """
        # Only leader takes checkpoints
        if self.state.leader_id != self.state.node_id:
            return
        if upto_seq <= self.state.last_checkpoint_seq:
            return

        # Snapshot balances and last replies (exactly-once markers)
        snapshot = {
            "upto_seq": upto_seq,
            "snapshot_balances": dict(self.state.balances),
            "last_reply": dict(self.state.last_reply),
        }
        digest = compute_digest(
            {
                "balances": snapshot["snapshot_balances"],
                "last_reply": snapshot["last_reply"],
                "upto_seq": upto_seq,
            }
        )
        snapshot["digest"] = digest

        # Store locally
        ck = Checkpoint(**snapshot)
        self.state.checkpoints[upto_seq] = snapshot
        self.state.last_checkpoint_seq = upto_seq

        payload = asdict(ck)
        # Broadcast asynchronously; failures are best-effort
        for nid, (h, p) in self.state.peers.items():
            try:
                await JSONRPCClient(h, p).call("rpc_checkpoint", payload, timeout=2.0)
            except Exception:
                pass

    def apply_checkpoint(self, ck_dict: dict):
        """
        Install a checkpoint snapshot. This replaces balances/last_reply and
        trims the log up to upto_seq. Assumes checksum already validated.
        """
        ck = Checkpoint(**ck_dict)
        upto = ck.upto_seq
        # If we already have this or newer, skip
        if upto <= self.state.last_checkpoint_seq:
            return

        # Replace application state
        self.state.balances = dict(ck.snapshot_balances)
        self.state.last_reply = dict(ck.last_reply)
        self.state.exec_index = upto
        self.state.commit_index = upto
        self.state.last_checkpoint_seq = upto
        # Trim log entries up to checkpoint
        self.state.accept_log = {
            s: e for s, e in self.state.accept_log.items() if s > upto
        }
        # Seed next_seq_num past the checkpoint
        self.next_seq_num = max(self.next_seq_num, upto + 1)
        # cache checkpoint locally
        self.state.checkpoints[upto] = ck_dict

    async def apply_committed_loop(self):
        last_debug_exec = -1
        while True:
            if self.state.exec_index != last_debug_exec:
                print(f"[DEBUG node {self.state.node_id}] "
                      f"exec_index={self.state.exec_index}, "
                      f"commit_index={self.state.commit_index}, "
                      f"last_ckpt={self.state.last_checkpoint_seq}, "
                      f"interval={self.state.checkpoint_interval}")
                last_debug_exec = self.state.exec_index

            # 🟥 Skip processing while node is failed or paused
            if self.failed or self.failed_until_set_end:
                await asyncio.sleep(0.2)
                continue

            # 🟡 Apply all committed but not yet executed entries in order
            while self.state.exec_index < self.state.commit_index:
                seq = self.state.exec_index + 1
                entry = self.state.accept_log.get(seq)

                # Defensive checks — skip incomplete or stale entries
                if not entry:
                    print(f"[WARN node {self.state.node_id}] Missing log entry for seq={seq}, skipping.")
                    break

                if entry.status == "A":
                    # 🚫 This should not happen — accepted but not yet committed
                    print(f"[WARN node {self.state.node_id}] Attempted to execute uncommitted seq={seq}; skipping.")
                    break

                if entry.status in ("C", "E") and entry.request:
                    try:
                        # 🟢 Execute only once
                        if entry.status != "E":
                            self.state.apply_txn(entry.request, force=True)
                            entry.status = "E"
                            self.state.exec_index = seq
                            self.last_executed_seq = seq
                            print(f"[APPLY node {self.state.node_id}] executed seq={seq}")
                    except Exception as e:
                        print(f"[ERROR node {self.state.node_id}] failed to apply seq={seq}: {e}")
                        break
                else:
                    break

            # 🟢 Checkpointing logic (disabled for now)
            if (
                self.state.exec_index // self.state.checkpoint_interval
                > self.state.last_checkpoint_seq // self.state.checkpoint_interval
                and self.state.exec_index > self.state.last_checkpoint_seq
                and self.state.exec_index != 0
            ):
                await self.create_and_broadcast_checkpoint(self.state.exec_index)

            await asyncio.sleep(0.1)

    async def rpc_announce_leader(self, args):
        new_leader = args.get("leader")
        print(f"[NODE {self.state.node_id}] Learned new leader: node {new_leader}")
        # Mark that we should sync if we were previously failed/stale
        if self.failed or self.failed_until_set_end:
            self.needs_catchup = True
        self.state.set_leader(new_leader)
        # Ensure we never reuse an old sequence number after learning a new leader
        self.next_seq_num = max(self.state.commit_index, self.state.exec_index) + 1
        # 💚 Reset backoff when learning about a new leader
        self.failed_elections = 0
        # If follower, immediately try to sync with the announced leader
        if new_leader != self.state.node_id:
            await self._maybe_sync_with_leader("learned via announce")
        return {"ok": True, "node": self.state.node_id}

    async def rpc_ping(self, args):
        if self.failed:
            return {"result": "node_inactive"}
        # 🕒 update heartbeat timer
        self.state.last_heartbeat_ms = now_ms()
        # 💚 Reset election backoff if any previous failures existed
        if self.failed_elections > 0:
            print(f"[NODE {self.state.node_id}] 💚 Leader heartbeat received. Resetting election backoff counter.")
            self.failed_elections = 0
        return {"pong": True, "node": self.state.node_id}

    async def rpc_fail_leader(self, args):
        print(f"[DEBUG node {self.state.node_id}] Simulating leader failure.")

        if self.state.leader_id != self.state.node_id:
            print(f"[DEBUG node {self.state.node_id}] Ignoring fail_leader (not current leader).")
            return {"result": "ignored"}

        if self.failed:
            return {"result": "already_failed"}

        # Mark node as failed
        self.failed = True
        self.failed_until_set_end = True

        # Cancel heartbeats/elections
        for t in self.bg_tasks:
            t.cancel()
        self.bg_tasks.clear()

        # Drop any stale self-leader hint so that on recovery we re-elect/sync
        self.state.set_leader(None)

        # Do NOT trigger anyone else
        print(f"[DEBUG node {self.state.node_id}] Leader {self.state.node_id} is now inactive.")

        return {"result": "leader_failed"}

    async def rpc_trigger_election(self, args):
        if self.failed:
            return {"result": "inactive"}

        force = bool(args.get("force", False))
        sender = args.get("from")

        print(f"[NODE {self.state.node_id}] Triggered election request from {sender} (force={force})")

        # Avoid cascading elections:
        now = now_ms()
        if not force and (now - self.state.last_prepare_seen_ms < self.state.prepare_suppress_ms):
            print(f"[DEBUG node {self.state.node_id}] Suppressing election request (recent prepare seen).")
            return {"result": "suppressed"}

        # Clear any old leader hint before starting
        self.state.set_leader(None)

        # Run the election only if not already a leader or recently elected
        if self.state.leader_id != self.state.node_id:
            print(f"[DEBUG node {self.state.node_id}] starting election (force={force})")
            await self.start_election(force=force)
            self.state.last_prepare_seen_ms = now
            return {"result": "election_started", "node": self.state.node_id}
        else:
            print(f"[DEBUG node {self.state.node_id}] Ignoring election trigger; already leader.")
            return {"result": "already_leader", "node": self.state.node_id}

    async def rpc_begin_set(self, args):
        live_ids = args.get("live_ids", [])
        if not isinstance(live_ids, list):
            live_ids = []

        is_live = self.state.node_id in live_ids
        # update live set tracking
        try:
            self.current_live = set(int(x) for x in live_ids)
        except Exception:
            self.current_live = set()

        if is_live:
            # 🟢 Node is active in this set
            was_failed = self.failed or self.failed_until_set_end
            self.failed = False
            self.failed_until_set_end = False
            # flag that we should sync once a leader is known
            if was_failed:
                self.needs_catchup = True
                self.force_full_sync = True
            print(f"[DEBUG node {self.state.node_id}] Marking node as ACTIVE for this set.")
            # If we were previously failed and thought we were the leader, drop that hint
            if was_failed and self.state.leader_id == self.state.node_id:
                self.state.set_leader(None)
            self.recover_if_needed()

            # 🔁 Immediately sync with current leader after rejoin
            if self.state.leader_id and self.state.leader_id != self.state.node_id:
                try:
                    print(
                        f"[NODE {self.state.node_id}] 🔁 Fetching latest checkpoint and syncing with leader {self.state.leader_id}..."
                    )
                    await self.fetch_latest_checkpoint()
                    await self.sync_with_leader()
                    self.needs_catchup = False
                    print(f"[NODE {self.state.node_id}] ✅ Recovered and synced successfully.")
                except Exception as e:
                    print(f"[NODE {self.state.node_id}] ⚠️ Sync failed after rejoin: {e}")
            elif self.state.leader_id is None:
                # No leader known: kick off an election to enable catch-up
                await self.start_election(force=True)

            # 🟡 Leader recovery replay: if this node is the current leader,
            # retry any locally accepted but uncommitted entries before accepting new TXs
            if self.state.leader_id == self.state.node_id:
                pending = [
                    (seq, entry)
                    for seq, entry in sorted(self.state.accept_log.items())
                    if entry.status == "A" and seq > self.state.exec_index
                ]
                if pending:
                    print(
                        f"[LEADER {self.state.node_id}] 🔁 Found {len(pending)} pending accepted entries — retrying recovery..."
                    )
                    for seq, entry in pending:
                        try:
                            tx = Txn(**entry.request)
                            await self.propose_and_commit(seq, tx)
                        except Exception as e:
                            print(
                                f"[LEADER {self.state.node_id}] ⚠️ Failed to replay seq={seq}: {e}"
                            )
                    print(f"[LEADER {self.state.node_id}] ✅ Pending replay complete.")

        else:
            # 🔴 Node is inactive in this set
            self.failed = True
            self.failed_until_set_end = True
            print(f"[DEBUG node {self.state.node_id}] Marking node as FAILED for this set.")
            # 🟥 Cancel any running background loops so it stops heartbeats & syncs
            for t in self.bg_tasks:
                t.cancel()
            self.bg_tasks.clear()

        # 🟡 If this node is live, but the previous leader isn't, trigger a new election
        if is_live and self.state.leader_id and self.state.leader_id not in live_ids:
            print(
                f"[NODE {self.state.node_id}] Previous leader {self.state.leader_id} not live — triggering election."
            )
            await self.start_election(force=True)
        # 🟢 If we are the current leader, push NEWVIEW snapshot to all live nodes before processing new txns
        if is_live and self.state.leader_id == self.state.node_id:
            # include all configured peers + self; filter by announced live set
            targets = (self.current_live or set(self.state.peers.keys()) | {self.state.node_id})
            await self._send_newview_and_wait(targets)

        return {"ok": True, "node": self.state.node_id, "failed": self.failed}

    def recover_if_needed(self):
        if self.failed or self.failed_until_set_end:
            return
        running = [t for t in self.bg_tasks if not t.done()]
        if len(running) < 3:  # now 3 because we added apply loop
            self.bg_tasks.append(asyncio.create_task(self.election_loop()))
            self.bg_tasks.append(asyncio.create_task(self.heartbeat_loop()))
            self.bg_tasks.append(asyncio.create_task(self.apply_committed_loop()))

    def check_fail(self):
        if self.failed or self.failed_until_set_end:
            print(f"[DEBUG node {self.state.node_id}] ignoring RPC while inactive.")
            return True
        return False

    async def _maybe_sync_with_leader(self, reason: str = ""):
        """
        If this node is a follower and believes a leader exists, pull commits to catch up.
        This is triggered when a previously failed node learns who the leader is.
        """
        if self.failed or self.failed_until_set_end:
            return
        leader = self.state.leader_id
        if not leader or leader == self.state.node_id:
            return
        try:
            tag = f" ({reason})" if reason else ""
            print(f"[NODE {self.state.node_id}] 🔁 Syncing with leader {leader}{tag}...")
            await self.fetch_latest_checkpoint()
            await self.sync_with_leader()
            self.needs_catchup = False
            print(f"[NODE {self.state.node_id}] ✅ Sync complete.")
        except Exception as e:
            print(f"[NODE {self.state.node_id}] ⚠️ Sync failed{tag}: {e}")

    async def rpc_prepare(self, args):
        if self.check_fail():
            return {"result": "node_inactive"}
        # 🕒 update heartbeat timer
        self.state.last_heartbeat_ms = now_ms()

        msg = Prepare(ballot=tuple(args["ballot"]))

        # 🟢 DEBUG: show PREPARE handling and accepted log
        print(f"\n[PREPARE node {self.state.node_id}] ⬅️ received PREPARE from candidate "
              f"with ballot={msg.ballot}, known_max_ballot={self.state.known_max_ballot}")

        if self.state.accept_log:
            print(f"[PREPARE node {self.state.node_id}] current accepted entries:")
            for seq, e in sorted(self.state.accept_log.items()):
                if e.status in ('A', 'E', 'C'):
                    print(f"   ↳ seq={seq} ballot={e.ballot} status={e.status} req={e.request}")
        else:
            print(f"[PREPARE node {self.state.node_id}] no accepted entries yet.")

        now = now_ms()
        self.state.last_prepare_seen_ms = now

        # ✅ PROMISE only if candidate’s ballot is higher
        if cmp_ballot(msg.ballot, self.state.known_max_ballot) > 0:
            self.state.known_max_ballot = msg.ballot
            acc = []
            for seq, e in self.state.accept_log.items():
                if e.status in ("A", "C", "E") and e.ballot is not None:
                    acc.append((e.ballot[0], seq, e.request))

            # 🟢 DEBUG: show PROMISE contents
            print(f"[PROMISE node {self.state.node_id}] sending PROMISE to ballot={msg.ballot} "
                  f"with {len(acc)} accepted entries\n")

            # ✅ Include last checkpoint sequence
            return asdict(Ack(
                ballot=msg.ballot,
                accept_log=acc,
                checkpoint_seq=getattr(self.state, "last_checkpoint_seq", 0)
            ))

        # ⚪ If ballot lower or equal, still reply with known_max_ballot and checkpoint
        return asdict(Ack(
            ballot=self.state.known_max_ballot,
            accept_log=[],
            checkpoint_seq=getattr(self.state, "last_checkpoint_seq", 0)
        ))

    def _build_newview_entries(self) -> List[NewViewEntry]:
        """Build a full accepted-log snapshot for NEWVIEW broadcast."""
        entries: List[NewViewEntry] = []
        for seq, e in sorted(self.state.accept_log.items()):
            if e.request is None and e.status not in ("C", "E", "A"):
                continue
            entries.append(NewViewEntry(seq=seq, request=e.request))
        return entries

    async def rpc_newview(self, args):
        # If this node is marked failed for the current set, ignore NEWVIEW.
        if self.failed or self.failed_until_set_end:
            return {"result": "node_inactive"}
        nv = NewView(
            ballot=tuple(args["ballot"]),
            entries=[NewViewEntry(**e) for e in args["entries"]],
        )
        print(f"[DEBUG node {self.state.node_id}] got newview ballot={nv.ballot}")

        # 🟢 DEBUG: print details of installed leader and entries
        print(f"[NEWVIEW node {self.state.node_id}] installing leader={nv.ballot[1]} "
              f"for ballot={nv.ballot}, entries={len(nv.entries)}")
        for e in nv.entries:
            print(f"   ↳ seq={e.seq}, req={e.request}")

        if cmp_ballot(nv.ballot, self.state.known_max_ballot) >= 0:
            self.state.known_max_ballot = nv.ballot
            self.state.set_leader(nv.ballot[1])
            self.newview_history.append(
                {"ballot": nv.ballot, "entries": [asdict(e) for e in nv.entries]}
            )
            for en in nv.entries:
                # 🚫 Skip anything already executed or covered by checkpoint
                if en.seq <= max(self.state.exec_index, getattr(self.state, "last_checkpoint_seq", 0)):
                    continue

                e = self.state.ensure_entry(en.seq)
                e.ballot = nv.ballot
                e.request = en.request if en.request else {"type": "no-op"}
                e.status = "A"

            if nv.entries:
                self.next_seq_num = max(self.next_seq_num, max(e.seq for e in nv.entries) + 1)
            else:
                # start after our known progress to avoid reusing old seq numbers
                self.next_seq_num = max(self.next_seq_num, self.state.commit_index + 1, self.state.exec_index + 1)

            # If we just learned a leader via NEWVIEW and are marked stale, force a sync now.
            self.needs_catchup = True
            if self.state.leader_id != self.state.node_id:
                await self._maybe_sync_with_leader("newview")
                # Execute up to leader’s commit boundary in case sync populated commits
                self.state.execute_up_to()
        return {"ok": True, "node": self.state.node_id}


    async def rpc_accept(self, args):
        if self.check_fail():
            return {"result": "node_inactive"}
        msg = Accept(ballot=tuple(args["ballot"]), seq=args["seq"], request=args["request"])
        print(f"[DEBUG node {self.state.node_id}] got accept ballot={msg.ballot}, seq={msg.seq}")
        if cmp_ballot(msg.ballot, self.state.known_max_ballot) >= 0:
            self.state.known_max_ballot = msg.ballot
            e = self.state.ensure_entry(msg.seq)
            if e.ballot is None or cmp_ballot(msg.ballot, e.ballot) >= 0:
                e.ballot = msg.ballot
                e.request = msg.request
                e.status = "A"
            return asdict(Accepted(ballot=msg.ballot, seq=msg.seq, node_id=self.state.node_id))
        return {"rejected": True, "known_max": self.state.known_max_ballot}

    async def rpc_commit(self, args):
        if self.check_fail():
            return {"result": "node_inactive"}

        # 🕒 update heartbeat timer
        self.state.last_heartbeat_ms = now_ms()

        msg = Commit(ballot=tuple(args["ballot"]), seq=args["seq"], request=args["request"])
        print(f"[DEBUG node {self.state.node_id}] got commit ballot={msg.ballot}, seq={msg.seq}")

        if cmp_ballot(msg.ballot, self.state.known_max_ballot) >= 0:
            # learn/refresh leader from commit source
            self.state.set_leader(msg.ballot[1])
            self._commit_with_gap_fill(msg.seq, msg.request, ballot=msg.ballot)
            self.last_executed_seq = max(self.last_executed_seq, self.state.exec_index)

            print(f"[NODE {self.state.node_id}] committed and executed seq={msg.seq}")
            # 🟢 Optional: print debug after commit
            print(f"[DEBUG node {self.state.node_id}] commit_index={self.state.commit_index}, "
                  f"exec_index={self.state.exec_index}")

            # If this node just came back live and is stale, force a sync to catch up.
            if getattr(self, "needs_catchup", False):
                await self._maybe_sync_with_leader("commit seen")

        return {"ok": True}

    async def rpc_checkpoint(self, args):
        # Ignore checkpoints if node is marked failed for this set
        if self.failed or self.failed_until_set_end:
            return {"ok": False, "error": "node_inactive"}
        digest = args.get("digest")
        upto = args.get("upto_seq")
        if digest and upto is not None:
            snap = {
                "balances": args.get("snapshot_balances", {}),
                "last_reply": args.get("last_reply", {}),
                "upto_seq": upto,
            }
            expected = compute_digest(snap)
            if expected != digest:
                return {"ok": False, "error": "bad_digest"}
        try:
            self.apply_checkpoint(args)
            return {"ok": True}
        except Exception as e:
            return {"ok": False, "error": str(e)}

    async def rpc_get_latest_checkpoint(self, args):
        """Follower calls this on leader to fetch the latest snapshot"""
        if self.state.last_checkpoint_seq == 0:
            return {"checkpoint": None}
        ck = self.state.checkpoints.get(self.state.last_checkpoint_seq)
        return {"checkpoint": ck}

    async def rpc_client_request(self, args):
        if self.check_fail():
            return {"result": "node_inactive"}

        tx = Txn(**args)

        # 🧩 Exactly-once handling (timestamp monotonicity per client)
        prev = self.state.last_reply.get(tx.client_id)
        if prev and tx.ts <= prev[0]:
            tx.ts = prev[0] + 1
        lr = self.state.last_reply.get(tx.client_id)
        if lr and tx.ts <= lr[0]:
            return asdict(ClientReply(ballot=self.state.known_max_ballot, ts=tx.ts, result=lr[1]))

        # 🟡 Try forwarding to last-known leader
        leader = self.state.leader_id or (self.state.known_max_ballot[1] if self.state.known_max_ballot else None)
        if leader and leader != self.state.node_id:
            try:
                host, port = self.dir.peers[leader]
                c = JSONRPCClient(host, port)
                rep = await c.call("rpc_client_request", asdict(tx), timeout=3.0)
                if not rep or rep.get("result") == "node_inactive":
                    print(f"[NODE {self.state.node_id}] Known leader {leader} inactive; invalidating and electing.")
                    self.state.set_leader(None)
                else:
                    return rep
            except Exception:
                print(f"[NODE {self.state.node_id}] Forward to leader {leader} failed; starting election.")
                self.state.set_leader(None)

        # 🟠 No active leader found — start election
        if self.state.leader_id != self.state.node_id:
            await asyncio.sleep(random.uniform(0, 0.25))
            print(f"[NODE {self.state.node_id}] No active leader found — starting election.")
            await self.start_election(force=True)

        # 🟢 Ensure leadership
        if self.state.leader_id == self.state.node_id:
            # Step 1: Recover pre-existing pendings
            await self.recover_pending_entries()

            # Step 2: Replay residual post-ckpt pending entries
            pending = [
                (s, e) for s, e in sorted(self.state.accept_log.items())
                if e.status == "A" and s > self.state.exec_index
            ]
            if pending:
                print(f"[LEADER {self.state.node_id}] ⏸ Replaying {len(pending)} residual pending txns before new proposals...")
                for s, e in pending:
                    if e.status in ("C", "E") or s <= self.state.commit_index:
                        continue
                    try:
                        await self.propose_and_commit(s, Txn(**e.request))
                    except Exception as err:
                        print(f"[LEADER {self.state.node_id}] ⚠️ Replay failed for seq={s}: {err}")
                print(f"[LEADER {self.state.node_id}] ✅ Pending queue cleared.")

            # Step 2.5: Ensure all live nodes have installed NEWVIEW before new txns
            if not self.view_synced and not self.view_sync_in_progress:
                # include all configured peers + self; filter by announced live set
                targets = (self.current_live or set(self.state.peers.keys()) | {self.state.node_id})
                await self._send_newview_and_wait(targets)

        # Step 3: Propose the new transaction
        seq = self.next_seq_num
        self.next_seq_num += 1
        print(f"[LEADER {self.state.node_id}] proposing new transaction with seq={seq}, ballot={self.state.current_ballot}")

        res = await self.propose_and_commit(seq, tx)
        return asdict(ClientReply(ballot=self.state.current_ballot, ts=tx.ts, result=res))



    async def rpc_printdb(self, args):
        return {"node": self.state.node_id, "balances": self.state.balances, "exec_index": self.state.exec_index}

    async def rpc_printlog(self, args):
        log = {}
        for seq, e in sorted(self.state.accept_log.items()):
            tag = e.status
            if tag == "A":
                tag = "⏸️ pending"
            elif tag == "C":
                tag = "✅ committed"
            elif tag == "E":
                tag = "🟢 executed"
            log[seq] = {"ballot": e.ballot, "status": tag, "request": e.request}

        return {
            "node": self.state.node_id,
            "log": log,
            "commit_index": self.state.commit_index,
            "exec_index": self.state.exec_index,
        }

    async def rpc_printstatus(self, args):
        seq = int(args.get("seq", 1))
        status = self.state.accept_log.get(seq, LogEntry()).status
        return {"node": self.state.node_id, "seq": seq, "status": status}

    async def rpc_printview(self, args):
        return {"node": self.state.node_id, "views": self.newview_history}

    async def rpc_who_is_leader(self, args):
        return {"leader": self.state.leader_id}

    async def rpc_sync_request(self, args):
        if self.check_fail():
            return {"result": "node_inactive"}
        if self.state.leader_id != self.state.node_id:
            return {"redirect": self.state.leader_id}
        from_seq = int(args.get("from_seq", 1))
        upto = self.state.commit_index
        commits = []
        for s in range(from_seq, upto + 1):
            e = self.state.accept_log.get(s)
            if e and e.request is not None:
                commits.append({"seq": s, "ballot": e.ballot, "request": e.request})
            else:
                # explicit no-op filler for missing slots
                commits.append({"seq": s, "ballot": self.state.current_ballot, "request": None})
        return {
            "leader": self.state.node_id,
            "commit_index": self.state.commit_index,
            "exec_index": self.state.exec_index,
            "commits": commits,
        }

    # ---------------- Leader & Consensus ----------------

    async def start(self):
        await self.srv.start()
        self.bg_tasks.append(asyncio.create_task(self.apply_committed_loop()))
        self.bg_tasks.append(asyncio.create_task(self.heartbeat_loop()))

    async def election_loop(self):
        while True:
            await asyncio.sleep(self.state.node_timer_ms / 1000.0)
            # 🟡 Skip all activity while node is inactive
            if self.failed or self.failed_until_set_end:
                continue
            if self.state.leader_id is None:
                await self.start_election()

    async def heartbeat_loop(self):
        while True:
            await asyncio.sleep(0.8)
            # 🟡 Skip heartbeats and sync while inactive
            if self.failed or self.failed_until_set_end:
                continue

            # 🟢 Leader: send periodic heartbeats
            if self.state.leader_id == self.state.node_id:
                for nid, (h, p) in self.state.peers.items():
                    try:
                        cli = JSONRPCClient(h, p)
                        await cli.call("rpc_ping", {"leader": self.state.node_id}, timeout=1.0)
                    except Exception:
                        pass

            # 🔵 Follower: check for heartbeat timeout
            else:
                if self.state.leader_id is None:
                    # No leader yet → wait for client or prepare to start later
                    continue

                now = now_ms()
                if now - getattr(self.state, "last_heartbeat_ms", 0) > self.state.node_timer_ms:
                    print(f"[TIMEOUT node {self.state.node_id}] ❌ Leader {self.state.leader_id} "
                          f"silent for {now - self.state.last_heartbeat_ms:.0f} ms — starting election.")

                    # If too many failed elections → pause to avoid flooding
                    if self.failed_elections >= 3:
                        print(
                            f"[NODE {self.state.node_id}] ⚪ Too many failed elections ({self.failed_elections}); pausing before retry.")
                        await asyncio.sleep(self.election_max_backoff_ms / 1000.0)
                        continue

                    self.state.set_leader(None)
                    await asyncio.sleep(random.uniform(0, 0.3))  # jitter
                    await self.start_election(force=True)
                    self.state.last_heartbeat_ms = now

                else:
                    await self.sync_with_leader()

    async def start_election(self, force: bool = False):
        """Start a Paxos-style leader election with recovery of pending entries."""
        if self.failed or self.failed_until_set_end:
            return

        # 🧭 Suppress election if a recent PREPARE from another leader was seen
        if not force:
            now = now_ms()
            if now - self.state.last_prepare_seen_ms < self.state.prepare_suppress_ms:
                print(f"[DEBUG node {self.state.node_id}] ⏸️ Suppressing election (recent prepare seen).")
                return

        # 🆙 Bump ballot number
        highest_seen_round = self.state.known_max_ballot[0] if self.state.known_max_ballot else 0
        self.state.ballot_counter = max(getattr(self.state, "ballot_counter", 0), highest_seen_round)
        self.state.bump_ballot()
        b = self.state.current_ballot

        print(f"\n[ELECTION node {self.state.node_id}] 🚀 Starting new election with ballot={b}")
        print(f"[ELECTION node {self.state.node_id}] Sending PREPARE to all peers...")

        # ✅ Self-promise includes accepted entries
        local_acc = []
        for seq, e in self.state.accept_log.items():
            if e.status in ("A", "C", "E") and e.ballot is not None and e.request:
                local_acc.append((e.ballot[0], seq, e.request))

        acks = [Ack(
            ballot=b,
            accept_log=local_acc,
            checkpoint_seq=getattr(self.state, "last_checkpoint_seq", 0)
        )]

        higher_seen = False

        # --- Phase 1A: send PREPARE to peers ---
        for nid, (h, p) in self.state.peers.items():
            try:
                c = JSONRPCClient(h, p)
                res = await c.call("rpc_prepare", asdict(Prepare(ballot=b)), timeout=2.0)
                if not isinstance(res, dict):
                    continue
                if res.get("result") == "node_inactive":
                    print(f"[ELECTION node {self.state.node_id}] ⚪ node {nid} inactive; skipping.")
                    continue

                # check higher ballot
                if "ballot" in res:
                    their_b = tuple(res["ballot"])
                    if cmp_ballot(their_b, b) > 0:
                        higher_seen = True
                        self.state.known_max_ballot = max(self.state.known_max_ballot or (0, 0), their_b)
                        self.state.last_prepare_seen_ms = now_ms()
                        print(f"[ELECTION node {self.state.node_id}] 🔺 Higher ballot {their_b} seen from node {nid}; aborting election.")
                        break

                # valid promise
                if "ballot" in res and "accept_log" in res:
                    print(f"[ELECTION node {self.state.node_id}] ✅ received PROMISE from node {nid}")
                    acks.append(Ack(
                        ballot=tuple(res["ballot"]),
                        accept_log=res["accept_log"],
                        checkpoint_seq=res.get("checkpoint_seq", 0)
                    ))

            except Exception:
                continue

        if higher_seen:
            await asyncio.sleep(random.uniform(0.15, 0.45))
            return

        if len(acks) < self.state.quorum:
            print(f"[ELECTION node {self.state.node_id}] ❌ insufficient valid promises ({len(acks)}/{self.state.quorum}); backing off.")
            self.failed_elections += 1
            backoff = min(
                self.election_base_backoff_ms * (2 ** (self.failed_elections - 1)),
                self.election_max_backoff_ms
            )
            backoff *= random.uniform(0.8, 1.2)
            print(f"[ELECTION node {self.state.node_id}] 🕒 Backing off for {backoff:.0f} ms before retrying.")
            await asyncio.sleep(backoff / 1000.0)
            return

        # --- Phase 1B: become leader ---
        print(f"[ELECTION node {self.state.node_id}] 🏆 Achieved majority, elected leader!")
        self.state.set_leader(self.state.node_id)
        self.failed_elections = 0

        # ✅ determine highest checkpoint
        max_ckpt = max((getattr(ack, "checkpoint_seq", 0) for ack in acks), default=0)
        if max_ckpt > 0 and max_ckpt > getattr(self.state, "last_checkpoint_seq", 0):
            print(f"[ELECTION node {self.state.node_id}] Using checkpoint upto {max_ckpt}")
            self.state.last_checkpoint_seq = max_ckpt
            # Try to fetch and install the snapshot from any peer
            for nid, (h, p) in self.state.peers.items():
                try:
                    ck_res = await JSONRPCClient(h, p).call("rpc_get_latest_checkpoint", {}, timeout=2.0)
                    ck = ck_res.get("checkpoint") if isinstance(ck_res, dict) else None
                    if ck and ck.get("upto_seq", 0) == max_ckpt:
                        self.apply_checkpoint(ck)
                        break
                except Exception:
                    continue

        # --- Merge accept logs ---
        merged: dict[int, tuple[int, dict]] = {}
        max_seq = 0
        print(f"[ELECTION node {self.state.node_id}] merging accept logs from promises...")
        for ack in acks:
            for (acc_n, seq, val) in ack.accept_log:
                max_seq = max(max_seq, seq)
                if seq not in merged or acc_n > merged[seq][0]:
                    merged[seq] = (acc_n, val)

        print(f"[ELECTION node {self.state.node_id}] merged accepted summary:")
        for seq, (acc_n, val) in merged.items():
            print(f"   ↳ seq={seq}, highest_acc_num={acc_n}, val={val}")

        # --- 🔍 Reconcile and promote pending entries ---
        recovered = {}
        for seq, (acc_n, val) in merged.items():
            if seq <= max(self.state.exec_index, self.state.commit_index, self.state.last_checkpoint_seq):
                continue
            local_entry = self.state.accept_log.get(seq)
            if local_entry and local_entry.status in ("A", "P"):
                recovered[seq] = (b[0], local_entry.request)
            else:
                recovered[seq] = (acc_n, val)
        merged.update(recovered)

        # --- include both post-checkpoint and pre-checkpoint pending/committed entries ---
        entries = []
        for s, (_, val) in sorted(merged.items()):
            # include anything above checkpoint
            if s > max_ckpt:
                entries.append(NewViewEntry(seq=s, request=val))

        nv = NewView(ballot=b, entries=entries)
        nv.checkpoint_seq = max_ckpt
        await self.broadcast_newview(nv)
        # wait for all live nodes to ack NEWVIEW before serving clients
        await self._send_newview_and_wait(self.current_live or set(self.state.peers.keys()) | {self.state.node_id})

        # --- Announce leadership ---
        for nid, (h, p) in self.state.peers.items():
            try:
                c = JSONRPCClient(h, p)
                await c.call("rpc_announce_leader", {"leader": self.state.node_id})
            except Exception:
                continue

        # --- 🔁 Replay recovered entries ---
        for en in entries:
            if not en.request or en.request.get("type") == "no-op":
                continue
            print(f"[RECOVER leader {self.state.node_id}] 🔁 Re-proposing recovered seq={en.seq}")
            e = self.state.ensure_entry(en.seq)
            e.ballot = b
            e.request = en.request
            if e.status != "E":
                e.status = "A"
            await self.propose_and_commit(en.seq, Txn(**en.request), force=True)

        self.state.execute_up_to()
        self.last_executed_seq = self.state.exec_index
        # ensure next_seq_num moves past any already committed/executed slots
        self.next_seq_num = max(max_seq + 1, self.state.commit_index + 1, self.state.exec_index + 1)

        # 🧹 recover residual pendings
        await self.recover_pending_entries()
        print(f"[ELECTION node {self.state.node_id}] ✅ Recovery replay complete; next_seq={self.next_seq_num}")




    async def broadcast_newview(self, nv: NewView):
        payload = {"ballot": nv.ballot, "entries": [asdict(e) for e in nv.entries]}
        for nid, (h, p) in self.state.peers.items():
            try:
                await JSONRPCClient(h, p).call("rpc_newview", payload, timeout=2.0)
            except Exception:
                pass

    async def _send_newview_and_wait(self, live_ids: set[int]):
        """
        Send NEWVIEW with full accepted log to all live followers and wait for acks
        before serving client requests.
        """
        self.view_sync_in_progress = True
        self.view_synced = False
        self.view_sync_ballot = self.state.current_ballot
        # expected acks are all live nodes except self
        self.expected_view_acks = set(int(n) for n in live_ids if int(n) != self.state.node_id)
        self.received_view_acks = set()
        skip_acks: set[int] = set()  # nodes we stop waiting on (failed/unreachable)
        failure_counts: dict[int, int] = {}

        if not self.expected_view_acks:
            self.view_synced = True
            self.view_sync_in_progress = False
            return

        entries = self._build_newview_entries()
        nv = NewView(ballot=self.state.current_ballot, entries=entries)
        payload = {"ballot": nv.ballot, "entries": [asdict(e) for e in nv.entries]}

        attempts = 0
        while attempts < 5:
            remaining = self.expected_view_acks - self.received_view_acks - skip_acks
            if not remaining:
                break
            for nid in list(remaining):
                if nid not in self.state.peers:
                    skip_acks.add(nid)
                    continue
                h, p = self.state.peers[nid]
                try:
                    res = await JSONRPCClient(h, p).call("rpc_newview", payload, timeout=2.0)
                    if isinstance(res, dict) and res.get("node") == nid:
                        self.received_view_acks.add(nid)
                        failure_counts.pop(nid, None)
                        continue
                    # Treat explicitly inactive peers as optional: they'll resync on recovery.
                    if isinstance(res, dict) and res.get("result") == "node_inactive":
                        skip_acks.add(nid)
                except Exception:
                    failure_counts[nid] = failure_counts.get(nid, 0) + 1
                    # After repeated failures, stop blocking progress on this follower.
                    if failure_counts[nid] >= 3:
                        skip_acks.add(nid)
            attempts += 1
            effective_expected = self.expected_view_acks - skip_acks
            if self.received_view_acks != effective_expected:
                await asyncio.sleep(0.2)

        # Update expected_view_acks to reflect any skipped peers so later debug prints stay consistent.
        self.expected_view_acks -= skip_acks
        self.view_synced = self.received_view_acks == self.expected_view_acks
        self.view_sync_in_progress = False

    def _predict_result(self, req: dict) -> str:
        s = req["sender"]
        amt = int(req["amount"])
        return "ok" if self.state.balances.get(s, 0) >= amt else "failed"

    async def propose_and_commit(self, seq: int, tx: Txn, force: bool = False) -> str:
        """
        Propose a new transaction and try to reach consensus.
        - Commits and executes only if quorum (majority) accepts.
        - Keeps 'accepted' entries for recovery if quorum not reached.
        """
        # If live quorum is not available (e.g., not enough active peers), fail fast without logging.
        # current_live is populated from rpc_begin_set
        active = 1 + len([nid for nid in self.state.peers if nid in getattr(self, "current_live", set())])
        if active < self.state.quorum:
            print(f"[NODE {self.state.node_id}] ⚠️ quorum unavailable at proposal time ({active}/{self.state.quorum}); "
                  f"fast-failing request {tx}")
            return "retry"

        # ⏸️ Do not serve clients until NEWVIEW has been acknowledged by all live nodes
        if self.state.leader_id == self.state.node_id and not self.view_synced:
            if not self.view_sync_in_progress:
                await self._send_newview_and_wait(self.current_live or set(self.state.peers.keys()) | {self.state.node_id})
            if not self.view_synced:
                print(f"[LEADER {self.state.node_id}] waiting for NEWVIEW acks from {self.expected_view_acks - self.received_view_acks}")
                return "retry"

        # 🔒 Exactly-once gate before proposing: if already seen, return cached result
        key = (tx.client_id, tx.ts)
        if not force and (key in self._seen_keys_from_log() or self._is_tx_already_processed(asdict(tx))):
            prev = self.state.last_reply.get(tx.client_id)
            result = prev[1] if prev else "ok"
            print(f"[LEADER {self.state.node_id}] skipping duplicate proposal for {key}, returning cached={result}")
            return result

        e = self.state.ensure_entry(seq)
        e.ballot = self.state.current_ballot
        e.request = asdict(tx)
        if not (force and e.status == "E"):
            e.status = "A"   # mark as accepted locally

        acc = Accept(ballot=self.state.current_ballot, seq=seq, request=asdict(tx))
        accepted = 1  # self-acceptance
        total_peers = len(self.state.peers) + 1

        for nid, (h, p) in self.state.peers.items():
            try:
                res = await JSONRPCClient(h, p).call("rpc_accept", asdict(acc), timeout=2.0)
                if res and res.get("node_id"):
                    accepted += 1
            except Exception:
                pass

        # ✅ Check for quorum
        if accepted >= self.state.quorum:
            # Leader reached quorum — commit and execute locally first
            self._commit_with_gap_fill(seq, asdict(tx), ballot=self.state.current_ballot)

            result = self._predict_result(asdict(tx))
            self.state.last_reply[tx.client_id] = (tx.ts, result)

            print(f"[NODE {self.state.node_id}] ✅ quorum reached ({accepted}/{total_peers}); committed and executed seq={seq}")

            # Broadcast commit to followers
            com = Commit(ballot=self.state.current_ballot, seq=seq, request=asdict(tx))
            await self.broadcast_commit(com)

            return result

        # ❌ Not enough accepts — keep entry for later recovery
        e.status = "A"
        print(f"[NODE {self.state.node_id}] ⚠️ quorum not reached ({accepted}/{total_peers}) for seq={seq}; "
              f"keeping accepted entry for recovery.")

        # We don't execute or advance commit_index here; entry remains in log
        return "pending"


    async def broadcast_commit(self, com: Commit):
        for nid, (h, p) in self.state.peers.items():
            try:
                await JSONRPCClient(h, p).call("rpc_commit", asdict(com), timeout=2.0)
            except Exception:
                pass

    async def recover_pending_entries(self):
        """
        Recover any accepted-but-uncommitted entries:
        - For entries with seq > exec_index: replay at the same sequence.
        - For entries with seq <= exec_index (pre-checkpoint accepted-only): re-sequence
          them *after* the checkpoint and propose as fresh instances to preserve safety.
        - Ensures that pre-ckpt entries are only replayed once (no duplicates).
        """
        if self.state.leader_id != self.state.node_id:
            return  # only the leader replays

        # Partition pending entries
        older: List[Tuple[int, LogEntry]] = []
        newer: List[Tuple[int, LogEntry]] = []
        for s, e in sorted(self.state.accept_log.items()):
            if e.status == "A":
                # ✅ Skip if already replayed before
                if getattr(e, "replayed", False):
                    continue
                if s <= max(self.state.exec_index, self.state.commit_index, self.state.last_checkpoint_seq):
                    older.append((s, e))
                else:
                    newer.append((s, e))

        if not older and not newer:
            return

        print(f"[LEADER {self.state.node_id}] 🧩 recovery sweep: "
              f"{len(older)} pre-ckpt pendings, {len(newer)} post-ckpt pendings")

        # Seed seen_keys with everything already in log AND executed replies
        seen_keys = self._seen_keys_from_log()
        for cid, (ts, _) in self.state.last_reply.items():
            seen_keys.add((cid, ts))

        # 1️⃣ Re-sequence pre-ckpt pendings
        for old_seq, e in older:
            # ✅ Double guard (skip if marked)
            if getattr(e, "replayed", False):
                continue
            key = None
            if e.request:
                key = (e.request.get("client_id"), e.request.get("ts"))
            if key and key in seen_keys:
                e.replayed = True
                e.status = "E"
                continue
            if self._is_tx_already_processed(e.request):
                e.replayed = True
                e.status = "E"
                continue
            if key and key in seen_keys:
                e.replayed = True
                e.status = "E"
                continue
            if key:
                seen_keys.add(key)
            try:
                tx = Txn(**e.request)
                seq = max(self.next_seq_num,
                          self.state.commit_index + 1,
                          self.state.exec_index + 1)
                self.next_seq_num = seq + 1

                # Create a fresh entry for the new sequence
                le = self.state.ensure_entry(seq)
                le.ballot = self.state.current_ballot
                le.request = e.request
                le.status = "A"

                # ✅ Mark original as replayed immediately so it won't appear again
                e.replayed = True

                print(f"[LEADER {self.state.node_id}] 🔁 re-sequencing pre-ckpt pending "
                      f"(old_seq≤{self.state.exec_index}) as new seq={seq}: {e.request}")
                await self.propose_and_commit(seq, tx)
            except Exception as err:
                print(f"[LEADER {self.state.node_id}] ⚠️ re-sequence replay failed: {err}")

        # 2️⃣ Replay post-ckpt pendings (same-seq replay)
        for s, e in newer:
            # ✅ Skip if already replayed or committed
            if getattr(e, "replayed", False):
                continue
            if e.status in ("C", "E") or s <= self.state.commit_index:
                continue
            key = None
            if e.request:
                key = (e.request.get("client_id"), e.request.get("ts"))
            if key and key in seen_keys:
                e.replayed = True
                e.status = "E"
                continue
            if self._is_tx_already_processed(e.request):
                e.replayed = True
                e.status = "E"
                continue
            if key and key in seen_keys:
                e.replayed = True
                e.status = "E"
                continue
            if key:
                seen_keys.add(key)
            try:
                tx = Txn(**e.request)
                print(f"[LEADER {self.state.node_id}] 🔁 replaying pending seq={s}: {e.request}")
                await self.propose_and_commit(s, tx)

                # ✅ Mark as replayed once successfully proposed
                e.replayed = True
            except Exception as err:
                print(f"[LEADER {self.state.node_id}] ⚠️ replay failed for seq={s}: {err}")

        print(f"[LEADER {self.state.node_id}] ✅ recovery sweep complete.")



    # ---------------- Follower sync ----------------

    async def sync_with_leader(self):
        leader = self.state.leader_id
        if not leader or leader == self.state.node_id:
            return
        if leader not in self.dir.peers:
            return
        # Full resync if flagged (e.g., node missed previous sets without checkpoint)
        if getattr(self, "force_full_sync", False):
            from_seq = 1
        else:
            from_seq = max(self.state.exec_index + 1, self.state.last_checkpoint_seq + 1, 1)
        try:
            h, p = self.dir.peers[leader]
            c = JSONRPCClient(h, p)
            # Try to pull latest checkpoint first
            ck_res = await c.call("rpc_get_latest_checkpoint", {}, timeout=2.0)
            if ck_res and ck_res.get("checkpoint"):
                ck = ck_res["checkpoint"]
                if ck and ck.get("upto_seq", 0) > self.state.last_checkpoint_seq:
                    self.apply_checkpoint(ck)
                    from_seq = max(self.state.exec_index + 1, self.state.last_checkpoint_seq + 1, 1)
            res = await c.call(
                "rpc_sync_request",
                {"from_seq": from_seq, "known_max_ballot": self.state.known_max_ballot},
                timeout=2.0,
            )
            if not isinstance(res, dict):
                return
            if "redirect" in res and res["redirect"]:
                self.state.set_leader(res["redirect"])
                return
            commits = res.get("commits", [])
            leader_commit = res.get("commit_index", self.state.commit_index)
            if leader_commit and leader_commit >= from_seq:
                for item in sorted(commits, key=lambda x: x["seq"]):
                    seq = int(item["seq"])
                    req = item.get("request")
                    ballot = tuple(item["ballot"]) if item.get("ballot") else self.state.current_ballot
                    self._commit_with_gap_fill(seq, req, ballot=ballot)
                # align commit_index with leader's advertised commit boundary
                self.state.commit_index = max(self.state.commit_index, leader_commit)
                # Execute everything up to commit_index, force-applying any stragglers
                self.state.execute_up_to()
                self.last_executed_seq = self.state.exec_index
                self.force_full_sync = False
        except Exception as e:
            print(f"[DEBUG node {self.state.node_id}] sync_with_leader failed: {e}")

    async def fetch_latest_checkpoint(self):
        """Called by followers to get leader’s most recent checkpoint snapshot."""
        leader = self.state.leader_id
        if not leader or leader == self.state.node_id:
            return

        if leader not in self.dir.peers:
            print(f"[NODE {self.state.node_id}] ⚠️ Leader {leader} unknown in directory.")
            return

        h, p = self.dir.peers[leader]
        cli = JSONRPCClient(h, p)
        try:
            res = await cli.call("rpc_get_latest_checkpoint", {}, timeout=3.0)
            if res and res.get("checkpoint"):
                ck = res["checkpoint"]
                print(f"[NODE {self.state.node_id}] 🟢 Received checkpoint upto={ck.get('upto_seq')}")
                await self.rpc_checkpoint(ck)
            else:
                print(f"[NODE {self.state.node_id}] ⚪ No checkpoint found on leader.")
        except Exception as e:
            print(f"[NODE {self.state.node_id}] ⚠️ Failed to fetch checkpoint from leader: {e}")



# ---------------- main ----------------
async def amain():
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", type=int)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--peers", type=str, default="")
    ap.add_argument("--node_timer_ms", type=int, default=1500)
    ap.add_argument("--prepare_suppress_ms", type=int, default=350)
    ap.add_argument("--client_timeout_ms", type=int, default=600)
    ap.add_argument("--checkpoint_interval", type=int, default=10)
    args = ap.parse_args()

    args.node_timer_ms += random.randint(-600, 600)
    peers = [p for p in args.peers.split(",") if p.strip()]
    node = Node(
        node_id=args.id or 0,
        host=args.host,
        port=args.port,
        peer_addrs=peers,
        node_timer_ms=args.node_timer_ms,
        prepare_suppress_ms=args.prepare_suppress_ms,
        client_timeout_ms=args.client_timeout_ms,
        checkpoint_interval=args.checkpoint_interval,
    )
    await node.start()
    print(f"[node {node.state.node_id}] listening on {args.host}:{args.port} with peers {node.state.peers}")
    while True:
        await asyncio.sleep(3600)


if __name__ == "__main__":
    asyncio.run(amain())

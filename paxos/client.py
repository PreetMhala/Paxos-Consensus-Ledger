from __future__ import annotations
import asyncio
from dataclasses import asdict
from typing import List, Tuple, Dict
from .transport import JSONRPCClient
from .messages import Txn, now_ms


def parse_txn(s: str, client_id: str, ts: int) -> Txn:
    s = s.strip()

    # Case 1: Standard format "A->B:2"
    if "->" in s and ":" in s:
        path, amt = s.split(":")
        sender, receiver = path.split("->")
        return Txn(
            sender=sender.strip(),
            receiver=receiver.strip(),
            amount=int(amt),
            client_id=client_id,
            ts=ts,
        )

    # Case 2: Tuple-like format "(A, J, 3)" or "A,J,3"
    s = s.replace("(", "").replace(")", "").replace(" ", "")
    parts = s.split(",")
    if len(parts) == 3:
        sender, receiver, amt = parts
        return Txn(
            sender=sender.strip(),
            receiver=receiver.strip(),
            amount=int(amt),
            client_id=client_id,
            ts=ts,
        )

    raise ValueError(f"Unrecognized transaction format: {s}")


class ClientManager:
    def __init__(self, nodes: List[Tuple[str, int]], timeout_ms: int = 600, base_port: int = 5001):
        self.base_port = base_port
        self.nodes = nodes
        self.node_ids = [self._port_to_id(p) for _, p in nodes]
        self.clients: List[str] = [f"c{i}" for i in range(1, 11)]
        self.timeout_ms = timeout_ms
        # persist across calls
        self.ts_counter: Dict[str, int] = {cid: 0 for cid in self.clients}
        self.leader_hint = 0  # remember the last successful leader index
        self.last_leader_id = None  # remember across sets

    def _port_to_id(self, port: int) -> int:
        return port - self.base_port + 1

    def update_live_nodes(self, nodes: List[Tuple[str, int]]):
        """Update the active node list for the current set, preserving leader hint if possible."""
        self.nodes = nodes
        self.node_ids = [self._port_to_id(p) for _, p in nodes]
        if self.last_leader_id in self.node_ids:
            self.leader_hint = self.node_ids.index(self.last_leader_id)
        else:
            self.leader_hint = 0

    async def send_one(self, idx: int, tline: str):
        """
        Send one transaction to the cluster.
        - Try the last known leader first.
        - If no reply (timeout or inactive), broadcast to all nodes.
        - Ensures partially live nodes still record the transaction.
        - Never aborts an entire set on quorum loss.
        """
        cid = self.clients[idx % len(self.clients)]
        self.ts_counter[cid] += 1
        ts = self.ts_counter[cid]
        tx = parse_txn(tline, cid, ts)

        # 1️⃣ Try last known leader first
        i = self.leader_hint or 0
        host, port = self.nodes[i]
        target_id = self._port_to_id(port)
        cli = JSONRPCClient(host, port)
        print(f"[CLIENT] sending {tline} to known leader node {target_id} ({host}:{port})")

        try:
            rep = await cli.call("rpc_client_request", asdict(tx), timeout=self.timeout_ms / 1000.0)

            if rep is None or rep.get("result") == "node_inactive":
                print(f"[CLIENT] Node {i + 1} inactive — will broadcast.")
                raise TimeoutError("inactive")

            print(f"[CLIENT] success on node {target_id}: {rep}")

            # ✅ Update leader hint based on ballot leader id, if present
            if rep and "ballot" in rep and isinstance(rep["ballot"], list) and len(rep["ballot"]) >= 2:
                leader_id = rep["ballot"][1]
                self.last_leader_id = leader_id
                if leader_id in self.node_ids:
                    self.leader_hint = self.node_ids.index(leader_id)
                else:
                    self.leader_hint = i
            return rep

        except Exception as e:
            print(f"[CLIENT] failed on node {i + 1}: {e}")

        # 2️⃣ Retry by broadcasting to all nodes
        print(f"[CLIENT] Timer expired. Broadcasting {tline} to all nodes...")

        success = False
        last_partial = None

        for j, (h, p) in enumerate(self.nodes):
            try:
                c = JSONRPCClient(h, p)
                rep = await c.call("rpc_client_request", asdict(tx), timeout=self.timeout_ms / 1000.0)
                if rep and rep.get("result") not in (None, "node_inactive"):
                    print(f"[CLIENT] broadcast success on node {self._port_to_id(p)} ({h}:{p}): {rep}")
                    if rep and "ballot" in rep and isinstance(rep["ballot"], list) and len(rep["ballot"]) >= 2:
                        leader_id = rep["ballot"][1]
                        self.last_leader_id = leader_id
                        if leader_id in self.node_ids:
                            self.leader_hint = self.node_ids.index(leader_id)
                        else:
                            self.leader_hint = j
                    else:
                        self.leader_hint = j
                    success = True
                    return rep
                else:
                    last_partial = rep
            except Exception as e:
                print(f"[CLIENT] broadcast error from node {j + 1}: {e}")
                continue

        # 3️⃣ Handle case where no success occurred
        if not success:
            print(f"[CLIENT] ❗ Broadcast failed for {tline}. No quorum reached, "
                  f"but any live nodes may still retain the transaction for recovery.")
            # ✅ Always return a placeholder to maintain control flow
            return {
                "result": "tentative",
                "tx": asdict(tx),
                "note": "no quorum, retained on live nodes"
            }

    async def submit_set(self, transactions: List[str]):
        """
        Sequentially submit all transactions in a given set.
        """
        results = []
        for i, t in enumerate(transactions):
            # handle special LF (leader failure) command
            if t.strip() == "LF":
                print("[CLIENT] Triggering Leader Failure (LF)")
                await self.fail_leader()
                continue
            rep = await self.send_one(i, t)
            results.append(rep)
        return results

    async def fail_leader(self):
        """
        Simulate leader failure by sending an RPC to the current leader node.
        """
        if self.leader_hint is None or self.leader_hint >= len(self.nodes):
            print("[CLIENT] No leader known yet — skipping LF command.")
            return
        host, port = self.nodes[self.leader_hint]
        cli = JSONRPCClient(host, port)
        try:
            print(f"[CLIENT] Sending fail command to leader node {self.leader_hint + 1} ({host}:{port})")
            await cli.call("rpc_fail_leader", {}, timeout=1.0)
            print(f"[CLIENT] Leader node {self.leader_hint + 1} failed temporarily.")
            self.last_leader_id = None
        except Exception as e:
            print(f"[CLIENT] Failed to contact leader for LF: {e}")

    # 🧱 NEW METHOD BELOW ------------------------------------------------------

    async def propose_noop_fence(self):
        """
        Propose a no-op 'fence' transaction that acts as a Paxos barrier.
        Guarantees all previous transactions are committed & executed
        before the next 'printdb' or test-set transition.
        """
        fence_tx = {
            "sender": "FENCE",
            "receiver": "FENCE",
            "amount": 0,
            "client_id": "fence",
            "ts": int(now_ms()),
        }

        # Try the last known leader first
        i = self.leader_hint or 0
        host, port = self.nodes[i]
        cli = JSONRPCClient(host, port)
        print(f"[CLIENT] Proposing FENCE (no-op) to node {i + 1} ({host}:{port})")

        try:
            rep = await cli.call("rpc_client_request", fence_tx, timeout=self.timeout_ms / 1000.0)
            if rep and rep.get("result") == "ok":
                print(f"[CLIENT] Fence committed via node {i + 1}")
                return rep
            else:
                raise TimeoutError("Fence failed, retrying")
        except Exception as e:
            print(f"[CLIENT] Fence failed on node {i + 1}: {e}")

        # Retry broadcast if leader unavailable
        for j, (h, p) in enumerate(self.nodes):
            try:
                c = JSONRPCClient(h, p)
                rep = await c.call("rpc_client_request", fence_tx, timeout=self.timeout_ms / 1000.0)
                if rep and rep.get("result") == "ok":
                    print(f"[CLIENT] Fence committed via node {j + 1}")
                    self.leader_hint = j
                    return rep
            except Exception:
                continue

        print("[CLIENT] ❗ Fence proposal failed to reach quorum — cluster may be recovering.")
        return None

from __future__ import annotations
import argparse, csv, asyncio
from typing import List, Tuple
import re

from paxos.transport import JSONRPCClient
from paxos.messages import *


# ---------------------- CSV Parsing Helpers ----------------------

def parse_livenodes(s: str) -> List[int]:
    if not s or s.strip() == "":
        # if empty, assume all 5 nodes are live
        return [1, 2, 3, 4, 5]

    s = s.strip().replace("[", "").replace("]", "").replace("n", "").replace(" ", "")
    parts = [p for p in s.split(",") if p]
    try:
        return [int(x) for x in parts]
    except ValueError:
        # fallback for malformed separators
        parts = s.replace("|", ",").split(",")
        return [int(x) for x in parts if x.isdigit()]


def parse_txn_list(s: str) -> List[str]:
    return [x.strip() for x in s.strip().split(";") if x.strip()]


def group_sets(rows):
    """
    Groups CSV rows by set number.
    Example:
      1,"(A, J, 3)","[n1, n2, n3, n4, n5]"
       ,"(C, D, 1)",
       ,"(B, E, 4)",
      2,"(B, I, 2)","[n1, n2, n3, n4]"
       ,"(J, C, 4)",
    will become:
      [
        {"Set Number": "1", "Transactions": ["(A, J, 3)", "(C, D, 1)", "(B, E, 4)"], "Live Nodes": "[n1, n2, n3, n4, n5]"},
        {"Set Number": "2", "Transactions": ["(B, I, 2)", "(J, C, 4)"], "Live Nodes": "[n1, n2, n3, n4]"}
      ]
    """
    sets = []
    current = None

    for r in rows:
        set_no = (r.get("Set Number") or "").strip()
        txn = (r.get("Transactions") or "").strip()
        live = (r.get("Live Nodes") or "").strip()

        if set_no:  # new set begins
            if current:
                sets.append(current)
            current = {"Set Number": set_no, "Transactions": [], "Live Nodes": live}
        if current and txn:
            current["Transactions"].append(txn)
    if current:
        sets.append(current)
    return sets


# ---------------------- RPC Utilities ----------------------

async def ask(node: Tuple[str, int], method: str, args: dict, timeout=2.0):
    cli = JSONRPCClient(*node)
    try:
        return await cli.call(method, args, timeout=timeout)
    except Exception as e:
        return {"error": str(e)}


async def printdb(nodes: List[Tuple[str, int]]):
    for n in nodes:
        r = await ask(n, "rpc_printdb", {})
        print(f"node{r.get('node','?')}: balances={r.get('balances')} exec={r.get('exec_index')}")


async def printlog(nodes: List[Tuple[str, int]]):
    for n in nodes:
        r = await ask(n, "rpc_printlog", {})
        if not isinstance(r, dict):
            print(f"--- node ? log (unreachable) ---")
            continue
        nid = r.get("node", "?")
        print(f"--- node {nid} log (commit={r.get('commit_index')} exec={r.get('exec_index')}) ---")
        log = r.get("log", {})
        for seq in sorted(int(k) for k in log.keys()):
            e = log[str(seq)]
            print(f"s{seq} b={tuple(e['ballot']) if e['ballot'] else None} {e['status']} req={e['request']}")


async def printstatus(nodes: List[Tuple[str, int]], seq: int):
    out = []
    for n in nodes:
        r = await ask(n, "rpc_printstatus", {"seq": seq})
        out.append((r.get("node", "?"), r.get("status", "?")))
    print(f"seq {seq}: " + " ".join([f"n{nid}:{st}" for nid, st in out]))


async def printview(nodes: List[Tuple[str, int]]):
    for n in nodes:
        r = await ask(n, "rpc_printview", {})
        print(f"node{r.get('node', '?')}: views={r.get('views', [])}")


async def fail_leader(nodes: List[Tuple[str, int]]):
    print("[CLIENT] Triggering Leader Failure (LF)")
    for n in nodes:
        try:
            await ask(n, "rpc_fail_leader", {})
        except Exception:
            pass
    print("[CLIENT] Leader failure simulated successfully.\n")


# ---------------------- Main Runner ----------------------

async def run_sets(csv_path: str, base_port: int = 5001):
    # nodes assumed to be listening: 127.0.0.1:5001..5005
    all_nodes = [("127.0.0.1", base_port + i) for i in range(5)]

    with open(csv_path, newline="") as f:
        rd = csv.DictReader(f)
        sets = group_sets(rd)

    from paxos.client import ClientManager

    # Create one client manager and reuse across sets; update live nodes each set
    cm = ClientManager(all_nodes, base_port=base_port)

    last_leader_id = None

    for row in sets:
        txs = row["Transactions"]
        live_ids = parse_livenodes(row["Live Nodes"])
        live_nodes = [all_nodes[i - 1] for i in live_ids]

        print(f"\n=== Set {row['Set Number']} live={live_ids} txs={txs} ===")

        # 🧩 Inform all nodes about the live configuration
        for n in all_nodes:
            await ask(n, "rpc_begin_set", {"live_ids": live_ids})
        await asyncio.sleep(0.5)  # allow elections to stabilize

        # Update live nodes and carry over last known leader across sets
        cm.update_live_nodes(live_nodes)
        if last_leader_id in live_ids:
            try:
                cm.leader_hint = live_ids.index(last_leader_id)
            except ValueError:
                cm.leader_hint = 0

        try:
            results = []
            for i, t in enumerate(txs):
                if t == "LF":
                    await fail_leader(live_nodes)
                    cm.leader_hint = (cm.leader_hint + 1) % len(live_nodes)
                    cm.last_leader_id = None
                    print(f"[CLIENT] Switching leader hint → node {cm.leader_hint + 1} (new leader assumed)")
                    continue

                # Send transaction to cluster
                # Send transaction to cluster
                rep = await cm.send_one(i, t)
                # Track last leader id from ballot if present
                if rep and isinstance(rep, dict) and "ballot" in rep and isinstance(rep["ballot"], list) and len(rep["ballot"]) >= 2:
                    last_leader_id = rep["ballot"][1]
                results.append(rep)

                # 🧩 Immediately print DB state after every committed transaction
                print(f"\n[AFTER TX {i + 1}  →  {t}]")
                await printdb(live_nodes)
                print("--------------------------------------------------------\n")

            print("Set committed replies:", results)

        except Exception as e:
            print(f"[ERROR] Set {row['Set Number']} submission failed: {e}")

        # Manual debugging interface
        while True:
            cmd = input("(commands: printdb|printlog|printstatus <seq>|printview|continue|failleader)> ").strip()
            if cmd == "printdb":
                await printdb(live_nodes)
            elif cmd == "printlog":
                await printlog(live_nodes)
            elif cmd.startswith("printstatus"):
                parts = cmd.split()
                if len(parts) == 2 and parts[1].isdigit():
                    await printstatus(live_nodes, int(parts[1]))
                else:
                    print("usage: printstatus <seq>")
            elif cmd == "printview":
                await printview(live_nodes)
            elif cmd == "failleader":
                await fail_leader(live_nodes)
            elif cmd == "continue":
                break
            else:
                print("unknown cmd")


# ---------------------- Entrypoint ----------------------

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("csv", help="CSV file with Set,Transactions,LiveNodes columns")
    ap.add_argument("--base_port", type=int, default=5001)
    args = ap.parse_args()
    asyncio.run(run_sets(args.csv, args.base_port))

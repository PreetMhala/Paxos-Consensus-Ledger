# Paxos Bank - Distributed Banking System
### CSE 535 - Distributed Systems Project 1

**Author:** Prit Mhala  

---

## 📖 Project Description
**Paxos Bank** is a distributed, fault-tolerant banking application built using the **Multi-Paxos consensus algorithm**. The system allows multiple clients to perform concurrent money transfers between accounts while ensuring strong consistency across a cluster of 5 nodes. It handles network partitions, message delays, and leader failures gracefully, ensuring that all live nodes maintain a consistent ledger of transactions.

This implementation features:
*   **Multi-Paxos Consensus:** Efficient leader-based consensus with `Prepare`, `Promise`, `Accept`, and `Commit` phases.
*   **Leader Election:** Dynamic leader election with randomized backoff and "Heartbeat" mechanisms to detect failures.
*   **Log Replication:** Consistent log replication ensuring all replicas agree on the order of transactions.
*   **State Machine Replication:** Application of committed transactions to a local state (balances) in a deterministic order.
*   **Failure Recovery:**
    *   **Checkpointing:** Periodic snapshots to truncate logs and speed up recovery.
    *   **Catch-up Mechanism:** Nodes rejoining the cluster can fetch missing log entries or full checkpoints from the leader.
    *   **NewView Protocol:** A View Change mechanism (`rpc_newview`) to seamlessly transition value generation to a new leader.

### 🔄 Transaction Workflow

```mermaid
graph LR
    style C fill:#f9f,stroke:#333,stroke-width:2px,color:black
    style L fill:#ff9,stroke:#333,stroke-width:2px,color:black
    style F fill:#9cf,stroke:#333,stroke-width:2px,color:black
    style DB fill:#eee,stroke:#333,stroke-width:2px,color:black

    C[Client] -->|1. Request| L{Leader Node}

    subgraph Cluster [Paxos Cluster]
        L -->|2. Propose| F[Follower Nodes]
        F -->|3. Accepted| L
        L -->|4. Commit| F
        L -->|5. Execute| DB[(Ledger)]
        F -.->|Apply| DB
    end

    L -->|6. Reply| C
```

---

## 🛠 Design & Implementation
The system is implemented in **Python 3** using `asyncio` for asynchronous I/O and non-blocking concurrency. Network communication is handled via a custom **JSON-RPC over TCP** protocol, designed for simplicity and performance.

### 1. Architecture
*   **Nodes:** 5 independent processes (replicas), each running a Paxos instance and a State Machine (Banking Ledger).
*   **Communication:** Fully connected mesh network (TCP). Messages are length-prefixed JSON.
*   **Clients:** Clients communicate with the cluster via the `ClientManager`, which automatically finds the current leader and retries requests on failure.

### 2. Components
*   **`paxos/node.py`**: The core logic implementing Multi-Paxos. Handles RPCs, state transitions, and the main event loop.
*   **`paxos/transport.py`**: Lightweight `JSONRPCServer` and `JSONRPCClient` using `asyncio`.
*   **`paxos/state.py`**: Manages the accepted log, committed index, and the application state (balances).
*   **`paxos/messages.py`**: Dataclasses for Paxos messages (`Prepare`, `Accept`, `Commit`, `NewView`, etc.).
*   **`paxos/client.py`**: Client logic to drive the system, retrying transactions and handling leader redirection.

### 3. Key Design Choices
*   **Zero External Dependencies**: The entire project uses only Python's standard library, ensuring easy portability and setup.
*   **Gap Filling**: If a node receives a commit for sequence `N+1` but is missing `N`, it fills the gap to maintain log contiguity (`_commit_with_gap_fill`).
*   **Optimistic Leader Access**: Clients cache the last known leader and send requests directly there. If the leader fails, they broadcast to find the new leader.
*   **Graceful Shutdown/Failure**: The `runner.py` can simulate "Leader Failure" (`LF`) commands to test the cluster's ability to elect a new leader and continue processing.

---

## 🚀 How to Run

### Prerequisites
*   Python 3.8+
*   No external libraries required.

### 1️⃣ Start the Cluster (Terminal 1)
Run the following block of commands in your first terminal. This starts all 5 nodes listening on ports 5001-5005.

```bash
python -m paxos.node --port 5004 --peers 127.0.0.1:5001,127.0.0.1:5002,127.0.0.1:5003,127.0.0.1:5005 &
python -m paxos.node --port 5001 --peers 127.0.0.1:5002,127.0.0.1:5003,127.0.0.1:5004,127.0.0.1:5005 &
python -m paxos.node --port 5002 --peers 127.0.0.1:5001,127.0.0.1:5003,127.0.0.1:5004,127.0.0.1:5005 &
python -m paxos.node --port 5003 --peers 127.0.0.1:5001,127.0.0.1:5002,127.0.0.1:5004,127.0.0.1:5005 &
python -m paxos.node --port 5005 --peers 127.0.0.1:5001,127.0.0.1:5002,127.0.0.1:5003,127.0.0.1:5004 &
wait
```

### 2️⃣ Run Test Cases (Terminal 2)
In a second terminal, executing the runner will process the test cases defined in the CSV file. The runner simulates client transactions and network conditions (e.g., partitioned nodes).

```bash
# Note: The CSV file path is now in the tests/ directory
python runner.py tests/CSE535-F25-Project-1-Testcases.csv
```

### Interactive Commands
While the runner is active or paused, you can use the following debug commands in the client terminal:
*   `printdb`: Show current balances on all live nodes.
*   `printlog`: Dump the Paxos log of all live nodes.
*   `printstatus <seq>`: Check the status of a specific log sequence number.
*   `printview`: Show view change history.
*   `failleader`: Manually trigger a failure of the current leader.

---

## 📂 Project Structure

```
.
├── docs/                               # Documentation files
│   └── CSE535_F25_Project1_description.pdf
├── paxos/                              # Source code package
│   ├── node.py                         # Main Paxos consensus & server logic
│   ├── messages.py                     # Message definitions
│   ├── transport.py                    # Networking (JSON-RPC)
│   ├── state.py                        # State machine & Log management
│   ├── client.py                       # Client logic
│   └── ...
├── tests/                              # Test resources
│   └── CSE535-F25-Project-1-Testcases.csv
├── runner.py                           # Test runner & simulation driver
├── start_nodes.py                      # Helper script to start nodes nicely
└── README.md                           # Project documentation
```
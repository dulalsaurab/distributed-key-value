# Distributed Key-Value Store — POC Plan

## Context

Building a local POC distributed KV store in Python as interview prep for system design interviews.
Goal: implement every core distributed systems concept (WAL, consistent hashing, replication, quorum, gossip)
so you can speak to them with working code. Not production-grade — 3 local processes, HTTP transport.

---

## System Block Diagram

```
┌─────────────────────────────────────────────────────────────────────┐
│                          CLIENT                                       │
│              curl / client.py test script                            │
└───────────────────────────┬─────────────────────────────────────────┘
                            │  HTTP  (any node can be coordinator)
          ┌─────────────────┼─────────────────┐
          │                 │                 │
          ▼                 ▼                 ▼
   ┌─────────────┐   ┌─────────────┐   ┌─────────────┐
   │   NODE 1    │   │   NODE 2    │   │   NODE 3    │
   │  :8001      │   │  :8002      │   │  :8003      │
   ├─────────────┤   ├─────────────┤   ├─────────────┤
   │  API Layer  │   │  API Layer  │   │  API Layer  │
   │  (FastAPI)  │   │  (FastAPI)  │   │  (FastAPI)  │
   ├─────────────┤   ├─────────────┤   ├─────────────┤
   │ Coordinator │◄──┤ Coordinator │──►│ Coordinator │
   │ (replication│   │             │   │             │
   │  + quorum)  │   │             │   │             │
   ├─────────────┤   ├─────────────┤   ├─────────────┤
   │  Hash Ring  │   │  Hash Ring  │   │  Hash Ring  │
   │  (same ring │   │  on every   │   │  on every   │
   │   on each)  │   │  node)      │   │  node)      │
   ├─────────────┤   ├─────────────┤   ├─────────────┤
   │  KVStorage  │   │  KVStorage  │   │  KVStorage  │
   │  (in-memory)│   │  (in-memory)│   │  (in-memory)│
   ├─────────────┤   ├─────────────┤   ├─────────────┤
   │     WAL     │   │     WAL     │   │     WAL     │
   │  data/n1/   │   │  data/n2/   │   │  data/n3/   │
   │  wal.log    │   │  wal.log    │   │  wal.log    │
   └──────┬──────┘   └──────┬──────┘   └──────┬──────┘
          │                 │                 │
          └─────────────────┼─────────────────┘
                            │  Gossip (background thread, every 2s)
                      Peer-to-peer state exchange
```

---

## Consistent Hash Ring

```
Each physical node gets VNODES=150 virtual positions on a 0–2^32 ring.
Key lookup: hash(key) → position → walk clockwise → first N nodes = preference list.

                        0
                        │
             node3_v3   │   node1_v1
                  \     │     /
                   \    │    /
    2^32*0.75 ──────────────────── 2^32*0.25
                   /    │    \
                  /     │     \
             node2_v2   │   node3_v1
                        │
                     2^32*0.5

GET /keys/foo:
  hash("foo") = 0x3A2F... → position 12345678
  walk clockwise → hits node2_v1 token first → primary = node2
  next 2 tokens → node3, node1 → preference list = [node2, node3, node1]
```

---

## Write Flow (PUT /keys/{key})

```
Client ──PUT /keys/foo {"value":"bar"}──► Any Node (becomes Coordinator)
                                                    │
                                         1. hash(key) → preference list [N1, N2, N3]
                                         2. Write to WAL locally (if in preference list)
                                         3. Fan-out to all N nodes in parallel
                                                    │
                           ┌────────────────────────┼──────────────────────┐
                           ▼                        ▼                      ▼
                        Node 1                   Node 2                 Node 3
                   POST /internal/keys/foo  POST /internal/keys/foo
                   WAL append               WAL append
                   memory write             memory write
                   return ACK              return ACK
                           │                        │                      │
                           └────────────────────────┼──────────────────────┘
                                                    │
                                         4. Wait for W=2 ACKs
                                         5. Return 201 Created to client
                                            (even if 1 node failed → W=2 satisfied)
```

---

## Read Flow (GET /keys/{key})

```
Client ──GET /keys/foo──► Any Node (Coordinator)
                                    │
                         1. hash(key) → preference list [N1, N2, N3]
                         2. Send GET /internal/keys/foo to R=2 nodes in parallel
                                    │
                    ┌───────────────┴───────────────┐
                    ▼                               ▼
                 Node 1                          Node 2
             {value:"bar", ts:1717001}       {value:"bar", ts:1717001}
                    │                               │
                    └───────────────┬───────────────┘
                                    │
                         3. Got R=2 responses
                         4. Last-Write-Wins: pick highest timestamp
                         5. Return 200 + value to client
```

---

## Delete Flow (DELETE /keys/{key})

```
Same as write, but stores a tombstone: {value: __DELETED__, ts: now}
Tombstones prevent resurrection during read repair.
Coordinator fans out to N, waits for W ACKs, returns 204.
```

---

## Gossip & Failure Detection

```
Every GOSSIP_INTERVAL=2s, each node:
  1. Picks 2 random peers
  2. Sends GET /internal/gossip  (its view of cluster state)
  3. Peer merges: for each node, keep the entry with latest timestamp

Cluster state each node tracks:
  {
    "node1": {"status": "UP",   "last_seen": 1717001234},
    "node2": {"status": "UP",   "last_seen": 1717001233},
    "node3": {"status": "DOWN", "last_seen": 1717000900},
  }

Failure detection:
  if now - last_seen > FAILURE_TIMEOUT(6s) → mark SUSPECT
  if now - last_seen > 2*FAILURE_TIMEOUT   → mark DOWN
  DOWN nodes are removed from hash ring → their keys route to replicas
```

---

## File Structure

```
kv-store/
├── config.py           ← N, R, W, nodes list, ports, timeouts
├── node.py             ← FastAPI app — all HTTP endpoints
├── storage.py          ← KVStorage: in-memory dict, get/put/delete
├── wal.py              ← WAL: append log entry, replay on startup
├── hash_ring.py        ← Consistent hash ring + virtual nodes
├── replication.py      ← Coordinator: fan-out writes, gather reads
├── gossip.py           ← Background gossip thread + failure detection
├── client.py           ← CLI test client (pretty-prints cluster state)
├── cluster.sh          ← bash: starts 3 node processes
└── data/
    ├── node1/wal.log
    ├── node2/wal.log
    └── node3/wal.log
```

---

## Component Interfaces

### config.py
```python
NODES = [
    {"id": "node1", "host": "localhost", "port": 8001},
    {"id": "node2", "host": "localhost", "port": 8002},
    {"id": "node3", "host": "localhost", "port": 8003},
]
N = 3          # replication factor
R = 2          # read quorum
W = 2          # write quorum
VNODES = 150   # virtual nodes per physical node
GOSSIP_INTERVAL = 2    # seconds between gossip rounds
FAILURE_TIMEOUT = 6    # seconds of silence → SUSPECT
```

### storage.py
```python
class KVStorage:
    def get(self, key: str) -> tuple[str, float] | None        # (value, timestamp)
    def put(self, key: str, value: str, timestamp: float)
    def delete(self, key: str, timestamp: float)
    def all_items(self) -> dict[str, tuple[str, float]]
```

### wal.py
```python
class WAL:
    # Log format (one line per entry):  PUT\tkey\tvalue\ttimestamp
    def append(self, op: str, key: str, value: str, ts: float)
    def replay(self) -> list[dict]    # returns list of log entries for startup
```

### hash_ring.py
```python
class HashRing:
    def add_node(self, node_id: str)
    def remove_node(self, node_id: str)
    def get_nodes(self, key: str, n: int = N) -> list[str]   # preference list
```

### replication.py
```python
class Coordinator:
    def write(self, key: str, value: str) -> bool   # fans out, waits W ACKs
    def read(self, key: str) -> str | None           # reads R nodes, LWW
    def delete(self, key: str) -> bool
```

### gossip.py
```python
class GossipProtocol:
    def start(self)                                 # launches background thread
    def get_state(self) -> dict                     # this node's cluster view
    def merge_state(self, incoming: dict)           # merge peer's view
    def is_node_alive(self, node_id: str) -> bool
```

---

## API Endpoints

```
# Public (client-facing)
GET    /keys/{key}          → 200 + {value}, 404 if missing
PUT    /keys/{key}          → body {value}, 201 Created
DELETE /keys/{key}          → 204 No Content, 404 if missing
GET    /keys                → 200 + list of all local keys (debug)
GET    /health              → 200 + {node_id, status}
GET    /cluster             → 200 + cluster state from gossip

# Internal (node-to-node only)
POST   /internal/keys/{key} → replica write (no fan-out, direct to storage)
GET    /internal/keys/{key} → replica read (direct from storage + timestamp)
DELETE /internal/keys/{key} → replica delete (direct to storage)
POST   /internal/gossip     → gossip exchange (body: sender's cluster state)
```

---

## Build Phases

| Phase | What you build | Interview concept unlocked |
|---|---|---|
| 1 | `storage.py` + `wal.py` + `node.py` (single node) | Durability, WAL, crash recovery |
| 2 | `hash_ring.py` + routing in `node.py` | Consistent hashing, virtual nodes, hot spots |
| 3 | `replication.py` + internal endpoints | Replication factor, coordinator pattern |
| 4 | Quorum logic in `replication.py` | CAP theorem, R+W>N, tunable consistency |
| 5 | `gossip.py` + failure detection | Eventual consistency, gossip propagation |
| 6 | `client.py` + `cluster.sh` | End-to-end demo, kill a node and watch routing |

---

## Verification Plan

```
Phase 1:
  uvicorn node:app --port 8001
  curl -X PUT localhost:8001/keys/foo -d '{"value":"bar"}'
  kill node, restart → data still there (WAL replay)

Phase 2:
  python client.py --show-ring   → visualize key→node mapping
  watch keys distribute across nodes

Phase 3+4:
  bash cluster.sh                → starts all 3 nodes
  curl PUT to node1, GET from node2 → reads replicated data
  lower W=1 → faster writes, risk inconsistency
  raise R=3 → always consistent, slower

Phase 5:
  bash cluster.sh
  kill node2
  wait 6 seconds → curl GET /cluster → node2 marked DOWN
  PUT a key that mapped to node2 → routes to remaining nodes
```

---

## Key Interview Talking Points (unlocked by this build)

- **Why consistent hashing?** Minimize key remapping when a node joins/leaves (only K/N keys move vs K keys)
- **Why vnodes?** Even load distribution; real DynamoDB uses 256 vnodes per node
- **CAP in this system:** Choosing W=2 with N=3 means we tolerate 1 node failure (AP system by default; CP if R+W>N)
- **Why LWW over vector clocks?** Simpler, sufficient when clients include timestamps; vector clocks needed for concurrent writes from multiple clients
- **Why gossip over centralized registry?** No SPOF; O(log N) convergence; how Cassandra and DynamoDB do it and more..

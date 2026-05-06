# Mini Redis in Java

This is a small Redis-like server written in Java. It speaks the Redis RESP protocol, so you can connect to it with `redis-cli`.

## Features

- `PING`
- `ECHO`
- `SET` / `GET`
- `DEL`
- `EXISTS`
- `EXPIRE` / `TTL`
- `SET key value ttl` for direct expiry
- `KEYS *`
- `FLUSHALL`
- `AUTH <username>` for per-user data isolation
- `Node` abstraction for one server instance
- `CLUSTER NODES`, `CLUSTER KEYNODE`
- Consistent hashing for key-to-node routing with minimal reshuffle on node changes
- Primary-to-replica write replication with live-node fallback
- Basic failover when the primary node is unreachable
- Basic in-memory storage with key expiration
- **Persistence**: RDB snapshots and AOF (append-only file) command logging
- **LRU Eviction**: Automatic removal of least-recently-used keys when per-user limit (10,000 keys) is reached
- **Metrics**: Request tracking with latency, hit rate, and per-command statistics

## Requirements

- **Java 17 or newer** (required to run)
  - Download from [Adoptium](https://adoptium.net/) (recommended) or [Oracle JDK](https://www.oracle.com/java/technologies/downloads/)
  - During installation, make sure to select "Add Java to PATH"
  - Verify: open PowerShell and run `javac -version`
- Maven 3.9 or newer (optional, for Maven workflow)

## Run

### Option 1: PowerShell script on Windows

From the project folder:

```powershell
.\run.ps1
```

To use a different port:

```powershell
.\run.ps1 6380
```

To start a 2-node cluster on localhost ports `8081` and `8082`, start both servers with the same node list:

```powershell
.\run.ps1 8081 "127.0.0.1:8081,127.0.0.1:8082"
.\run.ps1 8082 "127.0.0.1:8081,127.0.0.1:8082"
```

If one node dies, the other node will take over key ownership for the affected hash slots as soon as it is contacted again. Writes are synchronously copied to the replica when it is reachable, so the surviving node can keep serving the replicated data.

### Option 2: Maven

```bash
mvn -q compile exec:java
```

To use a different port:

```bash
mvn -q compile exec:java -Dexec.args="6380"
```

The server listens on port `6379` by default.

## Try it with our custom Redis CLI

In another terminal:

```powershell
.\cli.ps1
```

Then type commands:
```
AUTH manisha
SET name "Alice"
GET name
SET session abc 5
```

Open a second terminal and use a different username:
```
AUTH thrisha
SET name "Bob"
GET name
```

Each authenticated user gets a private key space, so the two terminals will not see each other's data.

Cluster commands:
```
CLUSTER NODES
CLUSTER KEYNODE name
```

Keys are assigned to nodes using consistent hashing, so each server instance owns a stable partition of the key space.

The current build boots multiple server processes with the same ring definition. The client can connect to either node and the server will forward requests to the active owner automatically. If the primary is unreachable, the replica is used instead.

More commands:
```
PING
EXPIRE name 10
TTL name
KEYS *
```

Expired keys are removed automatically by a background cleanup thread, so old data does not stay in memory forever.

Type `QUIT` to exit the CLI.

To connect to a different host/port:
```powershell
.\cli.ps1 127.0.0.1 6380
```

## Or with redis-cli (if installed)

In another terminal:

```bash
redis-cli -p 6379
PING
SET name "Alice"
GET name
EXPIRE name 10
TTL name
KEYS *
```

## Persistence

MiniRedis automatically persists data to disk using two mechanisms:

### RDB (Snapshots)
- Binary snapshot format saved to `data/dump.rdb`
- Created periodically (every 10 seconds) in a background thread
- Contains user stores, key-value pairs, and expiration times
- Fast recovery on server restart

### AOF (Append-Only File)
- Command log saved to `data/appendonly.aof`
- Records all write commands in RESP protocol format
- Provides more granular recovery of recent changes
- Only persisted if AOF file already exists from a prior run

### Load Priority
On server startup, MiniRedis loads data in this order:
1. **AOF** (if exists): More recent, has all incremental commands
2. **RDB** (if exists): Fallback to latest snapshot
3. **Clean start**: If no persistence files exist

### Data Directory
By default, persistence files are stored in the `data/` directory:
```
data/
├── dump.rdb           # RDB binary snapshot
└── appendonly.aof     # AOF command log
```

All data written via `SET`, `DEL`, `EXPIRE`, and `FLUSHALL` commands is automatically persisted. There is no explicit persistence command needed.

## LRU (Least-Recently-Used) Eviction

MiniRedis implements memory management through LRU eviction to prevent unbounded memory growth:

### How It Works
- Each user is limited to **10,000 keys** per node
- When a user reaches this limit, the least-recently-used key is automatically evicted before inserting a new key
- Access times are tracked on every `GET` operation
- The eviction is deterministic and happens transparently (no errors returned to clients)

### Example
```
SET user:1000 data1    # OK, 1 key
SET user:2000 data2    # OK, 2 keys
...
SET user:10000 data10000  # OK, 10,000 keys
SET user:10001 new      # LRU key (least accessed) is evicted, new key added
```

## Metrics & Observability

MiniRedis tracks detailed performance metrics:

### View Current Metrics
```
METRICS
```

### Metrics Output
```
# Metrics
total_requests:42
requests_per_sec:0.31
cache_hits:38
cache_misses:4
hit_rate_percent:90.48
avg_latency_ms:2.54
uptime_seconds:135

# Command Latencies
SET: count=10 avg=4.50ms min=1ms max=7ms
GET: count=28 avg=1.25ms min=1ms max=3ms
METRICS: count=1 avg=23.00ms min=23ms max=23ms
```

### Tracked Metrics
- **total_requests**: Cumulative number of all commands executed
- **requests_per_sec**: Throughput calculation (requests / uptime)
- **cache_hits**: Number of successful `GET` operations (key exists)
- **cache_misses**: Number of failed `GET` operations (key not found)
- **hit_rate_percent**: Cache hit ratio as percentage
- **avg_latency_ms**: Average latency across all commands
- **uptime_seconds**: Time since server started
- **Command Latencies**: Per-command min/max/avg latency in milliseconds

### Use Cases
- Monitor cache efficiency (hit rate trends)
- Detect performance regressions (latency spikes)
- Identify slow commands (max latency per command type)
- Track throughput changes over time (requests_per_sec)

## Example RESP commands

The server expects Redis-compatible RESP arrays on the wire, so normal Redis clients work.

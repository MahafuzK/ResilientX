# ResilientX

### A self-healing distributed cache built with Go

ResilientX is a distributed in-memory caching system built to explore core distributed-systems concepts: consistent hashing, replication, node health monitoring, recovery from node failures, versioned entries, rate limiting, and persistent storage with MySQL.

The system uses a Go-based cluster manager to route client requests across three cache nodes. Each node maintains its own in-memory cache, while all nodes connect to a central MySQL database for persistence.

> **Project status:** Core cache, replication, recovery, rate-limiting, and MySQL integration are implemented. The project has been demonstrated locally on three cache nodes. Concurrency/failure edge-case coverage and formal performance benchmarks are not claimed as complete in this README.

---

## Contents

- [Architecture](#architecture)
- [Features](#features)
- [Technology stack](#technology-stack)
- [Project structure](#project-structure)
- [How it works](#how-it-works)
- [Getting started](#getting-started)
- [Running ResilientX](#running-resilientx)
- [API usage](#api-usage)
- [Demonstrations](#demonstrations)
- [Running tests](#running-tests)
- [Configuration](#configuration)
- [Current limitations](#current-limitations)

---

## Architecture

ResilientX consists of one cluster manager, three cache nodes, and one central MySQL database.

```mermaid
flowchart TB
    Client[Client / curl]
    Manager[Cluster Manager\nlocalhost:9000]
    N1[Cache Node 1\nlocalhost:8080]
    N2[Cache Node 2\nlocalhost:8081]
    N3[Cache Node 3\nlocalhost:8082]
    DB[(Central MySQL\nresilientx)]

    Client --> Manager
    Manager --> N1
    Manager --> N2
    Manager --> N3
    N1 <--> DB
    N2 <--> DB
    N3 <--> DB
```

### Request flow

1. A client sends a cache request to the manager on port `9000`.
2. The manager uses consistent hashing to determine the ordered nodes for the key.
3. The manager selects healthy nodes according to the configured replication factor.
4. Writes and deletes are versioned and sent to the selected nodes.
5. Each cache node updates its in-memory cache and persists the entry or tombstone in MySQL.
6. Reads try the selected nodes in order. A node checks its local memory first and loads from MySQL on a cache miss.

### Cluster configuration

| Component | Address | Role |
|---|---|---|
| Manager | `localhost:9000` | Request routing, version assignment, rate limiting and health monitoring |
| Cache node 1 | `localhost:8080` | In-memory cache node |
| Cache node 2 | `localhost:8081` | In-memory cache node |
| Cache node 3 | `localhost:8082` | In-memory cache node |
| MySQL | `127.0.0.1:3306` | Central persistent storage |

The current manager configuration registers three node addresses directly in `cmd/manager/main.go` and uses a replication factor of `2`.

---

## Features

### 1. Consistent hashing

- Uses a hash ring with **1,000 virtual nodes per cache node**.
- Maps each cache key to an ordered set of cache nodes.
- Helps distribute keys across the cluster while limiting remapping when the cluster membership changes.

### 2. Replication

- Uses a configured replication factor of **2**.
- The manager writes each versioned entry to the selected primary and replica.
- Reads try the selected nodes in order, allowing a replica to serve a read if an earlier node cannot serve it.

### 3. Self-healing node recovery

- The manager checks each node's `/health` endpoint every **2 seconds**.
- When a previously unhealthy node becomes healthy again, the manager starts a recovery process.
- It fetches snapshots from healthy nodes, selects the newest version of each key, and restores keys for which the recovered node is an owner/replica.
- Deleted keys are represented by versioned tombstones, so deletion state can also be restored.

### 4. Versioned entries and tombstones

Each cache entry contains:

- `Value`: cached value.
- `Version`: monotonically increasing version assigned by the manager for that key.
- `Deleted`: whether the entry represents a deletion tombstone.

Nodes reject stale versions when updating their local cache and persistent storage. Deletes are retained as tombstones rather than simply removing all record of a key.

### 5. Token Bucket rate limiter

The manager applies a Token Bucket limiter per client IP address.

| Setting | Value |
|---|---:|
| Bucket capacity | 10 tokens |
| Initial tokens | 10 |
| Refill rate | 2 tokens/second |
| Token cost | 1 token/request |
| Rejected request status | HTTP `429 Too Many Requests` |

The bucket is protected by a mutex to make token consumption safe across concurrent handler calls.

### 6. MySQL persistence

- All cache nodes connect to the same central MySQL database.
- Writes and deletes are persisted before the node acknowledges the operation.
- Reads use a cache-aside approach: local memory first, MySQL on a miss, then populate local memory.
- The GET response includes `X-Cache-Source: memory` or `X-Cache-Source: mysql` to show where the value was served from.

---

## Technology stack

| Technology | Usage |
|---|---|
| Go `1.27.5` | Backend implementation |
| `net/http` | HTTP servers and API handlers |
| `sync` | Mutexes and read/write locks |
| FNV-1a | Hashing for the consistent hash ring |
| MySQL | Central persistent storage |
| `github.com/go-sql-driver/mysql` `v1.11.0` | Go MySQL driver |
| `filippo.io/edwards25519` `v1.2.0` | Indirect Go module dependency |

---

## Project structure

```text
ResilientX/
├── cmd/
│   ├── dbtest/              # MySQL connection test utility
│   ├── manager/             # Cluster manager entry point
│   └── node/                # Cache node entry point
├── internal/
│   ├── api/                 # Cache node HTTP handlers
│   ├── cache/               # Thread-safe in-memory cache and entries
│   ├── cluster/             # Manager, hash ring and cluster tests
│   ├── rate_limiter/        # Token Bucket implementation
│   └── storage/             # MySQL persistence and storage tests
├── go.mod
├── go.sum
└── .gitignore
```

---

## Getting started

### Prerequisites

Install the following before running the project:

- Go `1.27.5` (as declared in `go.mod`).
- MySQL Server.
- Git.
- A terminal capable of running multiple shell sessions.

### 1. Clone the repository

Replace the placeholder with the URL of your GitHub repository.

```bash
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd ResilientX
```

### 2. Download Go dependencies

```bash
go mod download
```

### 3. Start MySQL

On macOS with Homebrew:

```bash
brew services start mysql
```

Check that MySQL is running:

```bash
mysql --version
```

### 4. Create the database and table

Connect to MySQL:

```bash
mysql -u root -p
```

If your local root account has no password, omit `-p`:

```bash
mysql -u root
```

Run the following SQL:

```sql
CREATE DATABASE IF NOT EXISTS resilientx;
USE resilientx;

CREATE TABLE IF NOT EXISTS cache_entries (
    cache_key VARCHAR(255) PRIMARY KEY,
    cache_value TEXT,
    version BIGINT UNSIGNED NOT NULL,
    is_deleted BOOLEAN DEFAULT FALSE,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        ON UPDATE CURRENT_TIMESTAMP
);
```

Exit the MySQL prompt:

```sql
EXIT;
```

### 5. Configure database environment variables

`internal/storage/mysql.go` reads the following environment variables:

| Variable | Default |
|---|---|
| `DB_USER` | `root` |
| `DB_PASSWORD` | Empty string |
| `DB_HOST` | `127.0.0.1` |
| `DB_PORT` | `3306` |
| `DB_NAME` | `resilientx` |

For a local MySQL root account with no password, the defaults can be used. Otherwise, export your credentials in **each terminal** used to start a node or run database-dependent tests. For example:

```bash
export DB_USER=root
export DB_PASSWORD='your_mysql_password'
export DB_HOST=127.0.0.1
export DB_PORT=3306
export DB_NAME=resilientx
```

Do not commit real database passwords or other secrets to GitHub. For a non-local deployment, use a dedicated MySQL user with only the permissions the application needs instead of using `root`.

---

## Running ResilientX

Start the three cache nodes and then the manager. Use **four separate terminal windows or tabs** from the project root.

If you use custom database credentials, export the `DB_*` variables in each node terminal before starting that node.

### Terminal 1 — Cache node 1

```bash
PORT=8080 go run ./cmd/node
```

### Terminal 2 — Cache node 2

```bash
PORT=8081 go run ./cmd/node
```

### Terminal 3 — Cache node 3

```bash
PORT=8082 go run ./cmd/node
```

Each node should log that it connected to the central MySQL database and is listening on its configured port.

### Terminal 4 — Cluster manager

```bash
go run ./cmd/manager
```

The manager starts on port `9000`, initializes version counters from node snapshots, and begins periodic node health checks.

> Keep all four processes running while using the API. The manager's node addresses and replication factor are currently configured in `cmd/manager/main.go`.

---

## API usage

All client-facing cache requests go through the manager at `http://localhost:9000`.

The manager assigns cache versions internally. Clients should **not** supply the `X-Cache-Version` header when calling the manager API; that header is used by the manager when communicating with individual cache nodes.

### PUT — Store a value

```bash
curl -i -X PUT http://localhost:9000/cache/user1 \
  -d "Mahafuz"
```

Expected response: `HTTP 204 No Content` when the write succeeds on the selected nodes.

### GET — Retrieve a value

```bash
curl -i http://localhost:9000/cache/user1
```

Expected response: `HTTP 200 OK`, with the value in the response body. The response also includes an `X-Cache-Source` header indicating `memory` or `mysql`.

### DELETE — Delete a key

```bash
curl -i -X DELETE http://localhost:9000/cache/user1
```

Expected response: `HTTP 204 No Content` when the deletion tombstone is persisted and replicated successfully.

A later GET for the deleted key should return `HTTP 404 Not Found`.

### Check a node's health endpoint

```bash
curl -i http://localhost:8080/health
```

The node health endpoint returns `HTTP 200 OK` when its HTTP server is responding.

---

## Demonstrations

The following screenshots were captured from a local run of ResilientX.

### 1. Three cache nodes and manager running

All three cache nodes connect to the central MySQL database, and the manager initializes the cluster.

![Three cache nodes and manager running](docs/screenshots/01-cluster-startup.png)

### 2. Cache operations: PUT, GET and DELETE

Demonstrates successful client operations through the manager. The GET response shows the cache source header.

![PUT GET and DELETE operations](docs/screenshots/02-cache-operations.png)

### 3. MySQL persistence

A successful PUT is followed by a query showing the persisted cache entry, its value, version and deletion flag.

![MySQL persistence terminal output](docs/screenshots/03-mysql-persistence-terminal.png)

![MySQL persisted row](docs/screenshots/04-mysql-persistence-query.png)

### 4. Cache miss and cache hit

The first GET loads a database-only key from MySQL. The subsequent GET serves the same key from node memory.

![Cache miss served from MySQL](docs/screenshots/05-cache-miss-mysql.png)

![Cache hit served from memory](docs/screenshots/06-cache-hit-memory.png)

![Cache-aside demonstration](docs/screenshots/07-cache-aside-verification.png)

### 5. Node failure and recovery

The manager detects an unhealthy node. After the node is restarted, the manager fetches snapshots from healthy nodes and restores the entries owned by the recovered node, including tombstones.

![Node failure detection](docs/screenshots/08-node-failure.png)

![Node recovery logs](docs/screenshots/09-node-recovery.png)

### 6. Token Bucket rate limiting

The demonstration shows the first 10 requests succeeding and subsequent requests being rejected with HTTP `429` when the bucket is exhausted.

![Token Bucket rate limiter demonstration](docs/screenshots/10-token-bucket-rate-limiter.png)

### 7. Repository structure

![ResilientX project structure](docs/screenshots/11-project-structure.png)

---

## Running tests

Run all Go tests from the repository root:

```bash
go test ./...
```

Some storage and cluster tests connect to MySQL. Make sure MySQL is running and the `DB_*` environment variables point to a **dedicated development/test database** before running them.

**Important:** The cluster test helper clears the `cache_entries` table as part of test setup. Do not run the test suite against a database containing data you need to keep.

---

## Configuration

The current cluster is configured in `cmd/manager/main.go`:

```go
nodes := []string{
    "localhost:8080",
    "localhost:8081",
    "localhost:8082",
}

manager := cluster.NewManager(nodes, 2)
```

- Change the node address list to register a different set of cache nodes.
- The second argument to `NewManager` sets the replication factor.
- Each cache node reads its listening port from the `PORT` environment variable, defaulting to `8080` when it is not set.
- MySQL connection settings are read from the `DB_*` environment variables described above.

---

## Current limitations

The following are current implementation boundaries, not features that this README claims are solved:

- **Static cluster membership:** node addresses are configured in the manager source code; nodes are not dynamically created from the UI or an API.
- **Local deployment:** the documented setup runs the manager, nodes and MySQL on one machine. Docker deployment is not included.
- **Health-check scope:** `/health` checks whether the node's HTTP server responds. It does not independently verify MySQL connectivity.
- **Recovery source:** node recovery rebuilds entries from snapshots on healthy cache nodes. The recovery routine does not use MySQL as its snapshot source.
- **Version metadata:** the manager maintains per-key version counters in memory and initializes them from node snapshots at startup.
- **Concurrency validation:** this README does not claim that a dedicated simultaneous same-key read/write stress scenario has been completed.
- **Performance results:** formal throughput and latency benchmark numbers are not included until measured and recorded.

---

## License

No license has been selected for this repository yet. Add a `LICENSE` file and update this section if you decide to publish the project under an open-source license.

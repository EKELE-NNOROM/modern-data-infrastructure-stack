# TiDB — Crash Course

## What It Is

TiDB is an open-source, **MySQL-compatible**, **distributed SQL** database. It gives you horizontal scale, strong consistency, and HTAP (Hybrid Transactional/Analytical Processing) in one system — without changing your MySQL client drivers or SQL dialect for most workloads.

Built by PingCAP; architecture inspired by Google Spanner/F1.

---

## When to Use TiDB

| Use case | Why TiDB fits |
|---|---|
| MySQL at scale | Sharding is built-in; no app-level sharding logic |
| Global / multi-region apps | Placement rules, follower reads, geo-replication |
| HTAP workloads | TiFlash columnar replicas for analytics on live data |
| Cloud-native deployments | Runs on K8s via TiDB Operator; TiDB Cloud managed option |
| Financial / strong consistency needs | Percolator-based distributed transactions (Snapshot Isolation) |

**Avoid TiDB when:** you need PostgreSQL-specific features, sub-millisecond single-node latency on tiny datasets, or a simple embedded DB.

---

## Architecture

```
                    ┌─────────────┐
   App (MySQL wire) │   TiDB      │  Stateless SQL layer (parser, optimizer, executor)
                    └──────┬──────┘
                           │
              ┌────────────┼────────────┐
              ▼            ▼            ▼
         ┌─────────┐  ┌─────────┐  ┌─────────┐
         │  TiKV   │  │  TiKV   │  │  TiKV   │  Row store (Raft, Percolator TXN)
         └─────────┘  └─────────┘  └─────────┘
              │            │            │
         ┌─────────┐  ┌─────────┐  ┌─────────┐
         │ TiFlash │  │ TiFlash │  │ TiFlash │  Columnar (optional, async replicate)
         └─────────┘  └─────────┘  └─────────┘

         ┌──────────────────────────────┐
         │  PD (Placement Driver)       │  Metadata, timestamps (TSO), scheduling
         └──────────────────────────────┘
```

### Components

| Component | Role |
|---|---|
| **TiDB** | SQL front-end; no data stored locally |
| **TiKV** | Distributed transactional key-value store (row data) |
| **TiFlash** | Columnar replica for analytical queries (MPP) |
| **PD** | Cluster brain: region placement, leader election, global timestamps |
| **TiCDC** | Change data capture → Kafka, MySQL, etc. |

---

## Core Concepts

### Region
TiKV splits data into **Regions** (~96 MB default). Each Region is a Raft group with a leader and followers. PD balances Regions across TiKV nodes.

### Raft
Consensus protocol ensures durability and leader failover per Region.

### TSO (Timestamp Oracle)
PD allocates monotonically increasing timestamps for **Snapshot Isolation** transactions.

### Percolator
Two-phase commit protocol layered on TiKV for distributed transactions across Regions.

### Placement Rules
Define where replicas live (zones, racks, regions) for HA and geo-distribution.

---

## Quick Start

### Local playground (TiUP)

```bash
curl --proto '=https' --tlsv1.2 -sSf https://tiup-mirrors.pingcap.com/install.sh | sh
tiup playground
# MySQL client on port 4000, user root, no password
mysql -h 127.0.0.1 -P 4000 -u root
```

### Basic SQL

```sql
CREATE DATABASE shop;
USE shop;

CREATE TABLE orders (
  id BIGINT PRIMARY KEY AUTO_RANDOM,  -- TiDB-specific: avoids hot spots
  user_id BIGINT NOT NULL,
  amount DECIMAL(10,2),
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  INDEX idx_user (user_id)
);

INSERT INTO orders (user_id, amount) VALUES (42, 199.99);
SELECT * FROM orders WHERE user_id = 42;
```

---

## Sharding Without Application Logic

TiDB auto-splits and balances Regions. You design tables with **good primary keys**:

| Pattern | Effect |
|---|---|
| `AUTO_INCREMENT` | Can create write hot spots on one Region |
| `AUTO_RANDOM` | Spreads writes evenly (recommended for high insert rate) |
| `SHARD_ROW_ID_BITS` | Hash high bits of `_tidb_rowid` for even spread |

```sql
CREATE TABLE events (
  id BIGINT PRIMARY KEY AUTO_RANDOM,
  ...
) SHARD_ROW_ID_BITS = 4;
```

---

## HTAP with TiFlash

Add a columnar replica for analytical queries without ETL lag:

```sql
ALTER TABLE orders SET TIFLASH REPLICA 1;

-- Optimizer routes aggregation to TiFlash automatically
SELECT user_id, SUM(amount) FROM orders GROUP BY user_id;
```

TiDB can run **MPP** — push down joins/aggregations to TiFlash nodes in parallel.

---

## Transactions

```sql
BEGIN;
UPDATE accounts SET balance = balance - 100 WHERE id = 1;
UPDATE accounts SET balance = balance + 100 WHERE id = 2;
COMMIT;
```

- Default isolation: **Snapshot Isolation** (consistent reads at statement/transaction start timestamp)
- Large transactions: keep under ~100 MB of writes to avoid performance issues
- `SELECT ... FOR UPDATE` supported for pessimistic locking (enable pessimistic TXN mode)

---

## Compatibility with MySQL

TiDB speaks the **MySQL wire protocol** (default port 4000). Most ORMs and drivers work out of the box.

**Notable differences:**
- No stored procedures/functions (limited)
- Foreign key enforcement varies by version — check your release notes
- `AUTO_RANDOM` instead of only `AUTO_INCREMENT`
- Some MySQL-specific functions differ
- `GROUP BY` behavior follows ONLY_FULL_GROUP_BY

Always test migrations with [TiDB compatibility docs](https://docs.pingcap.com/tidb/stable/mysql-compatibility).

---

## TiCDC (Change Data Capture)

Stream row-level changes to downstream systems:

```bash
# Create changefeed to Kafka (via cdc cli)
cdc cli changefeed create \
  --pd=http://127.0.0.1:2379 \
  --sink-uri="kafka://broker:9092/topic-name?protocol=canal-json"
```

Use cases: search indexes, data warehouse sync, event-driven microservices.

---

## Deployment Patterns

| Pattern | Description |
|---|---|
| **Single region, 3+ AZ** | 3 PD, 3+ TiKV, 2+ TiDB; RF=3 |
| **Multi-region** | Placement rules pin leaders near writers; followers in other regions |
| **Read replicas** | Follower reads: `SET tidb_replica_read = 'follower'` |
| **TiDB Operator (K8s)** | CRD-based deploy, auto-failover, rolling upgrades |

---

## Monitoring & Operations

Key metrics (Prometheus + Grafana):

- **QPS / latency** per TiDB node
- **Region count / hot Regions** — uneven load
- **Raft lag** — replication delay
- **TiKV storage / compaction**
- **PD TSO wait duration** — cluster clock bottleneck
- **TiFlash sync lag** — HTAP freshness

Tools: TiDB Dashboard (built-in), TiUP cluster management.

---

## TiDB vs Alternatives

| | TiDB | Vitess | MySQL |
|---|---|---|---|
| Sharding | Automatic (Region) | Manual VSchema | Manual / none |
| MySQL compatible | Yes | Yes | Native |
| HTAP | TiFlash built-in | No (add OLAP separately) | No |
| Ops complexity | Medium | Medium-High | Low (single node) |

---

## Common Pitfalls

1. **Hot spot primary keys** — sequential IDs on high-write tables.
2. **Over-large transactions** — slow commit, lock contention.
3. **Missing indexes on TiFlash queries** — full column scans still expensive.
4. **Assuming full MySQL parity** — test edge-case SQL before migration.
5. **Under-provisioned PD** — TSO becomes bottleneck in large clusters.

---

## Useful Commands

```sql
-- Execution plan
EXPLAIN ANALYZE SELECT ...;

-- Region info for a table
SHOW TABLE orders REGIONS;

-- Cluster status
SELECT * FROM information_schema.cluster_info;

-- Slow queries
SELECT * FROM information_schema.slow_query LIMIT 10;
```

```bash
# Cluster ops via TiUP
tiup cluster display my-cluster
tiup cluster scale-out my-cluster --file scale.yml
```

---

## Further Reading

- [TiDB Docs](https://docs.pingcap.com/tidb/stable)
- [TiDB vs MySQL Migration Guide](https://docs.pingcap.com/tidb/stable/migration-overview)
- Source: [github.com/pingcap/tidb](https://github.com/pingcap/tidb)

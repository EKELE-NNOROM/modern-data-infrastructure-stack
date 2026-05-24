# Vitess — Crash Course

## What It Is

Vitess is a **database clustering system** for horizontal scaling of MySQL. Originally built at YouTube (now a CNCF graduated project), it sits between your application and many MySQL shards, providing a **single MySQL-compatible endpoint** while routing queries to the right backend shards.

Used by Slack, GitHub, Square, and others to run sharded MySQL at massive scale.

### Database vs. Database Clustering System

A **database** is the storage and query engine itself — it holds data, runs SQL, and enforces transactions on one instance (or one logical system you treat as one). A **database clustering system** sits **on top of** existing databases (often many MySQL shards) and adds routing, sharding, pooling, and failover so the cluster looks like a single database to your app. Vitess is the latter: MySQL remains the actual store; Vitess orchestrates many MySQL instances into one scalable, highly available service without you rewriting the app for sharding.

---

## When to Use Vitess

| Use case | Why Vitess fits |
|---|---|
| MySQL outgrew single instance | Transparent sharding without rewriting app to shard-aware |
| Need MySQL compatibility | Same drivers, ORMs, SQL (with limits) |
| High connection counts | Connection pooling built into VTGate |
| Multi-tenant SaaS | Shard by tenant key |
| Cloud-native MySQL | Runs on K8s via Vitess Operator |

**Avoid Vitess when:** you're on PostgreSQL, need complex cross-shard transactions frequently, or a small DB where TiDB/PlanetScale-style extract is simpler.

---

## Architecture

```
  Application (MySQL protocol)
           │
           ▼
    ┌─────────────┐
    │   VTGate    │  Stateless router; parses SQL, plans, aggregates
    └──────┬──────┘
           │
    ┌──────┴──────┐
    ▼             ▼
┌────────┐   ┌────────┐
│ VTTablet│   │ VTTablet│  Sidecar per MySQL instance; query execution
└───┬────┘   └───┬────┘
    ▼             ▼
┌────────┐   ┌────────┐
│ MySQL  │   │ MySQL  │  Actual storage (one shard each)
│ shard0 │   │ shard1 │
└────────┘   └────────┘

    ┌─────────────┐
    │  Topology   │  etcd / Consul — shard map, cell info
    │  (etcd)     │
    └─────────────┘

    ┌─────────────┐
    │ VTorc       │  Optional automated failover manager
    └─────────────┘
```

### Key components

| Component | Role |
|---|---|
| **VTGate** | SQL entry point; routing, scatter-gather, pooling |
| **VTTablet** | Manages one MySQL; replication, backups, query serving |
| **Topology service** | Stores VSchema, shard locations |
| **VSchema** | Sharding rules (which table on which shard key) |
| **VTorc** | Detects primary failure, promotes replica |

---

## Core Concepts

### Keyspace
Logical database namespace (e.g., `commerce`). Maps to one or more shards.

### Shard
A subset of a keyspace (e.g., `-80`, `80-` for hash ranges). Each shard = one MySQL primary + replicas.

### VIndex (Sharding Key)
Function mapping column value → shard. Examples: `hash`, `unicode_loose_xxhash`, `lookup`.

### VSchema
JSON/YAML config declaring sharded vs unsharded tables, vindexes, sequences.

### Scatter-Gather
Query without shard key hits all shards; VTGate merges results (expensive — avoid in hot paths).

---

## Quick Start (Local)

```bash
git clone https://github.com/vitessio/vitess.git
cd vitess/examples/compose
docker compose up -d

# Connect through VTGate (not MySQL directly)
mysql -h 127.0.0.1 -P 15306 -u root
```

---

## Defining a Sharded Schema

```sql
-- Apply VSchema (simplified example)
ALTER VSCHEMA ADD TABLE customer (
  id INT,
  email VARCHAR(255),
  PRIMARY KEY (id)
);

ALTER VSCHEMA ON customer ADD VINDEX hash(id);
```

Full VSchema JSON example:

```json
{
  "sharded": true,
  "vindexes": {
    "hash": { "type": "hash" }
  },
  "tables": {
    "customer": {
      "column_vindexes": [
        { "column": "id", "name": "hash" }
      ]
    },
    "customer_order": {
      "column_vindexes": [
        { "column": "customer_id", "name": "hash" }
      ]
    }
  }
}
```

**Co-locate** related tables on the same vindex (`customer_id`) so joins stay single-shard.

---

## Query Routing Rules

| Query pattern | Routing |
|---|---|
| `WHERE id = 123` (vindex in WHERE) | Single shard — fast |
| `WHERE id IN (...)` | Multiple specific shards |
| `WHERE email = 'x'` (no vindex) | Scatter-gather — slow |
| `INSERT` without shard key | Error (unless sequence/auto) |

```sql
-- Good: uses shard key
SELECT * FROM customer WHERE id = 42;

-- Bad at scale: fan-out to all shards
SELECT * FROM customer WHERE email = 'alice@example.com';
-- Fix: add lookup vindex on email
```

---

## Sequences (Auto-Increment Across Shards)

MySQL auto_increment is per-shard. Vitess provides **sequences**:

```sql
CREATE TABLE customer_id_seq (
  id INT, next_id BIGINT, cache BIGINT,
  PRIMARY KEY (id)
) COMMENT 'vitess_sequence';

-- VSchema references sequence for customer.id
```

---

## Resharding & Migration

Vitess supports **online resharding** via VReplication:

1. Copy existing data to new shard layout
2. Stream binlog changes (catch-up)
3. Cutover traffic with minimal downtime

Workflows: `MoveTables`, `Reshard`, `Materialize` (CDC-like streams to other tables/keyspaces).

```bash
vtctlclient MoveTables -- --source customer --target customer_new create
vtctlclient MoveTables -- --target customer_new switch
```

---

## Connection Pooling

VTGate multiplexes thousands of app connections onto fewer MySQL connections — critical for microservices with many pods.

```
1000 app connections → VTGate → ~100 MySQL connections
```

---

## PlanetScale Note

PlanetScale is a commercial DBaaS built on Vitess. It adds:
- Branching (schema git-like workflows)
- Deploy requests for schema changes
- Serverless scaling

Concepts (VSchema, sharding) remain the same under the hood.

---

## Limitations vs MySQL

- **Cross-shard JOINs** — limited; design schema to co-locate
- **Cross-shard transactions** — 2PC supported but costly; prefer single-shard TXNs
- **Foreign keys** — not supported across shards
- **Triggers / stored procedures** — limited or discouraged
- **Full-table scans** — expensive scatter-gather

---

## Operations

```bash
# Cluster topology
vtctlclient ListAllTablets zone1

# Shard health
vtctlclient ShardReplicationFix zone1 commerce/0

# Routing rules during migration
vtctlclient GetRoutingRules
```

Monitor: query latency per gate, scatter query rate, replication lag, pool exhaustion.

---

## Vitess vs TiDB

| | Vitess | TiDB |
|---|---|---|
| Base store | MySQL you operate | TiKV (built-in) |
| Sharding config | Explicit VSchema | Automatic Regions |
| MySQL fidelity | Very high (real MySQL) | High (compatible layer) |
| HTAP | No | TiFlash |
| Best for | Existing MySQL migration | Greenfield distributed SQL |

---

## Common Pitfalls

1. **Missing shard key in queries** — silent full-cluster scans.
2. **Wrong vindex choice** — hot shards from poor hash distribution.
3. **Cross-shard joins in OLTP** — latency-feel fast locally, fail in prod.
4. **Ignoring VReplication lag** during cutover.
5. **Connecting to MySQL directly** — bypasses routing; use VTGate always.

---

## Further Reading

- [Vitess Documentation](https://vitess.io/docs/)
- [Vitess GitHub](https://github.com/vitessio/vitess)
- [Design docs: VSchema](https://vitess.io/docs/reference/vschema/)

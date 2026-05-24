# StarRocks — Crash Course

## What It Is

StarRocks is an open-source **MPP analytical database** optimized for **sub-second queries** on large datasets. It combines a columnar vectorized execution engine, intelligent CBO (cost-based optimizer), and optional **primary-key real-time updates** — positioning it between classic OLAP warehouses and lakehouse query engines.

Forked from Apache Doris (originally Palo at Baidu); strong in **real-time analytics** and **Iceberg/Hive lake querying**.

---

## When to Use StarRocks

| Use case | Why StarRocks fits |
|---|---|
| Real-time dashboards | Ingest + query with second-level freshness |
| High-concurrency BI | Many simultaneous users, low latency P99 |
| Lakehouse acceleration | Query Iceberg/Hive on object storage + cache hot data |
| Primary-key upserts | Duplicate Key / Primary Key model for CDC mirroring |
| MySQL-compatible OLAP | Familiar SQL and wire protocol (MySQL port 9030) |

**Avoid StarRocks when:** you need heavy cross-region strong consistency OLTP, complex procedural SQL, or you're all-in on a single cloud warehouse with no self-hosting appetite.

---

## Architecture

```
                    ┌─────────────┐
  JDBC/MySQL client │   FE        │  Frontend: parser, optimizer, coordinator
                    │ (Leader +   │
                    │  Followers) │
                    └──────┬──────┘
                           │
              ┌────────────┼────────────┐
              ▼            ▼            ▼
        ┌──────────┐ ┌──────────┐ ┌──────────┐
        │   BE     │ │   BE     │ │   BE     │  Backend: storage + vectorized exec
        │ (tablet) │ │ (tablet) │ │ (tablet) │
        └──────────┘ └──────────┘ └──────────┘

External: Iceberg / Hive Metastore / JDBC catalogs → External tables
```

### Components

| Component | Role |
|---|---|
| **FE (Frontend)** | Metadata, query planning, cluster coordination |
| **BE (Backend)** | Stores tablets, executes fragments in parallel |
| **Tablet** | Horizontal partition of a table (like a shard) |
| **Colocate Group** | Co-locate related tables for local joins |

---

## Table Models (Choose Carefully)

| Model | Best for | Update behavior |
|---|---|---|
| **Duplicate Key** | Append-only events/logs | No updates; duplicates allowed |
| **Aggregate Key** | Pre-aggregation (metrics rollups) | Merge on read by aggregate key |
| **Unique Key** | Upsert by business key | Replace row on same unique key |
| **Primary Key** | Real-time CDC mirror | Row-level upsert/delete (recommended for mutable data) |

```sql
CREATE TABLE orders (
  order_id   BIGINT,
  user_id    BIGINT,
  amount     DECIMAL(10,2),
  updated_at DATETIME
)
PRIMARY KEY (order_id)
DISTRIBUTED BY HASH(order_id) BUCKETS 16
PROPERTIES ("replication_num" = "3");
```

---

## Data Loading

### Stream Load (HTTP — real-time)

```bash
curl --location-trusted -u user:pass \
  -H "label:load_orders_001" \
  -H "column_separator:," \
  -T orders.csv \
  http://fe-host:8030/api/db/orders/_stream_load
```

### Routine Load (from Kafka)

```sql
CREATE ROUTINE LOAD db.orders_kafka ON orders
COLUMNS(order_id, user_id, amount, updated_at)
PROPERTIES (
  "desired_concurrent_number" = "3",
  "format" = "json"
)
FROM KAFKA (
  "kafka_broker_list" = "broker:9092",
  "kafka_topic" = "orders",
  "property.group.id" = "starrocks_orders"
);
```

### Broker Load (batch from S3/HDFS)

```sql
LOAD LABEL db.batch_001 (
  DATA INFILE("s3://bucket/path/*")
  INTO TABLE orders
  FORMAT AS "parquet"
)
WITH BROKER
PROPERTIES ("timeout" = "3600");
```

---

## Querying External Iceberg Tables

```sql
-- Create external catalog
CREATE EXTERNAL CATALOG iceberg_catalog
PROPERTIES (
  "type" = "iceberg",
  "iceberg.catalog.type" = "rest",
  "iceberg.catalog.uri" = "https://catalog.example.com",
  "aws.s3.region" = "us-east-1"
);

SET CATALOG iceberg_catalog;
SELECT * FROM db.events WHERE event_date = '2024-06-01';
```

**Materialized views** and **async refresh** can cache lake data into native StarRocks tables for faster repeated queries.

---

## Distribution & Partitioning

```sql
CREATE TABLE events (
  event_date DATE,
  user_id    BIGINT,
  ...
)
PARTITION BY RANGE(event_date) (
  PARTITION p202401 VALUES [('2024-01-01'), ('2024-02-01')),
  PARTITION p202402 VALUES [('2024-02-01'), ('2024-03-01'))
)
DISTRIBUTED BY HASH(user_id) BUCKETS 32;
```

- **PARTITION BY** — prune by date/range
- **DISTRIBUTED BY HASH** — parallelize across BEs; choose high-cardinality key
- **BUCKETS** — ~1–10 GB per tablet guideline

---

## Join Optimization

```sql
-- Colocate join: tables with same hash distribution → no shuffle
CREATE TABLE t1 (...) DISTRIBUTED BY HASH(id) BUCKETS 16
PROPERTIES ("colocate_with" = "group1");

CREATE TABLE t2 (...) DISTRIBUTED BY HASH(id) BUCKETS 16
PROPERTIES ("colocate_with" = "group1");
```

StarRocks CBO picks broadcast vs shuffle vs colocate joins automatically when stats are fresh.

---

## Materialized Views

```sql
CREATE MATERIALIZED VIEW mv_daily_revenue
AS
SELECT event_date, SUM(amount) AS revenue
FROM orders
GROUP BY event_date;

-- Query rewrite: SELECT ... FROM orders may auto-use MV
```

Async MVs refresh on schedule for lake/external sources.

---

## MySQL Protocol Access

```bash
mysql -h fe-host -P 9030 -u root
```

Works with many BI tools (Metabase, Superset, Tableau via MySQL connector).

---

## StarRocks vs Alternatives

| | StarRocks | ClickHouse | Redshift | Trino |
|---|---|---|---|---|
| Type | MPP DB + lake accel | Columnar DB | Cloud DW | Query engine |
| Storage | Native + external | Native | Managed | None (federated) |
| Real-time upsert | Primary Key model | ReplacingMergeTree | Poor | Via Iceberg MERGE |
| Concurrency | High | Moderate | WLM queues | Depends on cluster |

---

## Operations

```sql
-- Cluster status
SHOW FRONTENDS;
SHOW BACKENDS;

-- Load jobs
SHOW LOAD WHERE LABEL = 'batch_001';

-- Routine load
SHOW ROUTINE LOAD FOR db.orders_kafka;

-- Query profile (slow query analysis)
SET enable_profile = true;
```

Monitor: BE CPU/IO, tablet count, compaction score, load job failures, query latency P99.

---

## Integration Pattern

```
MySQL/TiDB → Kafka → StarRocks Routine Load → Primary Key tables
                                                    ↓
                                              Dashboards / API

S3 Iceberg ← Flink/Spark writes ← batch/stream
        ↓
   StarRocks external catalog (interactive SQL)
```

---

## Common Pitfalls

1. **Wrong table model** — Duplicate Key for mutable data → duplicate rows chaos.
2. **Too many small tablets** — over-partitioning + high bucket count.
3. **Skewed hash key** — one BE handles disproportionate load.
4. **Not running ANALYZE** — stale stats → bad join plans.
5. **Large stream load batches without memory headroom** — BE OOM.
6. **Expecting Trino-level federation** — StarRocks is stronger as accelerated OLAP than universal glue.

---

## Further Reading

- [StarRocks Documentation](https://docs.starrocks.io/)
- [Table Design Guide](https://docs.starrocks.io/docs/table_design/table_types/)
- GitHub: [StarRocks/starrocks](https://github.com/StarRocks/starrocks)

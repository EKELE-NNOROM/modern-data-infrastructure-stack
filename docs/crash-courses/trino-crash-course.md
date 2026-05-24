# Trino — Crash Course

## What It Is

Trino (formerly Presto SQL) is a distributed **SQL query engine** — not a database. It does **not store data**. Instead, it connects to **connectors** (Iceberg, Hive, PostgreSQL, MySQL, Kafka, Elasticsearch, etc.) and executes federated queries across them with MPP parallelism.

Tagline: **"SQL on everything."** Ideal for the lakehouse control plane and ad-hoc analytics.

---

## When to Use Trino

| Use case | Why Trino fits |
|---|---|
| Query data lake (Iceberg/Hive/Delta) | Native connector support, interactive latency |
| Federated queries | Join S3 Parquet with PostgreSQL dimension tables in one SQL |
| Ad-hoc / exploratory analytics | Fast time-to-insight without ETL copy |
| Multi-source reporting | One SQL dialect across silos |
| Replace Hive/Spark for interactive SQL | Lower latency than batch Spark for small/medium scans |

**Avoid Trino when:** you need a mutable primary store, heavy ETL writes (use Spark/Flink), or single-source warehouse with tight SLA (dedicated DW may be simpler).

---

## Architecture

```
  Client (CLI, JDBC, DBeaver, Superset)
              │
              ▼
       ┌─────────────┐
       │ Coordinator │  Parses SQL, plans, schedules, aggregates results
       └──────┬──────┘
              │
    ┌─────────┼─────────┐
    ▼         ▼         ▼
┌────────┐ ┌────────┐ ┌────────┐
│ Worker │ │ Worker │ │ Worker │  Execute: scan, filter, join, aggregate
└───┬────┘ └───┬────┘ └───┬────┘
    │          │          │
    ▼          ▼          ▼
 Iceberg     MySQL      Kafka
  (S3)       (JDBC)    (connector)
```

- **Coordinator:** one (or few for HA via external discovery)
- **Workers:** scale horizontally for query parallelism
- **Connectors:** plugin per data source

---

## Core Concepts

### Catalog → Schema → Table

Trino namespaces mirror many databases:

```
iceberg (catalog) → analytics (schema) → events (table)
postgresql (catalog) → public (schema) → customers (table)
```

```sql
SELECT e.user_id, c.name
FROM iceberg.analytics.events e
JOIN postgresql.public.customers c ON e.user_id = c.id
WHERE e.event_date = DATE '2024-06-01';
```

### Connector
JAR plugin + config in `etc/catalog/`. Each catalog file = one connector instance.

### Stage / Pipeline
Query plan splits into stages; tasks run on workers with **exchanges** (shuffle) between stages.

### Spill to disk
When memory limits hit, intermediate results spill — slower but completes query.

---

## Quick Start (Docker)

```bash
docker run -d --name trino -p 8080:8080 trinodb/trino

# CLI
docker exec -it trino trino

# Or download trino-cli and connect
trino --server localhost:8080
```

Sample session (TPC-H built-in):

```sql
SHOW CATALOGS;
USE tpch.tiny;
SELECT nation, COUNT(*) FROM customer GROUP BY nation;
```

---

## Iceberg Catalog Setup

`etc/catalog/iceberg.properties`:

```properties
connector.name=iceberg
iceberg.catalog.type=glue
hive.metastore.glue.region=us-east-1
fs.native-s3.enabled=true
s3.region=us-east-1
```

Or REST catalog:

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=https://catalog.example.com/api
iceberg.rest-catalog.warehouse=s3://my-lake/warehouse/
```

Query:

```sql
SELECT * FROM iceberg.analytics.events
FOR VERSION AS OF 9876543210;
```

---

## JDBC Connector (Federated Example)

`etc/catalog/postgresql.properties`:

```properties
connector.name=postgresql
connection-url=jdbc:postgresql://pg-host:5432/mydb
connection-user=trino
connection-password=secret
```

```sql
SELECT *
FROM iceberg.analytics.orders o
JOIN postgresql.public.users u ON o.user_id = u.id
LIMIT 100;
```

**Pushdown:** Trino pushes filters/projections to JDBC sources when possible; joins may pull data to Trino (network cost).

---

## Writing Data (INSERT / MERGE / CTAS)

Trino supports writes on many connectors (Iceberg, Hive, PostgreSQL, etc.):

```sql
CREATE TABLE iceberg.analytics.daily_summary
WITH (partitioning = ARRAY['event_date'])
AS
SELECT event_date, COUNT(*) AS cnt, SUM(revenue) AS total
FROM iceberg.analytics.events
GROUP BY event_date;

MERGE INTO iceberg.analytics.events t
USING staging.updates s ON t.event_id = s.event_id
WHEN MATCHED THEN UPDATE SET revenue = s.revenue
WHEN NOT MATCHED THEN INSERT (event_id, revenue) VALUES (s.event_id, s.revenue);
```

Write-heavy pipelines often prefer Spark/Flink; Trino writes suit curation and MERGE maintenance.

---

## Performance Tuning

| Knob | Effect |
|---|---|
| `task.concurrency` | Parallel tasks per worker |
| `query.max-memory` | Per-query memory cap |
| `join-distribution-type` | `AUTOMATIC` vs `PARTITIONED` vs `BROADCAST` |
| Table stats | `ANALYZE` on supported connectors |
| Partition pruning | Filter on partition columns in WHERE |
| File sizing (Iceberg) | Compact to 128 MB–512 MB Parquet sweet spot |

```sql
-- Inspect plan
EXPLAIN ANALYZE
SELECT ...;

-- Session overrides
SET SESSION join_distribution_type = 'PARTITIONED';
```

---

## Security

- **Authentication:** Password, LDAP, OAuth2, Kerberos
- **Authorization:** File-based rules, Apache Ranger, Open Policy Agent
- **Encryption:** TLS between client/coordinator/workers
- **S3 access:** IAM roles or access keys in catalog properties

---

## Trino vs Spark SQL

| | Trino | Spark |
|---|---|---|
| Latency | Interactive (seconds) | Batch-oriented (minutes+) |
| Writes | Limited connectors | Full ETL powerhouse |
| UDF / ML | SQL focused | Rich ecosystem |
| Cluster model | Long-running workers | Job-based |

Common pattern: **Spark/Flink write Iceberg → Trino query**.

---

## Trino vs StarRocks

| | Trino | StarRocks |
|---|---|---|
| Role | Federated query engine | OLAP database + lake accel |
| Storage | None | Native columnar storage |
| Federation | Many connectors | Focused (Iceberg/Hive/JDBC) |
| Latency on hot data | Depends on S3 scan | Often faster (local cache/replica) |

Use together: Trino for cross-source SQL; StarRocks for high-QPS dashboards on curated data.

---

## Monitoring

- **Web UI:** `http://coordinator:8080` — query list, live plan, stats
- **JMX / Prometheus** exporter
- Key metrics: queued queries, active workers, spilled bytes, failed queries

```sql
-- Running queries
SELECT * FROM system.runtime.queries WHERE state = 'RUNNING';
```

---

## Common Pitfalls

1. **Cross-catalog join pulls everything** — large JDBC table fully scanned into Trino.
2. **SELECT *** on wide Iceberg tables — always project needed columns.
3. **Too few workers** — coordinator bottleneck on planning, workers on scan.
4. **Small files on lake** — metadata + open cost dominates; compact Iceberg.
5. **No resource groups** — one heavy query starves the cluster; use resource groups / query priorities.
6. **Assuming transactional writes everywhere** — connector-dependent; verify semantics.

---

## Resource Groups (Fair Scheduling)

`etc/resource-groups.json` — separate queues for ETL vs interactive:

```json
{
  "rootGroups": [
    {
      "name": "interactive",
      "softMemoryLimit": "80%",
      "maxQueued": 100,
      "hardConcurrencyLimit": 20
    },
    {
      "name": "batch",
      "softMemoryLimit": "20%",
      "maxQueued": 50,
      "hardConcurrencyLimit": 5
    }
  ]
}
```

---

## Stack Integration

```
                    ┌──────────┐
  Kafka ──────────► │ Flink    │ ──► Iceberg (S3)
                    └──────────┘
                          │
        ┌─────────────────┼─────────────────┐
        ▼                 ▼                 ▼
     Trino            StarRocks         Redshift
    (federated)    (serving layer)    (warehouse)
        │
        └── JOIN postgres.public.*, mysql.*, iceberg.*
```

Trino is the **exploration and federation layer** in a modern data stack.

---

## Essential CLI Commands

```sql
SHOW CATALOGS;
SHOW SCHEMAS FROM iceberg;
SHOW TABLES FROM iceberg.analytics;
DESCRIBE iceberg.analytics.events;

PREPARE my_query FROM SELECT ...;
EXECUTE my_query;

-- Kill  -- Kill runaway query (via system procedure or UI)
CALL system.runtime.kill_query(query_id => '...', message => 'cancelled');
```

---

## Further Reading

- [Trino Documentation](https://trino.io/docs/current/)
- [Trino GitHub](https://github.com/trinodb/trino)
- Presto history: Facebook → open source → Trino fork (2020)

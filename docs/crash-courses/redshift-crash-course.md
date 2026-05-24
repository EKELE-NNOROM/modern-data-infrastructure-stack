# Amazon Redshift — Crash Course

## What It Is

Amazon Redshift is AWS's **cloud data warehouse** — a columnar, MPP (Massively Parallel Processing) database optimized for **analytical queries** over petabytes of structured and semi-structured data.

It descends from ParAccel/PostgreSQL lineage but is heavily optimized for OLAP, not OLTP.

---

## When to Use Redshift

| Use case | Why Redshift fits |
|---|---|
| BI dashboards (Tableau, QuickSight, Looker) | Fast aggregations on large datasets |
| Central analytics warehouse | Integrates with S3, Glue, Kinesis, DMS |
| Log/event analytics | Spectrum queries S3 directly; SUPER type for semi-structured |
| Cost-conscious batch analytics | RA3 nodes + managed storage; Serverless for variable workloads |
| SQL-first teams | Standard SQL + familiar Postgres tooling |

**Avoid Redshift when:** you need sub-second OLTP, frequent single-row updates, or a lakehouse with open table formats as primary storage (consider Iceberg + Trino/StarRocks instead).

---

## Architecture

```
                    ┌─────────────────────┐
  Clients / BI      │   Leader Node       │  Query planning, coordination
  (JDBC/ODBC)       └───────────│
                              │
              ┌───────────────┼───────────────┐
              ▼               ▼               ▼
        ┌──────────┐   ┌──────────┐   ┌──────────┐
        │ Compute  │   │ Compute  │   │ Compute  │  Data slices, local SSD cache
        │ Node 1   │   │ Node 2   │   │ Node N   │
        └──────────┘   └──────────┘   └──────────┘
              │               │               │
              └───────────────┼───────────────┘
                              ▼
                    ┌─────────────────────┐
                    │  Managed Storage
                    │  (RA3 / Serverless) │  → backed by S3
                    └─────────────────────┘
```

### Node types (provisioned)

| Type | Notes |
|---|---|
| **RA3** | Separate compute and managed storage; recommended |
| **DC2** | Local SSD; legacy, fixed storage per node |

### Redshift Serverless
Auto-scales RPUs (Redshift Processing Units). Pay per second of compute. Good for spiky or dev workloads.

---

## Core Concepts

### Distribution Key (DISTKEY)
Controls which compute node holds each row.

| Style | When to use |
|---|---|
| **KEY** | Large fact tables joined on same column (e.g., `customer_id`) |
| **EVEN** | Default; round-robin when no clear join key |
| **ALL** | Small dimension tables — full copy on every node |
| **AUTO** | Redshift chooses (recommended for most new tables) |

### Sort Key (SORTKEY)
Physical order on disk within each slice. Enables **zone map** pruning (skip blocks).

```sql
CREATE TABLE sales (
  sale_id      BIGINT,
  customer_id  INT,
  sale_date    DATE,
  amount       DECIMAL(10,2)
)
DISTKEY(customer_id)
SORTKEY(sale_date);
```

### Columnar Storage
Data stored by column, heavily compressed (AZ64, ZSTD, etc.). Aggregations read only needed columns.

### Workload Management (WLM / Query queues)
Routes queries to queues with configurable concurrency. **Automatic WLM** (default) or manual queues for SLA separation (ETL vs BI).

### Concurrency Scaling
Burst compute for concurrent queries (extra clusters, billed per second).

### Redshift Spectrum
Query data **in S3** (CSV, Parquet, ORC, JSON) without loading — via external tables and a Glue Data Catalog.

---

## Quick Start

### Create a cluster (AWS CLI sketch)

```bash
aws redshift create-cluster \
  --cluster-identifier my-dw \
  --node-type ra3.xlplus \
  --number-of-nodes 2 \
  --master-username admin \
  --master-user-password 'YourSecurePass1' \
  --db-name analytics
```

Connect via psql or any Postgres JDBC driver:

```bash
psql -h my-dw.xxxxx.us-east-1.redshift.amazonaws.com -p 5439 -U admin -d analytics
```

### Load data from S3

```sql
COPY sales
FROM 's3://my-bucket/data/sales/'
IAM_ROLE 'arn:aws:iam::123456789012:role/RedshiftCopyRole'
FORMAT AS PARQUET;
```

**COPY** is the fastest bulk load path. Avoid row-by-row INSERT for large datasets.

---

## Table Design Best Practices

1. **Use AUTO dist/sort** unless you have proven skew issues.
2. **Denormalize** — joins are expensive; star schema is ideal.
3. **Avoid VARCHAR(MAX)** — define realistic column widths for compression.
4. **Use DATE/TIMESTAMP** not strings for time columns.
5. **Encode columns** — AUTO encoding on load, or `ANALYZE COMPRESSION`.

```sql
-- Check table design advice
SELECT * FROM svv_table_info WHERE "table" = 'sales';
```

---

## Query Patterns

```sql
-- Aggregation (Redshift excels here)
SELECT DATE_TRUNC('month', sale_date), SUM(amount)
FROM sales
GROUP BY 1
ORDER BY 1;

-- Join fact + dimension
SELECT c.name, SUM(s.amount)
FROM sales s
JOIN customers c ON s.customer_id = c.id
WHERE s.sale_date >= '2024-01-01'
GROUP BY 1;
```

### EXPLAIN plan essentials

```sql
EXPLAIN
SELECT ...;
```

Look for: `DS_DIST_BOTH` (bad — both tables reshuffled), high `rows` estimates, missing sort key use.

---

## Spectrum + Data Lake

```sql
CREATE EXTERNAL SCHEMA lake
FROM DATA CATALOG
DATABASE 'glue_db'
IAM_ROLE 'arn:aws:iam::123456789012:role/RedshiftSpectrumRole';

SELECT * FROM lake.events_parquet
WHERE event_date = '2024-06-01';
```

Combine Spectrum (cold/lake data) with native Redshift tables (hot/curated) in federated queries.

---

## Materialized Views

Precompute expensive aggregations; auto-refresh or manual:

```sql
CREATE MATERIALIZED VIEW monthly_revenue AS
SELECT DATE_TRUNC('month', sale_date) AS month, SUM(amount) AS revenue
FROM sales
GROUP BY 1;

REFRESH MATERIALIZED VIEW monthly_revenue;
```

---

## Security

- **VPC** isolation; enhanced VPC routing for COPY/UNLOAD
- **Column-level access** and **row-level security**
- **Dynamic data masking**
- **Encryption** at rest (KMS) and in transit (SSL)
- **Lake Formation** integration for fine-grained S3 access

---

## Integration in Modern Stack

```
Apps/DBs → DMS/Kafka → S3 (Parquet) → COPY → Redshift
                              ↓
                    Spectrum (external tables)
                              ↓
                    QuickSight / Tableau / Metabase
```

Alternatives in same stack: **StarRocks** (faster interactive), **Trino** (federated lake queries), **Iceberg** (open table format).

---

## Monitoring

| View / Tool | Purpose |
|---|---|
| `STL_QUERY` / `SYS_QUERY_HISTORY` | Query text and duration |
| `SVL_QUERY_REPORT` | Detailed operator timing |
| `STL_WLM_QUERY` | Queue wait times |
| CloudWatch | CPU, disk, health |
| Redshift Advisor | Automated tuning recommendations |

---

## Cost Optimization

1. **Pause clusters** during off-hours (provisioned).
2. **Serverless** for intermittent workloads.
3. **RA3** — scale compute independently of storage.
4. **Resize** or **elastic resize** instead of over-provisioning.
5. **Result caching** — repeat identical queries are free/fast.
6. **Convergence** — unload cold data to S3 Spectrum, drop from cluster.

---

## Common Pitfalls

1. **Small frequent INSERTs/UPDATEs** — use staging + COPY/Swap pattern.
2. **Distribution skew** — one distkey value dominates → one slice does all work.
3. **Too many joins on large tables** — pre-aggregate or materialize.
4. **Ignoring ANALYZE** — stale stats → bad plans. Run after large loads.
5. **VACUUM neglect** — deleted rows leave dead space; auto vacuum helps but monitor.
6. **Wide tables** without column pruning in BI tools — unnecessary I/O.

---

## Maintenance Commands

```sql
ANALYZE sales;
VACUUM sales;

-- Check unsorted / stats off rows
SELECT * FROM svv_table_info WHERE "table" = 'sales';

-- Cancel long query
CANCEL 12345;  -- pid from stv_recents
```

---

## Redshift vs Alternatives

| | Redshift | Snowflake | BigQuery |
|---|---|---|---|
| Platform | AWS-native | Multi-cloud | GCP-native |
| Storage/compute | RA3 separated | Separated | Fully serverless |
| Lake integration | Spectrum | External tables | BigLake |
| Pricing model | Hourly nodes / Serverless RPU | Credits | On-demand / slots |

---

## Further Reading

- [Amazon Redshift Documentation](https://docs.aws.amazon.com/redshift/)
- [Redshift Best Practices](https://docs.aws.amazon.com/redshift/latest/dg/c_best-practices.html)
- AWS Workshop: Redshift Serverless labs

# Apache Iceberg — Crash Course

## What It Is

Apache Iceberg is an open **table format** for huge analytic datasets stored in object storage (S3, GCS, Azure Blob). It is not a query engine or a database — it is the **metadata layer** that makes data lakes behave like databases: ACID transactions, schema evolution, hidden partitioning, and time travel.

Created at Netflix; now the de facto standard for the **lakehouse** pattern.

---

## When to Use Iceberg

| Use case | Why Iceberg fits |
|---|---|
| Data lake → lakehouse | Reliable tables on Parquet/ORC/Avro in S3 |
| Streaming + batch unification | Flink/Spark write; Trino/StarRocks/Spark read same table |
| Schema changes without rewriting | Add/drop/rename columns safely |
| Partition evolution | Change partition spec without rewriting all history |
| Time travel / audit | Query snapshots as of timestamp or snapshot ID |
| GDPR deletes | Row-level deletes via delete files (position/equality) |

**Avoid Iceberg when:** data fits in a single database, you need only tiny CSV dumps, or your engine doesn't support Iceberg natively.

---

## How It Differs from Hive Tables

| | Hive-style | Iceberg |
|---|---|---|
| Partition discovery | `MSCK REPAIR`, fragile paths | Metadata-driven, no repair |
| Atomic commits | No | Yes (optimistic concurrency) |
| Schema evolution | Risky | First-class |
| Hidden partitioning | No | Yes (transforms on columns) |
| Concurrent writers | Problematic | Supported |

---

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    Iceberg Table                         │
├─────────────────────────────────────────────────────────┤
│  Catalog (Glue / REST / Hive / Nessie / JDBC)           │
│       ↓                                                  │
│  Metadata Layer                                          │
│    • metadata.json (snapshots, schema, partition spec)   │
│    • manifest list → manifest files → data/delete files│
├─────────────────────────────────────────────────────────┤
│  Data Layer (Parquet / ORC / Avro files on S3)          │
└─────────────────────────────────────────────────────────┘

Query Engine (Trino / Spark / Flink / StarRocks)
       ↓ reads metadata → plans scan → reads only needed files
```

### Key files

| Artifact | Purpose |
|---|---|
| **metadata.json** | Table state pointer: schema, snapshots, properties |
| **Manifest list** | List of manifest files for a snapshot |
| **Manifest** | List of data files with stats (min/max, null count, partition) |
| **Data files** | Parquet/ORC with rows |
| **Delete files** | Position or equality deletes for row-level ops |

---

## Core Concepts

### Snapshot
Immutable table version. Each commit creates a new snapshot; old snapshots retained per retention policy.

### Catalog
Registry mapping `database.table` → current metadata location. Options:

- **AWS Glue Catalog**
- **REST Catalog** (Polaris, Lakekeeper, Tabular)
- **Hive Metastore**
- **Nessie** (Git-like branching for tables)

### Partition Spec\Transform
Partitions defined by **transforms** on source columns — not raw path columns:

```sql
-- Hidden partitioning: user writes event_time; Iceberg buckets/partitions internally
PARTITIONED BY (days(event_time), bucket(16, user_id))
```

Transforms: `year`, `month`, `day`, `hour`, `bucket(N, col)`, `truncate(W, col)`.

### Write modes
- **Copy-on-write (COW):** updates rewrite data files (simpler reads)
- **Merge-on-read (MOR):** updates go to delete files + new data (faster writes)

---

## Quick Start (Spark + local)

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.local.type", "hadoop") \
    .config("spark.sql.catalog.local.warehouse", "/tmp/warehouse") \
    .getOrCreate()

spark.sql("""
  CREATE TABLE local.db.events (
    event_id   BIGINT,
    user_id    BIGINT,
    event_time TIMESTAMP,
    payload    STRING
  ) USING iceberg
  PARTITIONED BY (days(event_time))
""")

df = spark.createDataFrame([(1, 100, "2024-01-15 10:00:00", "{}")], ...)
df.writeTo("local.db.events").append()
```

---

## SQL Operations (Engine-Agnostic Patterns)

```sql
-- Insert
INSERT INTO db.events SELECT ...;

-- Merge (upsert)
MERGE INTO db.events t
USING updates s ON t.event_id = s.event_id
WHEN MATCHED THEN UPDATE SET ...
WHEN NOT MATCHED THEN INSERT *;

-- Time travel
SELECT * FROM db.events FOR SYSTEM_TIME AS OF TIMESTAMP '2024-06-01 00:00:00';
SELECT * FROM db.events VERSION AS OF 1234567890123;

-- Schema evolution
ALTER TABLE db.events ADD COLUMN country STRING;
ALTER TABLE db.events RENAME COLUMN payload TO event_json;

-- Partition spec evolution (new data uses new spec; old unchanged)
ALTER TABLE db.events ADD PARTITION FIELD bucket(32, user_id);
```

---

## Engine Support Matrix (High Level)

| Engine | Read | Write | MERGE | Notes |
|---|---|---|---|---|
| **Spark** | ✅ | ✅ | ✅ | Reference implementation |
| **Flink** | ✅ | ✅ | ✅ | Streaming sink |
| **Trino** | ✅ | ✅ | ✅ | Great for interactive |
| **StarRocks** | ✅ | ✅ | Varies | External/Iceberg catalog |
| **Redshift** | Via Spectrum | Limited | — | Not native Iceberg |

---

## Catalog Setup (AWS Glue Example)

```properties
# Spark
spark.sql.catalog.glue=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.glue.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog
spark.sql.catalog.glue.warehouse=s3://my-lake/warehouse/
spark.sql.catalog.glue.io-impl=org.apache.iceberg.aws.s3.S3FileIO
```

Trino `iceberg.properties`:

```properties
connector.name=iceberg
iceberg.catalog.type=glue
hive.metastore.glue.region=us-east-1
```

---

## Compaction & Maintenance

Small files hurt performance. Schedule:

| Procedure | Purpose |
|---|---|
| **rewrite_data_files** | Compact small Parquet into larger files |
| **rewrite_manifests** | Optimize manifest structure |
| **expire_snapshots** | Remove old snapshots (time travel window) |
| **remove_orphan_files** | Clean unreferenced files after failed writes |

Spark SQL:

```sql
CALL local.system.rewrite_data_files(table => 'db.events', options => map('min-input-files','5'));
CALL local.system.expire_snapshots('db.events', TIMESTAMP '2024-01-01 00:00:00', 100);
```

---

## Streaming Ingest Pattern

```
Kafka → Flink Iceberg Sink → S3 (micro-batches)
                              ↓
                    Periodic compaction (Spark job)
                              ↓
                    Trino/StarRocks for serving queries
```

Flink guarantees exactly-once with checkpointing + two-phase commit to Iceberg.

---

## Security & Governance

- **S3 IAM** on data paths
- **Lake Formation** fine-grained access with Glue catalog
- **Column masking** via engine (Trino) or catalog policies
- **Audit:** snapshot history = who changed what when (with engine logging)

---

## Common Pitfalls

1. **Small file problem** — streaming without compaction → slow queries.
2. **No catalog HA** — catalog is single point of truth; use managed REST/Glue.
3. **Concurrent write conflicts** — many writers commit same table → retry storms; partition writes or use WAP (write-audit-publish) pattern.
4. **Wrong partition transform** — high-cardinality raw partition columns → metadata explosion.
5. **Orphan files** — failed commits leave garbage; run orphan cleanup carefully.
6. **Engine version skew** — old Trino + new Iceberg spec = feature gaps.

---

## Iceberg in This Stack

```
Sources → Kafka → Flink/Spark → Iceberg (S3)
                                    ↓
                          Trino (ad-hoc SQL)
                          StarRocks (low-latency serving)
                          Redshift (Spectrum/external — if needed)
```

Iceberg is the **shared storage contract** between batch, stream, and query layers.

---

## Useful Metadata Queries (Spark)

```sql
-- Snapshots
SELECT * FROM local.db.events.snapshots;

-- Files in current snapshot
SELECT * FROM local.db.events.files;

-- History
SELECT * FROM local.db.events.history;

-- Manifests
SELECT * FROM local.db.events.manifests;
```

---

## Further Reading

- [Apache Iceberg Docs](https://iceberg.apache.org/docs/latest/)
- [Spec](https://iceberg.apache.org/spec/)
- Netflix blog: [Introducing Iceberg](https://netflixtechblog.com/introducing-iceberg)

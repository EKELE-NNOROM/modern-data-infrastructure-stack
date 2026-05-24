# Apache Kafka — Crash Course

## What It Is

Apache Kafka is a distributed **event streaming platform**. It stores streams of records (events/messages) in durable, ordered, append-only **topics**, and lets producers write and consumers read those streams at scale.

Think of it as a **high-throughput, fault-tolerant log** that many applications can publish to and subscribe from independently.

---

## When to Use Kafka

| Use case | Why Kafka fits |
|---|---|
| Real-time event pipelines | Decouples producers from consumers; handles millions of events/sec |
| Change Data Capture (CDC) | Durable log preserves every change for replay |
| Microservice communication | Async, buffer spikes, replay on failure |
| Log aggregation | Central sink for app/service logs |
| Stream processing | Kafka Streams, Flink, Spark consume and transform in flight |

**Avoid Kafka when:** you need request/response RPC, strong per-message ordering across all keys globally, or a simple task queue with low volume (use SQS/RabbitMQ instead).

---

## Core Concepts

### Topic
A named category of events (e.g., `orders`, `user-clicks`). Topics are split into **partitions**.

### Partition
An ordered, immutable sequence of records. Partitions enable parallelism — each partition can be read/written by one consumer in a group at a time.

### Offset
A monotonically increasing ID within a partition. Consumers track their position via offsets.

### Producer
Writes records to topics. Can specify a **key** — records with the same key go to the same partition (preserving order per key).

### Consumer / Consumer Group
Consumers in the same **group** share partitions (each partition → one consumer in the group). Different groups each get a full copy of the stream.

### Broker
A Kafka server node. A **cluster** is multiple brokers; data is replicated across them.

### Replication Factor (RF)
How many broker copies of each partition exist. RF=3 is common in production.

### ISR (In-Sync Replicas)
Replicas caught up with the leader. Writes are considered committed when all ISRs acknowledge.

### Schema Registry
(Confluent ecosystem) Central store for Avro/Protobuf/JSON Schema definitions, enforcing contract compatibility.

### Kafka Connect
Framework for streaming data between Kafka and external systems (databases, S3, Elasticsearch) via **connectors**.

---

## Architecture (Mental Model)

```
Producer → [Topic: orders]
              ├── Partition 0  (Broker 1 leader, Broker 2 follower)
              ├── Partition 1  (Broker 2 leader, Broker 3 follower)
              └── Partition 2  (Broker 3 leader, Broker 1 follower)
                    ↓
         Consumer Group "fulfillment"
              ├── Consumer A → Partition 0
              ├── Consumer B → Partition 1
              └── Consumer C → Partition 2
```

---

## Quick Start

### Run locally (Docker)

```bash
docker run -d --name kafka \
  -p 9092:9092 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  apache/kafka:latest
```

### CLI (or auto-create) a topic

```bash
kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic orders --partitions 3 --replication-factor 1
```

### Produce messages

```bash
kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders
> {"order_id": 1, "amount": 99.99}
```

### Consume messages

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders --from-beginning --group my-group
```

---

## Producer Essentials (Java)

```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
props.put("acks", "all");           // wait for all ISRs
props.put("retries", 3);
props.put("enable.idempotence", true); // exactly-once per partition

KafkaProducer<String, String> producer = new KafkaProducer<>(props);
producer.send(new ProducerRecord<>("orders", orderId, jsonPayload));
producer.flush();
```

**Key producer settings:**

| Setting | Meaning |
|---|---|
| `acks=0` | Fire-and-forget (fast, may lose data) |
| `acks=1` | Leader ack only |
| `acks=all` | All ISRs ack (durable) |
| `enable.idempotence=true` | Dedup retries → no duplicates on retry |

---

## Consumer Essentials (Java)

```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("group.id", "fulfillment-service");
props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
props.put("enable.auto.commit", "false"); // manual commit for at-least-once

KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
consumer.subscribe(List.of("orders"));

while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    for (ConsumerRecord<String, String> record : records) {
        process(record);
    }
    consumer.commitSync(); // commit after successful processing
}
```

---

## Delivery Semantics

| Semantics | How | Trade-off |
|---|---|---|
| **At-most-once** | Commit offset before processing | May lose messages |
| **At-least-once** | Process then commit (default manual) | May duplicate on crash |
| **Exactly-once** | Idempotent producer + transactional consumer + Kafka Streams | Higher latency, more complexity |

For exactly-once across Kafka ↔ external DB, use **transactions** or an **outbox pattern**.

---

## Partitioning Strategy

- **Key-based:** Same key → same partition → ordered per entity (e.g., per `user_id`).
- **Round-robin:** No key → even distribution, no ordering guarantee.
- **Custom partitioner:** Route by business logic.

**Rule of thumb:** `# partitions ≥ max expected parallel consumers in a group`.

---

## Retention & Compaction

| Policy | Behavior |
|---|---|
| **delete** (default) | Drop messages after `retention.ms` or when log exceeds `retention.bytes` |
| **compact** | Keep latest record per key (used for changelog topics, KTables) |

---

## Kafka in a Modern Data Stack

```
MySQL/Postgres → Debezium (CDC) → Kafka → Flink/Spark → Iceberg/S3
                                      ↓
                              StarRocks/Redshift (via Connect)
```

Common connectors: Debezium (CDC), S3 Sink, JDBC Sink, Elasticsearch Sink.

---

## Operations Checklist

- **Monitor:** consumer lag, under-replicated partitions, offline partitions, request latency
- **Alerts:** lag > threshold, ISR shrink, disk usage > 80%
- **Sizing:** ~1 KB/msg × throughput × retention = disk; network = replication × throughput
- **Upgrades:** rolling broker restarts; check inter-broker protocol version
- **Security:** SASL/SSL, ACLs per topic/principal

Useful tools: **Burrow** (lag monitoring), **Cruise Control** (rebalancing), **Conduktor/AKHQ** (UI).

---

## Common Pitfalls

1. **Too few partitions** — can't scale consumers beyond partition count.
2. **Rebalancing storms** — `max.poll.interval.ms` too low for slow processing.
3. **Hot partitions** — skewed keys cause one partition bottleneck.
4. **Large messages** — default max is 1 MB; use S3 + reference pattern for blobs.
5. **Ignoring consumer lag** — backlog grows silently until SLA breaks.
6. **No schema governance** — breaking changes crash downstream consumers.

---

## Key CLI Commands

```bash
# List topics
kafka-topics.sh --bootstrap-server localhost:9092 --list

# Describe topic (partitions, leaders, ISR)
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders

# Consumer group lag
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group my-group

# Reset offsets (dangerous — use with care)
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group my-group --topic orders --reset-offsets --to-earliest --execute
```

---

## Further Reading

- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Confluent Developer](https://developer.confluent.io/)
- Design inspiration: LinkedIn's original use case — activity  → unified data pipeline

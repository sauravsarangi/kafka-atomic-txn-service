# kafka-atomic-txn-service

A Spring Boot + Spring Kafka demo that implements **atomic “consume → process → produce”** using **Kafka transactions**.  
It reads messages from an **upstream topic**, applies deterministic business logic, writes to a **downstream topic**, and commits the consumer offset **in the same transaction** (so you don’t get “processed but not committed” or “committed but not produced”).

---

## What this service does

### Flow
1. **Consumes** records from `upstream_topic`
2. Runs `BusinessProcessor.process()` (example output: `processed:<input>`)
3. **Produces** the processed result to `downstream_topic`
4. **Commits the upstream offset atomically** with the downstream produce (Kafka transaction)

### Why this matters
This pattern prevents common failure cases:
- Produced downstream message but offset not committed → duplicate processing
- Offset committed but downstream message not produced → data loss

With Kafka transactions, these operations happen as **one atomic unit**.

---

## Tech Stack

- Java 17+
- Spring Boot
- Spring Kafka
- Kafka (Confluent images)
- Zookeeper (for local dev)
- Schema Registry (included in docker-compose; optional depending on your serializers)
- Maven

---

## Topics

Configured in `application.yml`:

```yaml
app:
  topics:
    upstream: upstream_topic
    downstream: downstream_topic
```

---

## Local Setup (Docker Desktop)

### 1) Start Kafka + Schema Registry
From the folder containing your `docker-compose.yml`:

```bash
docker compose up -d
```

Check containers:
```bash
docker ps
```

---

## IMPORTANT for Transactions on a Single Broker (local dev)

Kafka transactions require a **transaction state log**.  
On a **single-broker** local setup, you MUST configure these in the Kafka container:

```yaml
KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
```

Otherwise you can see errors like:
- `initTransactions() failed`

After adding them, restart:
```bash
docker compose down
docker compose up -d
```

---

## Create Topics

Create both topics from inside the Kafka container:

```bash
docker exec -it local-kafka bash -lc 'kafka-topics --bootstrap-server kafka:29092 --create --topic upstream_topic --partitions 1 --replication-factor 1 && kafka-topics --bootstrap-server kafka:29092 --create --topic downstream_topic --partitions 1 --replication-factor 1'
```

Verify:
```bash
docker exec -it local-kafka kafka-topics --bootstrap-server kafka:29092 --list
docker exec -it local-kafka kafka-topics --bootstrap-server kafka:29092 --describe --topic upstream_topic
docker exec -it local-kafka kafka-topics --bootstrap-server kafka:29092 --describe --topic downstream_topic
```

---

## Run the Service

### If Spring Boot runs on your laptop (recommended for local dev)
Use:
- `spring.kafka.bootstrap-servers=localhost:9092`

Then run:
```bash
mvn clean spring-boot:run
```

---

## Test: Produce to Upstream

### Send a message (value only)
```bash
echo "order-123" | docker exec -i local-kafka kafka-console-producer --bootstrap-server kafka:29092 --topic upstream_topic
```

### Send a message with a KEY (partition key)
This helps preserve ordering per key (example: per order id):

```bash
echo "order-234:order-234" | docker exec -i local-kafka kafka-console-producer --bootstrap-server kafka:29092 --topic upstream_topic --property parse.key=true --property key.separator=:
```

---

## Observe Output on Downstream

Consume downstream messages:
```bash
docker exec -it local-kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic downstream_topic --from-beginning --property print.key=true --property key.separator=" | "
```

Expected output example:
```
null | processed:order-123
order-234 | processed:order-234
```

> If you see `key=null`, it means the producer code sent only a value (no key).  
> Provide a key if you need consistent partitioning / ordering per entity.

---

## How Transactions + Offset Commit Work

In this design, the listener does roughly:

- Start transaction
- Process record
- Produce downstream
- Send consumer offsets to the transaction
- Commit transaction

If anything fails:
- Transaction is aborted
- Offset is NOT committed
- The record is retried (at-least-once until success, but the produce is protected by the aborted transaction)

---

## Common Issues & Fixes

### 1) `initTransactions() failed`
**Cause:** Transaction state log replication/min ISR not compatible with single broker.

**Fix:** Add to docker-compose Kafka env:
```yaml
KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
```

Restart Docker compose.

---

### 2) Downstream key is always `null`
**Cause:** Producer code not providing a key (common with `kafkaTemplate.send(topic, value)`).

**Fix:** Use:
```java
kafkaTemplate.send("downstream_topic", key, value);
```

---

### 3) Producer fencing / transactional.id conflicts
**Symptoms:** transaction failures when multiple producers use the same transactional id.

**Fix:** Ensure `transactional.id` is unique per producer instance, or use Spring’s `transactionIdPrefix` approach correctly.


# Lab 04: Kafka Streaming Pipeline

**Module:** Streaming Data Pipelines with Kafka  
**Duration:** 60 minutes  
**Difficulty:** Intermediate

---

## Learning Objectives

By completing this lab, you will be able to:
- Set up a local Kafka environment using Docker
- Create Kafka topics and understand partitioning
- Build a producer that publishes JSON events to Kafka
- Build a consumer that processes events in real-time
- Apply transformations to streaming data

---

## Prerequisites

Before starting this lab, ensure you have:
- [ ] Docker and Docker Compose installed
- [ ] Python 3.10+ with required packages
- [ ] Completed Lesson 4 practice problems

---

## Scenario

**RetailPulse** wants to build a real-time event processing system that:

1. Captures user events (views, clicks, purchases) as they happen
2. Processes events in real-time to detect patterns
3. Aggregates metrics for dashboards
4. Routes high-value events (purchases) to a separate stream

You'll build this system using Kafka for event streaming.

---

## Part 1: Kafka Environment Setup (10 minutes)

### Task 1.1: Start Kafka with Docker Compose

Create a `docker-compose.yml` file to run Kafka locally:

```yaml
version: '3'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.4.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
```

Start the containers:
```bash
docker-compose up -d
```

Verify Kafka is running:
```bash
docker-compose ps
```

### Task 1.2: Create Topics

Create the topics needed for this lab:

```bash
# Create user-events topic with 3 partitions
docker exec -it <kafka-container-name> kafka-topics \
  --create \
  --topic user-events \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1

# Create purchases topic for high-value events
docker exec -it <kafka-container-name> kafka-topics \
  --create \
  --topic purchases \
  --bootstrap-server localhost:9092 \
  --partitions 2 \
  --replication-factor 1

# List topics to verify
docker exec -it <kafka-container-name> kafka-topics \
  --list \
  --bootstrap-server localhost:9092
```

---

## Part 2: Event Producer (15 minutes)

### Task 2.1: Create the Producer Class

Build a producer that publishes user events to Kafka.

Key requirements:
- Use `user_id` as the partition key (ensures events for same user go to same partition)
- Events should be JSON-serialized
- Include error handling for failed sends

### Task 2.2: Produce Sample Events

Produce events from the `sample_events.json` file and also generate live events.

Verify events are being produced:
```bash
# Consume from command line to verify
docker exec -it <kafka-container-name> kafka-console-consumer \
  --topic user-events \
  --from-beginning \
  --bootstrap-server localhost:9092
```

---

## Part 3: Event Consumer (20 minutes)

### Task 3.1: Create the Consumer Class

Build a consumer that:
- Subscribes to `user-events` topic
- Processes events in real-time
- Tracks offset for reliability
- Handles errors gracefully

### Task 3.2: Implement Event Processing

For each event type, implement different processing:

| Event Type | Processing |
|------------|------------|
| `view` | Count views per product |
| `click` | Log click events |
| `add_to_cart` | Track cart additions |
| `purchase` | Calculate revenue, forward to `purchases` topic |

### Task 3.3: Run Producer and Consumer Together

1. Start the consumer in one terminal
2. Start the producer in another terminal
3. Observe real-time event processing

---

## Part 4: Stream Transformations (15 minutes)

### Task 4.1: Filter High-Value Purchases

Create a processor that:
- Filters purchase events over $100
- Enriches with a `high_value: true` flag
- Publishes to the `purchases` topic

### Task 4.2: Aggregate Metrics

Build a simple aggregator that tracks:
- Events per minute
- Revenue per minute
- Most active users

### Task 4.3: End-to-End Test

Run the complete pipeline:
1. Producer generates events
2. Consumer processes all events
3. High-value purchases are routed to separate topic
4. Metrics are aggregated and displayed

---

## Deliverables

By the end of this lab, you should have:

1. **Kafka running locally** via Docker Compose
2. **Producer class** that publishes events with partition keys
3. **Consumer class** that processes events with offset tracking
4. **Transformation logic** that filters and routes events
5. **Metrics aggregation** showing real-time statistics

---

## Alternative: Simulated Kafka

If Docker is not available, use the provided `SimulatedKafka` class in the starter notebook. This simulates Kafka's behavior using in-memory queues:

```python
# The SimulatedKafka class provides:
# - create_topic(name, partitions)
# - produce(topic, key, value)
# - consume(topic, group_id) -> yields events
# - Partition assignment based on key hash
# - Offset tracking per consumer group
```

This allows you to complete the lab concepts without actual Kafka infrastructure.

---

## Submission Checklist

- [ ] Kafka environment running (Docker or simulated)
- [ ] Topics created with correct partitions
- [ ] Producer publishes events with partition keys
- [ ] Consumer processes events and tracks offsets
- [ ] Purchase events routed to separate topic
- [ ] Metrics displayed in real-time

---

## Grading Rubric

| Criteria | Does Not Meet (1.0-2.0) | Meets Expectations (3.0) | Exceeds Expectations (4.0) |
|----------|------------------------|--------------------------|---------------------------|
| Kafka Setup | Not running | Docker or simulated working | Docker with proper config |
| Producer | Doesn't work | Produces events with keys | Includes error handling, batching |
| Consumer | Doesn't process | Basic processing works | Proper offset tracking, error handling |
| Transformations | Not implemented | Filter + route working | Aggregations + real-time display |

---

## Hints

- Use `kafka-python` library: `pip install kafka-python`
- Partition key must be bytes: `key.encode('utf-8')`
- Always close producer/consumer connections
- Consumer group ID determines offset tracking
- Use `auto_offset_reset='earliest'` to read from beginning

---

## Extension Challenges (Optional)

1. **Windowed aggregation:** Calculate metrics for sliding 5-minute windows
2. **Schema validation:** Add Avro or JSON Schema validation
3. **Multiple consumer groups:** Show how two groups process the same events
4. **Exactly-once semantics:** Implement idempotent producer
5. **Dead letter topic:** Route malformed events to error topic

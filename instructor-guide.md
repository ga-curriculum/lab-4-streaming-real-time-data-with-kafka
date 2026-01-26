# Instructor Guide: Lab 04 - Kafka Streaming Pipeline

**Module:** Streaming Data Pipelines with Kafka  
**Lab Duration:** 60 minutes  
**Prep Time:** 15 minutes

---

## Overview

This lab introduces students to Kafka concepts through hands-on implementation. Students can use either:
1. **Real Kafka** via Docker (recommended if available)
2. **Simulated Kafka** class (works everywhere, no setup)

The simulated approach teaches the same concepts without infrastructure complexity.

---

## Pre-Lab Setup

### Option A: Docker Kafka (Recommended)

If students have Docker, provide `docker-compose.yml`:

```yaml
version: '3'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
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

Start: `docker-compose up -d`

### Option B: Simulated Kafka (Fallback)

The `SimulatedKafka` class in the starter notebook provides:
- Topic creation with partitions
- Produce with partition key hashing
- Consume with offset tracking
- Consumer group isolation

This teaches the same concepts without Docker.

---

## Timing Breakdown

| Part | Duration | Focus |
|------|----------|-------|
| Setup + Topics | 10 min | Create Kafka instance and topics |
| Producer | 15 min | Implement produce_event with partition keys |
| Consumer | 20 min | Handlers, offset tracking, metrics |
| Router | 15 min | Filter, enrich, route high-value events |

---

## Key Learning Objectives

Students should understand:

1. **Partition keys** - Same user → same partition → event ordering
2. **Consumers** - Read events, track offsets, process asynchronously
3. **Handlers** - Different logic per event type
4. **Routing** - Filter and forward events to different topics

---

## Part-by-Part Teaching Notes

### Part 1: Setup (10 min)

**Key Points:**
- Topics must be created before producing
- Partition count determines parallelism limit
- More partitions = more consumers possible

**Demo:**
```python
kafka.create_topic("user-events", num_partitions=3)
# "Why 3? We might have 3 consumers processing in parallel"
```

### Part 2: Producer (15 min)

**Key Points:**
- Partition key ensures ordering per user
- Without key, events distribute randomly (no ordering guarantee)

**Common Mistakes:**
- Forgetting to encode key as string
- Not handling produce failures

**Checkpoint:**
After producing, verify with `get_topic_info()`:
```python
# Should show events distributed across partitions
{"messages_per_partition": {0: 7, 1: 6, 2: 7}}
```

### Part 3: Consumer (20 min)

**Key Points:**
- Consumer group ID determines offset tracking
- Same group = shared work; different groups = independent reads
- Handlers decouple event routing from processing logic

**Teaching Tip:**
> "Why register handlers instead of a big if/else? Modularity - you can add new event types without changing the consumer."

**Checkpoint:**
```python
# After consuming, events_by_type should match what was produced
{"view": 8, "click": 4, "add_to_cart": 4, "purchase": 4}
```

### Part 4: Router (15 min)

**Key Points:**
- Routing is a common streaming pattern
- Enrich events before forwarding (add metadata)
- Separate topics for different SLAs/consumers

**Real-world examples:**
- High-value purchases → fraud detection
- Error events → alerting system
- User events → analytics + ML separately

---

## Sample Events Dataset

The `sample_events.json` contains 20 events:
- 8 view events
- 4 click events  
- 4 add_to_cart events
- 4 purchase events (2 over $100)

Expected metrics after processing:
```python
{
    "total_revenue": 589.95,
    "purchases": 4,
    "high_value_purchases": 2  # $149.99 and $259.98
}
```

---

## Common Issues

| Issue | Cause | Solution |
|-------|-------|----------|
| "Topic does not exist" | Forgot to create topic | Call `create_topic()` first |
| Events not consumed | Wrong group_id or already consumed | Use new group_id or reset offsets |
| All events in one partition | Key is None | Ensure key_field exists in events |
| Handler not called | Event type mismatch | Check `register_handler()` event type string |

---

## Real Kafka Commands (if using Docker)

```bash
# Create topic
docker exec kafka kafka-topics --create \
  --topic user-events --partitions 3 \
  --bootstrap-server localhost:9092

# List topics
docker exec kafka kafka-topics --list \
  --bootstrap-server localhost:9092

# Console consumer (for debugging)
docker exec kafka kafka-console-consumer \
  --topic user-events --from-beginning \
  --bootstrap-server localhost:9092

# Describe topic
docker exec kafka kafka-topics --describe \
  --topic user-events \
  --bootstrap-server localhost:9092
```

---

## Extension Discussion

If time permits, discuss:

1. **What if consumer crashes?**
   - Offset tracking allows resume from last position
   - Uncommitted offsets = reprocessing (at-least-once)

2. **What if producer sends duplicate?**
   - Need idempotent consumer (check event_id)
   - Or idempotent producer (Kafka transactions)

3. **How to scale?**
   - Add partitions (can't decrease!)
   - Add consumers up to partition count
   - Consumer groups for independent processing

---

## Grading Notes

**Meets Expectations:**
- Producer publishes events with correct keys
- Consumer processes events with handlers
- Basic metrics tracked

**Exceeds Expectations:**
- Clean code with error handling
- Router working correctly
- Metrics include all event types
- Can explain partition/offset concepts

---

## Post-Lab Wrap-up

Key takeaways to reinforce:
1. Kafka is a log, not a queue (events persist, multiple readers)
2. Partition keys control ordering guarantees
3. Consumer groups enable independent processing
4. Streaming = thinking in events, not batches

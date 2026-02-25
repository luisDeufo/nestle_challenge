# Event-Driven Order Processing with Kafka (Go)

## Overview

This project implements a simple **event-driven order processing system** using **Apache Kafka** and **Go**, as part of a senior backend engineering challenge.

The goal is to demonstrate:
- Event-driven architecture design
- Kafka producer and consumer integration
- Reliability guarantees (at-least-once delivery)
- Retry handling and Dead Letter Queue (DLQ)
- Idempotent message processing
- Clear engineering tradeoffs and decisions

The system follows **Option B — Event-Driven Place Order**.

---

## 🛠️ Built With

* [Go](https://go.dev/) - The programming language used.
* [Kafka](https://kafka.apache.org/) - Event streaming platform.
* [Docker](https://www.docker.com/) - Containerization.

## Project Layout
```
├── 📁 consumer (Service responsible for consuming and processing order events)
│   ├── 📁 cmd (Application entry point)
│   │   └── 🐹 main.go
│   ├── 📁 internal
│   │   ├── 📁 domain (Domain entities and models)
│   │   │   └── 🐹 order.go
│   │   ├── 📁 kafka (Kafka integration)
│   │   │   ├── 🐹 consumer.go
│   │   │   └── 🐹 producer.go
│   │   └── 📁 service (Business logic)
│   │       └── 🐹 processor.go
│   ├── 🐳 Dockerfile
│   ├── 📄 go.mod
│   └── 📄 go.sum
├── 📁 producer (Service responsible for publishing order events)
│   ├── 📁 cmd (Application entry point)
│   │   └── 🐹 main.go
│   ├── 📁 internal
│   │   ├── 📁 api (Delivery / HTTP layer)
│   │   │   ├── 🌐 form.html
│   │   │   └── 🐹 handler.go
│   │   ├── 📁 domain (Domain entities and models)
│   │   │   └── 🐹 order_event.go
│   │   └── 📁 kafka (Kafka integration)
│   │       └── 🐹 producer.go
│   ├── 🐳 Dockerfile
│   ├── 📄 go.mod
│   └── 📄 go.sum
├── 📝 README.md
└── ⚙️ docker-compose.yml (Local infrastructure: Kafka, Zookeeper, services)
```

## Architecture Overview
```
+----------------+
|   HTTP API    |
|  (Order API)  |
+----------------+
        |
        | 1. POST /orders
        v
+----------------+
| Order Storage |
| (in-memory)   |
+----------------+
        |
        | 2. Produce event
        v
+-----------------------------+
| Kafka Topic: order.placed   |
+-----------------------------+
        |
        | 3. Consum event
        v
+-----------------------------+
| Order Consumer              |
| - Idempotency check         |
| - Retry logic               |
| - DLQ publishing            |
+-----------------------------+
```

### Components

- **Producer**
  - HTTP server exposing a simple form to create orders
  - Publishes `OrderPlaced` events to Kafka
- **Kafka**
  - Message broker used for asynchronous communication
- **Consumer**
  - Processes order events
  - Handles retries, idempotency, and DLQ routing

---

## Event Definition

### OrderPlaced Event

```json
{
  "order_id": 1001,
  "created_at": "2026-02-23T10:15:00Z",
  "customer_email": "user@email.com"
}
```
- **Field types are limited to:**
    - number
    - datetime
    - varchar (string)

## Delivery Guarantees
### At-least-once Processing
- Kafka consumer uses a consumer group
- Messages may be reprocessed in failure scenarios
- The system guarantees at-least-once delivery

### Idempotency
- Orders are processed idempotently using order_id
- Duplicate messages do not trigger duplicate processing
- In this implementation, idempotency is stored in-memory

### Retry Strategy
- Each message is retried up to 3 times
- Exponential backoff is simulated using increasing sleep intervals
- Transient errors can recover within retry limits

### Transient Failure Simulation
- Orders intentionally fail the first N attempts
- Eventually succeed without being sent to DLQ(Dead Letter Queue)

## Dead Letter Queue (DLQ)
- Messages that fail after all retries are sent to:
    - order.placed.dlq.v1
- DLQ allows:
    - Manual inspection
    - Reprocessing
    - Debugging of permanent failures

### Permanent Failure Simulation
- Certain business rules (e.g. specific email values) always fail
- These messages are routed to DLQ after retries

| Topic Name | Purpose | Retention / Details |
| :--- | :--- | :--- |
| `order.placed.v1` | **Main event stream** for all successfully received orders. | Primary source for consumers. |
| `order.placed.dlq.v1` | **Dead Letter Queue (DLQ)** for failed processing attempts. | Used after 3 failed retries for manual audit. |
---

## Running the Project
### Prerequisites
- Docker & Docker Compose
- Go 1.25+
- Ports available: 8080 (Producer), 9092/9094 (Kafka)

### Build and start all services:
```Bash
docker-compose up --build
```
### Create Topics
```Bash
docker exec -it kafka kafka-topics \
  --bootstrap-server kafka:9092 \
  --create \
  --topic order.placed.v1 \
  --partitions 3 \
  --replication-factor 1
```
```Bash
docker exec -it kafka kafka-topics \
  --bootstrap-server kafka:9092 \
  --create \
  --topic order.placed.dlq.v1 \
  --partitions 1 \
  --replication-factor 1
```

### If Run the Consumer local
```Bash
export KAFKA_BROKER=localhost:9094
go run consumer/cmd/main.go
```
### If Run the Producer local
```Bash
export KAFKA_BROKER=localhost:9094
go run producer/cmd/main.go
```
### Access the form at:
```Bash
http://localhost:8080
```

## Observing Messages
### Consume Main Topic
```Bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server kafka:9092 \
  --topic order.placed.v1 \
  --from-beginning
```
### Consume DLQ
```Bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server kafka:9092 \
  --topic order.placed.dlq.v1 \
  --from-beginning
```
## Design Decisions & Tradeoffs
### Why At-least-once?
- Simpler and more realistic for distributed systems
- Exactly-once semantics add complexity and coordination overhead

### Why In-memory Idempotency?
- Keeps the solution lightweight
- In production, this would be replaced with Redis or a database

### Why Separate DLQ?
- Prevents blocking the main consumer
- Enables operational visibility and recovery

## Possible Production Improvements
- Persistent idempotency store (Redis / DB)
- Structured logging & metrics
- Alerting on DLQ growth
- Schema validation (Avro / Schema Registry)
- Graceful shutdown & manual offset commits

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
Copyright (c) 2026 **Luis Alberto Sandoval Hernandez**
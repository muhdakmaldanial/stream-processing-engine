# Stream Processing Engine

**A real-time event streaming platform that ingests clickstream events, validates schemas, detects anomalies in real-time, and sinks processed data into a data warehouse — built with Kafka, Python, and Docker.**

[![Python](https://img.shields.io/badge/Python-3.11+-blue?logo=python&logoColor=white)](https://python.org)
[![Kafka](https://img.shields.io/badge/Apache_Kafka-3.6-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://docker.com)
[![pytest](https://img.shields.io/badge/pytest-7.0+-0A9EDC?logo=pytest&logoColor=white)](https://pytest.org)
[![License](https://img.shields.io/badge/License-MIT-green)](LICENSE)

---

## Why This Project?

Most portfolio projects show batch pipelines. Real data engineering teams increasingly need **streaming** skills. This project demonstrates:

- Producing and consuming events at scale with Kafka
- Schema enforcement using Avro + Schema Registry
- Real-time anomaly detection (bot traffic, click fraud)
- Exactly-once processing semantics
- Dead letter queues for handling bad data
- Warehouse sinking with micro-batch writes

---

## Architecture

```
┌────────────┐     ┌──────────────────┐     ┌──────────────────┐     ┌─────────────┐
│  Event      │────▶│  Kafka Broker    │────▶│  Stream          │────▶│  DuckDB     │
│  Producer   │     │  (3 partitions)  │     │  Processors      │     │  Warehouse  │
└────────────┘     └────────┬─────────┘     └──────┬───────────┘     └─────────────┘
                            │                       │
                   ┌────────▼─────────┐    ┌───────▼───────────┐
                   │ Schema Registry  │    │  Dead Letter Queue │
                   │ (Avro schemas)   │    │  (bad events)      │
                   └──────────────────┘    └───────────────────┘
```

### Event Flow

```
1. Producer generates clickstream events (page_view, add_to_cart, purchase, search)
2. Events are serialized with Avro and validated against Schema Registry
3. Kafka routes events to partitions by user_id (ordering guarantee per user)
4. Consumer group processes events in parallel:
   a. Schema validation     → reject malformed events to DLQ
   b. Enrichment            → add session_id, geo lookup, device classification
   c. Anomaly detection     → flag bot traffic, rapid clicks, impossible sequences
   d. Aggregation           → compute real-time metrics (events/min, conversion funnel)
5. Processed events are micro-batched and sunk into DuckDB warehouse
```

---

## What This Project Demonstrates

| Skill | How It's Shown |
|-------|---------------|
| **Kafka Architecture** | Multi-partition topics, consumer groups, offset management |
| **Schema Evolution** | Avro schemas with backward compatibility via Schema Registry |
| **Stream Processing** | Windowed aggregations, sessionization, real-time anomaly detection |
| **Error Handling** | Dead letter queues, poison pill handling, retry logic |
| **Exactly-Once** | Idempotent producer + transactional consumer pattern |
| **Testing** | Unit tests for processors, integration tests with embedded Kafka |
| **Observability** | Structured logging, consumer lag monitoring, processing metrics |
| **Infrastructure** | Docker Compose with Kafka, Zookeeper, Schema Registry, and app |

---

## Quick Start

```bash
# Clone the repo
git clone https://github.com/muhdakmaldanial/stream-processing-engine.git
cd stream-processing-engine

# Start Kafka infrastructure
docker compose up -d

# Wait for Kafka to be ready
./scripts/wait_for_kafka.sh

# Register Avro schemas
python scripts/register_schemas.py

# Start the producer (generates ~100 events/sec)
python -m src.producer.clickstream_producer

# In another terminal — start the consumer
python -m src.consumer.stream_consumer

# Run tests
python -m pytest tests/ -v
```

---

## Project Structure

```
stream-processing-engine/
├── src/
│   ├── producer/
│   │   ├── __init__.py
│   │   ├── clickstream_producer.py    # Generates realistic clickstream events
│   │   └── event_models.py            # Pydantic models for event types
│   ├── consumer/
│   │   ├── __init__.py
│   │   ├── stream_consumer.py         # Kafka consumer with processing pipeline
│   │   └── warehouse_sink.py          # Micro-batch writer to DuckDB
│   ├── processors/
│   │   ├── __init__.py
│   │   ├── schema_validator.py        # Validate events against Avro schema
│   │   ├── enricher.py                # Add session, geo, device metadata
│   │   ├── anomaly_detector.py        # Real-time bot/fraud detection
│   │   └── aggregator.py              # Windowed metrics computation
│   └── schema_registry/
│       ├── __init__.py
│       └── registry_client.py         # Schema Registry helper
├── config/
│   ├── kafka.yml                      # Broker, topic, consumer group config
│   └── schemas/                       # Avro schema definitions
│       ├── clickstream_v1.avsc
│       └── clickstream_v2.avsc
├── docker/
│   └── Dockerfile.app
├── tests/
│   ├── test_producer.py
│   ├── test_processors.py
│   ├── test_anomaly_detector.py
│   └── test_warehouse_sink.py
├── scripts/
│   ├── register_schemas.py
│   ├── wait_for_kafka.sh
│   └── create_topics.sh
├── docs/
│   ├── architecture.md
│   └── schema_evolution.md
├── .github/workflows/
│   └── ci.yml
├── docker-compose.yml
├── requirements.txt
├── Makefile
└── README.md
```

---

## Event Schema (Avro)

```json
{
  "type": "record",
  "name": "ClickstreamEvent",
  "namespace": "com.ecommerce.clickstream",
  "fields": [
    {"name": "event_id",    "type": "string"},
    {"name": "user_id",     "type": "string"},
    {"name": "session_id",  "type": "string"},
    {"name": "event_type",  "type": {"type": "enum", "name": "EventType",
      "symbols": ["page_view", "add_to_cart", "remove_from_cart", "purchase", "search"]}},
    {"name": "page_url",    "type": "string"},
    {"name": "product_id",  "type": ["null", "string"], "default": null},
    {"name": "timestamp",   "type": "long", "logicalType": "timestamp-millis"},
    {"name": "user_agent",  "type": "string"},
    {"name": "ip_address",  "type": "string"},
    {"name": "metadata",    "type": {"type": "map", "values": "string"}, "default": {}}
  ]
}
```

---

## Anomaly Detection Rules

| Rule | Detection Method | Action |
|------|-----------------|--------|
| **Bot Traffic** | >50 events/minute from same user | Flag + route to DLQ |
| **Click Fraud** | >10 purchases in 5 minutes | Flag + alert |
| **Impossible Sequence** | Purchase without prior page_view | Flag for review |
| **Session Hijack** | IP change mid-session | Flag + log |
| **Data Quality** | Missing required fields | Route to DLQ |

---

## Makefile Commands

```bash
make up              # Start Kafka + Zookeeper + Schema Registry
make down            # Stop all services
make topics          # Create Kafka topics
make schemas         # Register Avro schemas
make produce         # Start event producer
make consume         # Start stream consumer
make test            # Run pytest suite
make logs            # Tail consumer logs
make lag             # Check consumer group lag
make clean           # Stop services + remove volumes
```

---

## Tech Stack

| Component | Technology | Why |
|-----------|-----------|-----|
| Message Broker | Apache Kafka 3.6 | Industry-standard distributed streaming |
| Serialization | Apache Avro | Compact binary format with schema evolution |
| Schema Management | Confluent Schema Registry | Centralized schema governance |
| Processing | Python (confluent-kafka) | Native Kafka client with full feature support |
| Warehouse | DuckDB | Embedded OLAP database, zero infrastructure |
| Validation | Pydantic | Type-safe event models |
| Testing | pytest | Unit + integration tests |
| Infrastructure | Docker Compose | One-command local setup |

---

## License

MIT License. See [LICENSE](LICENSE) for details.

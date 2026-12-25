# Kafka Streaming Data Pipeline

A real-time streaming data pipeline built with **Python, Apache Kafka, and PostgreSQL**. The project simulates sensor events, processes them through Kafka, validates incoming data, handles late and malformed events, and performs event-time window aggregation.

## Architecture

```text
Event Generator
      |
      v
Kafka Producer
      |
      v
Apache Kafka
(sensor-events)
      |
      v
Kafka Consumer
      |
      v
Event Validation
      |
      +--------------------+
      |                    |
      v                    v
Valid Events         Invalid Events
      |                    |
      v                    v
Window Aggregation   Dead Letter Queue
      |
      v
PostgreSQL
      |
      +-- processed_events
      +-- window_aggregates
      +-- late_events
      +-- dead_letter_events
      +-- stream_state
```

## Technologies

- Python 3.12
- Apache Kafka 7.7.1
- PostgreSQL 16
- Docker and Docker Compose
- kafka-python
- SQL
- pytest

## Features

- Synthetic sensor event generation
- Kafka-based event streaming
- Event validation and malformed event detection
- Duplicate event detection
- Event-time tumbling window aggregation
- Watermark-based late event handling
- Configurable allowed lateness
- Dead Letter Queue (DLQ)
- PostgreSQL data persistence
- Streaming state recovery
- Transactional event processing
- Automated unit testing
- Dockerized infrastructure

## Project Structure

```text
Kafka-Streaming-Data-Pipeline/
│
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
├── README.md
│
├── sql/
│   └── schema.sql
│
├── src/
│   ├── consumer/
│   │   ├── event_validator.py
│   │   ├── kafka_consumer.py
│   │   └── dead_letter_handler.py
│   │
│   ├── database/
│   │   ├── db_connection.py
│   │   └── postgres_sink.py
│   │
│   ├── producer/
│   │   ├── event_generator.py
│   │   └── kafka_producer.py
│   │
│   └── streaming/
│       └── window_aggregator.py
│
└── tests/
    ├── test_event_validator.py
    └── test_window_aggregator.py
```

## Getting Started

### 1. Clone the repository

```bash
git clone https://github.com/elvin0050/Kafka-Streaming-Data-Pipeline.git
cd Kafka-Streaming-Data-Pipeline
```

### 2. Create a virtual environment

```bash
python -m venv .venv
```

Activate it on Windows:

```powershell
.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure environment variables

Create a `.env` file based on `.env.example`:

```powershell
Copy-Item .env.example .env
```

Update the configuration values if necessary.

### 5. Start Docker services

```bash
docker compose up -d
```

### 6. Generate sensor events

```bash
python -m src.producer.event_generator
```

### 7. Start the Kafka consumer

Open a terminal and run:

```bash
python -m src.consumer.kafka_consumer
```

### 8. Publish events

Open another terminal and run:

```bash
python -m src.producer.kafka_producer
```

The producer publishes generated events to the Kafka topic, while the consumer validates and processes them.

## Testing

Run the automated test suite:

```bash
python -m pytest -v
```

**Latest test results:**

- Event validator: 8 tests passed
- Window aggregator: 5 tests passed
- Total: 13 tests passed

## Sample Processing Results

A successful test run with 1,000 generated events produced the following results:

| Database Table | Records |
|---|---:|
| processed_events | 990 |
| window_aggregates | 170 |
| late_events | 50 |
| dead_letter_events | 10 |
| **Total generated events** | **1,000** |

These results demonstrate successful validation, late event handling, and window aggregation.

## Key Concepts Demonstrated

- Real-time data streaming
- Event-driven architecture
- Event-time processing
- Tumbling windows
- Watermarks and allowed lateness
- Data validation
- Idempotent event processing
- Dead Letter Queues
- Database transactions
- State persistence and recovery

## Author

**Elvin Karimli**

GitHub: [elvin0050](https://github.com/elvin0050)

---

*This project was developed as a practical implementation of a Kafka-based real-time data engineering pipeline.*
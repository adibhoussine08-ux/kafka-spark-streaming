# ⚡ Real-Time E-Commerce Streaming Pipeline

A real-time data streaming platform that simulates e-commerce events (clicks, purchases), processes them with PySpark Structured Streaming, and displays live analytics on a Streamlit dashboard.

## Architecture

```
[Event Producer] → Kafka Topics → [Spark Structured Streaming]
                                           ↓
                                    PostgreSQL (metrics)
                                           ↓
                               [Streamlit Dashboard 📊]
```

## Tech Stack

| Component | Technology |
|-----------|-----------|
| **Message Broker** | Apache Kafka 7.5 (Confluent) |
| **Stream Processing** | PySpark Structured Streaming 3.5 |
| **Schema Registry** | Confluent Schema Registry |
| **Storage** | PostgreSQL 15 |
| **Dashboard** | Streamlit + Plotly |
| **Monitoring** | Kafka UI |
| **Container** | Docker Compose |

## Features

- 🚀 **High-throughput producer** — 20 events/sec simulating real user behavior
- 🪟 **Windowed aggregations** — 1-min page views, 5-min revenue windows
- 💧 **Watermarks** — late data handling (2-5 minute tolerance)
- 📊 **Live dashboard** — auto-refreshes every 10 seconds
- 🗺️ **Kafka UI** — visual topic & consumer group monitoring

## Quick Start

```bash
git clone https://github.com/YOUR_USERNAME/kafka-spark-streaming.git
cd kafka-spark-streaming

# Start infrastructure
docker compose up -d

# Wait 30 seconds for Kafka to be ready, then start the producer
pip install confluent-kafka
python producer/event_producer.py

# In a new terminal, submit the Spark job
docker exec spark-master spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.1 \
  /opt/spark-apps/streaming_job.py

# View the live dashboard
open http://localhost:8501

# Monitor Kafka topics
open http://localhost:8090
```

## Kafka Topics

| Topic | Description | Throughput |
|-------|-------------|-----------|
| `ecommerce.user.clicks` | Page clicks and product views | ~18 events/sec |
| `ecommerce.user.purchases` | Completed purchases | ~2 events/sec |

## Streaming Jobs

### Click Stream Processor
- **Window**: 1-minute tumbling windows
- **Metrics**: page views, unique users, unique sessions per page/country/device
- **Watermark**: 2 minutes

### Purchase Stream Processor
- **Window**: 5-minute tumbling windows
- **Metrics**: revenue, order count, AOV, units sold per category/country
- **Watermark**: 5 minutes

## Project Structure

```
kafka-spark-streaming/
├── producer/
│   └── event_producer.py       # Kafka event generator
├── spark/
│   └── streaming_job.py        # PySpark streaming processor
├── dashboard/
│   ├── app.py                  # Streamlit dashboard
│   ├── Dockerfile
│   └── requirements.txt
├── config/
│   └── init_analytics_db.sql   # PostgreSQL schema
├── docker-compose.yml
└── requirements.txt
```

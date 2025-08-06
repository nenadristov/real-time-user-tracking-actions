# Real-Time User Tracking and Analytics

A scalable data engineering project for real-time processing and analytics of user interaction events from a music streaming application. This project implements a complete data pipeline following the medallion architecture (bronze, silver, gold layers) to process streaming events, clean data, and generate actionable analytics.

## Project Overview

This project simulates and processes four types of user events:
- **Search Events**: When users search for content
- **Playlist Events**: When users interact with playlists
- **Engagement Events**: When users engage with content
- **Playback Events**: When users play or pause content

The data flows through a three-tier medallion architecture:
1. **Bronze Layer**: Raw data ingestion from Kafka streams
2. **Silver Layer**: Cleaned and transformed data
3. **Gold Layer**: Analytics-ready aggregated data

## Architecture

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│                 │     │                 │     │                 │     │                 │
│  Data Producers ├────►│  Kafka Topics   ├────►│  Spark Jobs     ├────►│  Analytics      │
│                 │     │                 │     │                 │     │                 │
└─────────────────┘     └─────────────────┘     └─────────────────┘     └─────────────────┘
                                                       │
                                                       │
                                                       ▼
┌──────────────────────────────────────────────────────────────────────────────────┐
│                                                                                  │
│                                 Delta Lake Storage                               │
│                                                                                  │
│  ┌─────────────────┐          ┌─────────────────┐          ┌─────────────────┐  │
│  │                 │          │                 │          │                 │  │
│  │  Bronze Layer   │────────► │  Silver Layer   │────────► │  Gold Layer     │  │
│  │                 │          │                 │          │                 │  │
│  └─────────────────┘          └─────────────────┘          └─────────────────┘  │
│                                                                                  │
└──────────────────────────────────────────────────────────────────────────────────┘
```

## Prerequisites

- Docker and Docker Compose
- Python 3.10+
- Java 11+ (for Spark)
- Apache Spark 3.3+
- Apache Kafka
- Delta Lake

## Setup Instructions

### 1. Clone the Repository

```bash
git clone <repository-url>
cd real-time-user-tracking-actions
```

### 2. Environment Configuration

Create a `.env` file in the root directory with the same structure as in `.env.example`


### 3. Start Containers

```bash
docker-compose up -d
```

This will start Kafka, Zookeeper, and PostgreSQL services.

### 4. Create a virtual environment
```bash
python -m venv venv
source venv/bin/activate
```

### 5. Install Dependencies

```bash
pip install -r requirements.txt
```

## Running the Pipeline

### 1. Generate Sample Data

```bash
# Basic usage with required event-types parameter
python scripts/kafka_event_producer.py --event-types all

# Generate specific event types
python scripts/kafka_event_producer.py --event-types search_performed,playlist_created

# Use shortcuts for event categories
python scripts/kafka_event_producer.py --event-types search  # All search events
python scripts/kafka_event_producer.py --event-types engagement  # All engagement events 
python scripts/kafka_event_producer.py --event-types playlist  # All playlist events

# Generate a specific number of events
python scripts/kafka_event_producer.py --event-types all --count 100

# Control the delay between events
python scripts/kafka_event_producer.py --event-types all --min-delay 0.5 --max-delay 2.0

# Generate events with a fixed date
python scripts/kafka_event_producer.py --event-types all --fixed-date 2025-08-05
```

This script generates sample events and sends them to Kafka topics. The script supports different event types and configuration options:

### 2. Start the Spark Streaming Jobs

Start the bronze layer processing:
```bash
bash scripts/start_spark_streaming.sh
```

Start the silver layer processing:
```bash
bash scripts/start_silver_processor.sh --date {DATE}
```

Start the gold layer processing:
```bash
bash scripts/start_gold_processor.sh --date {DATE}
```

## Project Structure

- `real_time_user_tracking/`: Main project code
  - `consumers/`: Spark jobs for processing data through different layers
  - `core/`: Core configurations and utilities
  - `data_producers/`: Generators for simulating user events
  - `models/`: Pydantic models for event schemas
- `scripts/`: Automation scripts for running different components
- `sql/`: SQL scripts for database initialization

## Data Flow

1. **Data Generation**: Simulated events are created and sent to Kafka topics
2. **Bronze Layer**: Raw events are read from Kafka and stored as-is
3. **Silver Layer**: Events are cleaned, validated, and transformed
4. **Gold Layer**: Analytics are computed and stored for visualization

## Analytics Generated

The gold layer produces several analytics tables:
- Content engagement metrics
- Geographic distribution of users
- Hourly search metrics

# Real-Time Data Processing Pipeline

[![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logoColor=white&logo=python)](https://www.python.org/)
[![MongoDB](https://img.shields.io/badge/MongoDB-47A248?style=flat&logoColor=white&logo=mongodb)](https://www.mongodb.com/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=flat&logoColor=white&logo=apachekafka)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=flat&logoColor=white&logo=apachespark)](https://spark.apache.org/)

A real-time streaming pipeline that takes ball-by-ball cricket data stored in MongoDB, publishes it to **per-match Kafka topics**, and re-groups/re-streams it with **Apache Spark Streaming**, so downstream consumers can subscribe to a single match's live event stream.

## How it works

```mermaid
flowchart LR
    A[(MongoDB<br/>Ball_by_Ball.data)] -->|read records| B[Kafka Producer]
    B -->|publish by Match_Id| C[["Kafka Topic<br/>match_&lt;Match_Id&gt;"]]
    C --> D[Spark Streaming<br/>StreamingContext]
    D -->|parse JSON| E[groupByKey<br/>by Match_Id]
    E -->|re-publish per match| C
```

- **MongoDB** holds the raw ball-by-ball records (`Ball_by_Ball.data`).
- A **Kafka producer** reads each record and publishes it to a topic named `match_<Match_Id>`, so every match gets its own topic.
- A **Spark Streaming** job consumes the stream, parses the JSON payloads, and groups records by `Match_Id`.
- Grouped records are re-published back to their match-specific Kafka topic for downstream consumers.
- A delivery callback logs whether each Kafka publish succeeded or failed.

## Tech stack

- Python 3
- [`pymongo`](https://pymongo.readthedocs.io/) — MongoDB client
- [`confluent-kafka`](https://github.com/confluentinc/confluent-kafka-python) — Kafka producer
- [Apache Spark](https://spark.apache.org/) (`pyspark`, Spark Streaming)

## Requirements

- Python 3.x
- A running MongoDB instance (default: `mongodb://localhost:27017/`)
- A running Kafka broker (default: `localhost:9092`)
- Apache Spark with the Python bindings (`pyspark`)

Install the Python dependencies:

```bash
pip install pymongo confluent-kafka pyspark
```

## Usage

1. Start MongoDB and Kafka locally (or point `MONGO_CONNECTION_STRING` / `KAFKA_BOOTSTRAP_SERVERS` in `pipeline_code.py` at your own instances).
2. Load ball-by-ball match data into the `Ball_by_Ball.data` MongoDB collection.
3. Run the pipeline:

```bash
python pipeline_code.py
```

Each match's events will be published to its own Kafka topic (`match_<Match_Id>`), and delivery status will be printed to the console.

## Project structure

```
.
└── pipeline_code.py   # MongoDB -> Kafka producer -> Spark Streaming -> Kafka
```

## Author

[AlizaSaadi](https://github.com/AlizaSaadi)

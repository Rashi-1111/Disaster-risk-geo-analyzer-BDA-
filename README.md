# Real-Time Disaster Risk Prediction using Spark, Kafka, and ML

This project builds a local end-to-end streaming pipeline for disaster risk prediction using:

- Kafka for ingestion
- Spark Structured Streaming for processing
- MLlib KMeans for clustering
- NASA EONET API for live disaster events
- Console and CSV outputs for monitoring and storage

It is designed to be simple enough for a college project and structured clearly enough to explain in interviews and viva sessions.

## Project Structure

```text
real-time-disaster-risk-prediction/
|-- config.py
|-- consumer.py
|-- producer.py
|-- utils.py
|-- requirements.txt
|-- README.md
|-- checkpoints/
`-- output/
```

## Architecture Diagram

```text
+------------------+       +---------------------+       +-----------------------------+
| NASA EONET API   | ----> | Kafka Producer      | ----> | Kafka Topic: disaster-events |
+------------------+       | producer.py         |       +-----------------------------+
         |                 +---------------------+                      |
         | API failure                                                   v
         |                                                      +--------------------------+
         +-----> Simulated fallback data ---------------------> | Spark Structured Stream   |
                                                                | consumer.py              |
                                                                +--------------------------+
                                                                              |
                                                                              v
                                                          +--------------------------------------+
                                                          | Parsing + Feature Engineering         |
                                                          | JSON schema, severity, window stats   |
                                                          +--------------------------------------+
                                                                              |
                                                                              v
                                                          +--------------------------------------+
                                                          | MLlib KMeans + Risk Classification    |
                                                          | RED / YELLOW / GREEN                  |
                                                          +--------------------------------------+
                                                                              |
                                                 +----------------------------+---------------------------+
                                                 |                                                            |
                                                 v                                                            v
                                   +---------------------------+                              +---------------------------+
                                   | Console Output            |                              | CSV Output                |
                                   +---------------------------+                              +---------------------------+
```

## Module Explanation

### `config.py`

Stores all runtime configuration in one place:

- Kafka server and topic
- NASA API URL
- Spark app settings
- Output and checkpoint directories
- Streaming and KMeans parameters

### `utils.py`

Contains shared helper functions:

- logger setup
- fetch data from NASA EONET API
- normalize raw API response
- severity scoring
- region label generation for hotspot detection
- fallback simulated data generation
- JSON serialization

### `producer.py`

Acts as the streaming data producer:

- fetches events from NASA EONET periodically
- falls back to simulated events if API fails
- serializes each event as JSON
- pushes events into Kafka topic `disaster-events`

### `consumer.py`

Acts as the real-time analytics pipeline:

- reads streaming data from Kafka
- parses JSON using a schema
- handles null values safely
- creates rolling 10-minute window features
- detects hotspot locations by grouping on region
- applies MLlib KMeans clustering
- assigns risk labels: `RED`, `YELLOW`, `GREEN`
- writes results to console and CSV

## Data Flow

1. Producer fetches live disaster events from NASA EONET.
2. If the API fails, simulated disaster events are generated.
3. Events are pushed into Kafka as JSON messages.
4. Spark Structured Streaming reads the Kafka topic.
5. Spark parses the JSON payload into structured columns.
6. Feature engineering adds severity, rolling counts, and average severity.
7. KMeans clustering predicts event clusters.
8. Risk level is classified into `RED`, `YELLOW`, or `GREEN`.
9. Results are displayed in console and stored in CSV files.

## Features Used for ML

The KMeans model uses:

- `severity`
- `window_event_count`
- `avg_severity`

These are first assembled into a feature vector and standardized using `StandardScaler`.

## Risk Classification Logic

For easy explanation in a viva, the project keeps risk labeling straightforward:

- `RED` if severity >= 8
- `YELLOW` if severity >= 5 and < 8
- `GREEN` if severity < 5

Hotspot detection:

- `HOTSPOT` if events in the same region within the window are 3 or more
- otherwise `NORMAL`

## How to Run

### 1. Install Python packages

```bash
pip install -r requirements.txt
```

### 2. Start Zookeeper

```bash
bin/zookeeper-server-start.sh config/zookeeper.properties
```

### 3. Start Kafka server

```bash
bin/kafka-server-start.sh config/server.properties
```

### 4. Create Kafka topic

```bash
bin/kafka-topics.sh --create --topic disaster-events --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### 5. Start the Kafka producer

```bash
python producer.py
```

### 6. Start the Spark consumer

Use the Kafka package that matches your Spark and Scala version.

```bash
spark-submit \
  --master local[*] \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  consumer.py
```

## Kafka + Spark Local Setup Notes

### Install Kafka

Download and extract Apache Kafka locally:

```bash
wget https://downloads.apache.org/kafka/3.7.0/kafka_2.13-3.7.0.tgz
tar -xzf kafka_2.13-3.7.0.tgz
cd kafka_2.13-3.7.0
```

### Install Spark

Download Spark locally:

```bash
wget https://downloads.apache.org/spark/spark-3.5.1/spark-3.5.1-bin-hadoop3.tgz
tar -xzf spark-3.5.1-bin-hadoop3.tgz
cd spark-3.5.1-bin-hadoop3
```

Add Spark to your path if needed:

```bash
export SPARK_HOME=/path/to/spark-3.5.1-bin-hadoop3
export PATH=$SPARK_HOME/bin:$PATH
```

## Sample Console Output

```text
+-----------+--------------------------+-------------+-------------+--------+------------------+------------+----------+----------+--------------+-------------------+
|event_id    |title                     |category     |region       |severity|window_event_count|avg_severity|cluster_id|risk_level|hotspot_status|event_timestamp    |
+-----------+--------------------------+-------------+-------------+--------+------------------+------------+----------+----------+--------------+-------------------+
|EONET_001   |Wildfire in Canada        |Wildfires    |52.1_-113.5  |9.0     |4                 |8.7         |2         |RED       |HOTSPOT       |2026-04-21 18:20:00|
|EONET_002   |Flood in India            |Floods       |22.6_88.4    |7.5     |2                 |7.0         |1         |YELLOW    |NORMAL        |2026-04-21 18:21:00|
|SIM-3-171...|Simulated Drought Event   |Drought      |13.2_77.5    |6.0     |1                 |6.0         |1         |YELLOW    |NORMAL        |2026-04-21 18:21:20|
|EONET_004   |Sea Ice Monitoring Event  |Sea and Lake Ice|-65.0_40.0|4.0     |1                 |4.0         |0         |GREEN     |NORMAL        |2026-04-21 18:22:00|
+-----------+--------------------------+-------------+-------------+--------+------------------+------------+----------+----------+--------------+-------------------+
```

## Expected CSV Output Columns

Files will be written under:

```text
./output/disaster_risk_csv
```

Columns:

- `event_id`
- `title`
- `category`
- `region`
- `severity`
- `window_event_count`
- `avg_severity`
- `cluster_id`
- `risk_level`
- `hotspot_status`
- `event_timestamp`

## What You Need To Do

You need to perform these steps on your machine:

1. Install Java, Kafka, and Spark locally.
2. Run `pip install -r requirements.txt`.
3. Start Zookeeper and Kafka.
4. Create the Kafka topic.
5. Run `python producer.py`.
6. Run `spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 consumer.py`.

## Important Notes

- Internet is required for live NASA API access.
- If the API is down, the producer will automatically generate simulated data.
- The project is designed for local execution and demo purposes.
- For a classroom demo, keep Kafka, producer, and consumer open in separate terminals.

## Viva Questions and Answers

### 1. Why is Kafka used in this project?

Kafka acts as a distributed message broker. It decouples data ingestion from processing so the producer and consumer can run independently.

### 2. Why use Spark Structured Streaming?

Spark Structured Streaming allows us to process streaming data using DataFrame APIs, windowing, aggregation, and machine learning integration.

### 3. Why use KMeans?

KMeans is a simple unsupervised machine learning algorithm. It groups disaster events into clusters based on similarity without requiring labeled training data.

### 4. Why is severity manually assigned?

NASA EONET provides category information, but not a direct numeric severity value for this project. So we assign a simple severity score based on category to make clustering possible.

### 5. What is hotspot detection?

Hotspot detection identifies regions where multiple disaster events occur in a short time window, indicating concentrated risk.

### 6. What is window-based aggregation?

It groups streaming events over a time period, here the last 10 minutes, to calculate counts and average severity for recent activity.

### 7. Why do we need a schema while parsing Kafka JSON?

Schema helps Spark convert JSON strings into structured columns with proper data types, making transformations reliable and efficient.

### 8. What happens if the API fails?

The producer catches the exception, logs the error, and switches to simulated data so the pipeline keeps running.

### 9. Why write output to both console and CSV?

Console output is useful for live monitoring during a demo, while CSV gives persistent records for later analysis.

### 10. Is this project batch or streaming?

It is a streaming project because data continuously flows from the API to Kafka and then to Spark in near real time.

## Possible Improvements

- add a dashboard using Streamlit
- store output in PostgreSQL or Elasticsearch
- replace manual severity mapping with a trained prediction model
- deploy Kafka and Spark with Docker
- add alert notifications for `RED` risk events

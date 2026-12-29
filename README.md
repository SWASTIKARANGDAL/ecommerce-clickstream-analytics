
# Real-Time E-Commerce Clickstream Analytics & Churn Prediction

An end-to-end streaming analytics project that simulates e-commerce customer activity, processes clickstream events using Apache Kafka and Apache Spark Structured Streaming, and applies a machine learning model to predict session-level churn.

## Overview

E-commerce platforms generate large volumes of customer interaction data, including page views, searches, product clicks, cart additions, and checkout activities.

Analyzing these interactions helps businesses understand customer behaviour and identify sessions that may indicate potential customer disengagement.

This project implements a real-time clickstream processing pipeline that:

- Generates synthetic e-commerce customer activity.
- Streams events through Apache Kafka.
- Processes incoming events using Apache Spark Structured Streaming.
- Aggregates customer activity into time-based session features.
- Uses a Spark MLlib Random Forest classifier to predict churn.
- Stores processed predictions in Parquet format.

The implementation is designed as an educational prototype that can be executed locally on a Windows machine.

## Problem Statement

E-commerce platforms need to process continuous customer interaction data and identify behavioural patterns that may indicate customer disengagement.

Traditional batch processing may not provide sufficiently frequent insights into incoming activity.

This project demonstrates a streaming-based approach to collecting, processing, aggregating, and classifying customer interaction data.

## Objectives

1. Simulate continuous e-commerce clickstream events.
2. Ingest streaming events using Apache Kafka.
3. Perform event-time processing using Spark Structured Streaming.
4. Calculate session-level behavioural features.
5. Apply machine learning for churn classification.
6. Store processed results in an efficient columnar format.

## Key Features

- Synthetic clickstream event generation.
- Kafka-based event ingestion.
- Spark Structured Streaming.
- Event-time watermarking.
- Sliding-window aggregation.
- Session-level feature extraction.
- Random Forest classification using Spark MLlib.
- Parquet-based prediction storage.
- Checkpointing for streaming progress.
- Result inspection through a Python script.

## System Architecture

```text
       Synthetic Clickstream Generator
                    |
                    v
             Apache Kafka
          Topic: clickstream-raw
                    |
                    v
       Spark Structured Streaming
                    |
             JSON Parsing
                    |
          Event-Time Processing
                    |
           5-Minute Watermark
                    |
       15-Minute Sliding Windows
          (1-Minute Slide)
                    |
                    v
        Session Feature Aggregation
                    |
                    v
         Spark MLlib Random Forest
                    |
                    v
           Churn Classification
                    |
                    v
           Parquet Output
                    |
                    v
          Prediction Records
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11 | Application development |
| Apache Kafka | Streaming event ingestion |
| Apache Spark 4.0.1 | Distributed data processing framework, executed locally |
| Spark Structured Streaming | Real-time stream processing |
| Spark MLlib | Random Forest machine learning |
| Docker Desktop | Running Kafka locally |
| Java 21 | Runtime required by Spark |
| Hadoop utilities 3.4.1 | Windows local file-operation support |
| Parquet | Processed data storage |

## How the System Works

### 1. Clickstream Event Generation

The Python producer generates synthetic customer interactions such as:

- VIEW
- SEARCH
- ADD_TO_CART
- REMOVE
- CHECKOUT

Each event contains information such as user ID, session ID, timestamp, action type, product category, device type, dwell time, and cart value.

### 2. Kafka Event Ingestion

The generated JSON events are published to the Kafka topic:

`clickstream-raw`

Kafka acts as the message broker between the event producer and the Spark processing application.

### 3. Stream Processing

Spark Structured Streaming reads events from Kafka and parses the JSON records using a predefined schema.

The application applies:

- A 5-minute event-time watermark.
- A 15-minute sliding window.
- A 1-minute sliding interval.
- Grouping by session ID.

### 4. Feature Aggregation

For each session and time window, Spark calculates:

| Feature | Description |
|---|---|
| total_clicks | Number of events |
| total_dwell_time | Total time spent across events |
| cart_adds | Number of add-to-cart actions |
| max_cart_value | Highest recorded cart value |

These aggregated features are passed to the trained machine learning model.

### 5. Churn Prediction

A Random Forest classifier trained using synthetic labelled session data predicts the churn class.

The prediction is represented as:

- `0` – Non-churn class.
- `1` – Churn class.

The model also produces class probability values.

**Note:** These are synthetic demonstration labels, not verified predictions of actual customer retention.

### 6. Result Storage

Spark writes the prediction records to Parquet files in:

`output/session_predictions/`

Streaming progress is maintained using:

`checkpoints/clickstream/`

## Project Structure

```text
ecommerce-clickstream-analytics/
│
├── config/
│   └── schema.py
│
├── dataset/
│   └── sample_clickstream.json
│
├── ml/
│   └── train_model.py
│
├── producer/
│   └── clickstream_producer.py
│
├── streaming/
│   └── spark_streaming.py
│
├── scripts/
│   └── inspect_results.py
│
├── storage/
│   └── hive_queries.sql
│
├── tests/
│   ├── test_model_data.py
│   └── test_producer.py
│
├── docker-compose.yml
├── requirements.txt
├── README.md
└── .gitignore
```

Generated folders:

- `artifacts/` – Saved machine learning model.
- `output/` – Processed prediction data.
- `checkpoints/` – Streaming checkpoint information.

## Installation and Configuration

### Prerequisites

- Windows 10/11
- Python 3.11
- Java JDK 21
- Docker Desktop
- Apache Hadoop 3.4.1 Windows utilities (`winutils.exe`)

Python and Java can be installed alongside other existing versions.

### 1. Clone the Repository

```cmd
git clone https://github.com/SWASTIKARANGDAL/ecommerce-clickstream-analytics.git
cd ecommerce-clickstream-analytics
```

### 2. Create a Virtual Environment

```cmd
py -3.11 -m venv .venv
.venv\Scripts\activate.bat
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### 3. Configure Java and Hadoop

Set the environment variables in the CMD terminal.

Replace the example paths with the actual installation paths on your computer.

```cmd
set JAVA_HOME=C:\Program Files\Microsoft\jdk-21.0.13.103-hotspot
set HADOOP_HOME=C:\path\to\hadoop-3.4.1
set PATH=%JAVA_HOME%\bin;%HADOOP_HOME%\bin;%PATH%
```

Ensure that `winutils.exe` is present inside:

`%HADOOP_HOME%\bin`

Verify:

```cmd
java -version
winutils.exe
```

### 4. Start Kafka

Start Docker Desktop, then execute:

```cmd
docker compose up -d
```

Check the container:

```cmd
docker ps
```

Create the Kafka topic:

```cmd
docker exec clickstream-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic clickstream-raw --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

## How to Execute the Project

Run the following steps in the specified order.

### Step 1: Train the Machine Learning Model

From the project root:

```cmd
python ml\train_model.py
```

The trained model is saved in:

`artifacts/churn_model/`

### Step 2: Start the Spark Streaming Application

Open a second CMD terminal in the project directory.

Activate the environment and configure Java and Hadoop again:

```cmd
.venv\Scripts\activate.bat
set JAVA_HOME=C:\Program Files\Microsoft\jdk-21.0.13.103-hotspot
set HADOOP_HOME=C:\path\to\hadoop-3.4.1
set PATH=%JAVA_HOME%\bin;%HADOOP_HOME%\bin;%PATH%
```

Start the streaming application:

```cmd
python -m streaming.spark_streaming
```

Keep this terminal running.

The application reads events from Kafka, processes them, applies the trained model, and writes prediction records to Parquet.

### Step 3: Generate Clickstream Events

Open a third CMD terminal in the project directory.

Activate the environment:

```cmd
.venv\Scripts\activate.bat
```

Run the producer:

```cmd
python producer\clickstream_producer.py --events 500 --rate 10
```

This generates and publishes 500 synthetic events at approximately 10 events per second.

### Step 4: Inspect the Results

Allow sufficient event-time progress for the Spark watermark to finalize windows.

Stop the streaming application using Ctrl+C in its terminal after the demonstration.

In another terminal, activate the environment and configure Java and Hadoop as above, then run:

```cmd
python scripts\inspect_results.py
```

The script reads the generated Parquet data and displays prediction records and churn classification counts.

## Sample Output

The following is an example from one successful execution of this project.

### Session Prediction Records

| Session ID | Total Clicks | Cart Adds | Churn Prediction |
|---|---:|---:|---:|
| sess_00001 | 9 | 2 | 0 |
| sess_00002 | 16 | 3 | 0 |
| sess_00009 | 3 | 0 | 1 |
| sess_00019 | 4 | 0 | 1 |

### Observed Execution Results

| Metric | Result |
|---|---:|
| Prediction rows written | 540 |
| Predicted churn | 14 |
| Predicted non-churn | 526 |
| Synthetic holdout accuracy during model training | 99.0% |

The prediction counts represent aggregated session-window records, not unique customers or raw clickstream events.

The accuracy is measured against synthetic labels and should not be interpreted as real-world predictive performance.

## Applications

- E-commerce customer behaviour analysis.
- Monitoring shopping-session activity.
- Identifying potentially disengaged sessions.
- Demonstrating real-time data engineering pipelines.
- Learning streaming analytics and machine learning integration.

## Advantages

- Demonstrates continuous event ingestion and processing.
- Separates event production from stream processing.
- Supports time-based data aggregation.
- Integrates machine learning with a streaming pipeline.
- Stores results in an efficient columnar format.
- Can be executed locally for educational demonstrations.

## Limitations

- Uses synthetic rather than real customer data.
- Model performance is not validated on actual customer outcomes.
- Runs Spark in local mode rather than a distributed cluster.
- Does not include a graphical analytics dashboard.
- HDFS and Hive integration are optional extensions and are not part of the demonstrated local execution.
- The current model is a demonstration classifier, not a production-ready churn prediction system.

## Future Enhancements

- Integrate real and labelled e-commerce datasets.
- Improve churn prediction using validated customer behaviour features.
- Deploy Spark on a distributed cluster.
- Integrate HDFS and Hive for persistent analytical storage.
- Develop a dashboard for visualizing customer activity and predictions.
- Add monitoring, model evaluation, and automated retraining.

## Important Technical Notes

- Spark Structured Streaming uses micro-batch processing in this implementation.
- Kafka ordering is maintained within a partition, not globally across all partitions.
- The 15-minute sliding window is an event-time aggregation, not a 15-minute inactivity-based session definition.
- Checkpointing stores streaming progress, but does not by itself establish universal end-to-end exactly-once guarantees.
- The streaming consumer uses `startingOffsets=latest` when establishing a new query, so start the consumer before publishing new events.
- HDFS and Hive require a separately configured Hadoop/Hive environment.

---

**Project:** Real-Time E-Commerce Clickstream Analytics & Churn Prediction

**Implementation:** Python, Apache Kafka, Apache Spark Structured Streaming, Spark MLlib, Docker, and Parquet.

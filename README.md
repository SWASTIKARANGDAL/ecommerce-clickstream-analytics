# Real-Time E-Commerce Clickstream Analytics & Churn Prediction

A compact, reproducible implementation of the supplied case study using **Apache Kafka, Apache Spark Structured Streaming, Spark MLlib, Parquet, and optional Hadoop HDFS / Hive integration**.

> This repository is an executable educational implementation. It generates synthetic data and measures performance on the machine where it runs. It does not claim the 50,000–100,000 events/sec or model scores quoted in the original case study.

## What is implemented

1. Generate realistic synthetic clickstream JSON events.
2. Publish events to Kafka topic `clickstream-raw`.
3. Train a Spark MLlib Random Forest classifier on synthetic, labelled session features.
4. Consume Kafka events with Spark Structured Streaming.
5. Parse JSON, apply a 5-minute event-time watermark, and calculate 15-minute windows sliding every minute.
6. Score aggregated sessions with the trained model.
7. Write results to Parquet and checkpoint streaming progress.
8. Optionally write to HDFS and query the data through Hive.

## Architecture

```text
Synthetic event generator
          |
          v
   Kafka topic: clickstream-raw
          |
          v
 Spark Structured Streaming
   - JSON parsing
   - 5-minute watermark
   - 15-minute / 1-minute sliding windows
   - session feature aggregation
          |
          v
   Spark MLlib Random Forest
          |
          v
  Parquet output + checkpoint
          |
          +---- optional HDFS storage
          |
          +---- optional Hive external table
```

## Requirements

- Windows 10/11
- VS Code
- Docker Desktop (for Kafka)
- Git (for GitHub upload)
- JDK 17 or 21 (install alongside your existing Java; do not uninstall Java 26)
- Python 3.11 or 3.12 (install alongside your existing Python; do not uninstall Python 3.15)

Use a project-specific Python interpreter. Your other projects can keep using their current Python version.

## 1. Extract and open

Extract the ZIP. In VS Code choose **File → Open Folder** and select `ecommerce-clickstream-analytics`.

Open a PowerShell terminal in that folder.

## 2. Create a virtual environment

If Python 3.11 is installed:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

If PowerShell blocks activation, run this once in the current terminal:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
```

Check:

```powershell
python --version
java -version
```

Spark 4 requires a supported Java runtime (JDK 17 or 21). Set `JAVA_HOME` to the JDK 17/21 installation for this terminal only, for example:

```powershell
$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-17.0.x"
$env:Path = "$env:JAVA_HOME\bin;$env:Path"
```

Replace the example folder with the actual installed JDK folder. This does not change Java for your other projects.

## 3. Start Kafka

Install Docker Desktop and start it. Then run:

```powershell
docker compose up -d
docker compose ps
```

This starts a single-node Apache Kafka broker in KRaft mode, suitable for local development. Wait until the broker is healthy.

Create the topic:

```powershell
docker exec clickstream-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic clickstream-raw --partitions 3 --replication-factor 1
```

## 4. Train the churn model

In the activated virtual environment:

```powershell
python ml\train_model.py
```

The model is saved under `artifacts\churn_model`. The training data is synthetic and labels are generated from a transparent rule so the demo is reproducible. Treat the evaluation score as a demonstration, not a real-world business result.

## 5. Start the Spark streaming consumer

Open **Terminal 1**:

```powershell
python streaming\spark_streaming.py
```

The first run downloads the Spark Kafka connector package from Maven. Internet access is required. Keep this terminal running.

## 6. Start the clickstream producer

Open **Terminal 2**, activate the same environment, and run:

```powershell
.\.venv\Scripts\Activate.ps1
python producer\clickstream_producer.py --events 500 --rate 10
```

This sends 500 synthetic events at approximately 10 events/second. Increase `--events` or `--rate` for a larger demonstration.

## 7. Inspect results

The streaming output is written to:

```text
output\session_predictions\
```

Spark writes Parquet files as windows become complete (the watermark means output is not necessarily immediate). Stop the stream with Ctrl+C after the producer finishes and allow a little time for late events / window completion.

Read Parquet with:

```powershell
python scripts\inspect_results.py
```

## 8. HDFS and Hive (optional extension)

The default run writes to local Parquet so it can be executed on a Windows laptop without a Hadoop cluster.

To write directly to HDFS, set the output and checkpoint paths before starting Spark:

```powershell
$env:CLICKSTREAM_OUTPUT = "hdfs://localhost:9000/data/clickstream/processed"
$env:CLICKSTREAM_CHECKPOINT = "hdfs://localhost:9000/checkpoints/clickstream"
```

This requires a separately running, correctly configured HDFS cluster and Hadoop client configuration (`core-site.xml` / `hdfs-site.xml`) visible to Spark. A Windows laptop does not automatically have HDFS just because Python and Java are installed.

After data has been written to HDFS, create a Hive external table using `storage\hive_queries.sql`. Update the `LOCATION` to the actual HDFS output directory and align the column types with the output schema. Hive must be configured to access the same HDFS cluster.

## 9. GitHub upload

Install Git, restart VS Code, then verify:

```powershell
git --version
```

Create an empty repository on GitHub named `ecommerce-clickstream-analytics`. Do not initialize it with a README (this project already has one).

Then, from the project folder:

```powershell
git init
git add .
git commit -m "Add Kafka Spark clickstream churn analytics"
git branch -M main
git remote add origin https://github.com/YOUR-USERNAME/ecommerce-clickstream-analytics.git
git push -u origin main
```

Replace `YOUR-USERNAME` with your GitHub username.

## Troubleshooting

- **Docker command not found:** install Docker Desktop, launch it, and reopen PowerShell.
- **Java gateway / unsupported Java error:** point `JAVA_HOME` at JDK 17 or 21 in the current terminal.
- **Python version error:** use `py -0p` to list installed interpreters and create `.venv` with Python 3.11/3.12.
- **Kafka connection refused:** check `docker compose ps` and wait for the broker to become healthy.
- **No Parquet output yet:** event-time windows are finalized according to the watermark; let the producer send events across enough event-time range, then wait.
- **Maven package download fails:** check internet access and rerun the Spark consumer.

## Important technical notes

- Kafka preserves ordering within a partition. The producer uses `user_id` as the message key so events for the same user are routed consistently; ordering is not a global guarantee.
- Spark Structured Streaming uses micro-batches in this implementation. It is not a microsecond-latency engine.
- Checkpointing supports recovery, but end-to-end exactly-once behavior depends on the source, sink, and their transactional semantics. A plain Parquet file sink should not be described as a universal exactly-once guarantee.
- A 15-minute window sliding every minute is a sliding event-time aggregation, not a fixed 15-minute user session boundary.
- The model predicts a synthetic churn label based on generated features. Real churn prediction requires historical labelled customer outcomes and careful validation.

## Repository contents

```text
config/       Event schema and settings
producer/     Kafka event producer
streaming/    Spark Structured Streaming consumer
ml/           Synthetic training data and MLlib Random Forest
storage/      Hive SQL example
scripts/      Result inspection utility
dataset/      Small sample event JSON
tests/        Basic schema / feature tests
```

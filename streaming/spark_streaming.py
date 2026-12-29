import os
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, count, sum as spark_sum, max as spark_max,
    when, to_timestamp
)

from config.schema import CLICKSTREAM_SCHEMA

ROOT = Path(__file__).resolve().parents[1]
MODEL_PATH = str(ROOT / "artifacts" / "churn_model")
DEFAULT_OUTPUT = str(ROOT / "output" / "session_predictions")
DEFAULT_CHECKPOINT = str(ROOT / "checkpoints" / "clickstream")


def main():
    output_path = os.getenv("CLICKSTREAM_OUTPUT", DEFAULT_OUTPUT)
    checkpoint_path = os.getenv("CLICKSTREAM_CHECKPOINT", DEFAULT_CHECKPOINT)

    spark = (
        SparkSession.builder
        .appName("EcommerceClickstreamStructuredStreaming")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        if not Path(MODEL_PATH).exists():
            raise FileNotFoundError(
                f"Model not found at {MODEL_PATH}. Run: python ml\\train_model.py"
            )

        model = PipelineModel.load(MODEL_PATH)

        kafka = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "localhost:9092")
            .option("subscribe", "clickstream-raw")
            .option("startingOffsets", "latest")
            .load()
        )

        parsed = (
            kafka.selectExpr("CAST(value AS STRING) AS json")
            .select(from_json(col("json"), CLICKSTREAM_SCHEMA).alias("event"))
            .select("event.*")
            .withColumn("event_time", to_timestamp(col("timestamp")))
            .filter(col("event_time").isNotNull())
        )

        aggregated = (
            parsed
            .withWatermark("event_time", "5 minutes")
            .groupBy(
                window(col("event_time"), "15 minutes", "1 minute"),
                col("session_id")
            )
            .agg(
                count("*").alias("total_clicks"),
                spark_sum("dwell_time_sec").alias("total_dwell_time"),
                spark_sum(when(col("action_type") == "ADD_TO_CART", 1).otherwise(0)).alias("cart_adds"),
                spark_max("cart_value_usd").alias("max_cart_value"),
            )
            .select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                "session_id", "total_clicks", "total_dwell_time",
                "cart_adds", "max_cart_value"
            )
        )

        scored = model.transform(aggregated)

        result = scored.select(
            "window_start", "window_end", "session_id",
            "total_clicks", "total_dwell_time", "cart_adds", "max_cart_value",
            col("prediction").cast("int").alias("churn_prediction"),
            col("probability").cast("string").alias("class_probabilities")
        )

        query = (
            result.writeStream
            .format("parquet")
            .outputMode("append")
            .option("path", output_path)
            .option("checkpointLocation", checkpoint_path)
            .trigger(processingTime="10 seconds")
            .start()
        )
        print(f"Streaming from Kafka topic clickstream-raw")
        print(f"Parquet output: {output_path}")
        print("Press Ctrl+C to stop.")
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

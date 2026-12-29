from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "output" / "session_predictions"


def main():
    if not RESULTS.exists():
        print(f"No output directory found: {RESULTS}")
        print("Run the streaming consumer and publish some events first.")
        return
    spark = SparkSession.builder.appName("InspectClickstreamResults").master("local[*]").getOrCreate()
    try:
        df = spark.read.parquet(str(RESULTS))
        print(f"Rows written: {df.count()}")
        df.orderBy("window_start", "session_id").show(30, truncate=False)
        print("Churn prediction counts:")
        df.groupBy("churn_prediction").count().show()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

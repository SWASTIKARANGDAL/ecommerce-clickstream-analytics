from pathlib import Path
import random

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
MODEL_PATH = str(ROOT / "artifacts" / "churn_model")


def create_training_rows(n=4000):
    rows = []
    random.seed(42)
    for _ in range(n):
        clicks = random.randint(1, 40)
        dwell = round(random.uniform(5, 900), 2)
        cart_adds = random.randint(0, 8)
        cart_value = round(random.uniform(0, 800), 2)
        # Synthetic label rule: weak engagement / cart friction increases abandonment.
        risk = (
            (clicks < 5 and cart_adds == 0)
            or (cart_adds > 0 and cart_value > 100 and dwell < 45)
            or (clicks > 20 and cart_adds == 0)
        )
        label = 1.0 if risk else 0.0
        rows.append((float(clicks), float(dwell), float(cart_adds), float(cart_value), label))
    return rows


def main():
    spark = SparkSession.builder.appName("ClickstreamChurnModelTraining").master("local[*]").getOrCreate()
    try:
        columns = ["total_clicks", "total_dwell_time", "cart_adds", "max_cart_value", "label"]
        data = spark.createDataFrame(create_training_rows(), columns)
        assembler = VectorAssembler(
            inputCols=["total_clicks", "total_dwell_time", "cart_adds", "max_cart_value"],
            outputCol="features",
        )
        classifier = RandomForestClassifier(
            labelCol="label", featuresCol="features", numTrees=60, maxDepth=6, seed=42
        )
        pipeline = Pipeline(stages=[assembler, classifier])
        train, test = data.randomSplit([0.8, 0.2], seed=42)
        model = pipeline.fit(train)
        predictions = model.transform(test)
        correct = predictions.filter("prediction = label").count()
        total = predictions.count()
        Path(MODEL_PATH).parent.mkdir(parents=True, exist_ok=True)
        model.write().overwrite().save(MODEL_PATH)
        print(f"Model saved to: {MODEL_PATH}")
        print(f"Synthetic holdout accuracy: {correct / total:.3f}")
        print("Note: this score reflects the synthetic labelling rule, not real customer behaviour.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

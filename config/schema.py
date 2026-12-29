from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, DoubleType, IntegerType
)

CLICKSTREAM_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("session_id", StringType(), False),
    StructField("timestamp", TimestampType(), False),
    StructField("page_url", StringType(), True),
    StructField("product_category", StringType(), True),
    StructField("action_type", StringType(), False),
    StructField("dwell_time_sec", DoubleType(), True),
    StructField("cart_value_usd", DoubleType(), True),
    StructField("device_type", StringType(), True),
])

-- Run in Hive after the processed Parquet data has been written to HDFS.
-- Change LOCATION to the actual HDFS output directory.
CREATE DATABASE IF NOT EXISTS ecommerce_analytics;
USE ecommerce_analytics;

CREATE EXTERNAL TABLE IF NOT EXISTS session_predictions (
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    session_id STRING,
    total_clicks BIGINT,
    total_dwell_time DOUBLE,
    cart_adds BIGINT,
    max_cart_value DOUBLE,
    churn_prediction INT,
    class_probabilities STRING
)
STORED AS PARQUET
LOCATION '/data/clickstream/processed';

-- Count high-risk and low-risk sessions.
SELECT churn_prediction, COUNT(*) AS session_count
FROM session_predictions
GROUP BY churn_prediction;

-- Sessions with the highest cart values.
SELECT session_id, total_clicks, cart_adds, max_cart_value, churn_prediction
FROM session_predictions
ORDER BY max_cart_value DESC
LIMIT 20;

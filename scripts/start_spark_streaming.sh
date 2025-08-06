#!/bin/bash


# Get the directory of this script
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" &> /dev/null && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"


echo "Starting Kafka to Delta Lake streaming application..."

# Path to the Python script
PYTHON_SCRIPT="$PROJECT_ROOT/real_time_user_tracking/consumers/spark_kafka_reading.py"

# Check if the Python script exists
if [ ! -f "$PYTHON_SCRIPT" ]; then
    echo "Error: Python script not found at $PYTHON_SCRIPT"
    exit 1
fi

# Submit the Spark job
spark-submit \
    --packages "$SPARK_PACKAGES" \
    --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
    --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
    --conf "spark.sql.streaming.checkpointLocation=/tmp/checkpoints" \
    --conf "spark.serializer=org.apache.spark.serializer.KryoSerializer" \
    --conf "spark.sql.adaptive.enabled=true" \
    --conf "spark.sql.adaptive.coalescePartitions.enabled=true" \
    --driver-memory 2g \
    --executor-memory 2g \
    "$PYTHON_SCRIPT"

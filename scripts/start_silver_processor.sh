#!/bin/bash

# Script to start the Kafka to Delta Lake streaming application
# This script handles the Spark submit with all necessary packages

# Get the directory of this script
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" &> /dev/null && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"


# Set default values
OUTPUT_PATH="$PROJECT_ROOT/real_time_user_tracking/consumers"

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        
        --date)
            DATE="$2"
            shift 2
            ;;
        --help)
            echo "Usage: $0 [--date YYYY-MM-DD]"
            echo "  --date YYYY-MM-DD     Date to process (default: yesterday)"
            exit 0
            ;;
        *)
            echo "Unknown option $1"
            exit 1
            ;;
    esac
done

echo "Starting Spark Job from transformation Bronze to Silver..."

# Path to the Python script
PYTHON_SCRIPT="$PROJECT_ROOT/real_time_user_tracking/consumers/spark_silver_cleaning.py"

# Check if the Python script exists
if [ ! -f "$PYTHON_SCRIPT" ]; then
    echo "Error: Python script not found at $PYTHON_SCRIPT"
    exit 1
fi


# Check if DATE is provided
if [ -z "$DATE" ]; then
    echo "Error: --date argument is required"
    echo "Usage: $0 --date YYYY-MM-DD [--help]"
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
    --conf "spark.sql.debug.maxToStringFields=200" \
    --conf "spark.sql.ui.explainMode=extended" \
    --driver-memory 2g \
    --executor-memory 2g \
    "$PYTHON_SCRIPT" \
    --date "$DATE"

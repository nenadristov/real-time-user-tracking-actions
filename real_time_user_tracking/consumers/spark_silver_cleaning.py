import os
import sys
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
import argparse

# Add project root to Python path
current_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.dirname(os.path.dirname(current_dir))
sys.path.insert(0, project_root)

class SilverLayerProcessor:
    def __init__(self, process_date):
        self.process_date = process_date
        self.spark = self._create_spark_session()
        self.bronze_path = os.path.join(current_dir, "bronze", "delta")
        self.silver_path = os.path.join(current_dir, "silver", "delta")
        
        # Create silver directories if they don't exist
        os.makedirs(os.path.join(self.silver_path, "search_events"), exist_ok=True)
        os.makedirs(os.path.join(self.silver_path, "engagement_events"), exist_ok=True)
        os.makedirs(os.path.join(self.silver_path, "playlist_events"), exist_ok=True)

    def _create_spark_session(self):
        return SparkSession.builder \
            .appName(f"SilverLayerProcessor_{self.process_date}") \
            .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.0.0") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
            .getOrCreate()

    def clean_and_validate_data(self, df):
        """Clean and validate common fields across all event types"""
        return df.withColumn(
            "valid_record",# Validate required fields are not null
            col("user_id").isNotNull() &
            col("event_timestamp").isNotNull() &
            col("session_id").isNotNull()
        ).withColumn(
            "event_timestamp",
            to_timestamp("event_timestamp")# Convert string timestamp to proper timestamp
        ).withColumn(
            "processing_timestamp",
            current_timestamp()
        )

    def process_search_events(self):
        """Process and enrich search events"""
        df = self.spark.read.format("delta").load(
            os.path.join(self.bronze_path, "search_events")
        ).filter(col("date") == self.process_date)

        return df.transform(self.clean_and_validate_data) \
            .withColumn(
                "search_success",
                when(col("result_count") > 0, True).otherwise(False)
            ).withColumn(
                "search_latency_category",
                when(col("latency_ms") < 100, "fast")
                .when(col("latency_ms") < 500, "medium")
                .otherwise("slow")
            ).withColumn(
                "search_effectiveness",
                when(col("clicked_item_type").isNotNull() & 
                    col("position_in_results").isNotNull(),
                    1.0 / col("position_in_results")
                ).otherwise(0.0)
            )

    def process_engagement_events(self):
        """Process and enrich engagement events"""
        df = self.spark.read.format("delta").load(
            os.path.join(self.bronze_path, "engagement_events")
        ).filter(col("date") == self.process_date)

        return df.transform(self.clean_and_validate_data) \
            .withColumn(
                "engagement_type",
                when(col("song_id").isNotNull(), "song_play")
                .when(col("playlist_id").isNotNull(), "playlist_interaction")
                .when(col("artist_id").isNotNull(), "artist_interaction")
                .otherwise("other")
            ).withColumn(
                "content_type",
                when(col("song_id").isNotNull(), "song")
                .when(col("playlist_id").isNotNull(), "playlist")
                .when(col("artist_id").isNotNull(), "artist")
                .otherwise("unknown")
            )

    def process_playlist_events(self):
        """Process and enrich playlist events"""
        df = self.spark.read.format("delta").load(
            os.path.join(self.bronze_path, "playlist_events")
        ).filter(col("date") == self.process_date)

        return df.transform(self.clean_and_validate_data) \
            .withColumn(
                "playlist_size_category",
                when(col("initial_song_count") < 10, "small")
                .when(col("initial_song_count") < 50, "medium")
                .otherwise("large")
            )


    def write_to_silver(self, df, table_name):
        """Write DataFrame to silver layer"""
        df.write.format("delta") \
            .mode("append") \
            .partitionBy("date") \
            .option("mergeSchema", "true") \
            .save(os.path.join(self.silver_path, table_name))

    def process(self):
        """Main processing logic"""
        # Process individual event types
        search_df = self.process_search_events()
        engagement_df = self.process_engagement_events()
        playlist_df = self.process_playlist_events()


        # Write to silver layer
        self.write_to_silver(search_df, "search_events")
        self.write_to_silver(engagement_df, "engagement_events")
        self.write_to_silver(playlist_df, "playlist_events")

        print(f"Successfully processed data for date: {self.process_date}")

def main():
    parser = argparse.ArgumentParser(description="Process data for silver layer")
    parser.add_argument(
        "--date",
        type=str,
        required=True,
        help="Date to process in YYYY-MM-DD format"
    )
    
    args = parser.parse_args()
    
    try:
        # Validate date format
        process_date = datetime.strptime(args.date, "%Y-%m-%d").date()
        
        # Initialize and run processor
        processor = SilverLayerProcessor(str(process_date))
        processor.process()
        
    except ValueError as e:
        print(f"Error: Invalid date format. Please use YYYY-MM-DD format. {str(e)}")
    except Exception as e:
        print(f"Error processing silver layer: {str(e)}")

if __name__ == "__main__":
    main()

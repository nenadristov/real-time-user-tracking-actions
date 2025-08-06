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

class GoldLayerProcessor:
    def __init__(self, process_date):
        self.process_date = process_date
        self.spark = self._create_spark_session()
        self.silver_path = os.path.join(current_dir, "silver", "delta")
        self.gold_path = os.path.join(current_dir, "gold", "delta")
        
        # Create gold directories
        os.makedirs(os.path.join(self.gold_path, "hourly_search_metrics"), exist_ok=True)
        os.makedirs(os.path.join(self.gold_path, "content_engagement_metrics"), exist_ok=True)
        os.makedirs(os.path.join(self.gold_path, "geographic_metrics"), exist_ok=True)

    def _create_spark_session(self):
        return SparkSession.builder \
            .appName(f"GoldLayerProcessor_{self.process_date}") \
            .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.0.0,org.postgresql:postgresql:42.2.18") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
            .getOrCreate()


    def calculate_hourly_search_metrics(self):
        """Calculate hourly search metrics"""
        search_df = self.spark.read.format("delta").load(
            os.path.join(self.silver_path, "search_events")
        ).filter(col("date") == self.process_date)
        
        # First, calculate search term frequencies
        search_terms = search_df.filter(col("query_text").isNotNull()) \
            .withColumn("hour", hour("event_timestamp")) \
            .groupBy("date", "hour", "query_text") \
            .agg(
                count("*").alias("freq"),
                avg("result_count").alias("avg_results")
            ) \
            .withColumn("rank", row_number().over(
                Window.partitionBy("date", "hour").orderBy(desc("freq"))
            )) \
            .filter(col("rank") <= 10) \
            .groupBy("date", "hour") \
            .agg(
                to_json(collect_list(struct(
                    "query_text",
                    "freq",
                    "avg_results"
                ))).alias("popular_search_terms")
            )
        
        # Calculate main metrics
        main_metrics = search_df.withColumn("hour", hour("event_timestamp")) \
            .groupBy("date", "hour").agg(
                count("*").alias("total_searches"),
                sum(when(col("search_success") == True, 1).otherwise(0)).alias("successful_searches"),
                avg("latency_ms").alias("avg_latency_ms"),
                countDistinct("user_id").alias("unique_users"),
                avg("result_count").alias("avg_results_count"),
                avg(when(col("clicked_item_type").isNotNull(), 1).otherwise(0)).alias("click_through_rate")
            )
        
        # Join metrics with search terms
        return main_metrics.join(search_terms, ["date", "hour"], "left")

    def calculate_content_engagement_metrics(self):
        """Calculate content engagement metrics"""
        engagement_df = self.spark.read.format("delta").load(
            os.path.join(self.silver_path, "engagement_events")
        ).filter(col("date") == self.process_date)
        
        # First create a base aggregation with content_id, ensuring we have valid IDs
        metrics = engagement_df \
            .withColumn("content_id", 
                when(col("song_id").isNotNull(), col("song_id"))
                .otherwise(concat(col("content_type"), lit("_"), monotonically_increasing_id()))) \
            .filter(col("content_id").isNotNull()) \
            .groupBy("date", "content_type", "content_id").agg(
                first(when(col("song_title").isNotNull(), col("song_title"))
                     .otherwise("Unknown")).alias("content_name"),
                count("*").alias("total_engagements"),
                countDistinct("user_id").alias("unique_users"),
                sum(when(col("engagement_type") == "playlist_interaction", 1).otherwise(0)).alias("playlist_additions"),
                sum(when(col("sharing_platform").isNotNull(), 1).otherwise(0)).alias("shares"),
                first(when(col("song_genre").isNotNull(), col("song_genre"))
                     .otherwise("Unknown")).alias("genre"),
                first(when(col("song_artist").isNotNull(), col("song_artist"))
                     .otherwise("Unknown")).alias("artist"),
                lit(0.0).alias("avg_session_position")
            )
        
        return metrics

    def calculate_geographic_metrics(self):
        """Calculate geographic engagement metrics"""
        # Combine all event types for geographic analysis
        search_df = self.spark.read.format("delta").load(
            os.path.join(self.silver_path, "search_events")
        ).filter(col("date") == self.process_date).select(
            "date", 
            "location", 
            "user_id", 
            "device_type", 
            "network_type"
        ).withColumn("song_genre", lit(None).cast("string"))  # Add song_genre column with nulls
        
        engagement_df = self.spark.read.format("delta").load(
            os.path.join(self.silver_path, "engagement_events")
        ).filter(col("date") == self.process_date).select(
            "date", 
            "location", 
            "user_id", 
            "device_type", 
            "network_type",
            "song_genre"
        )
        
        all_events = search_df.union(engagement_df)
        
        # Calculate device frequencies
        device_frequencies = all_events \
            .groupBy("date", "location", "device_type") \
            .count() \
            .withColumn("device_rank", row_number().over(Window.partitionBy("date", "location").orderBy(desc("count")))) \
            .filter(col("device_rank") == 1) \
            .select("date", "location", "device_type")

        # Calculate genre frequencies
        genre_frequencies = all_events \
            .filter(col("song_genre").isNotNull()) \
            .groupBy("date", "location", "song_genre") \
            .count() \
            .withColumn("genre_rank", row_number().over(Window.partitionBy("date", "location").orderBy(desc("count")))) \
            .filter(col("genre_rank") == 1) \
            .select("date", "location", "song_genre")

        # Calculate network type distribution
        network_distribution = all_events \
            .groupBy("date", "location", "network_type") \
            .count() \
            .groupBy("date", "location") \
            .agg(to_json(map_from_entries(collect_list(struct("network_type", "count")))).alias("network_distribution"))

        # Calculate base metrics and join everything
        base_metrics = all_events.groupBy("date", "location").agg(
            countDistinct("user_id").alias("total_users"),
            count("*").alias("total_sessions")
        )

        return base_metrics \
            .join(device_frequencies, ["date", "location"]) \
            .withColumnRenamed("device_type", "most_common_device") \
            .join(genre_frequencies, ["date", "location"]) \
            .withColumnRenamed("song_genre", "most_popular_genre") \
            .join(network_distribution, ["date", "location"])
        

    def write_to_postgresql(self, df, table_name):
        """Write DataFrame to PostgreSQL"""
        postgres_properties = {
            "url": "jdbc:postgresql://localhost:5434/music_analytics",
            "driver": "org.postgresql.Driver",
            "user": "analytics_user",
            "password": "analytics_password",
            # Add type mapping for JSON columns
            "stringtype": "unspecified"
        }
        
        df.write \
            .option("createTableColumnTypes", "popular_search_terms JSONB") \
            .jdbc(
                url=postgres_properties["url"],
                table=table_name,
                mode="append",
                properties=postgres_properties
            )

    def process(self):
        """Main processing logic"""
        try:
            # Calculate all metrics
            search_metrics = self.calculate_hourly_search_metrics()
            content_metrics = self.calculate_content_engagement_metrics()
            geo_metrics = self.calculate_geographic_metrics()

            # Write to Delta
            search_metrics.write.format("delta").mode("append").partitionBy("date") \
                .save(os.path.join(self.gold_path, "hourly_search_metrics"))
            
            content_metrics.write.format("delta").mode("append").partitionBy("date") \
                .save(os.path.join(self.gold_path, "content_engagement_metrics"))
            
            geo_metrics.write.format("delta").mode("append").partitionBy("date") \
                .save(os.path.join(self.gold_path, "geographic_metrics"))

            # Write to PostgreSQL
            self.write_to_postgresql(search_metrics, "hourly_search_metrics")
            self.write_to_postgresql(content_metrics, "content_engagement_metrics")
            self.write_to_postgresql(geo_metrics, "geographic_metrics")

            print(f"Successfully processed gold layer data for date: {self.process_date}")
            
        except Exception as e:
            print(f"Error processing gold layer: {str(e)}")
            raise e

def main():
    parser = argparse.ArgumentParser(description="Process data for gold layer")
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
        processor = GoldLayerProcessor(str(process_date))
        processor.process()
        
    except ValueError as e:
        print(f"Error: Invalid date format. Please use YYYY-MM-DD format. {str(e)}")
        sys.exit(1)
    except Exception as e:
        print(f"Error processing gold layer: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    main()

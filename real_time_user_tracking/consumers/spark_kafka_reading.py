import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import delta
import json
from typing import Dict, List

# Add project root to Python path
current_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.dirname(os.path.dirname(current_dir))
sys.path.insert(0, project_root)
from real_time_user_tracking.core.config import Config

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr, from_json, when, lit
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType

class KafkaBronzeListener:

    def __init__(self):
        self.config = Config()
        self.topics = [
            self.config.search_events_topic,
            self.config.playback_events_topic,
            self.config.playlist_events_topic,
            self.config.engagement_events_topic
        ]
        self.kafka_bootstrap_servers = "localhost:9092"
        self.spark = SparkSession.builder \
            .appName("KafkaMultiTopicListener") \
            .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-spark_2.12:3.0.0") \
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
            .getOrCreate()
        
        # Define schemas for different event types
        self.schemas = self._define_schemas()
    
    def _define_schemas(self):
        """Define schemas for different event types"""
        
        # Search events schema
        search_schema = StructType([
            StructField("event_type", StringType(), True),
            StructField("timestamp", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("session_id", StringType(), True),
            StructField("data", StructType([
                StructField("metadata", StructType([
                    StructField("event_id", StringType(), True),
                    StructField("user_id", StringType(), True),
                    StructField("timestamp", StringType(), True),
                    StructField("session_id", StringType(), True),
                    StructField("device_type", StringType(), True),
                    StructField("app_version", StringType(), True),
                    StructField("os_version", StringType(), True),
                    StructField("location", StringType(), True),
                    StructField("network_type", StringType(), True),
                    StructField("created_at", StringType(), True),
                    StructField("updated_at", StringType(), True),
                    StructField("version", StringType(), True)
                ]), True),
                StructField("query_text", StringType(), True),
                StructField("result_count", IntegerType(), True),
                StructField("latency_ms", DoubleType(), True),
                StructField("clicked_item_type", StringType(), True),
                StructField("item_id", StringType(), True),
                StructField("position_in_results", IntegerType(), True)
            ]), True)
        ])
        
        # Engagement events schema
        engagement_schema = StructType([
            StructField("event_type", StringType(), True),
            StructField("timestamp", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("session_id", StringType(), True),
            StructField("data", StructType([
                StructField("metadata", StructType([
                    StructField("event_id", StringType(), True),
                    StructField("user_id", StringType(), True),
                    StructField("timestamp", StringType(), True),
                    StructField("session_id", StringType(), True),
                    StructField("device_type", StringType(), True),
                    StructField("app_version", StringType(), True),
                    StructField("os_version", StringType(), True),
                    StructField("location", StringType(), True),
                    StructField("network_type", StringType(), True),
                    StructField("created_at", StringType(), True),
                    StructField("updated_at", StringType(), True),
                    StructField("version", StringType(), True)
                ]), True),
                StructField("song", StructType([
                    StructField("song_id", StringType(), True),
                    StructField("title", StringType(), True),
                    StructField("artist", StringType(), True),
                    StructField("album", StringType(), True),
                    StructField("duration_ms", IntegerType(), True),
                    StructField("genre", StringType(), True)
                ]), True),
                StructField("playlist_id", StringType(), True),
                StructField("artist_id", StringType(), True),
                StructField("platform", StringType(), True)
            ]), True)
        ])
        
        # Playlist events schema
        playlist_schema = StructType([
            StructField("event_type", StringType(), True),
            StructField("timestamp", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("session_id", StringType(), True),
            StructField("data", StructType([
                StructField("metadata", StructType([
                    StructField("event_id", StringType(), True),
                    StructField("user_id", StringType(), True),
                    StructField("timestamp", StringType(), True),
                    StructField("session_id", StringType(), True),
                    StructField("device_type", StringType(), True),
                    StructField("app_version", StringType(), True),
                    StructField("os_version", StringType(), True),
                    StructField("location", StringType(), True),
                    StructField("network_type", StringType(), True),
                    StructField("created_at", StringType(), True),
                    StructField("updated_at", StringType(), True),
                    StructField("version", StringType(), True)
                ]), True),
                StructField("playlist_id", StringType(), True),
                StructField("playlist_name", StringType(), True),
                StructField("initial_song_count", IntegerType(), True),
                StructField("song_id", StringType(), True),
                StructField("position", IntegerType(), True)
            ]), True)
        ])
        
        return {
            "search-events": search_schema,
            "engagement-events": engagement_schema, 
            "playlist-events": playlist_schema,
        }
    
    def process_topic_data(self, df, topic_name):
        """Process data based on topic and create structured dataframes"""
        
        # Parse JSON data using appropriate schema
        schema = self.schemas.get(topic_name, self.schemas["search-events"])
        
        parsed_df = df.select(
            from_json(col("value"), schema).alias("parsed_data"),
            col("topic"),
            col("partition"),
            col("offset"),
            col("timestamp").alias("kafka_timestamp")
        )
        
        # Extract common fields
        result_df = parsed_df.select(
            col("parsed_data.event_type").alias("event_type"),
            col("parsed_data.user_id").alias("user_id"),
            col("parsed_data.session_id").alias("session_id"),
            col("parsed_data.timestamp").alias("event_timestamp"),
            col("parsed_data.data.metadata.device_type").alias("device_type"),
            col("parsed_data.data.metadata.app_version").alias("app_version"),
            col("parsed_data.data.metadata.os_version").alias("os_version"),
            col("parsed_data.data.metadata.location").alias("location"),
            col("parsed_data.data.metadata.network_type").alias("network_type"),
            col("topic"),
            col("partition"),
            col("offset"),
            col("kafka_timestamp"),
            col("parsed_data")

        )
        
        # Add topic-specific columns based on the topic
        if topic_name == "search-events":
            result_df = result_df.select(
                "*",
                col("parsed_data.data.query_text").alias("query_text"),
                col("parsed_data.data.result_count").alias("result_count"),
                col("parsed_data.data.latency_ms").alias("latency_ms"),
                col("parsed_data.data.clicked_item_type").alias("clicked_item_type"),
                col("parsed_data.data.item_id").alias("item_id"),
                col("parsed_data.data.position_in_results").alias("position_in_results")
            )
            
        elif topic_name == "engagement-events":
            result_df = result_df.select(
                "*",
                col("parsed_data.data.song.song_id").alias("song_id"),
                col("parsed_data.data.song.title").alias("song_title"),
                col("parsed_data.data.song.artist").alias("song_artist"),
                col("parsed_data.data.song.album").alias("song_album"),
                col("parsed_data.data.song.duration_ms").alias("song_duration_ms"),
                col("parsed_data.data.song.genre").alias("song_genre"),
                col("parsed_data.data.playlist_id").alias("playlist_id"),
                col("parsed_data.data.artist_id").alias("artist_id"),
                col("parsed_data.data.platform").alias("sharing_platform")
            )
            
        elif topic_name == "playlist-events":
            result_df = result_df.select(
                "*",
                col("parsed_data.data.playlist_id").alias("playlist_id"),
                col("parsed_data.data.playlist_name").alias("playlist_name"),
                col("parsed_data.data.initial_song_count").alias("initial_song_count"),
                col("parsed_data.data.song_id").alias("song_id"),
                col("parsed_data.data.position").alias("song_position")
            )

        # Drop the parsed_data column to keep CSV files clean
        result_df = result_df.drop("parsed_data")
        
        return result_df
    

        
    def start(self):

        # Set log level to reduce noise
        self.spark.sparkContext.setLogLevel("WARN")

        # Subscribe to multiple Kafka topics
        kafka_df = self.spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "search-events,playback-events,playlist-events,engagement-events") \
            .load()

        # Extract value and topic, cast value to string
        parsed_df = kafka_df.selectExpr("CAST(value AS STRING)", "topic", "partition", "offset", "timestamp")

        # Process data conditionally based on topic
        search_df = self.process_topic_data(
            parsed_df.filter(col("topic") == "search-events"), 
            "search-events"
        )
        
        engagement_df = self.process_topic_data(
            parsed_df.filter(col("topic") == "engagement-events"), 
            "engagement-events"
        )
        
        playlist_df = self.process_topic_data(
            parsed_df.filter(col("topic") == "playlist-events"), 
            "playlist-events"
        )
        


        # Define bronze Delta output paths using absolute path
        current_dir = os.path.dirname(os.path.abspath(__file__))
        bronze_delta_path = os.path.join(current_dir, "bronze", "delta")
        
        # Create bronze directories if they don't exist
        os.makedirs(os.path.join(bronze_delta_path, "search_events"), exist_ok=True)
        os.makedirs(os.path.join(bronze_delta_path, "engagement_events"), exist_ok=True) 
        os.makedirs(os.path.join(bronze_delta_path, "playlist_events"), exist_ok=True)
        os.makedirs(os.path.join(bronze_delta_path, "search_events", "_checkpoints"), exist_ok=True)
        os.makedirs(os.path.join(bronze_delta_path, "engagement_events", "_checkpoints"), exist_ok=True)
        os.makedirs(os.path.join(bronze_delta_path, "playlist_events", "_checkpoints"), exist_ok=True)
        
        print(f"Bronze Delta output path: {bronze_delta_path}")
        
        # Create separate streaming queries for each topic with Delta output
        # Add date column for partitioning
        search_df_with_date = search_df.withColumn("date", to_date(col("event_timestamp")))
        search_delta_query = search_df_with_date.writeStream \
            .outputMode("append") \
            .format("delta") \
            .partitionBy("date") \
            .option("path", os.path.join(bronze_delta_path, "search_events")) \
            .option("checkpointLocation", os.path.join(bronze_delta_path, "search_events", "_checkpoints")) \
            .option("maxRecordsPerFile", 10000) \
            .trigger(processingTime='10 seconds') \
            .queryName("search_events_delta") \
            .start()


        engagement_df_with_date = engagement_df.withColumn("date", to_date(col("event_timestamp")))        
        engagement_delta_query = engagement_df_with_date.writeStream \
            .outputMode("append") \
            .format("delta") \
            .partitionBy("date") \
            .option("path", os.path.join(bronze_delta_path, "engagement_events")) \
            .option("checkpointLocation", os.path.join(bronze_delta_path, "engagement_events", "_checkpoints")) \
            .option("maxRecordsPerFile", 10000) \
            .trigger(processingTime='10 seconds') \
            .queryName("engagement_events_delta") \
            .start()

        
        playlist_df_with_date = playlist_df.withColumn("date", to_date(col("event_timestamp")))
        playlist_delta_query = playlist_df_with_date.writeStream \
            .outputMode("append") \
            .format("delta") \
            .partitionBy("date") \
            .option("path", os.path.join(bronze_delta_path, "playlist_events")) \
            .option("checkpointLocation", os.path.join(bronze_delta_path, "playlist_events", "_checkpoints")) \
            .option("maxRecordsPerFile", 10000) \
            .trigger(processingTime='10 seconds') \
            .queryName("playlist_events_delta") \
            .start()

        # Wait for all queries to terminate
        search_delta_query.awaitTermination()
        engagement_delta_query.awaitTermination()
        playlist_delta_query.awaitTermination()

if __name__ == "__main__":
    listener = KafkaBronzeListener()
    listener.start()


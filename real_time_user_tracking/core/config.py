import os
from typing import List
from pydantic import BaseModel
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

class Config():
    # Kafka Configuration
    kafka_bootstrap_servers= os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_client_id= os.getenv("KAFKA_CLIENT_ID", "user_tracking_producer")
    
    # Kafka Topics
    search_events_topic= os.getenv("SEARCH_EVENTS_TOPIC", "search-events")
    playback_events_topic= os.getenv("PLAYBACK_EVENTS_TOPIC", "playback-events")
    playlist_events_topic= os.getenv("PLAYLIST_EVENTS_TOPIC", "playlist-events")
    engagement_events_topic= os.getenv("ENGAGEMENT_EVENTS_TOPIC", "engagement-events")
    
    # Producer Configuration
    producer_acks= os.getenv("KAFKA_PRODUCER_ACKS", "1")
    producer_retries= int(os.getenv("KAFKA_PRODUCER_RETRIES", "3"))
    producer_batch_size= int(os.getenv("KAFKA_PRODUCER_BATCH_SIZE", "16384"))
    producer_linger_ms= int(os.getenv("KAFKA_PRODUCER_LINGER_MS", "10"))
    
    # PostgreSQL Configuration
    postgres_host= os.getenv("POSTGRES_HOST", "localhost")
    postgres_port= int(os.getenv("POSTGRES_PORT", "5434"))
    postgres_db= os.getenv("POSTGRES_DB", "music_analytics")
    postgres_user= os.getenv("POSTGRES_USER", "analytics_user")
    postgres_password= os.getenv("POSTGRES_PASSWORD", "analytics_password")
  
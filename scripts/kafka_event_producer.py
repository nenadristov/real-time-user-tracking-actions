
#!/usr/bin/env python3
"""
Kafka Event Producer

Generates and sends realistic user tracking events to Kafka topics.
Supports search, engagement, and playlist events.
"""

import argparse
import datetime
import json
import random
import time
import sys
import os
from pathlib import Path
from typing import List, Dict, Any

# Add project root to Python path for imports
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from kafka import KafkaProducer
from kafka.errors import KafkaError
from dotenv import load_dotenv

from real_time_user_tracking.data_producers.search_data_generator import SearchDataGenerator
from real_time_user_tracking.data_producers.engagement_data_generator import EngagementDataGenerator
from real_time_user_tracking.data_producers.playlist_data_generator import PlaylistDataGenerator
from real_time_user_tracking.data_producers.unified_data_generator import UnifiedDataGenerator

# Load environment variables
load_dotenv()


class KafkaEventProducer:
    """Producer that sends generated events to appropriate Kafka topics."""

    def __init__(self, bootstrap_servers: List[str] = None, fixed_date: datetime = None):
        """Initialize the Kafka producer."""
        if bootstrap_servers is None:
            # Read from environment variable
            servers_str = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
            bootstrap_servers = [server.strip() for server in servers_str.split(',')]
        
        # Read Kafka configuration from environment
        acks = os.getenv('KAFKA_PRODUCER_ACKS', 'all')
        retries = int(os.getenv('KAFKA_PRODUCER_RETRIES', '3'))
        batch_size = int(os.getenv('KAFKA_PRODUCER_BATCH_SIZE', '16384'))
        linger_ms = int(os.getenv('KAFKA_PRODUCER_LINGER_MS', '10'))
        buffer_memory = int(os.getenv('KAFKA_PRODUCER_BUFFER_MEMORY', '33554432'))
        
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks=1,  # Simplified from 'all' to 1 for faster response
            retries=retries,
            batch_size=batch_size,
            linger_ms=linger_ms,
            buffer_memory=buffer_memory,
            request_timeout_ms=10000,  # 10 second timeout
            delivery_timeout_ms=15000   # 15 second total timeout
        )
        
        # Initialize data generators
        self.search_gen = SearchDataGenerator(fixed_date=fixed_date)
        self.engagement_gen = EngagementDataGenerator(fixed_date=fixed_date)
        self.playlist_gen = PlaylistDataGenerator(fixed_date=fixed_date)
        self.unified_gen = UnifiedDataGenerator(fixed_date=fixed_date)
        # Event type to topic mapping (read from environment)
        self.topic_mapping = {
            # Search events
            'search_performed': os.getenv('SEARCH_EVENTS_TOPIC', 'search-events'),
            'search_result_clicked': os.getenv('SEARCH_EVENTS_TOPIC', 'search-events'),
            
            # Engagement events
            'song_liked': os.getenv('ENGAGEMENT_EVENTS_TOPIC', 'engagement-events'),
            'playlist_followed': os.getenv('ENGAGEMENT_EVENTS_TOPIC', 'engagement-events'),
            'artist_followed': os.getenv('ENGAGEMENT_EVENTS_TOPIC', 'engagement-events'),
            'shared_song': os.getenv('ENGAGEMENT_EVENTS_TOPIC', 'engagement-events'),
            'shared_playlist': os.getenv('ENGAGEMENT_EVENTS_TOPIC', 'engagement-events'),
            
            # Playlist events
            'playlist_created': os.getenv('PLAYLIST_EVENTS_TOPIC', 'playlist-events'),
            'playlist_song_added': os.getenv('PLAYLIST_EVENTS_TOPIC', 'playlist-events'),
            'playlist_song_removed': os.getenv('PLAYLIST_EVENTS_TOPIC', 'playlist-events'),
            'playlist_shuffled': os.getenv('PLAYLIST_EVENTS_TOPIC', 'playlist-events'),
            'playlist_repeated': os.getenv('PLAYLIST_EVENTS_TOPIC', 'playlist-events')
        }
        
        # All available event types
        self.all_event_types = list(self.topic_mapping.keys())
        
        # Event generation functions mapping
        self.event_generators = {
            'search_performed': self.search_gen.generate_search_performed,
            'search_result_clicked': self.search_gen.generate_search_result_clicked,
            'song_liked': self.engagement_gen.generate_song_liked,
            'playlist_followed': self.engagement_gen.generate_playlist_followed,
            'artist_followed': self.engagement_gen.generate_artist_followed,
            'shared_song': self.engagement_gen.generate_shared_song,
            'shared_playlist': self.engagement_gen.generate_shared_playlist,
            'playlist_created': self.playlist_gen.generate_playlist_created,
            'playlist_song_added': self.playlist_gen.generate_playlist_song_added,
            'playlist_song_removed': self.playlist_gen.generate_playlist_song_removed,
            'playlist_shuffled': self.playlist_gen.generate_playlist_shuffled,
            'playlist_repeated': self.playlist_gen.generate_playlist_repeated
        }
        
        self.stats = {
            'total_sent': 0,
            'events_by_type': {},
            'events_by_topic': {},
            'errors': 0
        }

    def generate_event(self, event_type: str) -> Dict[str, Any]:
        """Generate a single event of the specified type."""
        if event_type not in self.event_generators:
            raise ValueError(f"Unknown event type: {event_type}")
        
        generator_func = self.event_generators[event_type]
        event_data = generator_func()
        
        return {
            'event_type': event_type,
            'data': event_data.model_dump(),  # Updated from .dict() to .model_dump()
            'timestamp': event_data.metadata.timestamp,
            'user_id': event_data.metadata.user_id,
            'session_id': event_data.metadata.session_id
        }

    def send_event(self, event: Dict[str, Any]) -> bool:
        """Send an event to the appropriate Kafka topic."""
        event_type = event['event_type']
        topic = self.topic_mapping[event_type]
        
        # Use user_id as the key for partitioning
        key = event['user_id']
        
        try:
            # Send the event
            future = self.producer.send(topic, value=event, key=key)
            record_metadata = future.get(timeout=10)
            
            # Update statistics
            self.stats['total_sent'] += 1
            self.stats['events_by_type'][event_type] = self.stats['events_by_type'].get(event_type, 0) + 1
            self.stats['events_by_topic'][topic] = self.stats['events_by_topic'].get(topic, 0) + 1
            
            print(f"Sent {event_type} to {topic} (partition: {record_metadata.partition}, offset: {record_metadata.offset})")
            return True
            
        except KafkaError as e:
            self.stats['errors'] += 1
            print(f"Failed to send {event_type}: {e}")
            return False

    def produce_events(self, event_types: List[str], count: int = None, 
                      continuous: bool = True, delay_range: tuple = (1, 4)):
        """
        Produce events continuously or for a specified count.
        
        Args:
            event_types: List of event types to generate
            count: Number of events to send (None for continuous)
            continuous: Whether to run continuously
            delay_range: Range of seconds to wait between events
        """
        print(f"Starting Kafka event producer...")
        print(f"Event types: {', '.join(event_types)}")
        print(f"Mode: {'Continuous' if continuous else f'{count} events'}")
        print(f"Delay range: {delay_range[0]}-{delay_range[1]} seconds")
        print(f"Topics: {set(self.topic_mapping[et] for et in event_types)}")
        print("-" * 60)
        
        sent_count = 0
        
        try:
            while True:
                # Choose a random event type from the specified types
                event_type = random.choice(event_types)
                
                # Generate and send the event
                event = self.generate_event(event_type)
                success = self.send_event(event)
                
                if success:
                    sent_count += 1
                
                # Check if reached the target count
                if count and sent_count >= count:
                    print(f"\n Reached target count of {count} events")
                    break
                
                # Random delay before next event
                delay = random.uniform(delay_range[0], delay_range[1])
                print(f"Waiting {delay:.1f}s before next event...")
                time.sleep(delay)
                
        except KeyboardInterrupt:
            print(f"\nInterrupted by user")
        except Exception as e:
            print(f"\nUnexpected error: {e}")
        finally:
            self.cleanup()

    def produce_realistic_session(self, user_id: str = None, session_events: int = None):
        """Produce a realistic user session with mixed event types."""
        if not user_id:
            user_id = f"user_{random.randint(1000, 9999)}"
        
        if not session_events:
            session_events = random.randint(5, 15)
        
        print(f"Generating realistic session for {user_id} ({session_events} events)")
        
        # Generate session using the unified generator approach
        unified_gen = UnifiedDataGenerator()
        
        session_data = unified_gen.generate_user_session(user_id=user_id)
        
        for i, event_data in enumerate(session_data, 1):
            event = {
                'event_type': event_data['event_type'],
                'data': event_data['data'],
                'timestamp': event_data['data']['metadata']['timestamp'],
                'user_id': event_data['data']['metadata']['user_id'],
                'session_id': event_data['data']['metadata']['session_id']
            }
            
            self.send_event(event)
            
            # Shorter delays within a session (simulate real user behavior)
            if i < len(session_data):
                delay = random.uniform(0.5, 3.0)
                print(f"Session event delay: {delay:.1f}s...")
                time.sleep(delay)
        
        print(f"✅ Completed session for {user_id}")

    def print_statistics(self):
        """Print current production statistics."""
        print("\nProduction Statistics:")
        print(f"Total events sent: {self.stats['total_sent']}")
        print(f"Errors: {self.stats['errors']}")
        
        if self.stats['events_by_type']:
            print("\nEvents by type:")
            for event_type, count in sorted(self.stats['events_by_type'].items()):
                print(f"  {event_type}: {count}")
        
        if self.stats['events_by_topic']:
            print("\nEvents by topic:")
            for topic, count in sorted(self.stats['events_by_topic'].items()):
                print(f"  {topic}: {count}")

    def cleanup(self):
        """Clean up resources and print final statistics."""
        print(f"\n🧹 Cleaning up...")
        self.producer.flush()  # Ensure all messages are sent
        self.producer.close()
        self.print_statistics()
        print("👋 Producer stopped")


def parse_event_types(event_types_str: str) -> List[str]:
    """Parse the event types string into a list."""
    producer = KafkaEventProducer()
    
    if event_types_str.lower() == 'all':
        return producer.all_event_types
    
    # Handle category shortcuts
    if event_types_str.lower() == 'search':
        return ['search_performed', 'search_result_clicked']
    elif event_types_str.lower() == 'engagement':
        return ['song_liked', 'playlist_followed', 'artist_followed', 'shared_song', 'shared_playlist']
    elif event_types_str.lower() == 'playlist':
        return ['playlist_created', 'playlist_song_added', 'playlist_song_removed', 'playlist_shuffled', 'playlist_repeated']
    
    # Parse comma-separated list
    event_types = [et.strip() for et in event_types_str.split(',')]
    
    # Validate event types
    invalid_types = [et for et in event_types if et not in producer.all_event_types]
    if invalid_types:
        print(f"Invalid event types: {invalid_types}")
        print(f"Valid event types: {producer.all_event_types}")
        sys.exit(1)
    
    return event_types


def main():
    parser = argparse.ArgumentParser(
        description="Generate and send user tracking events to Kafka",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    
    parser.add_argument(
        '--event-types',
        required=True,
        help='Comma-separated event types or shortcuts (all, search, engagement, playlist)'
    )
    
    parser.add_argument(
        '--count',
        type=int,
        help='Number of events to send (default: continuous)'
    )
    
    parser.add_argument(
        '--min-delay',
        type=float,
        default=1.0,
        help='Minimum delay between events in seconds (default: 1.0)'
    )
    
    parser.add_argument(
        '--max-delay',
        type=float,
        default=4.0,
        help='Maximum delay between events in seconds (default: 4.0)'
    )
    
    parser.add_argument(
        '--kafka-servers',
        default="localhost:9092",
        help='Kafka bootstrap servers (default: from .env file or localhost:9092)'
    )

    parser.add_argument(
        '--fixed-date',
        type=lambda d: datetime.datetime.strptime(d, '%Y-%m-%d'),
        help='Fixed date for event generation in YYYY-MM-DD format (default: current date)'
    )
    
    
    
   
    
    args = parser.parse_args()
    
    # Parse event types
    event_types = parse_event_types(args.event_types)
    
    # Parse Kafka servers (use command line arg if provided, otherwise use environment)
    if args.kafka_servers:
        kafka_servers = [server.strip() for server in args.kafka_servers.split(',')]
    else:
        # Will be read from environment in KafkaEventProducer constructor
        kafka_servers = None
    
    # Create producer
    producer = KafkaEventProducer(bootstrap_servers=kafka_servers, fixed_date=args.fixed_date)
    
    try:
        producer.produce_events(
            event_types=event_types,
            count=args.count,
            continuous=args.count is None,
            delay_range=(args.min_delay, args.max_delay)
        )
            
    except Exception as e:
        print(f"💥 Error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()

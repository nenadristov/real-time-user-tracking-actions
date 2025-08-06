from faker import Faker
import random
from datetime import datetime, timedelta
from typing import List, Dict, Any
from uuid import uuid4

from real_time_user_tracking.data_producers.search_data_generator import SearchDataGenerator
from real_time_user_tracking.data_producers.engagement_data_generator import EngagementDataGenerator
from real_time_user_tracking.data_producers.playlist_data_generator import PlaylistDataGenerator


class UnifiedDataGenerator:
    """
    Unified data generator that can produce all types of user tracking events.
    This class coordinates between all individual generators and provides
    realistic user behavior patterns across different event types.
    """

    def __init__(self, locale: str = 'en_US', fixed_date: datetime = None):
        """Initialize the UnifiedDataGenerator with all sub-generators."""
        self.fake = Faker(locale)
        
        # Initialize individual generators
        self.search_gen = SearchDataGenerator(locale, fixed_date=fixed_date)
        self.engagement_gen = EngagementDataGenerator(locale, fixed_date=fixed_date)
        self.playlist_gen = PlaylistDataGenerator(locale, fixed_date=fixed_date)
        self.fixed_date = fixed_date
        # Define realistic event type distributions
        self.event_type_weights = {
            # Search events (higher frequency)
            "search_performed": 0.20,
            "search_result_clicked": 0.15,
            
            # Engagement events (medium frequency)
            "song_liked": 0.15,
            "playlist_followed": 0.08,
            "artist_followed": 0.06,
            "shared_song": 0.05,
            "shared_playlist": 0.03,
            
            # Playlist events (lower frequency but important)
            "playlist_created": 0.04,
            "playlist_song_added": 0.12,
            "playlist_song_removed": 0.04,
            "playlist_shuffled": 0.05,
            "playlist_repeated": 0.03
        }
        
        # User behavior patterns
        self.user_types = {
            "casual_listener": {
                "search_weight": 0.4,
                "engagement_weight": 0.3,
                "playlist_weight": 0.3,
                "session_length": (3, 8)
            },
            "power_user": {
                "search_weight": 0.3,
                "engagement_weight": 0.4,
                "playlist_weight": 0.3,
                "session_length": (8, 20)
            },
            "playlist_curator": {
                "search_weight": 0.2,
                "engagement_weight": 0.2,
                "playlist_weight": 0.6,
                "session_length": (5, 15)
            },
            "discovery_focused": {
                "search_weight": 0.6,
                "engagement_weight": 0.3,
                "playlist_weight": 0.1,
                "session_length": (10, 25)
            }
        }

    def generate_event(self, event_type: str, user_id: str = None, session_id: str = None) -> Dict[str, Any]:
        """Generate a single event of the specified type."""
        if event_type in ["search_performed", "search_result_clicked"]:
            return self._generate_search_event(event_type, user_id, session_id)
        elif event_type in ["song_liked", "playlist_followed", "artist_followed", "shared_song", "shared_playlist"]:
            return self._generate_engagement_event(event_type, user_id, session_id)
        elif event_type in ["playlist_created", "playlist_song_added", "playlist_song_removed", "playlist_shuffled", "playlist_repeated"]:
            return self._generate_playlist_event(event_type, user_id, session_id)
        else:
            raise ValueError(f"Unknown event type: {event_type}")

    def _generate_search_event(self, event_type: str, user_id: str = None, session_id: str = None) -> Dict[str, Any]:
        """Generate search-related events."""
        if event_type == "search_performed":
            event = self.search_gen.generate_search_performed(user_id, session_id)
        else:  # search_result_clicked
            event = self.search_gen.generate_search_result_clicked(user_id, session_id)
        
        return {
            "event_type": event_type,
            "data": event.dict()
        }

    def _generate_engagement_event(self, event_type: str, user_id: str = None, session_id: str = None) -> Dict[str, Any]:
        """Generate engagement-related events."""
        if event_type == "song_liked":
            event = self.engagement_gen.generate_song_liked(user_id, session_id)
        elif event_type == "playlist_followed":
            event = self.engagement_gen.generate_playlist_followed(user_id, session_id)
        elif event_type == "artist_followed":
            event = self.engagement_gen.generate_artist_followed(user_id, session_id)
        elif event_type == "shared_song":
            event = self.engagement_gen.generate_shared_song(user_id, session_id)
        else:  # shared_playlist
            event = self.engagement_gen.generate_shared_playlist(user_id, session_id)
        
        return {
            "event_type": event_type,
            "data": event.dict()
        }

    def _generate_playlist_event(self, event_type: str, user_id: str = None, session_id: str = None) -> Dict[str, Any]:
        """Generate playlist-related events."""
        if event_type == "playlist_created":
            event = self.playlist_gen.generate_playlist_created(user_id, session_id)
        elif event_type == "playlist_song_added":
            event = self.playlist_gen.generate_playlist_song_added(user_id, session_id)
        elif event_type == "playlist_song_removed":
            event = self.playlist_gen.generate_playlist_song_removed(user_id, session_id)
        elif event_type == "playlist_shuffled":
            event = self.playlist_gen.generate_playlist_shuffled(user_id, session_id)
        else:  # playlist_repeated
            event = self.playlist_gen.generate_playlist_repeated(user_id, session_id)
        
        return {
            "event_type": event_type,
            "data": event.dict()
        }

    def generate_user_session(self, user_id: str = None, user_type: str = None, 
                            session_duration_minutes: int = None) -> List[Dict[str, Any]]:
        """
        Generate a realistic user session with mixed event types.
        
        Args:
            user_id: User identifier (generated if not provided)
            user_type: Type of user behavior pattern
            session_duration_minutes: How long the session should span
        """
        if not user_id:
            user_id = self.fake.uuid4()
        
        session_id = str(uuid4())
        
        # Choose user type if not specified
        if not user_type:
            user_type = random.choice(list(self.user_types.keys()))
        
        user_profile = self.user_types[user_type]
        
        # Determine session length
        min_events, max_events = user_profile["session_length"]
        num_events = random.randint(min_events, max_events)
        
        events = []
        
        # Generate events based on user type preferences
        for _ in range(num_events):
            category = random.choices(
                ["search", "engagement", "playlist"],
                weights=[
                    user_profile["search_weight"],
                    user_profile["engagement_weight"],
                    user_profile["playlist_weight"]
                ]
            )[0]
            
            if category == "search":
                event_type = random.choices(
                    ["search_performed", "search_result_clicked"],
                    weights=[0.6, 0.4]
                )[0]
            elif category == "engagement":
                event_type = random.choices(
                    ["song_liked", "playlist_followed", "artist_followed", "shared_song", "shared_playlist"],
                    weights=[0.4, 0.2, 0.15, 0.15, 0.1]
                )[0]
            else:  # playlist
                event_type = random.choices(
                    ["playlist_created", "playlist_song_added", "playlist_song_removed", "playlist_shuffled", "playlist_repeated"],
                    weights=[0.1, 0.5, 0.15, 0.15, 0.1]
                )[0]
            
            event = self.generate_event(event_type, user_id, session_id)
            events.append(event)
        
        # Sort events by timestamp to make them realistic
        events.sort(key=lambda x: x['data']['metadata']['timestamp'])
        
        return events

    def generate_realistic_user_journey(self, user_id: str = None, num_sessions: int = None,
                                      days_span: int = 7) -> List[Dict[str, Any]]:
        """
        Generate a multi-session user journey over several days.
        
        Args:
            user_id: User identifier
            num_sessions: Number of sessions to generate
            days_span: How many days the journey should span
        """
        if not user_id:
            user_id = self.fake.uuid4()
        
        if not num_sessions:
            num_sessions = random.randint(3, 8)
        
        all_events = []
        
        # Determine user type for consistency across sessions
        user_type = random.choice(list(self.user_types.keys()))
        
        for session_num in range(num_sessions):
            # Space out sessions over the time span
            session_events = self.generate_user_session(user_id, user_type)
            
            # Adjust timestamps to spread across days
            day_offset = random.randint(0, days_span)
            hour_offset = random.randint(6, 23)  # Active hours
            
            for event in session_events:
                original_time = datetime.fromisoformat(event['data']['metadata']['timestamp'])
                new_time = original_time - timedelta(
                    days=days_span - day_offset,
                    hours=original_time.hour - hour_offset
                )
                
                # Update all time fields
                event['data']['metadata']['timestamp'] = new_time.isoformat()
                event['data']['metadata']['created_at'] = new_time.isoformat()
                
                if event['data']['metadata'].get('updated_at'):
                    update_time = new_time + timedelta(seconds=random.randint(1, 300))
                    event['data']['metadata']['updated_at'] = update_time.isoformat()
            
            all_events.extend(session_events)
        
        # Sort all events by timestamp
        all_events.sort(key=lambda x: x['data']['metadata']['timestamp'])
        
        return all_events

    def generate_batch_events(self, num_events: int = 1000, 
                            realistic_distribution: bool = True) -> List[Dict[str, Any]]:
        """
        Generate a large batch of mixed events.
        
        Args:
            num_events: Total number of events to generate
            realistic_distribution: Whether to use realistic event type distribution
        """
        events = []
        
        weights = list(self.event_type_weights.values()) if realistic_distribution else None
        event_types = list(self.event_type_weights.keys())
        
        for _ in range(num_events):
            event_type = random.choices(event_types, weights=weights)[0]
            event = self.generate_event(event_type)
            events.append(event)
        
        # Shuffle to mix timestamps
        random.shuffle(events)
        return events

    def generate_cohort_data(self, num_users: int = 100, 
                           sessions_per_user: tuple = (2, 6)) -> List[Dict[str, Any]]:
        """
        Generate data for a cohort of users with varied behavior patterns.
        
        Args:
            num_users: Number of unique users to simulate
            sessions_per_user: Range of sessions each user should have
        """
        all_events = []
        
        for _ in range(num_users):
            user_id = self.fake.uuid4()
            num_sessions = random.randint(*sessions_per_user)
            
            user_journey = self.generate_realistic_user_journey(
                user_id=user_id,
                num_sessions=num_sessions,
                days_span=random.randint(7, 30)
            )
            
            all_events.extend(user_journey)
        
        # Sort all events by timestamp
        all_events.sort(key=lambda x: x['data']['metadata']['timestamp'])
        
        return all_events

    def get_event_statistics(self, events: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Analyze a list of events and return statistics."""
        stats = {
            "total_events": len(events),
            "event_type_distribution": {},
            "device_type_distribution": {},
            "user_count": len(set(e['data']['metadata']['user_id'] for e in events)),
            "session_count": len(set(e['data']['metadata']['session_id'] for e in events)),
            "time_span": None
        }
        
        # Count event types
        for event in events:
            event_type = event['event_type']
            device_type = event['data']['metadata']['device_type']
            
            stats["event_type_distribution"][event_type] = stats["event_type_distribution"].get(event_type, 0) + 1
            stats["device_type_distribution"][device_type] = stats["device_type_distribution"].get(device_type, 0) + 1
        
        # Calculate time span
        if events:
            timestamps = [datetime.fromisoformat(e['data']['metadata']['timestamp']) for e in events]
            stats["time_span"] = {
                "start": min(timestamps).isoformat(),
                "end": max(timestamps).isoformat(),
                "duration_hours": (max(timestamps) - min(timestamps)).total_seconds() / 3600
            }
        
        return stats


# Convenience functions for quick access
def generate_random_event() -> Dict[str, Any]:
    """Generate a single random event of any type."""
    generator = UnifiedDataGenerator()
    event_types = list(generator.event_type_weights.keys())
    weights = list(generator.event_type_weights.values())
    event_type = random.choices(event_types, weights=weights)[0]
    return generator.generate_event(event_type)


def generate_user_session_quick(user_type: str = "casual_listener") -> List[Dict[str, Any]]:
    """Quick function to generate a user session."""
    generator = UnifiedDataGenerator()
    return generator.generate_user_session(user_type=user_type)


def generate_sample_dataset(size: str = "small") -> List[Dict[str, Any]]:
    """Generate sample datasets of different sizes."""
    generator = UnifiedDataGenerator()
    
    if size == "small":
        return generator.generate_batch_events(100)
    elif size == "medium":
        return generator.generate_cohort_data(num_users=20, sessions_per_user=(2, 4))
    elif size == "large":
        return generator.generate_cohort_data(num_users=100, sessions_per_user=(3, 6))
    else:
        raise ValueError("Size must be 'small', 'medium', or 'large'")
from faker import Faker
import random
from datetime import datetime, timedelta
from typing import List
from uuid import uuid4

from real_time_user_tracking.models.search_models import SearchPerformed, SearchResultClicked
from real_time_user_tracking.models.metadata import ActionMetadata, DeviceType, NetworkType


class SearchDataGenerator:
    def __init__(self, locale: str = 'en_US', fixed_date: datetime = None):
        """Initialize the SearchDataGenerator with Faker instance."""
        self.fake = Faker(locale)
        self.fixed_date = fixed_date

        # Common search queries for music streaming
        self.common_queries = [
            "taylor swift", "the weeknd", "billie eilish", "drake", "ariana grande",
            "pop music", "rock songs", "jazz playlist", "workout music", "chill vibes",
            "80s hits", "90s nostalgia", "indie rock", "electronic music", "hip hop",
            "classical music", "country songs", "latin music", "k-pop", "lo-fi",
            "christmas songs", "summer hits", "road trip playlist", "study music",
            "party songs", "acoustic covers", "live performances", "new releases"
        ]
        
        # Item types for search results
        self.item_types = ["song", "album", "artist", "playlist", "podcast"]
        
        # App versions and OS versions
        self.app_versions = ["3.1.0", "3.1.1", "3.2.0", "3.2.1", "3.3.0"]
        self.ios_versions = ["16.0", "16.1", "17.0", "17.1", "17.2"]
        self.android_versions = ["12", "13", "14"]
        self.desktop_versions = ["Windows 10", "Windows 11", "macOS 13", "macOS 14", "Ubuntu 22.04"]

    def generate_action_metadata(self, user_id: str = None, session_id: str = None) -> ActionMetadata:
        """Generate realistic ActionMetadata."""
        device_type = random.choice(list(DeviceType))
        
        # Choose OS version based on device type
        if device_type == DeviceType.MOBILE:
            if random.choice([True, False]):  # iOS vs Android
                os_version = f"iOS {random.choice(self.ios_versions)}"
            else:
                os_version = f"Android {random.choice(self.android_versions)}"
        elif device_type == DeviceType.DESKTOP:
            os_version = random.choice(self.desktop_versions)
        else: 
            os_version = f"Smart Speaker OS {random.choice(['1.0', '1.1', '2.0'])}"
        
        # Network type based on device
        if device_type == DeviceType.MOBILE:
            network_type = random.choice([
                NetworkType.WIFI, NetworkType.CELLULAR_4G, NetworkType.CELLULAR_5G
            ])
        elif device_type == DeviceType.SMART_SPEAKER:
            network_type = random.choice([NetworkType.WIFI, NetworkType.BLUETOOTH])
        else:  # DESKTOP
            network_type = random.choice([NetworkType.WIFI, NetworkType.ETHERNET])

        # Use fixed date if provided, otherwise generate a random date
        if self.fixed_date:
            base_time = self.fixed_date
        else:
            base_time = datetime.now() - timedelta(
                days=random.randint(0, 30),
                hours=random.randint(0, 23),
                minutes=random.randint(0, 59),
                seconds=random.randint(0, 59)
            )
        
        return ActionMetadata(
            event_id=str(uuid4()),
            user_id=user_id or self.fake.uuid4(),
            timestamp=base_time.isoformat(),
            session_id=session_id or str(uuid4()),
            device_type=device_type,
            app_version=random.choice(self.app_versions),
            os_version=os_version,
            location=self.fake.city() if random.choice([True, False]) else None,
            network_type=network_type,
            created_at=base_time.isoformat(),
            updated_at=(base_time + timedelta(seconds=random.randint(1, 300))).isoformat() 
                      if random.choice([True, False]) else None,
            version="1.0"
        )

    def generate_search_performed(self, user_id: str = None, session_id: str = None) -> SearchPerformed:
        """Generate a realistic SearchPerformed event."""
        metadata = self.generate_action_metadata(user_id, session_id)
        
        # Choose between common queries and random ones
        if random.random() < 0.7:  # 70% chance of common query
            query_text = random.choice(self.common_queries)
        else:
            # Generate random query
            query_text = " ".join(self.fake.words(nb=random.randint(1, 3)))
        
        # Result count varies based on query popularity
        if query_text in self.common_queries:
            result_count = random.randint(50, 1000)
        else:
            result_count = random.randint(0, 100)
        
        # Latency varies by device and network
        base_latency = 100  # Base latency in ms
        if metadata.device_type == DeviceType.MOBILE:
            if metadata.network_type in [NetworkType.CELLULAR_4G, NetworkType.CELLULAR_5G]:
                base_latency += random.randint(50, 200)
            else:  # WiFi
                base_latency += random.randint(10, 50)
        elif metadata.device_type == DeviceType.DESKTOP:
            base_latency += random.randint(5, 30)
        
        
        latency_ms = base_latency + random.uniform(-20, 50)
        
        return SearchPerformed(
            metadata=metadata,
            query_text=query_text,
            result_count=result_count,
            latency_ms=round(latency_ms, 2)
        )

    def generate_search_result_clicked(self, user_id: str = None, session_id: str = None, 
                                     query_text: str = None) -> SearchResultClicked:
        """Generate a realistic SearchResultClicked event."""
        metadata = self.generate_action_metadata(user_id, session_id)
        
        # Use provided query or generate one
        if not query_text:
            if random.random() < 0.7:
                query_text = random.choice(self.common_queries)
            else:
                query_text = " ".join(self.fake.words(nb=random.randint(1, 3)))
        
        clicked_item_type = random.choice(self.item_types)
        
        # Generate item_id based on type
        if clicked_item_type == "song":
            item_id = f"song_{self.fake.uuid4()[:8]}"
        elif clicked_item_type == "album":
            item_id = f"album_{self.fake.uuid4()[:8]}"
        elif clicked_item_type == "artist":
            item_id = f"artist_{self.fake.uuid4()[:8]}"
        elif clicked_item_type == "playlist":
            item_id = f"playlist_{self.fake.uuid4()[:8]}"
        else:  # podcast
            item_id = f"podcast_{self.fake.uuid4()[:8]}"
        
        # Position in results - higher positions are more likely to be clicked
        position_weights = [30, 20, 15, 10, 8, 6, 4, 3, 2, 1, 1]  # First 10 positions
        position_in_results = random.choices(
            range(1, min(12, 100)), 
            weights=position_weights[:min(11, 99)]
        )[0]
        
        # Timestamp should be slightly after the search
        click_time = datetime.fromisoformat(metadata.timestamp) + timedelta(
            seconds=random.randint(1, 30)
        )
        
        return SearchResultClicked(
            metadata=metadata,
            query_text=query_text,
            clicked_item_type=clicked_item_type,
            item_id=item_id,
            position_in_results=position_in_results,
            timestamp=click_time.isoformat()
        )

    def generate_search_session(self, user_id: str = None, num_searches: int = None) -> List[dict]:
        """Generate a realistic search session with multiple searches and clicks."""
        if not user_id:
            user_id = self.fake.uuid4()
        
        session_id = str(uuid4())
        
        if not num_searches:
            num_searches = random.randint(1, 5)
        
        events = []
        
        for i in range(num_searches):
            # Generate search performed
            search_event = self.generate_search_performed(user_id, session_id)
            events.append({
                "event_type": "search_performed",
                "data": search_event.model_dump()  # Updated from .dict() to .model_dump()
            })
            
            # Randomly generate clicks for this search (0-3 clicks)
            num_clicks = random.choices([0, 1, 2, 3], weights=[30, 40, 20, 10])[0]
            
            for _ in range(num_clicks):
                click_event = self.generate_search_result_clicked(
                    user_id, session_id, search_event.query_text
                )
                events.append({
                    "event_type": "search_result_clicked", 
                    "data": click_event.model_dump()  # Updated from .dict() to .model_dump()
                })
        
        return events

    def generate_batch_events(self, num_events: int = 100, 
                            search_to_click_ratio: float = 0.6) -> List[dict]:
        """Generate a batch of mixed search events."""
        events = []
        num_searches = int(num_events * search_to_click_ratio)
        num_clicks = num_events - num_searches
        
        # Generate search events
        for _ in range(num_searches):
            search_event = self.generate_search_performed()
            events.append({
                "event_type": "search_performed",
                "data": search_event.model_dump()  # Updated from .dict() to .model_dump()
            })
        
        # Generate click events
        for _ in range(num_clicks):
            click_event = self.generate_search_result_clicked()
            events.append({
                "event_type": "search_result_clicked",
                "data": click_event.model_dump()  # Updated from .dict() to .model_dump()
            })
        
        # Shuffle to mix the events
        random.shuffle(events)
        return events

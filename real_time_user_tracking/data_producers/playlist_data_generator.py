from faker import Faker
import random
from datetime import datetime, timedelta
from typing import List
from uuid import uuid4

from real_time_user_tracking.models.playlist_events import (
    PlaylistCreated, PlaylistSongAdded, PlaylistSongRemoved, 
    PlaylistShuffled, PlaylistRepeated
)
from real_time_user_tracking.models.metadata import ActionMetadata, DeviceType, NetworkType


class PlaylistDataGenerator:
    def __init__(self, locale: str = 'en_US',  fixed_date: datetime = None):
        """Initialize the PlaylistDataGenerator with Faker instance."""
        self.fake = Faker(locale)
        self.fixed_date = fixed_date

        # Common playlist names by category
        self.workout_playlists = [
            "Beast Mode", "Gym Hits", "Cardio Power", "Running Mix", "Pump Up",
            "High Energy", "Workout Motivation", "Sweat Session", "Power Hour"
        ]
        
        self.mood_playlists = [
            "Chill Vibes", "Rainy Day", "Sunday Morning", "Late Night", "Study Focus",
            "Feel Good", "Relax & Unwind", "Mood Booster", "Calm Waters", "Zen Mode"
        ]
        
        self.genre_playlists = [
            "Rock Classics", "Hip-Hop Essentials", "Pop Hits", "Jazz Cafe", "Country Roads",
            "Electronic Beats", "Indie Discoveries", "R&B Smooth", "Classic Soul", "Punk Rock"
        ]
        
        self.time_based_playlists = [
            "2023 Hits", "90s Nostalgia", "2000s Throwback", "80s Classics", "Current Favorites",
            "New Discoveries", "This Week's Finds", "Monthly Mix", "Year in Review"
        ]
        
        self.activity_playlists = [
            "Road Trip", "Party Time", "Cooking Music", "Cleaning Playlist", "Gaming Mix",
            "Work Productivity", "Morning Coffee", "Evening Wind Down", "Date Night"
        ]
        
        # All playlist names combined
        self.all_playlist_names = (
            self.workout_playlists + self.mood_playlists + self.genre_playlists + 
            self.time_based_playlists + self.activity_playlists
        )
        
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
        else:  # SMART_SPEAKER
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
        
        # Use fixed date if provided, otherwise use current time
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

    def generate_playlist_name(self) -> str:
        """Generate a realistic playlist name."""
        # 60% chance of using predefined names, 40% chance of generating custom
        if random.random() < 0.6:
            return random.choice(self.all_playlist_names)
        else:
            # Generate custom playlist names
            templates = [
                f"My {self.fake.word().title()} Mix",
                f"{self.fake.first_name()}'s Favorites",
                f"{self.fake.word().title()} & {self.fake.word().title()}",
                f"Best of {self.fake.year()}",
                f"{self.fake.month_name()} Vibes",
                f"{self.fake.word().title()} Collection",
                f"Ultimate {self.fake.word().title()}",
                f"{self.fake.color_name().title()} Playlist"
            ]
            return random.choice(templates)

    def generate_playlist_created(self, user_id: str = None, session_id: str = None) -> PlaylistCreated:
        """Generate a realistic PlaylistCreated event."""
        metadata = self.generate_action_metadata(user_id, session_id)
        playlist_id = str(uuid4())
        playlist_name = self.generate_playlist_name()
        
        # Initial song count varies by playlist type and user behavior
        if any(workout in playlist_name.lower() for workout in ["workout", "gym", "cardio", "running"]):
            # Workout playlists tend to be longer
            initial_song_count = random.randint(15, 50)
        elif any(mood in playlist_name.lower() for mood in ["chill", "relax", "calm", "study"]):
            # Chill playlists tend to be medium length
            initial_song_count = random.randint(10, 30)
        elif "mix" in playlist_name.lower() or "collection" in playlist_name.lower():
            # Mix/collection playlists can be very long
            initial_song_count = random.randint(20, 100)
        else:
            # General playlists
            initial_song_count = random.randint(5, 25)
        
        return PlaylistCreated(
            metadata=metadata,
            playlist_id=playlist_id,
            playlist_name=playlist_name,
            initial_song_count=initial_song_count
        )

    def generate_playlist_song_added(self, user_id: str = None, session_id: str = None, 
                                   playlist_id: str = None) -> PlaylistSongAdded:
        """Generate a realistic PlaylistSongAdded event."""
        metadata = self.generate_action_metadata(user_id, session_id)
        
        if not playlist_id:
            playlist_id = str(uuid4())
        
        song_id = f"song_{str(uuid4())[:8]}"
        
        # Position in playlist - most songs are added at the end, but some inserted
        if random.random() < 0.8:  # 80% chance added at end
            position = random.randint(1, 100)  # Assume playlist already has some songs
        else:  # 20% chance inserted in middle
            position = random.randint(1, 20)  # Insert in first 20 positions
        
        return PlaylistSongAdded(
            metadata=metadata,
            playlist_id=playlist_id,
            song_id=song_id,
            position=position
        )

    def generate_playlist_song_removed(self, user_id: str = None, session_id: str = None,
                                     playlist_id: str = None) -> PlaylistSongRemoved:
        """Generate a realistic PlaylistSongRemoved event."""
        metadata = self.generate_action_metadata(user_id, session_id)
        
        if not playlist_id:
            playlist_id = str(uuid4())
        
        song_id = f"song_{str(uuid4())[:8]}"
        
        return PlaylistSongRemoved(
            metadata=metadata,
            playlist_id=playlist_id,
            song_id=song_id
        )

    def generate_playlist_shuffled(self, user_id: str = None, session_id: str = None,
                                 playlist_id: str = None) -> PlaylistShuffled:
        """Generate a realistic PlaylistShuffled event."""
        metadata = self.generate_action_metadata(user_id, session_id)
        
        if not playlist_id:
            playlist_id = str(uuid4())
        
        return PlaylistShuffled(
            metadata=metadata,
            playlist_id=playlist_id
        )

    def generate_playlist_repeated(self, user_id: str = None, session_id: str = None,
                                 playlist_id: str = None) -> PlaylistRepeated:
        """Generate a realistic PlaylistRepeated event."""
        metadata = self.generate_action_metadata(user_id, session_id)
        
        if not playlist_id:
            playlist_id = str(uuid4())
        
        return PlaylistRepeated(
            metadata=metadata,
            playlist_id=playlist_id
        )

    def generate_playlist_lifecycle(self, user_id: str = None) -> List[dict]:
        """Generate a realistic playlist lifecycle from creation to multiple interactions."""
        if not user_id:
            user_id = self.fake.uuid4()
        
        session_id = str(uuid4())
        
        events = []
        
        # 1. Create playlist
        created_event = self.generate_playlist_created(user_id, session_id)
        playlist_id = created_event.playlist_id
        events.append({
            "event_type": "playlist_created",
            "data": created_event.dict()
        })
        
        # 2. Add songs (multiple additions over time)
        num_additions = random.randint(3, 15)
        for i in range(num_additions):
            # Add delay between song additions
            add_event = self.generate_playlist_song_added(user_id, session_id, playlist_id)
            events.append({
                "event_type": "playlist_song_added",
                "data": add_event.dict()
            })
        
        # 3. Occasionally remove songs
        if random.random() < 0.4:  # 40% chance of removing songs
            num_removals = random.randint(1, 3)
            for _ in range(num_removals):
                remove_event = self.generate_playlist_song_removed(user_id, session_id, playlist_id)
                events.append({
                    "event_type": "playlist_song_removed",
                    "data": remove_event.dict()
                })
        
        # 4. Shuffle playlist (more likely for workout/party playlists)
        playlist_name = created_event.playlist_name.lower()
        shuffle_probability = 0.6 if any(term in playlist_name for term in ["workout", "party", "dance"]) else 0.3
        
        if random.random() < shuffle_probability:
            shuffle_event = self.generate_playlist_shuffled(user_id, session_id, playlist_id)
            events.append({
                "event_type": "playlist_shuffled",
                "data": shuffle_event.dict()
            })
        
        # 5. Repeat playlist (more likely for study/chill playlists)
        repeat_probability = 0.5 if any(term in playlist_name for term in ["study", "chill", "relax"]) else 0.2
        
        if random.random() < repeat_probability:
            repeat_event = self.generate_playlist_repeated(user_id, session_id, playlist_id)
            events.append({
                "event_type": "playlist_repeated",
                "data": repeat_event.dict()
            })
        
        return events

    def generate_playlist_session(self, user_id: str = None, num_events: int = None) -> List[dict]:
        """Generate a session of various playlist interactions."""
        if not user_id:
            user_id = self.fake.uuid4()
        
        session_id = str(uuid4())
        
        if not num_events:
            num_events = random.randint(5, 15)
        
        events = []
        
        # Keep track of created playlists in this session
        created_playlists = []
        
        # Event type distribution
        event_weights = {
            "playlist_created": 0.15,
            "playlist_song_added": 0.35,
            "playlist_song_removed": 0.15,
            "playlist_shuffled": 0.20,
            "playlist_repeated": 0.15
        }
        
        for _ in range(num_events):
            event_type = random.choices(
                list(event_weights.keys()),
                weights=list(event_weights.values())
            )[0]
            
            # For events that need a playlist_id, use existing or create new
            playlist_id = None
            if event_type != "playlist_created" and created_playlists:
                if random.random() < 0.7:  # 70% chance to use existing playlist
                    playlist_id = random.choice(created_playlists)
            
            if event_type == "playlist_created":
                event = self.generate_playlist_created(user_id, session_id)
                created_playlists.append(event.playlist_id)
            elif event_type == "playlist_song_added":
                event = self.generate_playlist_song_added(user_id, session_id, playlist_id)
            elif event_type == "playlist_song_removed":
                event = self.generate_playlist_song_removed(user_id, session_id, playlist_id)
            elif event_type == "playlist_shuffled":
                event = self.generate_playlist_shuffled(user_id, session_id, playlist_id)
            else:  # playlist_repeated
                event = self.generate_playlist_repeated(user_id, session_id, playlist_id)
            
            events.append({
                "event_type": event_type,
                "data": event.dict()
            })
        
        return events

    def generate_batch_events(self, num_events: int = 100) -> List[dict]:
        """Generate a batch of mixed playlist events."""
        events = []
        event_distribution = {
            "playlist_created": 0.15,
            "playlist_song_added": 0.35,
            "playlist_song_removed": 0.15,
            "playlist_shuffled": 0.20,
            "playlist_repeated": 0.15
        }
        
        for _ in range(num_events):
            event_type = random.choices(
                list(event_distribution.keys()),
                weights=list(event_distribution.values())
            )[0]
            
            if event_type == "playlist_created":
                event = self.generate_playlist_created()
            elif event_type == "playlist_song_added":
                event = self.generate_playlist_song_added()
            elif event_type == "playlist_song_removed":
                event = self.generate_playlist_song_removed()
            elif event_type == "playlist_shuffled":
                event = self.generate_playlist_shuffled()
            else:  # playlist_repeated
                event = self.generate_playlist_repeated()
            
            events.append({
                "event_type": event_type,
                "data": event.dict()
            })
        
        # Shuffle to mix the events
        random.shuffle(events)
        return events


from faker import Faker
import random
from datetime import datetime, timedelta
from typing import List
from uuid import uuid4, UUID

from real_time_user_tracking.models.engagement_models import (
    SongLiked, PlaylistFollowed, ArtistFollowed, SharedSong, SharedPlaylist, SharingPlatform
)
from real_time_user_tracking.models.metadata import ActionMetadata, DeviceType, NetworkType
from real_time_user_tracking.models.metadata import SongMetadata


class EngagementDataGenerator:
    def __init__(self, locale: str = 'en_US', fixed_date: datetime = None):
        """Initialize the EngagementDataGenerator with Faker instance."""
        self.fake = Faker(locale)
        self.fixed_date = fixed_date

        # Music-related data for realistic generation
        self.genres = [
            "pop", "rock", "hip-hop", "r&b", "jazz", "classical", "electronic", 
            "country", "indie", "alternative", "latin", "k-pop", "reggae", 
            "blues", "folk", "punk", "metal", "soul", "funk", "disco"
        ]
        
        self.popular_artists = [
            "Taylor Swift", "The Weeknd", "Billie Eilish", "Drake", "Ariana Grande",
            "Ed Sheeran", "Dua Lipa", "Post Malone", "Olivia Rodrigo", "Bad Bunny",
            "Harry Styles", "Doja Cat", "Justin Bieber", "Rihanna", "Bruno Mars",
            "Adele", "Coldplay", "Imagine Dragons", "Maroon 5", "OneRepublic"
        ]
        
        self.playlist_names = [
            "My Favorites", "Workout Mix", "Chill Vibes", "Road Trip", "Study Focus",
            "Party Time", "Throwback Hits", "New Discoveries", "Late Night", "Morning Boost",
            "Rainy Day", "Summer Vibes", "Acoustic Sessions", "Electronic Beats", "Rock Classics",
            "Jazz Cafe", "Hip-Hop Essentials", "Country Roads", "Indie Gems", "Classical Collection"
        ]
        
        # App versions and OS versions (reused from search generator)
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

    def generate_song_metadata(self) -> SongMetadata:
        """Generate realistic song metadata."""
        artist = random.choice(self.popular_artists)
        genre = random.choice(self.genres)
        
        # Generate song title based on genre and artist
        song_titles = [
            f"{self.fake.word().title()} {self.fake.word().title()}",
            f"{self.fake.first_name()}'s Song",
            f"Dancing {self.fake.word().title()}",
            f"Love {self.fake.word().title()}",
            f"Night {self.fake.word().title()}",
            f"Summer {self.fake.word().title()}",
            f"{self.fake.word().title()} Dreams",
        ]
        title = random.choice(song_titles)
        
        # Album name (sometimes same as song title, sometimes different)
        if random.random() < 0.3:  # 30% chance same as song
            album = title
        else:
            album_names = [
                f"{artist} - Greatest Hits",
                f"{self.fake.word().title()} Album",
                f"{self.fake.year()} Collection",
                f"The Best of {artist}",
                f"{self.fake.word().title()} Sessions"
            ]
            album = random.choice(album_names)
        
        # Song duration (typically 2-6 minutes)
        duration_ms = random.randint(120000, 360000)  # 2-6 minutes in milliseconds
        
        return SongMetadata(
            song_id=f"song_{str(uuid4())[:8]}",
            title=title,
            artist=artist,
            album=album,
            duration_ms=duration_ms,
            genre=genre
        )

    def generate_song_liked(self, user_id: str = None, session_id: str = None) -> SongLiked:
        """Generate a realistic SongLiked event."""
        metadata = self.generate_action_metadata(user_id, session_id)
        song = self.generate_song_metadata()
        
        return SongLiked(
            metadata=metadata,
            song=song
        )

    def generate_playlist_followed(self, user_id: str = None, session_id: str = None) -> PlaylistFollowed:
        """Generate a realistic PlaylistFollowed event."""
        metadata = self.generate_action_metadata(user_id, session_id)
        playlist_id = UUID(str(uuid4()))
        
        return PlaylistFollowed(
            metadata=metadata,
            playlist_id=playlist_id
        )

    def generate_artist_followed(self, user_id: str = None, session_id: str = None) -> ArtistFollowed:
        """Generate a realistic ArtistFollowed event."""
        metadata = self.generate_action_metadata(user_id, session_id)
        artist_id = UUID(str(uuid4()))
        
        return ArtistFollowed(
            metadata=metadata,
            artist_id=artist_id
        )

    def generate_shared_song(self, user_id: str = None, session_id: str = None) -> SharedSong:
        """Generate a realistic SharedSong event."""
        metadata = self.generate_action_metadata(user_id, session_id)
        song = self.generate_song_metadata()
        
        # Platform preference varies by device type
        if metadata.device_type == DeviceType.MOBILE:
            # Mobile users more likely to share on social platforms
            platform_weights = {
                SharingPlatform.WHATSAPP: 30,
                SharingPlatform.INSTAGRAM: 25,
                SharingPlatform.FACEBOOK: 15,
                SharingPlatform.TWITTER: 10,
                SharingPlatform.SMS: 10,
                SharingPlatform.EMAIL: 5,
                SharingPlatform.COPY_LINK: 5
            }
        else:  # Desktop or smart speaker
            platform_weights = {
                SharingPlatform.FACEBOOK: 25,
                SharingPlatform.TWITTER: 20,
                SharingPlatform.EMAIL: 20,
                SharingPlatform.COPY_LINK: 15,
                SharingPlatform.WHATSAPP: 10,
                SharingPlatform.INSTAGRAM: 5,
                SharingPlatform.SMS: 5
            }
        
        platforms = list(platform_weights.keys())
        weights = list(platform_weights.values())
        platform = random.choices(platforms, weights=weights)[0]
        
        return SharedSong(
            metadata=metadata,
            song=song,
            platform=platform
        )

    def generate_shared_playlist(self, user_id: str = None, session_id: str = None) -> SharedPlaylist:
        """Generate a realistic SharedPlaylist event."""
        metadata = self.generate_action_metadata(user_id, session_id)
        playlist_id = UUID(str(uuid4()))
        
        # Platform preference similar to shared songs but more likely to use copy link
        if metadata.device_type == DeviceType.MOBILE:
            platform_weights = {
                SharingPlatform.WHATSAPP: 25,
                SharingPlatform.INSTAGRAM: 20,
                SharingPlatform.FACEBOOK: 15,
                SharingPlatform.COPY_LINK: 15,
                SharingPlatform.TWITTER: 10,
                SharingPlatform.SMS: 10,
                SharingPlatform.EMAIL: 5
            }
        else:
            platform_weights = {
                SharingPlatform.COPY_LINK: 25,
                SharingPlatform.FACEBOOK: 20,
                SharingPlatform.EMAIL: 20,
                SharingPlatform.TWITTER: 15,
                SharingPlatform.WHATSAPP: 10,
                SharingPlatform.INSTAGRAM: 5,
                SharingPlatform.SMS: 5
            }
        
        platforms = list(platform_weights.keys())
        weights = list(platform_weights.values())
        platform = random.choices(platforms, weights=weights)[0]
        
        return SharedPlaylist(
            metadata=metadata,
            playlist_id=playlist_id,
            platform=platform
        )

    def generate_engagement_session(self, user_id: str = None, num_events: int = None) -> List[dict]:
        """Generate a realistic engagement session with multiple interactions."""
        if not user_id:
            user_id = self.fake.uuid4()
        
        session_id = str(uuid4())
        
        if not num_events:
            num_events = random.randint(3, 10)
        
        events = []
        event_types = [
            ("song_liked", 0.4),
            ("playlist_followed", 0.2),
            ("artist_followed", 0.15),
            ("shared_song", 0.15),
            ("shared_playlist", 0.1)
        ]
        
        for _ in range(num_events):
            # Choose event type based on weights
            event_type = random.choices(
                [e[0] for e in event_types],
                weights=[e[1] for e in event_types]
            )[0]
            
            if event_type == "song_liked":
                event = self.generate_song_liked(user_id, session_id)
            elif event_type == "playlist_followed":
                event = self.generate_playlist_followed(user_id, session_id)
            elif event_type == "artist_followed":
                event = self.generate_artist_followed(user_id, session_id)
            elif event_type == "shared_song":
                event = self.generate_shared_song(user_id, session_id)
            else:  # shared_playlist
                event = self.generate_shared_playlist(user_id, session_id)
            
            events.append({
                "event_type": event_type,
                "data": event.dict()
            })
        
        return events

    def generate_batch_events(self, num_events: int = 100) -> List[dict]:
        """Generate a batch of mixed engagement events."""
        events = []
        event_distribution = {
            "song_liked": 0.4,
            "playlist_followed": 0.2,
            "artist_followed": 0.15,
            "shared_song": 0.15,
            "shared_playlist": 0.1
        }
        
        for _ in range(num_events):
            event_type = random.choices(
                list(event_distribution.keys()),
                weights=list(event_distribution.values())
            )[0]
            
            if event_type == "song_liked":
                event = self.generate_song_liked()
            elif event_type == "playlist_followed":
                event = self.generate_playlist_followed()
            elif event_type == "artist_followed":
                event = self.generate_artist_followed()
            elif event_type == "shared_song":
                event = self.generate_shared_song()
            else:  # shared_playlist
                event = self.generate_shared_playlist()
            
            events.append({
                "event_type": event_type,
                "data": event.dict()
            })
        
        # Shuffle to mix the events
        random.shuffle(events)
        return events


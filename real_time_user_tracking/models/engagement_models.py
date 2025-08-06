from pydantic import BaseModel
from typing import Optional
from uuid import UUID
from enum import Enum
from real_time_user_tracking.models.metadata import ActionMetadata, SongMetadata


class SharingPlatform(str, Enum):
    WHATSAPP = "whatsapp"
    INSTAGRAM = "instagram"
    FACEBOOK = "facebook"
    TWITTER = "twitter"
    EMAIL = "email"
    SMS = "sms"
    COPY_LINK = "copy_link"


class SongLiked(BaseModel):
    metadata: ActionMetadata
    song: SongMetadata


class PlaylistFollowed(BaseModel):
    metadata: ActionMetadata
    playlist_id: UUID


class ArtistFollowed(BaseModel):
    metadata: ActionMetadata
    artist_id: UUID


class SharedSong(BaseModel):
    metadata: ActionMetadata
    song: SongMetadata
    platform: SharingPlatform


class SharedPlaylist(BaseModel):
    metadata: ActionMetadata
    playlist_id: UUID
    platform: SharingPlatform
from pydantic import BaseModel
from typing import Optional
from uuid import UUID
from real_time_user_tracking.models.metadata import ActionMetadata


class PlaylistCreated(BaseModel):
    metadata: ActionMetadata
    playlist_id: str # UUID
    playlist_name: str
    initial_song_count: int


class PlaylistSongAdded(BaseModel):
    metadata: ActionMetadata
    playlist_id: str # UUID
    song_id: str # UUID
    position: int


class PlaylistSongRemoved(BaseModel):
    metadata: ActionMetadata
    playlist_id: str # UUID
    song_id: str # UUID


class PlaylistShuffled(BaseModel):
    metadata: ActionMetadata
    playlist_id: str # UUID


class PlaylistRepeated(BaseModel):
    metadata: ActionMetadata
    playlist_id: str # UUID
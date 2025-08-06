from pydantic import BaseModel
from typing import Optional
from datetime import datetime
from uuid import UUID
from enum import Enum


class DeviceType(str, Enum):
    MOBILE = "mobile"
    DESKTOP = "desktop"
    SMART_SPEAKER = "smart_speaker"


class NetworkType(str, Enum):
    WIFI = "wifi"
    ETHERNET = "ethernet"
    CELLULAR_4G = "4g"
    CELLULAR_5G = "5g"
    BLUETOOTH = "bluetooth"
    UNKNOWN = "unknown"


class ActionMetadata(BaseModel):
    event_id: str
    user_id: str
    timestamp: str
    session_id: str
    device_type: DeviceType
    app_version: str
    os_version: str
    location: Optional[str] = None
    network_type: NetworkType
    created_at: str
    updated_at: Optional[str] = None
    version: str = "1.0"


class SongMetadata(BaseModel):
    song_id: str
    title: str
    artist: str
    album: str
    duration_ms: int
    genre: str

from pydantic import BaseModel
from real_time_user_tracking.models.metadata import ActionMetadata
from datetime import datetime


class SearchPerformed(BaseModel):
    metadata: ActionMetadata
    query_text: str
    result_count: int
    latency_ms: float


class SearchResultClicked(BaseModel):
    metadata: ActionMetadata
    query_text: str
    clicked_item_type: str
    item_id: str
    position_in_results: int
    timestamp: str
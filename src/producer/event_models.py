"""
Pydantic models for clickstream events.
Used for validation, serialization, and type safety.
"""

from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field


class EventType(str, Enum):
    PAGE_VIEW = "page_view"
    ADD_TO_CART = "add_to_cart"
    REMOVE_FROM_CART = "remove_from_cart"
    PURCHASE = "purchase"
    SEARCH = "search"


class ClickstreamEvent(BaseModel):
    """A single clickstream event from the e-commerce platform."""

    event_id: str = Field(..., description="UUID for this event")
    user_id: str = Field(..., description="User who triggered the event")
    session_id: str = Field(..., description="Browser session identifier")
    event_type: str = Field(..., description="Type of user action")
    page_url: str = Field(..., description="URL of the page")
    product_id: Optional[str] = Field(None, description="Product ID if applicable")
    timestamp: int = Field(..., description="Unix timestamp in milliseconds")
    user_agent: str = Field(..., description="Browser user agent string")
    ip_address: str = Field(..., description="Client IP address")
    metadata: dict[str, str] = Field(default_factory=dict)

    def to_dict(self) -> dict:
        """Convert to dict for Avro serialization."""
        return {
            "event_id": self.event_id,
            "user_id": self.user_id,
            "session_id": self.session_id,
            "event_type": self.event_type,
            "page_url": self.page_url,
            "product_id": self.product_id,
            "timestamp": self.timestamp,
            "user_agent": self.user_agent,
            "ip_address": self.ip_address,
            "metadata": self.metadata,
        }


class ProcessedEvent(BaseModel):
    """An enriched event after processing pipeline."""

    # Original fields
    event_id: str
    user_id: str
    session_id: str
    event_type: str
    page_url: str
    product_id: Optional[str] = None
    timestamp: int
    user_agent: str
    ip_address: str
    metadata: dict[str, str] = Field(default_factory=dict)

    # Enriched fields
    device_type: str = ""
    browser: str = ""
    country_code: str = ""
    is_mobile: bool = False

    # Anomaly flags
    is_bot: bool = False
    is_fraud_suspect: bool = False
    is_impossible_sequence: bool = False
    anomaly_reasons: list[str] = Field(default_factory=list)

    # Processing metadata
    processed_at: Optional[int] = None
    processing_latency_ms: Optional[int] = None

"""
Event Enricher — adds device, browser, and geo metadata to events.
"""

import re
from src.producer.event_models import ProcessedEvent


class Enricher:
    """Enrich clickstream events with derived metadata."""

    # Simple user-agent classification patterns
    MOBILE_PATTERNS = re.compile(r"(iPhone|Android|Mobile|iPad)", re.IGNORECASE)
    BROWSER_PATTERNS = [
        (re.compile(r"Chrome/[\d.]+"), "Chrome"),
        (re.compile(r"Safari/[\d.]+"), "Safari"),
        (re.compile(r"Firefox/[\d.]+"), "Firefox"),
        (re.compile(r"Edge/[\d.]+"), "Edge"),
    ]

    # Simple IP-to-country mapping (demo purposes)
    IP_COUNTRY_MAP = {
        "1": "US", "2": "US", "3": "US",
        "5": "GB", "31": "NL", "33": "FR",
        "49": "DE", "60": "MY", "61": "AU",
        "65": "SG", "81": "JP", "91": "IN",
    }

    def enrich(self, event: ProcessedEvent) -> ProcessedEvent:
        """Add device, browser, and country metadata."""
        event = self._classify_device(event)
        event = self._extract_browser(event)
        event = self._lookup_country(event)
        return event

    def _classify_device(self, event: ProcessedEvent) -> ProcessedEvent:
        ua = event.user_agent
        if self.MOBILE_PATTERNS.search(ua):
            event.is_mobile = True
            if "iPad" in ua or "Tablet" in ua:
                event.device_type = "tablet"
            else:
                event.device_type = "mobile"
        else:
            event.device_type = "desktop"
            event.is_mobile = False
        return event

    def _extract_browser(self, event: ProcessedEvent) -> ProcessedEvent:
        for pattern, name in self.BROWSER_PATTERNS:
            if pattern.search(event.user_agent):
                event.browser = name
                return event
        event.browser = "other"
        return event

    def _lookup_country(self, event: ProcessedEvent) -> ProcessedEvent:
        first_octet = event.ip_address.split(".")[0]
        event.country_code = self.IP_COUNTRY_MAP.get(first_octet, "XX")
        return event

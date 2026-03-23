"""
Real-time anomaly detection for clickstream events.

Detects:
    - Bot traffic (excessive event rate)
    - Click fraud (rapid purchases)
    - Impossible sequences (purchase without browsing)
    - Session hijacking (IP change mid-session)

Uses sliding time windows stored in memory for low-latency detection.
"""

import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Optional

from src.producer.event_models import ProcessedEvent


@dataclass
class UserWindow:
    """Sliding window of events for a single user."""
    events: list[dict] = field(default_factory=list)
    last_ip: Optional[str] = None
    last_event_type: Optional[str] = None

    def add_event(self, event_type: str, timestamp: int, ip: str):
        self.events.append({"type": event_type, "ts": timestamp, "ip": ip})
        # Keep only last 5 minutes of events
        cutoff = timestamp - (5 * 60 * 1000)
        self.events = [e for e in self.events if e["ts"] >= cutoff]
        self.last_ip = ip
        self.last_event_type = event_type


class AnomalyDetector:
    """
    Stateful anomaly detector using sliding time windows.

    Each user maintains a window of recent events for pattern analysis.
    All detection runs in O(n) time where n = events in window.

    Args:
        bot_threshold: Max events per minute before flagging as bot.
        fraud_purchase_threshold: Max purchases in 5 min before flagging fraud.
    """

    def __init__(
        self,
        bot_threshold: int = 50,
        fraud_purchase_threshold: int = 10,
    ):
        self.bot_threshold = bot_threshold
        self.fraud_purchase_threshold = fraud_purchase_threshold
        self._windows: dict[str, UserWindow] = defaultdict(UserWindow)

    def detect(self, event: ProcessedEvent) -> ProcessedEvent:
        """
        Run all anomaly detection rules against an event.

        Mutates the event in place, adding anomaly flags and reasons.

        Args:
            event: The processed event to analyze.

        Returns:
            The same event with anomaly flags updated.
        """
        window = self._windows[event.user_id]
        window.add_event(event.event_type, event.timestamp, event.ip_address)

        # Rule 1: Bot detection — too many events per minute
        event = self._detect_bot(event, window)

        # Rule 2: Click fraud — rapid purchases
        event = self._detect_fraud(event, window)

        # Rule 3: Impossible sequence — purchase without page_view
        event = self._detect_impossible_sequence(event, window)

        # Rule 4: Session hijack — IP change mid-session
        event = self._detect_session_hijack(event, window)

        return event

    def _detect_bot(self, event: ProcessedEvent, window: UserWindow) -> ProcessedEvent:
        """Flag users exceeding the event rate threshold."""
        one_minute_ago = event.timestamp - 60_000
        recent_count = sum(1 for e in window.events if e["ts"] >= one_minute_ago)

        if recent_count > self.bot_threshold:
            event.is_bot = True
            event.anomaly_reasons.append(
                f"bot_traffic: {recent_count} events in last 60s (threshold: {self.bot_threshold})"
            )
        return event

    def _detect_fraud(self, event: ProcessedEvent, window: UserWindow) -> ProcessedEvent:
        """Flag users with too many purchases in a short window."""
        if event.event_type != "purchase":
            return event

        five_min_ago = event.timestamp - (5 * 60_000)
        purchase_count = sum(
            1 for e in window.events
            if e["ts"] >= five_min_ago and e["type"] == "purchase"
        )

        if purchase_count > self.fraud_purchase_threshold:
            event.is_fraud_suspect = True
            event.anomaly_reasons.append(
                f"click_fraud: {purchase_count} purchases in 5 min "
                f"(threshold: {self.fraud_purchase_threshold})"
            )
        return event

    def _detect_impossible_sequence(
        self, event: ProcessedEvent, window: UserWindow,
    ) -> ProcessedEvent:
        """Flag purchases that weren't preceded by any page views."""
        if event.event_type != "purchase":
            return event

        has_page_view = any(e["type"] == "page_view" for e in window.events)
        if not has_page_view:
            event.is_impossible_sequence = True
            event.anomaly_reasons.append(
                "impossible_sequence: purchase without prior page_view in session"
            )
        return event

    def _detect_session_hijack(
        self, event: ProcessedEvent, window: UserWindow,
    ) -> ProcessedEvent:
        """Flag IP address changes within the same session."""
        ips_in_window = set(e["ip"] for e in window.events)
        if len(ips_in_window) > 1:
            event.anomaly_reasons.append(
                f"session_ip_change: {len(ips_in_window)} distinct IPs in session"
            )
        return event

    def get_stats(self) -> dict:
        """Return current detector statistics."""
        return {
            "tracked_users": len(self._windows),
            "total_events_in_memory": sum(
                len(w.events) for w in self._windows.values()
            ),
        }

"""
Tests for the anomaly detection processor.
Each test targets a specific detection rule with hand-crafted edge cases.
"""

import time
import pytest

from src.processors.anomaly_detector import AnomalyDetector
from src.producer.event_models import ProcessedEvent


def _make_event(
    user_id: str = "user-00001",
    event_type: str = "page_view",
    timestamp: int = None,
    ip_address: str = "1.2.3.4",
    **kwargs,
) -> ProcessedEvent:
    """Helper to create a test event with sensible defaults."""
    if timestamp is None:
        timestamp = int(time.time() * 1000)
    return ProcessedEvent(
        event_id=f"evt-{id(object()):x}",
        user_id=user_id,
        session_id="session-001",
        event_type=event_type,
        page_url="/test",
        timestamp=timestamp,
        user_agent="TestAgent/1.0",
        ip_address=ip_address,
        **kwargs,
    )


class TestBotDetection:
    """Tests for Rule 1: Bot traffic detection."""

    def test_normal_user_not_flagged(self):
        """A user with 10 events in a minute should not be flagged."""
        detector = AnomalyDetector(bot_threshold=50)
        now = int(time.time() * 1000)

        for i in range(10):
            event = _make_event(timestamp=now + i * 1000)
            result = detector.detect(event)

        assert result.is_bot is False
        assert not any("bot" in r for r in result.anomaly_reasons)

    def test_bot_is_flagged(self):
        """A user exceeding 50 events/minute should be flagged as bot."""
        detector = AnomalyDetector(bot_threshold=50)
        now = int(time.time() * 1000)

        for i in range(55):
            event = _make_event(timestamp=now + i * 100)  # 100ms apart
            result = detector.detect(event)

        assert result.is_bot is True
        assert any("bot_traffic" in r for r in result.anomaly_reasons)

    def test_events_outside_window_not_counted(self):
        """Events older than 1 minute should not trigger bot detection."""
        detector = AnomalyDetector(bot_threshold=50)
        now = int(time.time() * 1000)

        # 40 events 2 minutes ago
        for i in range(40):
            old = _make_event(timestamp=now - 120_000 + i * 100)
            detector.detect(old)

        # 10 events now
        for i in range(10):
            event = _make_event(timestamp=now + i * 1000)
            result = detector.detect(event)

        assert result.is_bot is False


class TestFraudDetection:
    """Tests for Rule 2: Click fraud detection."""

    def test_single_purchase_not_flagged(self):
        """A single purchase should not trigger fraud detection."""
        detector = AnomalyDetector(fraud_purchase_threshold=10)
        now = int(time.time() * 1000)

        # Browse first
        detector.detect(_make_event(event_type="page_view", timestamp=now))
        result = detector.detect(_make_event(event_type="purchase", timestamp=now + 5000))

        assert result.is_fraud_suspect is False

    def test_rapid_purchases_flagged(self):
        """More than 10 purchases in 5 minutes should be flagged."""
        detector = AnomalyDetector(fraud_purchase_threshold=10)
        now = int(time.time() * 1000)

        # Add page view to avoid impossible sequence flag
        detector.detect(_make_event(event_type="page_view", timestamp=now))

        for i in range(12):
            event = _make_event(event_type="purchase", timestamp=now + i * 10_000)
            result = detector.detect(event)

        assert result.is_fraud_suspect is True
        assert any("click_fraud" in r for r in result.anomaly_reasons)

    def test_non_purchase_events_dont_trigger(self):
        """Page views should never trigger fraud detection."""
        detector = AnomalyDetector(fraud_purchase_threshold=10)
        now = int(time.time() * 1000)

        for i in range(100):
            event = _make_event(event_type="page_view", timestamp=now + i * 100)
            result = detector.detect(event)

        assert result.is_fraud_suspect is False


class TestImpossibleSequence:
    """Tests for Rule 3: Impossible sequence detection."""

    def test_purchase_without_page_view(self):
        """A purchase with no prior page_view in window should be flagged."""
        detector = AnomalyDetector()
        now = int(time.time() * 1000)

        result = detector.detect(
            _make_event(event_type="purchase", timestamp=now)
        )

        assert result.is_impossible_sequence is True
        assert any("impossible_sequence" in r for r in result.anomaly_reasons)

    def test_purchase_after_page_view_is_fine(self):
        """A purchase preceded by a page_view should not be flagged."""
        detector = AnomalyDetector()
        now = int(time.time() * 1000)

        detector.detect(_make_event(event_type="page_view", timestamp=now))
        result = detector.detect(
            _make_event(event_type="purchase", timestamp=now + 5000)
        )

        assert result.is_impossible_sequence is False


class TestSessionHijack:
    """Tests for Rule 4: Session hijack detection."""

    def test_same_ip_no_flag(self):
        """Events from the same IP should not trigger hijack detection."""
        detector = AnomalyDetector()
        now = int(time.time() * 1000)

        for i in range(5):
            result = detector.detect(
                _make_event(ip_address="1.2.3.4", timestamp=now + i * 1000)
            )

        assert not any("session_ip_change" in r for r in result.anomaly_reasons)

    def test_ip_change_triggers_flag(self):
        """An IP change mid-session should be flagged."""
        detector = AnomalyDetector()
        now = int(time.time() * 1000)

        detector.detect(_make_event(ip_address="1.2.3.4", timestamp=now))
        result = detector.detect(
            _make_event(ip_address="5.6.7.8", timestamp=now + 1000)
        )

        assert any("session_ip_change" in r for r in result.anomaly_reasons)


class TestDetectorStats:
    """Test the stats reporting method."""

    def test_stats_after_processing(self):
        detector = AnomalyDetector()
        now = int(time.time() * 1000)

        for i in range(5):
            detector.detect(
                _make_event(user_id=f"user-{i:05d}", timestamp=now)
            )

        stats = detector.get_stats()
        assert stats["tracked_users"] == 5
        assert stats["total_events_in_memory"] == 5

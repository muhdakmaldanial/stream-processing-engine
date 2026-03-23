"""
Warehouse Sink — micro-batch writer to DuckDB.

Writes processed clickstream events in batches for efficient I/O.
Uses DuckDB for a zero-infrastructure analytical warehouse.
"""

from pathlib import Path

import duckdb

from src.producer.event_models import ProcessedEvent


class WarehouseSink:
    """
    Micro-batch writer that sinks processed events to DuckDB.

    Creates tables on first write. Uses INSERT for append-only semantics.

    Args:
        db_path: Path to the DuckDB database file.
    """

    def __init__(self, db_path: str = "data/warehouse.duckdb"):
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = duckdb.connect(db_path)
        self._ensure_tables()

    def _ensure_tables(self):
        """Create warehouse tables if they don't exist."""
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS events (
                event_id        VARCHAR PRIMARY KEY,
                user_id         VARCHAR NOT NULL,
                session_id      VARCHAR NOT NULL,
                event_type      VARCHAR NOT NULL,
                page_url        VARCHAR,
                product_id      VARCHAR,
                timestamp_ms    BIGINT NOT NULL,
                user_agent      VARCHAR,
                ip_address      VARCHAR,

                -- Enriched fields
                device_type     VARCHAR,
                browser         VARCHAR,
                country_code    VARCHAR,
                is_mobile       BOOLEAN,

                -- Anomaly flags
                is_bot          BOOLEAN DEFAULT FALSE,
                is_fraud        BOOLEAN DEFAULT FALSE,
                anomaly_reasons VARCHAR,

                -- Processing metadata
                processed_at    BIGINT,
                latency_ms      INTEGER
            )
        """)

        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS anomalies (
                event_id        VARCHAR NOT NULL,
                user_id         VARCHAR NOT NULL,
                event_type      VARCHAR NOT NULL,
                timestamp_ms    BIGINT NOT NULL,
                anomaly_reasons VARCHAR NOT NULL,
                is_bot          BOOLEAN,
                is_fraud        BOOLEAN,
                detected_at     BIGINT
            )
        """)

    def write_batch(self, events: list[ProcessedEvent]):
        """
        Write a batch of processed events to the warehouse.

        Events with anomaly flags are also written to the anomalies table.

        Args:
            events: List of processed events to write.
        """
        if not events:
            return

        # Main events table
        event_rows = [
            (
                e.event_id, e.user_id, e.session_id, e.event_type,
                e.page_url, e.product_id, e.timestamp, e.user_agent,
                e.ip_address, e.device_type, e.browser, e.country_code,
                e.is_mobile, e.is_bot, e.is_fraud_suspect,
                "; ".join(e.anomaly_reasons) if e.anomaly_reasons else None,
                e.processed_at, e.processing_latency_ms,
            )
            for e in events
        ]

        self.conn.executemany(
            """
            INSERT OR IGNORE INTO events VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            """,
            event_rows,
        )

        # Anomalies table (subset)
        anomaly_rows = [
            (
                e.event_id, e.user_id, e.event_type, e.timestamp,
                "; ".join(e.anomaly_reasons), e.is_bot, e.is_fraud_suspect,
                e.processed_at,
            )
            for e in events if e.anomaly_reasons
        ]

        if anomaly_rows:
            self.conn.executemany(
                """
                INSERT INTO anomalies VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                anomaly_rows,
            )

    def get_event_count(self) -> int:
        return self.conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]

    def get_anomaly_count(self) -> int:
        return self.conn.execute("SELECT COUNT(*) FROM anomalies").fetchone()[0]

    def close(self):
        self.conn.close()

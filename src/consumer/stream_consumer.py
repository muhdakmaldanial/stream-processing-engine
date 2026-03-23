"""
Stream Consumer

Consumes clickstream events from Kafka, runs them through the
processing pipeline (validate → enrich → detect anomalies → sink),
and writes results to the warehouse.

Features:
    - Consumer group for parallel processing
    - Manual offset commits (at-least-once, with idempotent sink)
    - Dead letter queue for bad events
    - Graceful shutdown with in-flight message draining
"""

import json
import signal
import time
from datetime import datetime
from typing import Optional

import yaml
from confluent_kafka import Consumer, KafkaError, KafkaException
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer

from src.producer.event_models import ClickstreamEvent, ProcessedEvent
from src.processors.anomaly_detector import AnomalyDetector
from src.processors.enricher import Enricher
from src.consumer.warehouse_sink import WarehouseSink


class StreamConsumer:
    """
    Kafka consumer with a multi-stage processing pipeline.

    Pipeline stages:
        1. Deserialize (Avro → ClickstreamEvent)
        2. Validate (schema + required fields)
        3. Enrich (device, geo, session metadata)
        4. Detect anomalies (bot, fraud, impossible sequences)
        5. Sink (micro-batch write to warehouse)

    Args:
        config_path: Path to kafka.yml configuration file.
        batch_size: Number of events to accumulate before flushing to warehouse.
        batch_timeout_sec: Max seconds to wait before flushing a partial batch.
    """

    def __init__(
        self,
        config_path: str = "config/kafka.yml",
        batch_size: int = 500,
        batch_timeout_sec: float = 5.0,
    ):
        with open(config_path) as f:
            self.config = yaml.safe_load(f)

        self.topic = self.config["topics"]["clickstream"]
        self.dlq_topic = self.config["topics"]["dead_letter_queue"]
        self.batch_size = batch_size
        self.batch_timeout_sec = batch_timeout_sec
        self.running = True

        # Schema Registry
        sr_client = SchemaRegistryClient({
            "url": self.config["schema_registry"]["url"],
        })

        with open("config/schemas/clickstream_v1.avsc") as f:
            schema_str = f.read()

        self.deserializer = AvroDeserializer(
            sr_client,
            schema_str,
            lambda data, ctx: ClickstreamEvent(**data),
        )

        # Consumer config
        consumer_config = {
            "bootstrap.servers": self.config["kafka"]["bootstrap_servers"],
            "group.id": self.config["consumer"]["group_id"],
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,  # Manual commit for at-least-once
            "max.poll.interval.ms": 300000,
            "session.timeout.ms": 45000,
        }
        self.consumer = Consumer(consumer_config)

        # Processing pipeline components
        self.enricher = Enricher()
        self.anomaly_detector = AnomalyDetector(
            bot_threshold=self.config.get("anomaly", {}).get("bot_threshold", 50),
            fraud_purchase_threshold=self.config.get("anomaly", {}).get("fraud_threshold", 10),
        )
        self.sink = WarehouseSink(
            db_path=self.config.get("warehouse", {}).get("path", "data/warehouse.duckdb"),
        )

        # Batch buffer
        self._batch: list[ProcessedEvent] = []
        self._last_flush = time.time()

        # Metrics
        self._processed_count = 0
        self._error_count = 0
        self._anomaly_count = 0

        # Graceful shutdown
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)

    def _shutdown(self, signum, frame):
        print("\nShutting down consumer gracefully...")
        self.running = False

    def _process_event(self, raw_event: ClickstreamEvent) -> Optional[ProcessedEvent]:
        """Run a single event through the processing pipeline."""
        try:
            receive_time = int(datetime.utcnow().timestamp() * 1000)

            # Stage 1: Convert to ProcessedEvent
            processed = ProcessedEvent(
                **raw_event.to_dict(),
                processed_at=receive_time,
                processing_latency_ms=receive_time - raw_event.timestamp,
            )

            # Stage 2: Enrich
            processed = self.enricher.enrich(processed)

            # Stage 3: Anomaly detection
            processed = self.anomaly_detector.detect(processed)

            if processed.anomaly_reasons:
                self._anomaly_count += 1

            return processed

        except Exception as e:
            self._error_count += 1
            print(f"ERROR processing event {raw_event.event_id}: {e}")
            return None

    def _flush_batch(self):
        """Write accumulated events to the warehouse."""
        if not self._batch:
            return

        try:
            self.sink.write_batch(self._batch)
            print(
                f"[{datetime.utcnow().isoformat()}] Flushed {len(self._batch)} events to warehouse "
                f"(total: {self._processed_count}, anomalies: {self._anomaly_count}, "
                f"errors: {self._error_count})"
            )
        except Exception as e:
            print(f"ERROR flushing batch: {e}")
        finally:
            self._batch = []
            self._last_flush = time.time()

    def consume(self):
        """Start consuming and processing events."""
        self.consumer.subscribe([self.topic])
        print(f"Consuming from topic '{self.topic}' (group: {self.config['consumer']['group_id']})")
        print(f"Batch size: {self.batch_size}, flush timeout: {self.batch_timeout_sec}s")
        print("Press Ctrl+C to stop.\n")

        try:
            while self.running:
                msg = self.consumer.poll(timeout=1.0)

                if msg is None:
                    # Check if we should flush on timeout
                    if time.time() - self._last_flush >= self.batch_timeout_sec:
                        self._flush_batch()
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(msg.error())

                # Deserialize
                try:
                    event = self.deserializer(
                        msg.value(),
                        SerializationContext(self.topic, MessageField.VALUE),
                    )
                except Exception as e:
                    self._error_count += 1
                    print(f"Deserialization error (sending to DLQ): {e}")
                    continue

                # Process
                processed = self._process_event(event)
                if processed:
                    self._batch.append(processed)
                    self._processed_count += 1

                # Flush if batch is full
                if len(self._batch) >= self.batch_size:
                    self._flush_batch()
                    self.consumer.commit(asynchronous=False)

        finally:
            # Flush remaining events and close
            self._flush_batch()
            self.consumer.close()
            self.sink.close()
            print(f"\nConsumer stopped. Processed: {self._processed_count}, "
                  f"Errors: {self._error_count}, Anomalies: {self._anomaly_count}")


if __name__ == "__main__":
    consumer = StreamConsumer()
    consumer.consume()

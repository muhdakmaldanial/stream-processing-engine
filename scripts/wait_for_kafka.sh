#!/bin/bash
# Wait for Kafka to be ready before running producers/consumers

echo "Waiting for Kafka to be ready..."

MAX_RETRIES=30
RETRY=0

while [ $RETRY -lt $MAX_RETRIES ]; do
  docker compose exec kafka kafka-broker-api-versions \
    --bootstrap-server localhost:9092 > /dev/null 2>&1

  if [ $? -eq 0 ]; then
    echo "Kafka is ready!"
    exit 0
  fi

  RETRY=$((RETRY + 1))
  echo "  Attempt $RETRY/$MAX_RETRIES — waiting 5s..."
  sleep 5
done

echo "ERROR: Kafka did not become ready after $MAX_RETRIES attempts."
exit 1

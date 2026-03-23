#!/bin/bash
# Create Kafka topics for the clickstream pipeline

BOOTSTRAP="localhost:9092"

echo "Creating Kafka topics..."

docker compose exec kafka kafka-topics \
  --bootstrap-server $BOOTSTRAP \
  --create --if-not-exists \
  --topic clickstream-events \
  --partitions 3 \
  --replication-factor 1

docker compose exec kafka kafka-topics \
  --bootstrap-server $BOOTSTRAP \
  --create --if-not-exists \
  --topic clickstream-dlq \
  --partitions 1 \
  --replication-factor 1

docker compose exec kafka kafka-topics \
  --bootstrap-server $BOOTSTRAP \
  --create --if-not-exists \
  --topic clickstream-metrics \
  --partitions 1 \
  --replication-factor 1

echo "Topics created:"
docker compose exec kafka kafka-topics \
  --bootstrap-server $BOOTSTRAP \
  --list

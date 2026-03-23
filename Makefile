.PHONY: up down topics schemas produce consume test lint lag clean

up:
	docker compose up -d
	@echo "Kafka UI: http://localhost:8080"

down:
	docker compose down

topics:
	./scripts/create_topics.sh

schemas:
	python scripts/register_schemas.py

produce:
	python -m src.producer.clickstream_producer

consume:
	python -m src.consumer.stream_consumer

test:
	python -m pytest tests/ -v

lint:
	ruff check src/ tests/

lag:
	docker compose exec kafka kafka-consumer-groups \
		--bootstrap-server localhost:9092 \
		--group clickstream-processor \
		--describe

clean:
	docker compose down -v
	rm -f data/warehouse.duckdb

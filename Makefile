.PHONY: up down ps logs clean topic

up:
	docker compose up -d

down:
	docker compose down

ps:
	docker compose ps

logs:
	docker compose logs -f

clean:
	docker compose down -v

topic:
	docker exec lakehouse-kafka kafka-topics --create \
		--topic ecommerce.clickstream \
		--bootstrap-server localhost:9092 \
		--partitions 3 --replication-factor 1 \
		--if-not-exists

#!/bin/bash
# Скрипт для создания Kafka топика в Docker

echo "Создание Kafka топика customer-churn-topic..."

docker-compose exec kafka kafka-topics --create \
  --topic customer-churn-topic \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists

echo "Топик создан. Список топиков:"
docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092


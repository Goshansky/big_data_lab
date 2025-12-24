#!/bin/bash

echo "🚀 Запуск Big Data Lab через Docker Compose..."

# Создание необходимых директорий
mkdir -p init-scripts

# Запуск всех сервисов
docker-compose up -d

echo "⏳ Ожидание готовности сервисов..."
sleep 30

# Проверка статуса
echo "📊 Статус сервисов:"
docker-compose ps

echo ""
echo "✅ Сервисы запущены!"
echo ""
echo "Доступные сервисы:"
echo "  - MariaDB: localhost:3307"
echo "  - Kafka: localhost:9092"
echo "  - Cassandra: localhost:9042"
echo "  - Hadoop NameNode: http://localhost:9870"
echo "  - Spark Master: http://localhost:8080"
echo ""
echo "Для выполнения скриптов:"
echo "  docker-compose exec python-app python scripts/1_load_to_mariadb.py"
echo ""


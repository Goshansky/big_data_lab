#!/bin/bash
# Скрипт для запуска Python скриптов в Docker контейнере

SCRIPT_NAME=$1

if [ -z "$SCRIPT_NAME" ]; then
    echo "Использование: ./scripts/docker-run.sh <script_name>"
    echo "Пример: ./scripts/docker-run.sh 1_load_to_mariadb.py"
    exit 1
fi

# Копирование docker конфигов поверх обычных
cp config/mariadb_config.docker.json config/mariadb_config.json
cp config/kafka_config.docker.json config/kafka_config.json
cp config/cassandra_config.docker.json config/cassandra_config.json

# Запуск скрипта в контейнере
docker-compose exec python-app python scripts/$SCRIPT_NAME


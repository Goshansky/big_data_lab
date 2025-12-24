# PowerShell скрипт для запуска Python скриптов в Docker контейнере

param(
    [Parameter(Mandatory=$true)]
    [string]$ScriptName
)

# Копирование docker конфигов поверх обычных
Copy-Item config/mariadb_config.docker.json config/mariadb_config.json -Force
Copy-Item config/kafka_config.docker.json config/kafka_config.json -Force
Copy-Item config/cassandra_config.docker.json config/cassandra_config.json -Force

# Запуск скрипта в контейнере
docker-compose exec python-app python scripts/$ScriptName


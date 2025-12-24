# PowerShell скрипт для запуска Docker Compose на Windows

Write-Host "🚀 Запуск Big Data Lab через Docker Compose..." -ForegroundColor Green

# Создание необходимых директорий
if (-not (Test-Path "init-scripts")) {
    New-Item -ItemType Directory -Path "init-scripts"
}

# Запуск всех сервисов
docker-compose up -d

Write-Host "⏳ Ожидание готовности сервисов..." -ForegroundColor Yellow
Start-Sleep -Seconds 30

# Проверка статуса
Write-Host "`n📊 Статус сервисов:" -ForegroundColor Cyan
docker-compose ps

Write-Host "`n✅ Сервисы запущены!" -ForegroundColor Green
Write-Host "`nДоступные сервисы:" -ForegroundColor Cyan
Write-Host "  - MariaDB: localhost:3307"
Write-Host "  - Kafka: localhost:9092"
Write-Host "  - Cassandra: localhost:9042"
Write-Host "  - Hadoop NameNode: http://localhost:9870"
Write-Host "  - Spark Master: http://localhost:8080"
Write-Host "  - Start scripts:" -ForegroundColor Yellow
Write-Host "  docker-compose exec python-app python scripts/1_load_to_mariadb.py"


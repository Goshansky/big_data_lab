# PowerShell скрипт для создания Kafka топика в Docker

Write-Host "Создание Kafka топика customer-churn-topic..." -ForegroundColor Green

docker-compose exec kafka kafka-topics --create `
  --topic customer-churn-topic `
  --bootstrap-server localhost:9092 `
  --partitions 1 `
  --replication-factor 1 `
  --if-not-exists

Write-Host "Топик создан. Список топиков:" -ForegroundColor Cyan
docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092


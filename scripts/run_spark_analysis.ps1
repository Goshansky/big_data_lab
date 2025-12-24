# PowerShell скрипт для запуска PySpark анализа через spark-worker

Write-Host "Запуск PySpark анализа через spark-worker..." -ForegroundColor Green

docker-compose exec spark-worker /spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 `
  /opt/spark/work-dir/scripts/4_pyspark_analysis.py


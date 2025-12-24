"""
PySpark скрипт для анализа данных из Kafka
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import json
from pathlib import Path

def load_kafka_config():
    """Загрузка конфигурации Kafka"""
    config_path = Path(__file__).parent.parent / 'config' / 'kafka_config.json'
    with open(config_path, 'r', encoding='utf-8') as f:
        return json.load(f)

def create_spark_session():
    """Создание Spark сессии"""
    import os
    
    # Установка JAVA_HOME если не установлен
    if not os.environ.get('JAVA_HOME'):
        # Попытка найти Java автоматически
        java_paths = [
            '/usr/lib/jvm/default-java',
            '/usr/lib/jvm/java-17-openjdk-amd64',
            '/usr/lib/jvm/java-11-openjdk-amd64',
            '/usr/lib/jvm/java-8-openjdk-amd64',
        ]
        for path in java_paths:
            if os.path.exists(path):
                os.environ['JAVA_HOME'] = path
                break
    
    spark = SparkSession.builder \
        .appName("CustomerChurnAnalysis") \
        .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.driver.host", "python-app") \
        .config("spark.driver.bindAddress", "0.0.0.0") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark

def read_from_kafka(spark, config):
    """Чтение данных из Kafka"""
    kafka_params = {
        "kafka.bootstrap.servers": config['bootstrap_servers'],
        "subscribe": config['topic'],
        "startingOffsets": config.get('starting_offsets', 'latest'),
        "failOnDataLoss": "false"
    }
    
    df = spark \
        .readStream \
        .format("kafka") \
        .options(**kafka_params) \
        .load()
    
    return df

def parse_kafka_message(df):
    """Парсинг сообщений из Kafka"""
    # Схема данных
    schema = StructType([
        StructField("CustomerID", IntegerType(), True),
        StructField("Age", IntegerType(), True),
        StructField("Gender", StringType(), True),
        StructField("Tenure", IntegerType(), True),
        StructField("UsageFrequency", IntegerType(), True),
        StructField("SupportCalls", IntegerType(), True),
        StructField("PaymentDelay", IntegerType(), True),
        StructField("SubscriptionType", StringType(), True),
        StructField("ContractLength", StringType(), True),
        StructField("TotalSpend", DoubleType(), True),
        StructField("LastInteraction", IntegerType(), True),
        StructField("Churn", IntegerType(), True)
    ])
    
    # Парсинг JSON из value колонки Kafka
    df_parsed = df.select(
        col("timestamp"),
        col("partition"),
        col("offset"),
        from_json(col("value").cast("string"), schema).alias("data")
    ).select(
        col("timestamp"),
        col("partition"),
        col("offset"),
        col("data.*")
    )
    
    return df_parsed

def analyze_churn(df):
    """Анализ данных о churn (streaming-совместимый)"""
    
    # 1. Общая статистика по churn
    churn_stats = df.groupBy("Churn").agg(
        count("*").alias("count"),
        round(avg("Age"), 2).alias("avg_age"),
        round(avg("Tenure"), 2).alias("avg_tenure"),
        round(avg("TotalSpend"), 2).alias("avg_spend"),
        round(avg("SupportCalls"), 2).alias("avg_support_calls"),
        round(avg("PaymentDelay"), 2).alias("avg_payment_delay"),
        round(avg("UsageFrequency"), 2).alias("avg_usage_frequency")
    )
    
    # 2. Статистика по подпискам
    subscription_stats = df.groupBy("SubscriptionType", "Churn").agg(
        count("*").alias("count"),
        round(avg("TotalSpend"), 2).alias("avg_spend")
    )
    
    # 3. Статистика по контрактам
    contract_stats = df.groupBy("ContractLength", "Churn").agg(
        count("*").alias("count"),
        round(avg("TotalSpend"), 2).alias("avg_spend")
    )
    
    # 4. Статистика по полу
    gender_stats = df.groupBy("Gender", "Churn").agg(
        count("*").alias("count"),
        round(avg("Age"), 2).alias("avg_age"),
        round(avg("TotalSpend"), 2).alias("avg_spend"),
        round(avg("PaymentDelay"), 2).alias("avg_payment_delay")
    )
    
    # 5. Проблемные сегменты (высокий churn) - без сортировки для streaming
    risk_segments = df.filter(col("Churn") == 1).groupBy(
        "SubscriptionType", "ContractLength"
    ).agg(
        count("*").alias("churn_count"),
        round(avg("PaymentDelay"), 2).alias("avg_payment_delay"),
        round(avg("SupportCalls"), 2).alias("avg_support_calls"),
        round(avg("TotalSpend"), 2).alias("avg_spend")
    )
    
    # 6. Анализ по возрастным группам
    age_groups = df.withColumn(
        "age_group",
        when(col("Age") < 30, "18-29")
        .when(col("Age") < 40, "30-39")
        .when(col("Age") < 50, "40-49")
        .when(col("Age") < 60, "50-59")
        .otherwise("60+")
    ).groupBy("age_group", "Churn").agg(
        count("*").alias("count"),
        round(avg("TotalSpend"), 2).alias("avg_spend"),
        round(avg("PaymentDelay"), 2).alias("avg_payment_delay")
    )
    
    # 7. Анализ по задержкам платежей (критический фактор)
    payment_delay_analysis = df.groupBy("Churn").agg(
        round(avg("PaymentDelay"), 2).alias("avg_payment_delay"),
        round(max("PaymentDelay"), 2).alias("max_payment_delay"),
        round(min("PaymentDelay"), 2).alias("min_payment_delay"),
        count("*").alias("count")
    )
    
    return {
        "churn_stats": churn_stats,
        "subscription_stats": subscription_stats,
        "contract_stats": contract_stats,
        "gender_stats": gender_stats,
        "risk_segments": risk_segments,
        "age_groups": age_groups,
        "payment_delay_analysis": payment_delay_analysis
    }

def write_to_console(df, query_name, output_mode="update"):
    """Запись результатов в консоль"""
    query = df.writeStream \
        .outputMode(output_mode) \
        .format("console") \
        .option("truncate", "false") \
        .trigger(processingTime='10 seconds') \
        .queryName(query_name) \
        .start()
    
    return query

def write_to_parquet(df, output_path):
    """Запись результатов в Parquet файлы"""
    query = df.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", output_path) \
        .option("checkpointLocation", f"{output_path}/checkpoint") \
        .trigger(processingTime='30 seconds') \
        .start()
    
    return query

def main():
    """Основная функция"""
    # Загрузка конфигурации
    config = load_kafka_config()
    
    # Создание Spark сессии
    spark = create_spark_session()
    
    # Чтение из Kafka
    print("Чтение данных из Kafka...")
    kafka_df = read_from_kafka(spark, config)
    
    # Парсинг сообщений
    df = parse_kafka_message(kafka_df)
    
    # Анализ данных
    analysis_results = analyze_churn(df)
    
    # Запуск streaming запросов
    queries = []
    
    # Вывод статистики по churn в консоль
    query1 = write_to_console(analysis_results["churn_stats"], "churn_stats")
    queries.append(query1)
    
    # Вывод статистики по подпискам
    query2 = write_to_console(analysis_results["subscription_stats"], "subscription_stats")
    queries.append(query2)
    
    # Вывод статистики по контрактам
    query3 = write_to_console(analysis_results["contract_stats"], "contract_stats")
    queries.append(query3)
    
    # Вывод статистики по полу
    query4 = write_to_console(analysis_results["gender_stats"], "gender_stats")
    queries.append(query4)
    
    # Вывод проблемных сегментов (Complete mode для агрегаций)
    query5 = write_to_console(analysis_results["risk_segments"], "risk_segments", output_mode="complete")
    queries.append(query5)
    
    # Вывод возрастных групп
    query6 = write_to_console(analysis_results["age_groups"], "age_groups")
    queries.append(query6)
    
    # Вывод анализа задержек платежей
    query7 = write_to_console(analysis_results["payment_delay_analysis"], "payment_delay_analysis")
    queries.append(query7)
    
    # Сохранение результатов в Parquet (опционально)
    if config.get('save_to_parquet', False):
        output_path = config.get('output_path', '/tmp/churn_analysis')
        query8 = write_to_parquet(df, output_path)
        queries.append(query8)
    
    print("\n" + "="*60)
    print("📊 АНАЛИТИЧЕСКИЕ ОТЧЕТЫ ПО CHURN")
    print("="*60)
    print("Доступные отчеты:")
    print("  1. Общая статистика по Churn")
    print("  2. Статистика по типам подписки")
    print("  3. Статистика по длительности контракта")
    print("  4. Статистика по полу")
    print("  5. Проблемные сегменты (высокий churn)")
    print("  6. Анализ по возрастным группам")
    print("  7. Анализ задержек платежей")
    print("="*60)
    print("\nStreaming запросы запущены. Ожидание данных...")
    print("Нажмите Ctrl+C для остановки\n")
    
    # Ожидание завершения всех запросов
    try:
        for query in queries:
            query.awaitTermination()
    except KeyboardInterrupt:
        print("\nОстановка streaming запросов...")
        for query in queries:
            query.stop()
    
    spark.stop()

if __name__ == "__main__":
    main()


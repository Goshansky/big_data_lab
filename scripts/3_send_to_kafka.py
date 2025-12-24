"""
Скрипт для прямой отправки данных из MariaDB в Kafka
"""
import mysql.connector
from mysql.connector import Error
import json
import pandas as pd
from pathlib import Path
from kafka import KafkaProducer
import time

def load_mariadb_config():
    """Загрузка конфигурации MariaDB"""
    config_path = Path(__file__).parent.parent / 'config' / 'mariadb_config.json'
    with open(config_path, 'r', encoding='utf-8') as f:
        return json.load(f)

def load_kafka_config():
    """Загрузка конфигурации Kafka"""
    config_path = Path(__file__).parent.parent / 'config' / 'kafka_config.json'
    with open(config_path, 'r', encoding='utf-8') as f:
        return json.load(f)

def export_from_mariadb(config, limit=None):
    """Экспорт данных из MariaDB"""
    try:
        connection = mysql.connector.connect(
            host=config['host'],
            port=config['port'],
            database=config['database'],
            user=config['user'],
            password=config['password']
        )
        
        if connection.is_connected():
            print("Подключено к MariaDB для экспорта")
            query = "SELECT * FROM customer_churn"
            if limit:
                query += f" LIMIT {limit}"
            df = pd.read_sql(query, connection)
            # Нормализация имен колонок
            df.columns = df.columns.str.replace(' ', '')
            print(f"Экспортировано {len(df)} записей из MariaDB")
            return df
    except Error as e:
        print(f"Ошибка при экспорте из MariaDB: {e}")
        raise
    finally:
        if connection.is_connected():
            connection.close()

def send_to_kafka(df, config):
    """Отправка данных в Kafka"""
    try:
        producer = KafkaProducer(
            bootstrap_servers=config['bootstrap_servers'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8') if k else None
        )
        
        topic = config['topic']
        total_rows = len(df)
        print(f"Начинаю отправку {total_rows} записей в Kafka топик: {topic}")
        
        for idx, row in df.iterrows():
            record = {
                'CustomerID': int(row['CustomerID']),
                'Age': int(row['Age']),
                'Gender': str(row['Gender']),
                'Tenure': int(row['Tenure']),
                'UsageFrequency': int(row['UsageFrequency']),
                'SupportCalls': int(row['SupportCalls']),
                'PaymentDelay': int(row['PaymentDelay']),
                'SubscriptionType': str(row['SubscriptionType']),
                'ContractLength': str(row['ContractLength']),
                'TotalSpend': float(row['TotalSpend']),
                'LastInteraction': int(row['LastInteraction']),
                'Churn': int(row['Churn'])
            }
            
            # Отправка с ключом CustomerID для партиционирования
            producer.send(topic, key=row['CustomerID'], value=record)
            
            if (idx + 1) % 1000 == 0:
                print(f"Отправлено {idx + 1}/{total_rows} записей")
        
        # Ожидание завершения отправки
        producer.flush()
        producer.close()
        
        print(f"✓ Успешно отправлено {total_rows} записей в Kafka")
        
    except Exception as e:
        print(f"Ошибка при отправке в Kafka: {e}")
        raise

def main():
    """Основная функция"""
    mariadb_config = load_mariadb_config()
    kafka_config = load_kafka_config()
    
    # Экспорт из MariaDB
    df = export_from_mariadb(mariadb_config)
    
    # Отправка в Kafka
    send_to_kafka(df, kafka_config)

if __name__ == "__main__":
    main()


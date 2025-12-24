"""
Скрипт для загрузки данных из CSV файла в MariaDB
"""
import pandas as pd
import mysql.connector
from mysql.connector import Error
import json
import os
from pathlib import Path

def load_config():
    """Загрузка конфигурации из JSON файла"""
    config_path = Path(__file__).parent.parent / 'config' / 'mariadb_config.json'
    with open(config_path, 'r', encoding='utf-8') as f:
        return json.load(f)

def create_table(cursor):
    """Создание таблицы в MariaDB"""
    create_table_query = """
    CREATE TABLE IF NOT EXISTS customer_churn (
        CustomerID INT PRIMARY KEY,
        Age INT,
        Gender VARCHAR(10),
        Tenure INT,
        UsageFrequency INT,
        SupportCalls INT,
        PaymentDelay INT,
        SubscriptionType VARCHAR(20),
        ContractLength VARCHAR(20),
        TotalSpend DECIMAL(10, 2),
        LastInteraction INT,
        Churn INT
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
    """
    cursor.execute(create_table_query)
    print("Таблица создана или уже существует")

def load_csv_to_mariadb(csv_path, config):
    """Загрузка данных из CSV в MariaDB"""
    try:
        # Подключение к MariaDB
        connection = mysql.connector.connect(
            host=config['host'],
            port=config['port'],
            database=config['database'],
            user=config['user'],
            password=config['password']
        )
        
        if connection.is_connected():
            print(f"Подключено к MariaDB: {config['database']}")
            cursor = connection.cursor()
            
            # Создание таблицы
            create_table(cursor)
            
            # Чтение CSV файла
            print(f"Чтение CSV файла: {csv_path}")
            df = pd.read_csv(csv_path)
            
            # Очистка таблицы перед загрузкой (опционально)
            if config.get('truncate_before_load', False):
                cursor.execute("TRUNCATE TABLE customer_churn")
                print("Таблица очищена")
            
            # Подготовка данных для вставки
            insert_query = """
            INSERT INTO customer_churn 
            (CustomerID, Age, Gender, Tenure, UsageFrequency, SupportCalls, 
             PaymentDelay, SubscriptionType, ContractLength, TotalSpend, 
             LastInteraction, Churn)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
            Age=VALUES(Age), Gender=VALUES(Gender), Tenure=VALUES(Tenure),
            UsageFrequency=VALUES(UsageFrequency), SupportCalls=VALUES(SupportCalls),
            PaymentDelay=VALUES(PaymentDelay), SubscriptionType=VALUES(SubscriptionType),
            ContractLength=VALUES(ContractLength), TotalSpend=VALUES(TotalSpend),
            LastInteraction=VALUES(LastInteraction), Churn=VALUES(Churn)
            """
            
            # Пакетная вставка данных
            batch_size = 1000
            total_rows = len(df)
            print(f"Начинаю загрузку {total_rows} записей...")
            
            for i in range(0, total_rows, batch_size):
                batch = df.iloc[i:i+batch_size]
                values = [
                    (
                        int(row['CustomerID']),
                        int(row['Age']),
                        str(row['Gender']),
                        int(row['Tenure']),
                        int(row['Usage Frequency']),
                        int(row['Support Calls']),
                        int(row['Payment Delay']),
                        str(row['Subscription Type']),
                        str(row['Contract Length']),
                        float(row['Total Spend']),
                        int(row['Last Interaction']),
                        int(row['Churn'])
                    )
                    for _, row in batch.iterrows()
                ]
                cursor.executemany(insert_query, values)
                connection.commit()
                print(f"Загружено {min(i+batch_size, total_rows)}/{total_rows} записей")
            
            print(f"✓ Успешно загружено {total_rows} записей в MariaDB")
            
            # Проверка количества записей
            cursor.execute("SELECT COUNT(*) FROM customer_churn")
            count = cursor.fetchone()[0]
            print(f"Всего записей в таблице: {count}")
            
    except Error as e:
        print(f"Ошибка при работе с MariaDB: {e}")
        raise
    finally:
        if connection.is_connected():
            cursor.close()
            connection.close()
            print("Соединение с MariaDB закрыто")

if __name__ == "__main__":
    # Путь к CSV файлу
    base_dir = Path(__file__).parent.parent
    csv_path = base_dir / 'data' / 'customer_churn_dataset-testing-master.csv'
    
    # Загрузка конфигурации
    config = load_config()
    
    # Загрузка данных
    load_csv_to_mariadb(csv_path, config)


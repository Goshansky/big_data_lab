"""
Скрипт для экспорта данных из MariaDB в HDFS и Cassandra
"""
import mysql.connector
from mysql.connector import Error
import json
import pandas as pd
from pathlib import Path
from cassandra.cluster import Cluster
from cassandra.auth import PlainTextAuthProvider
import subprocess
import os

def load_mariadb_config():
    """Загрузка конфигурации MariaDB"""
    config_path = Path(__file__).parent.parent / 'config' / 'mariadb_config.json'
    with open(config_path, 'r', encoding='utf-8') as f:
        return json.load(f)

def load_cassandra_config():
    """Загрузка конфигурации Cassandra"""
    config_path = Path(__file__).parent.parent / 'config' / 'cassandra_config.json'
    with open(config_path, 'r', encoding='utf-8') as f:
        return json.load(f)

def export_from_mariadb(config):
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
            df = pd.read_sql(query, connection)
            # Нормализация имен колонок (убираем пробелы, приводим к стандартному виду)
            df.columns = df.columns.str.replace(' ', '')
            print(f"Экспортировано {len(df)} записей из MariaDB")
            print(f"Колонки: {list(df.columns)}")
            return df
    except Error as e:
        print(f"Ошибка при экспорте из MariaDB: {e}")
        raise
    finally:
        if connection.is_connected():
            connection.close()

def save_to_hdfs(df, hdfs_path):
    """Сохранение данных в HDFS"""
    try:
        # Сохранение во временный CSV файл
        temp_file = Path(__file__).parent.parent / 'data' / 'temp_churn_data.csv'
        df.to_csv(temp_file, index=False)
        print(f"Данные сохранены во временный файл: {temp_file}")
        
        # Загрузка в HDFS через hadoop fs -put
        hdfs_full_path = f"{hdfs_path}/customer_churn_data.csv"
        cmd = f'hadoop fs -put -f "{temp_file}" {hdfs_full_path}'
        
        print(f"Загрузка в HDFS: {hdfs_full_path}")
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
        
        if result.returncode == 0:
            print(f"✓ Данные успешно загружены в HDFS: {hdfs_full_path}")
        else:
            print(f"Ошибка при загрузке в HDFS: {result.stderr}")
            print("Убедитесь, что Hadoop настроен и доступен")
        
        # Удаление временного файла
        if temp_file.exists():
            temp_file.unlink()
            
    except Exception as e:
        print(f"Ошибка при сохранении в HDFS: {e}")

def save_to_cassandra(df, config):
    """Сохранение данных в Cassandra"""
    try:
        # Подключение к Cassandra
        auth_provider = PlainTextAuthProvider(
            username=config.get('user', ''),
            password=config.get('password', '')
        )
        
        cluster = Cluster(
            config['hosts'],
            port=config.get('port', 9042),
            auth_provider=auth_provider if config.get('user') else None
        )
        session = cluster.connect()
        
        # Создание keyspace если не существует
        keyspace = config['keyspace']
        session.execute(f"""
            CREATE KEYSPACE IF NOT EXISTS {keyspace}
            WITH REPLICATION = {{'class': 'SimpleStrategy', 'replication_factor': 1}}
        """)
        session.set_keyspace(keyspace)
        print(f"Keyspace {keyspace} готов")
        
        # Создание таблицы
        create_table_query = """
        CREATE TABLE IF NOT EXISTS customer_churn (
            CustomerID INT PRIMARY KEY,
            Age INT,
            Gender TEXT,
            Tenure INT,
            UsageFrequency INT,
            SupportCalls INT,
            PaymentDelay INT,
            SubscriptionType TEXT,
            ContractLength TEXT,
            TotalSpend DECIMAL,
            LastInteraction INT,
            Churn INT
        )
        """
        session.execute(create_table_query)
        print("Таблица customer_churn создана в Cassandra")
        
        # Вставка данных
        insert_query = """
        INSERT INTO customer_churn 
        (CustomerID, Age, Gender, Tenure, UsageFrequency, SupportCalls,
         PaymentDelay, SubscriptionType, ContractLength, TotalSpend,
         LastInteraction, Churn)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        prepared = session.prepare(insert_query)
        
        batch_size = 100
        total_rows = len(df)
        print(f"Начинаю загрузку {total_rows} записей в Cassandra...")
        
        for i in range(0, total_rows, batch_size):
            batch = df.iloc[i:i+batch_size]
            batch_statements = []
            
            for _, row in batch.iterrows():
                batch_statements.append(prepared.bind((
                    int(row['CustomerID']),
                    int(row['Age']),
                    str(row['Gender']),
                    int(row['Tenure']),
                    int(row['UsageFrequency']),
                    int(row['SupportCalls']),
                    int(row['PaymentDelay']),
                    str(row['SubscriptionType']),
                    str(row['ContractLength']),
                    float(row['TotalSpend']),
                    int(row['LastInteraction']),
                    int(row['Churn'])
                )))
            
            # Выполнение батча
            for stmt in batch_statements:
                session.execute(stmt)
            
            print(f"Загружено {min(i+batch_size, total_rows)}/{total_rows} записей")
        
        print(f"✓ Успешно загружено {total_rows} записей в Cassandra")
        
        cluster.shutdown()
        
    except Exception as e:
        print(f"Ошибка при сохранении в Cassandra: {e}")
        raise

def main():
    """Основная функция"""
    # Экспорт из MariaDB
    mariadb_config = load_mariadb_config()
    df = export_from_mariadb(mariadb_config)
    
    # Сохранение в HDFS
    hdfs_path = "/user/bigdata/churn_data"
    save_to_hdfs(df, hdfs_path)
    
    # Сохранение в Cassandra (опционально)
    try:
        cassandra_config = load_cassandra_config()
        if cassandra_config.get('enabled', False):
            save_to_cassandra(df, cassandra_config)
    except FileNotFoundError:
        print("Конфигурация Cassandra не найдена, пропускаем загрузку в Cassandra")
    except Exception as e:
        print(f"Пропускаем загрузку в Cassandra: {e}")

if __name__ == "__main__":
    main()


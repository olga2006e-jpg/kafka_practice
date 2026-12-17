from clickhouse_driver import Client

client = Client(host='localhost', port=9000)

# База данных
client.execute('CREATE DATABASE IF NOT EXISTS it_monitoring')

# Основная таблица агрегатов ETL
client.execute('''
CREATE TABLE IF NOT EXISTS it_monitoring.metrics_agg (
    timestamp DateTime,
    source String,      -- 'server', 'iot', 'app_logs'
    host_id String,
    avg_cpu Float64,
    max_temp Float64,
    anomaly_count UInt32,
    message_count UInt32
) ENGINE = MergeTree()
ORDER BY (timestamp, source, host_id)
''')

print("✅ Схема ClickHouse обновлена для Части 5")
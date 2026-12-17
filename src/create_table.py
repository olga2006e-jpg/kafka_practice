import clickhouse_connect

print("🔌 Подключаюсь к ClickHouse...")
client = clickhouse_connect.get_client(
    host='localhost',
    port=8123,
    user='default',
    password='',
    database='default' # Сначала подключаемся к дефолтной базе
)

# 1. Создаем базу данных, если её нет
print("📂 Проверяю/создаю базу данных 'it_monitoring'...")
client.command('CREATE DATABASE IF NOT EXISTS it_monitoring')

# 2. Переключаемся на нашу базу
client.database = 'it_monitoring'

print("📝 Создаю таблицу iot_spark_agg...")
client.command('''
CREATE TABLE IF NOT EXISTS it_monitoring.iot_spark_agg (
    window_start DateTime,
    window_end DateTime,
    machine_id String,
    avg_temp Float64,
    max_temp Float64,
    avg_vib Float64,
    msg_count UInt32,
    is_anomaly UInt8
) ENGINE = MergeTree()
ORDER BY (machine_id, window_start)
''')

print("✅ Таблица создана!")
print("\n📋 Проверяю список таблиц:")
result = client.query("SHOW TABLES FROM it_monitoring")
for row in result.result_rows:
    print(f"   • {row[0]}")

print("\n🎯 Готово! Можешь закрывать этот скрипт.")
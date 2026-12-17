from confluent_kafka import Consumer, KafkaError
import json
import clickhouse_connect
from datetime import datetime

# Настройки Kafka (используем EXTERNAL listener для доступа с хоста Windows)
KAFKA_CONFIG = {
    'bootstrap.servers': 'localhost:9093',
    'group.id': 'part2-spark-ch-writer',
    'auto.offset.reset': 'latest'
}

# Подключение к ClickHouse через HTTP API
client = clickhouse_connect.get_client(
    host='localhost', port=8123, user='default', password='', database='it_monitoring'
)

def parse_iso_date(date_str):
    """Конвертирует строку ISO8601 от Spark в datetime объект для ClickHouse"""
    if not date_str:
        return None
    # Убираем Z и заменяем на +00:00 для корректного парсинга в Python 3.13
    clean_str = date_str.replace('Z', '+00:00')
    try:
        return datetime.fromisoformat(clean_str)
    except ValueError:
        # Фоллбэк для старых форматов
        return datetime.strptime(date_str, "%Y-%m-%dT%H:%M:%S.%fZ")

def main():
    consumer = Consumer(KAFKA_CONFIG)
    consumer.subscribe(['iot-aggregates'])
    
    print("🚀 [Часть 2] Запуск writer'а: iot-aggregates -> ClickHouse")
    print("💡 Убедись, что запущены: part2_iot_generator.py и Spark Streaming")
    
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None: 
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF: 
                    continue
                else: 
                    print(f"❌ Ошибка Kafka: {msg.error()}")
                    break
            
            raw_value = msg.value().decode('utf-8')
            
            try:
                data = json.loads(raw_value)
                
                # Безопасное извлечение полей
                def get_field(d, *keys):
                    for k in keys:
                        if k in d: return d[k]
                    return None

                window_start = get_field(data, 'window_start')
                window_end = get_field(data, 'window_end')
                machine_id = get_field(data, 'machine_id')
                avg_temp = get_field(data, 'avg_temp')
                max_temp = get_field(data, 'max_temp')
                avg_vib = get_field(data, 'avg_vib')
                msg_count = get_field(data, 'msg_count')
                is_anomaly = get_field(data, 'is_anomaly')

                # Явная конвертация типов для ClickHouse
                row = (
                    parse_iso_date(window_start),  # ← Исправление здесь
                    parse_iso_date(window_end),    # ← И здесь
                    str(machine_id),
                    float(avg_temp) if avg_temp is not None else 0.0, 
                    float(max_temp) if max_temp is not None else 0.0,
                    float(avg_vib) if avg_vib is not None else 0.0, 
                    int(msg_count) if msg_count is not None else 0, 
                    bool(is_anomaly) if is_anomaly is not None else False
                )
                
                # Вставка в ClickHouse
                client.insert('iot_spark_agg', [row], column_names=[
                    'window_start', 'window_end', 'machine_id', 
                    'avg_temp', 'max_temp', 'avg_vib', 'msg_count', 'is_anomaly'
                ])
                print(f"✅ Записана агрегация: {machine_id} | Аномалия: {is_anomaly}")
                
            except Exception as e:
                print(f"⚠️ Ошибка обработки сообщения: {e}")
                # Не печатаем сырые данные постоянно, чтобы не забивать консоль
                
    except KeyboardInterrupt: 
        pass
    finally:
        consumer.close()
        client.close()
        print("⏹️ Writer остановлен.")

if __name__ == '__main__':
    main()
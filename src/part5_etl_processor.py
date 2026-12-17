from confluent_kafka import Consumer, Producer, KafkaError
import clickhouse_connect
import json
import time
from collections import defaultdict

# --- КОНФИГУРАЦИЯ ---
KAFKA_CONF = {'bootstrap.servers': 'localhost:9093'}
CLICKHOUSE_HOST = 'localhost'
CLICKHOUSE_PORT = 8123
AGG_INTERVAL_SEC = 10
MAX_RETRIES = 3
DLQ_TOPIC = 'etl-dlq'

# --- ИНИЦИАЛИЗАЦИЯ KAFKA ---
consumer = Consumer({
    **KAFKA_CONF, 
    'group.id': 'etl-pipeline-group', 
    'auto.offset.reset': 'latest'
})
consumer.subscribe(['server-metrics', 'iot-sensors', 'app-logs'])

dlq_producer = Producer(KAFKA_CONF)

# --- ПОДКЛЮЧЕНИЕ К CLICKHOUSE ---
ch_client = clickhouse_connect.get_client(
    host=CLICKHOUSE_HOST, 
    port=CLICKHOUSE_PORT
)

# Буферы для агрегации
server_buffer = defaultdict(list)
iot_buffer = defaultdict(list)
log_counts = defaultdict(int)

# Счетчики производительности
msg_count = 0
start_time = time.time()

def send_to_dlq(error_msg, original_data):
    """Отправка битых сообщений в Dead Letter Queue"""
    dlq_msg = json.dumps({
        'error': str(error_msg),
        'original_data': original_data,
        'failed_at': int(time.time())
    })
    dlq_producer.produce(DLQ_TOPIC, value=dlq_msg)
    dlq_producer.poll(0)
    print(f"❌ Сообщение отправлено в DLQ: {error_msg}")

def write_with_retry(rows, retries=0):
    """Запись в ClickHouse с экспоненциальной задержкой"""
    try:
        if rows:
            ch_client.insert(
                'it_monitoring.metrics_agg', 
                rows, 
                column_names=['timestamp', 'source', 'host_id', 'avg_cpu', 'max_temp', 'anomaly_count', 'message_count']
            )
            print(f"[{time.strftime('%H:%M:%S')}] 💾 Сохранено {len(rows)} записей в ClickHouse")
    except Exception as e:
        if retries < MAX_RETRIES:
            wait_time = 2 ** retries
            print(f"⚠️ Ошибка записи в CH. Повторная попытка через {wait_time}с...")
            time.sleep(wait_time)
            write_with_retry(rows, retries + 1)
        else:
            send_to_dlq(e, rows)

def flush_buffers():
    """Агрегация и запись данных"""
    now = int(time.time())
    rows = []
    
    # Серверные метрики
    for host_id, metrics in server_buffer.items():
        avg_cpu = sum(m['cpu_usage'] for m in metrics) / len(metrics)
        rows.append((now, 'server', host_id, avg_cpu, 0.0, 0, len(metrics)))
    
    # IoT метрики
    for machine_id, sensors in iot_buffer.items():
        max_temp = max(s['temperature'] for s in sensors)
        anomalies = sum(1 for s in sensors if s['temperature'] > 80 or s['vibration'] > 1.0)
        rows.append((now, 'iot', machine_id, 0.0, max_temp, anomalies, len(sensors)))
    
    # Логи приложений (агрегируем счетчик по сервисам)
    # *Примечание: В реальном проекте логи лучше писать в отдельную таблицу, 
    # но для демонстрации ETL добавляем их как спец. тип источника*
    for service, count in log_counts.items():
        rows.append((now, 'app_logs', service, 0.0, 0.0, 0, count))

    if rows:
        write_with_retry(rows)
    
    # Очистка буферов
    server_buffer.clear()
    iot_buffer.clear()
    log_counts.clear()

last_flush_time = time.time()

print("🔄 Запуск комплексного ETL-пайплайна...")
print("Источники: server-metrics, iot-sensors, app-logs")
print("Цель: it_monitoring.metrics_agg (ClickHouse)")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None: continue
        
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF: continue
            print(f"❌ Ошибка Kafka: {msg.error()}"); break
            
        data = json.loads(msg.value().decode('utf-8'))
        topic = msg.topic()
        
        # Распределение по буферам
        if topic == 'server-metrics':
            server_buffer[data['host_id']].append(data)
        elif topic == 'iot-sensors':
            iot_buffer[data['machine_id']].append(data)
        elif topic == 'app-logs':
            key = f"{data['service']}_{data['level']}"
            log_counts[key] += 1
        
        # Замер производительности (MPS)
        msg_count += 1
        elapsed = time.time() - start_time
        if elapsed >= 10:
            mps = msg_count / elapsed
            print(f"⚡ Throughput: {mps:.0f} msg/sec | Total processed: {msg_count}")
            msg_count = 0
            start_time = time.time()
            
        # Периодическая запись
        if time.time() - last_flush_time >= AGG_INTERVAL_SEC:
            flush_buffers()
            last_flush_time = time.time()

except KeyboardInterrupt:
    print("\n⏹️ ETL-пайплайн остановлен.")
    flush_buffers()
finally:
    consumer.close()
    ch_client.close()
    dlq_producer.flush()
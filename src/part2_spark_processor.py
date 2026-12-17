from confluent_kafka import Consumer, KafkaError
import json
import time
from collections import defaultdict

# Конфигурация Consumer
conf = {
    'bootstrap.servers': 'localhost:9093',  # Внешний порт для хоста
    'group.id': 'iot-stream-processor',
    'auto.offset.reset': 'latest'
}

consumer = Consumer(conf)
consumer.subscribe(['iot-sensors'])

print("🔍 Запуск потокового процессора IoT (Python Stream Engine)...")
print("Ожидание данных из топика 'iot-sensors'...")

# Буфер для оконной агрегации (эмуляция Tumbling Window)
window_buffer = defaultdict(list)
WINDOW_SIZE_SEC = 10  # Окно в 10 секунд

def process_window(machine_id, readings):
    """Анализ окна данных и поиск аномалий"""
    if not readings:
        return
    
    avg_temp = sum(r['temperature'] for r in readings) / len(readings)
    max_vib = max(r['vibration'] for r in readings)
    
    is_anomaly = False
    reasons = []
    
    # Пороги аномалий согласно заданию (Вариант 2: Промышленный IoT)
    if avg_temp > 80:
        is_anomaly = True
        reasons.append(f"Средняя темп. {avg_temp:.1f}°C > 80°C")
    if max_vib > 1.0:
        is_anomaly = True
        reasons.append(f"Пиковая вибрация {max_vib:.3f} мм/с > 1.0")
        
    status = "⚠️ АНОМАЛИЯ" if is_anomaly else "✅ НОРМА"
    print(f"[{time.strftime('%H:%M:%S')}] {status} | Станок: {machine_id} | "
          f"Записей: {len(readings)} | Ср.T={avg_temp:.1f}°C | Макс.V={max_vib:.3f}")
    if reasons:
        print(f"         Причины: {'; '.join(reasons)}")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(f"❌ Ошибка: {msg.error()}")
                break
        
        data = json.loads(msg.value().decode('utf-8'))
        machine_id = data['machine_id']
        
        # Добавляем в буфер окна
        window_buffer[machine_id].append(data)
        
        # Проверяем, не пора ли обработать окно
        current_time = time.time()
        to_process = []
        for mid, readings in list(window_buffer.items()):
            if readings and (current_time - readings[0]['timestamp'] >= WINDOW_SIZE_SEC):
                to_process.append((mid, readings))
                del window_buffer[mid]
                
        for mid, readings in to_process:
            process_window(mid, readings)

except KeyboardInterrupt:
    print("\n⏹️  Процессор остановлен.")
finally:
    consumer.close()
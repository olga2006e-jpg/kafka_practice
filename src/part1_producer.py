from confluent_kafka import Producer
import json
import time
import random
import socket

# Конфигурация подключения
conf = {'bootstrap.servers': 'localhost:9093'}
producer = Producer(conf)
topic = 'server-metrics'

def delivery_report(err, msg):
    if err is not None:
        print(f'❌ Ошибка доставки сообщения: {err}')
    else:
        print(f'✅ Сообщение доставлено в топик {msg.topic()} [партиция {msg.partition()}]')

print(f"🚀 Запуск Producer для топика '{topic}'...")
try:
    while True:
        metric = {
            'host_id': socket.gethostname(),
            'timestamp': int(time.time()),
            'cpu_usage': round(random.uniform(5, 98), 2),
            'ram_usage': round(random.uniform(20, 85), 2),
            'disk_io_mbps': round(random.uniform(10, 500), 2)
        }
        
        # Отправка сообщения с ключом host_id для гарантии порядка по хостам
        producer.produce(topic, key=metric['host_id'], value=json.dumps(metric), callback=delivery_report)
        producer.poll(0)  # Обработка колбэков доставки
        time.sleep(1)     # Интервал отправки 1 секунда
        
except KeyboardInterrupt:
    print("\n⏹️  Producer остановлен пользователем.")
finally:
    producer.flush()
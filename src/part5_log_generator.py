from confluent_kafka import Producer
import json
import time
import random

conf = {'bootstrap.servers': 'localhost:9093'}
producer = Producer(conf)
topic = 'app-logs'

levels = ['INFO', 'WARN', 'ERROR', 'DEBUG']
services = ['auth-service', 'payment-gateway', 'user-profile', 'notification-api']
hosts = [f'server-{i}' for i in range(1, 6)]

print(f"📝 Запуск генератора логов для топика '{topic}'...")

try:
    while True:
        log = {
            'timestamp': int(time.time()),
            'service': random.choice(services),
            'level': random.choices(levels, weights=[60, 20, 5, 15])[0],
            'message': f"Request processed in {random.randint(10, 500)}ms",
            'host': random.choice(hosts)
        }
        
        producer.produce(topic, value=json.dumps(log))
        producer.poll(0)
        time.sleep(0.1)  # ~10 msg/sec
        
except KeyboardInterrupt:
    print("\n⏹️ Генератор логов остановлен.")
finally:
    producer.flush()
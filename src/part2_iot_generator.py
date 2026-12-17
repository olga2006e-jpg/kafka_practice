from confluent_kafka import Producer
import json
import time
import random

conf = {'bootstrap.servers': 'localhost:9093'} # Используем внешний порт
producer = Producer(conf)
topic = 'iot-sensors'

machines = ['machine-A', 'machine-B', 'machine-C', 'machine-D']

print(f"🏭 Запуск генератора IoT для топика '{topic}'...")
try:
    while True:
        machine = random.choice(machines)
        # Нормальные значения: temp ~70, vibration ~0.5
        # Иногда генерируем аномалию
        is_anomaly = random.random() < 0.1 
        temp = round(random.gauss(85 if is_anomaly else 70, 5), 2)
        vibration = round(random.gauss(1.5 if is_anomaly else 0.5, 0.1), 3)
        
        sensor_data = {
            'machine_id': machine,
            'temperature': temp,
            'vibration': vibration,
            'timestamp': int(time.time())
        }
        
        producer.produce(topic, key=machine, value=json.dumps(sensor_data))
        producer.poll(0)
        time.sleep(0.5) # Более частая отправка для стриминга
        
except KeyboardInterrupt:
    print("\n⏹️  Генератор остановлен.")
finally:
    producer.flush()
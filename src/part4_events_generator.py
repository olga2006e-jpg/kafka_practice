from confluent_kafka import Producer
import json
import time
import random

conf = {'bootstrap.servers': 'localhost:9093'}
producer = Producer(conf)
topic = 'user-events'

users = [f'user_{i}' for i in range(1, 11)]
products = ['laptop_pro', 'phone_x', 'headphones_bt', 'watch_smart', 
            'tablet_air', 'camera_dslr', 'speaker_wifi']
events = ['view', 'add_to_cart', 'purchase']

print(f"🛒 Запуск генератора событий для топика '{topic}'...")

try:
    while True:
        user_id = random.choice(users)
        product = random.choice(products)
        # 60% просмотров, 30% корзина, 10% покупка
        event_type = random.choices(events, weights=[60, 30, 10])[0] 
        
        event = {
            'user_id': user_id,
            'product_id': product,
            'event_type': event_type,
            'timestamp': int(time.time())
        }
        
        producer.produce(topic, key=user_id, value=json.dumps(event))
        producer.poll(0)
        time.sleep(0.5)
        
except KeyboardInterrupt:
    print("\n⏹️ Генератор остановлен.")
finally:
    producer.flush()
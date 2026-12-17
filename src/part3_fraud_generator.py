from confluent_kafka import Producer
import json
import time
import random
import uuid

conf = {'bootstrap.servers': 'localhost:9093'}
producer = Producer(conf)
topic = 'ecommerce-transactions'

users = [f'user_{i}' for i in range(1, 21)]
products = ['laptop', 'phone', 'headphones', 'watch', 'tablet']

print(f"💳 Запуск генератора транзакций для топика '{topic}'...")
try:
    while True:
        user_id = random.choice(users)
        product = random.choice(products)
        
        # Вероятность мошенничества 15%
        is_fraud = random.random() < 0.15
        
        if is_fraud:
            # Паттерны фрода: высокая сумма, быстрая серия покупок
            amount = round(random.uniform(500, 2000), 2)
            ip_address = f"192.168.{random.randint(1,255)}.{random.randint(1,255)}"
            card_last4 = str(random.randint(1000, 9999))
            fraud_type = random.choice(['high_amount', 'rapid_fire', 'new_device'])
        else:
            # Нормальная покупка
            amount = round(random.uniform(10, 150), 2)
            ip_address = "10.0.0.1"  # Стабильный IP
            card_last4 = "1234"      # Постоянная карта
            fraud_type = None
            
        transaction = {
            'transaction_id': str(uuid.uuid4()),
            'user_id': user_id,
            'product': product,
            'amount': amount,
            'ip_address': ip_address,
            'card_last4': card_last4,
            'timestamp': int(time.time()),
            'is_fraud_label': is_fraud  # Метка для проверки (в реальности её нет)
        }
        
        producer.produce(topic, key=user_id, value=json.dumps(transaction))
        producer.poll(0)
        
        # Если фрод - делаем серию быстрых покупок
        if is_fraud:
            for _ in range(random.randint(2, 4)):
                fast_tx = transaction.copy()
                fast_tx['transaction_id'] = str(uuid.uuid4())
                fast_tx['amount'] = round(random.uniform(500, 2000), 2)
                fast_tx['timestamp'] = int(time.time())
                producer.produce(topic, key=user_id, value=json.dumps(fast_tx))
                producer.poll(0)
                time.sleep(0.1)
        else:
            time.sleep(1)
            
except KeyboardInterrupt:
    print("\n⏹️  Генератор остановлен.")
finally:
    producer.flush()
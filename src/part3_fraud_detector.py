from confluent_kafka import Consumer, Producer, KafkaError
import json
import time
import numpy as np
from collections import defaultdict
from sklearn.ensemble import IsolationForest

# --- КОНФИГУРАЦИЯ ---
KAFKA_CONF = {
    'bootstrap.servers': 'localhost:9093',
    'group.id': 'fraud-detection-group',
    'auto.offset.reset': 'latest'
}

ALERT_TOPIC = 'fraud-alerts'
WINDOW_SEC = 60
MAX_PROCESSING_TIME = 2.0  # Требование ТЗ: < 2 секунд

# --- ИНИЦИАЛИЗАЦИЯ ML МОДЕЛИ ---
# Обучаем простую модель Isolation Forest на "нормальных" данных
# Признаки: [сумма, кол-во транзакций, уникальные карты, уникальные IP]
print("🤖 Обучение ML-модели (Isolation Forest)...")
normal_data = np.array([
    [50, 1, 1, 1], [80, 1, 1, 1], [120, 2, 1, 1], 
    [30, 1, 1, 1], [90, 1, 1, 1], [150, 2, 1, 1],
    [40, 1, 1, 1], [70, 1, 1, 1], [110, 1, 1, 1]
])
ml_model = IsolationForest(contamination=0.1, random_state=42)
ml_model.fit(normal_data)

# --- KAFKA PRODUCER ДЛЯ АЛЕРТОВ ---
alert_producer = Producer(KAFKA_CONF)

def send_alert(tx_id, user_id, level, reasons, ml_score):
    """Отправка структурированного алерта в топик fraud-alerts"""
    alert_msg = json.dumps({
        'transaction_id': tx_id,
        'user_id': user_id,
        'priority_level': level,
        'reasons': reasons,
        'ml_anomaly_score': round(float(ml_score), 4),
        'detected_at': int(time.time())
    })
    alert_producer.produce(ALERT_TOPIC, key=user_id, value=alert_msg)
    alert_producer.poll(0)

def get_priority_level(amount, freq, device_changes, ml_prediction):
    """Система приоритетных оповещений (Требование ТЗ)"""
    if amount > 1000 and freq > 5 and ml_prediction:
        return "🔴 HIGH"
    elif amount > 400 or freq > 3 or ml_prediction:
        return "🟡 MEDIUM"
    else:
        return "🟢 LOW"

def detect_fraud(tx, recent_txs):
    """Комбинированная детекция: Правила + ML"""
    alerts = []
    
    # 1. Правило: Высокая сумма
    if tx['amount'] > 400:
        alerts.append(f"High Amount: ${tx['amount']}")
        
    # 2. Правило: Частота (Velocity)
    if len(recent_txs) > 3:
        alerts.append(f"Rapid Fire: {len(recent_txs)} tx in {WINDOW_SEC}s")
        
    # 3. Правило: Смена устройств/карт
    cards = set(t['card_last4'] for t in recent_txs + [tx])
    ips = set(t['ip_address'] for t in recent_txs + [tx])
    if len(cards) > 2 or len(ips) > 2:
        alerts.append(f"Device Switch: {len(cards)} cards, {len(ips)} IPs")

    # 4. ML Классификация
    features = np.array([[
        tx['amount'],
        len(recent_txs),
        len(cards),
        len(ips)
    ]])
    # predict возвращает -1 (аномалия) или 1 (норма)
    ml_pred = ml_model.predict(features)[0]
    is_ml_fraud = (ml_pred == -1)
    
    if is_ml_fraud:
        alerts.append("ML Anomaly Detected")
        
    return alerts, is_ml_fraud

# --- ОСНОВНОЙ ЦИКЛ ---
consumer = Consumer(KAFKA_CONF)
consumer.subscribe(['ecommerce-transactions'])
user_activity = defaultdict(list)

print("🛡️ Запуск детектора фрода (E-commerce + ML)...")
print(f"📤 Алерты отправляются в топик: '{ALERT_TOPIC}'")

try:
    while True:
        start_time = time.time()
        
        msg = consumer.poll(1.0)
        if msg is None: continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF: continue
            print(f"❌ Ошибка: {msg.error()}"); break
            
        tx = json.loads(msg.value().decode('utf-8'))
        user_id = tx['user_id']
        
        # Обновление окна активности
        current_time = time.time()
        user_activity[user_id] = [
            t for t in user_activity[user_id] 
            if current_time - t['timestamp'] < WINDOW_SEC
        ]
        user_activity[user_id].append(tx)
        
        # Детекция
        alerts, is_ml_fraud = detect_fraud(tx, user_activity[user_id][:-1])
        
        # Определение приоритета
        priority = get_priority_level(
            tx['amount'], 
            len(user_activity[user_id]), 
            len(set(t['card_last4'] for t in user_activity[user_id])),
            is_ml_fraud
        )
        
        # Вывод в консоль с таймингом
        processing_time = time.time() - start_time
        status_icon = "⚠️" if alerts else "✅"
        print(f"[{time.strftime('%H:%M:%S')}] {status_icon} {priority} | "
              f"User: {user_id} | ${tx['amount']} | ⏱️ {processing_time:.3f}s")
              
        if alerts:
            for a in alerts: print(f"         🔍 {a}")
            # Отправка в Kafka
            send_alert(tx['transaction_id'], user_id, priority, alerts, 
                      ml_model.decision_function([[tx['amount'], len(user_activity[user_id]), 
                                                   len(set(t['card_last4'] for t in user_activity[user_id])),
                                                   len(set(t['ip_address'] for t in user_activity[user_id]))]])[0])
            
        # Проверка задержки (Требование ТЗ)
        if processing_time > MAX_PROCESSING_TIME:
            print(f"         ⚠️ ПРЕВЫШЕНА ЗАДЕРЖКА: {processing_time:.2f}с > {MAX_PROCESSING_TIME}с")

except KeyboardInterrupt:
    print("\n⏹️ Детектор остановлен.")
finally:
    consumer.close()
    alert_producer.flush()
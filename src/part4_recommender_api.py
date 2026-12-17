from confluent_kafka import Consumer, KafkaError, Producer
from flask import Flask, jsonify, request
import json
import time
import threading
import random
from collections import defaultdict, Counter

# --- КОНФИГУРАЦИЯ ---
KAFKA_CONF = {'bootstrap.servers': 'localhost:9093'}
EVENT_TOPIC = 'user-events'
REC_TOPIC = 'recommendations-output'
MAX_LATENCY_MS = 100  # Требование ТЗ: < 100 мс

# --- ХРАНИЛИЩЕ СОСТОЯНИЯ ---
# Взвешенные профили: user_id -> {product_id: score}
user_weighted_profiles = defaultdict(lambda: Counter())
global_popularity = Counter()
user_event_count = defaultdict(int)

# --- KAFKA PRODUCER ДЛЯ РЕКОМЕНДАЦИЙ ---
rec_producer = Producer(KAFKA_CONF)

def send_recommendation(user_id, recs, algo):
    """Отправка рекомендаций в отдельный топик"""
    msg = json.dumps({
        'user_id': user_id,
        'recommendations': recs,
        'algorithm': algo,
        'generated_at': int(time.time())
    })
    rec_producer.produce(REC_TOPIC, key=user_id, value=msg)
    rec_producer.poll(0)

# --- АЛГОРИТМЫ РЕКОМЕНДАЦИЙ ---

def get_collaborative_filtering_recs(user_id):
    """CF с учётом контекста (весов событий)"""
    if not user_weighted_profiles[user_id]:
        return []
    
    my_profile = user_weighted_profiles[user_id]
    similar_users_scores = defaultdict(float)
    
    # Поиск похожих пользователей на основе взвешенных пересечений
    for other_user, profile in user_weighted_profiles.items():
        if other_user == user_id: continue
        
        common_items = set(my_profile.keys()) & set(profile.keys())
        if common_items:
            # Сумма произведений весов общих товаров = мера схожести
            similarity = sum(my_profile[item] * profile[item] for item in common_items)
            similar_users_scores[other_user] += similarity
    
    # Сбор кандидатов от похожих пользователей
    candidate_items = Counter()
    for sim_user, score in similar_users_scores.items():
        for item, weight in user_weighted_profiles[sim_user].items():
            if item not in my_profile:
                candidate_items[item] += weight * score
    
    # Бонус за глобальную популярность (контекст трендов)
    for item, pop in global_popularity.items():
        if item not in my_profile:
            candidate_items[item] += pop * 0.5
            
    return [item for item, _ in candidate_items.most_common(3)]

def get_global_popularity_recs(user_id):
    """Альтернативный алгоритм для A/B теста"""
    my_items = set(user_weighted_profiles[user_id].keys())
    popular = [item for item, _ in global_popularity.most_common(10) if item not in my_items]
    return popular[:3]

def generate_recommendations(user_id):
    """Основная функция с замером времени и A/B тестом"""
    start_time = time.time()
    
    # A/B Тестирование: 70% CF, 30% Global Popularity
    use_cf = random.random() < 0.7
    algo_name = "Collaborative Filtering (Weighted)" if use_cf else "Global Popularity"
    
    if use_cf:
        recs = get_collaborative_filtering_recs(user_id)
    else:
        recs = get_global_popularity_recs(user_id)
    
    elapsed_ms = (time.time() - start_time) * 1000
    
    # Проверка SLA (< 100 мс)
    status_icon = "✅" if elapsed_ms < MAX_LATENCY_MS else "⚠️ SLOW"
    print(f"[{time.strftime('%H:%M:%S')}] {status_icon} {algo_name} | "
          f"User: {user_id} | Recs: {len(recs)} | ⏱️ {elapsed_ms:.1f}ms")
          
    if recs:
        send_recommendation(user_id, recs, algo_name)
        
    return recs

# --- ОБРАБОТКА ПОТОКА СОБЫТИЙ ---
consumer = Consumer({**KAFKA_CONF, 'group.id': 'recommender-engine', 'auto.offset.reset': 'latest'})
consumer.subscribe([EVENT_TOPIC])

print("💡 Запуск движка рекомендаций + API (E-commerce)...")
print("Ожидание событий из Kafka...")

def kafka_consumer_loop():
    """Фоновый поток для чтения Kafka"""
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF: continue
                print(f"❌ Kafka Error: {msg.error()}"); break
                
            event = json.loads(msg.value().decode('utf-8'))
            uid = event['user_id']
            pid = event['product_id']
            etype = event['event_type']
            
            # Учёт контекста через веса (Требование ТЗ)
            weight = 1 if etype == 'view' else 2 if etype == 'add_to_cart' else 5
            user_weighted_profiles[uid][pid] += weight
            global_popularity[pid] += 1
            user_event_count[uid] += 1
            
            # Генерация каждые 3 события (для демонстрации)
            if user_event_count[uid] % 3 == 0:
                generate_recommendations(uid)
                
    except Exception as e:
        print(f"Consumer loop error: {e}")

# Запуск потребителя в фоновом потоке
threading.Thread(target=kafka_consumer_loop, daemon=True).start()

# --- FLASK API (Требование ТЗ: API для выдачи рекомендаций) ---
app = Flask(__name__)

@app.route('/api/recommend/<user_id>')
def api_recommend(user_id):
    recs = generate_recommendations(user_id)
    return jsonify({'user_id': user_id, 'recommendations': recs})

@app.route('/health')
def health():
    return jsonify({'status': 'ok', 'users_tracked': len(user_weighted_profiles)})

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)
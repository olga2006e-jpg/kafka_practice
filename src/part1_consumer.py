from confluent_kafka import Consumer, KafkaError
import json
import os

conf = {
    'bootstrap.servers': 'localhost:9093',
    'group.id': 'metrics-monitoring-group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(conf)
consumer.subscribe(['server-metrics'])

print("👂 Consumer запущен. Ожидание метрик из топика 'server-metrics'...")
stats = {'total': 0, 'critical_cpu': 0, 'critical_ram': 0}

# Файл для сохранения статистики (требование методички)
stats_file = 'part1_metrics_stats.txt'

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(f"❌ Ошибка потребления: {msg.error()}")
                break
        
        data = json.loads(msg.value().decode('utf-8'))
        stats['total'] += 1
        
        alert_flags = []
        if data['cpu_usage'] > 90:
            stats['critical_cpu'] += 1
            alert_flags.append(f"CPU={data['cpu_usage']}%")
        if data['ram_usage'] > 80:
            stats['critical_ram'] += 1
            alert_flags.append(f"RAM={data['ram_usage']}%")
            
        log_msg = f"[{data['timestamp']}] Host: {data['host_id']} | CPU: {data['cpu_usage']}% | RAM: {data['ram_usage']}%"
        
        if alert_flags:
            print(f"⚠️  КРИТИЧЕСКИ: {log_msg} | Алерты: {', '.join(alert_flags)}")
        else:
            print(f"✅ Норма: {log_msg}")
            
        # Вывод промежуточной статистики каждые 10 сообщений
        if stats['total'] % 10 == 0:
            print(f"\n📊 Статистика: Всего={stats['total']}, Крит.CPU={stats['critical_cpu']}, Крит.RAM={stats['critical_ram']}\n")
            with open(stats_file, 'w', encoding='utf-8') as f:
                f.write(json.dumps(stats, indent=2, ensure_ascii=False))

except KeyboardInterrupt:
    print("\n⏹️  Consumer остановлен пользователем.")
    # Финальное сохранение статистики
    with open(stats_file, 'w', encoding='utf-8') as f:
        f.write(json.dumps(stats, indent=2, ensure_ascii=False))
    print(f"💾 Статистика сохранена в {stats_file}")
finally:
    consumer.close()
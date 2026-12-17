import requests
import time
from datetime import datetime

CLICKHOUSE_URL = "http://localhost:8123"

def query(sql):
    """Выполняет SQL запрос к ClickHouse"""
    try:
        resp = requests.post(CLICKHOUSE_URL, data=sql.encode('utf-8'), timeout=5)
        if resp.status_code == 200 and resp.text.strip():
            return [line.split('\t') for line in resp.text.strip().split('\n')]
    except Exception as e:
        print(f"❌ Ошибка подключения к ClickHouse: {e}")
    return []

def clear_screen():
    """Очищает консоль (работает в Windows PowerShell)"""
    print("\033[2J\033[H", end="")

def main():
    print("🚀 Запуск системы мониторинга IT-инфраструктуры...")
    print("📡 Подключение к ClickHouse (it_monitoring.metrics_agg)...")
    
    while True:
        clear_screen()
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        # Получаем данные одним запросом для скорости
        stats = query("""
            SELECT 
                count(), 
                sum(message_count), 
                sum(anomaly_count),
                max(timestamp)
            FROM it_monitoring.metrics_agg
        """)
        
        cpu_data = query("""
            SELECT host_id, avg_cpu 
            FROM it_monitoring.metrics_agg 
            WHERE source='server' 
            ORDER BY timestamp DESC LIMIT 5
        """)
        
        temp_data = query("""
            SELECT host_id, max_temp 
            FROM it_monitoring.metrics_agg 
            WHERE source='iot' AND max_temp > 0
            ORDER BY timestamp DESC LIMIT 5
        """)

        # Парсинг общей статистики
        total_batches = int(stats[0][0]) if stats else 0
        total_msgs = int(stats[0][1]) if stats else 0
        total_anomalies = int(stats[0][2]) if stats else 0
        last_update = stats[0][3] if stats else "N/A"

        # Вывод интерфейса
        print("=" * 60)
        print(f"  🖥️  IT MONITORING DASHBOARD  |  Обновлено: {now}")
        print("=" * 60)
        
        print(f"\n  📦 ВСЕГО ПАКЕТОВ:   {total_batches:<10} | 📨 СООБЩЕНИЙ: {total_msgs:<10}")
        print(f"  🔥 АНОМАЛИЙ:        {total_anomalies:<10} | ⏱️ ПОСЛ. ДАННЫЕ: {last_update}")
        
        print("\n" + "-" * 60)
        print("  💻 ПОСЛЕДНИЕ МЕТРИКИ СЕРВЕРОВ (CPU %):")
        print("-" * 60)
        if cpu_data:
            for row in cpu_data:
                host, cpu = row[0], float(row[1])
                bar_len = int(cpu / 2)
                bar = "█" * bar_len
                print(f"  {host:<20} [{bar:<50}] {cpu:.1f}%")
        else:
            print("  (нет данных)")

        print("\n" + "-" * 60)
        print("  🌡️ ПОСЛЕДНИЕ МЕТРИКИ IoT (ТЕМПЕРАТУРА °C):")
        print("-" * 60)
        if temp_data:
            for row in temp_data:
                machine, temp = row[0], float(row[1])
                status = "🔥 CRITICAL" if temp > 80 else "✅ OK"
                print(f"  {machine:<20} {temp:>6.1f}°C  {status}")
        else:
            print("  (нет данных)")
            
        print("\n" + "=" * 60)
        print("  Нажмите Ctrl+C для остановки мониторинга")
        print("=" * 60)
        
        time.sleep(5)

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n⏹️ Мониторинг остановлен.")
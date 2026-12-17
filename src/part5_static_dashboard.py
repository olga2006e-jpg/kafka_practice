import requests
import json
from datetime import datetime

CLICKHOUSE_URL = "http://localhost:8123"

def query(sql):
    """Выполняет SQL запрос к ClickHouse"""
    try:
        resp = requests.post(CLICKHOUSE_URL, data=sql.encode('utf-8'), timeout=5)
        if resp.status_code == 200 and resp.text.strip():
            return [line.split('\t') for line in resp.text.strip().split('\n')]
    except Exception as e:
        print(f"❌ Ошибка: {e}")
    return []

def generate_static_dashboard():
    """Генерирует статичный HTML-дашборд с графиками"""
    
    # Получаем данные
    stats = query("""
        SELECT count(), sum(message_count), sum(anomaly_count)
        FROM it_monitoring.metrics_agg
    """)
    
    cpu_data = query("""
        SELECT timestamp, host_id, avg_cpu 
        FROM it_monitoring.metrics_agg 
        WHERE source='server' 
        ORDER BY timestamp ASC LIMIT 100
    """)
    
    temp_data = query("""
        SELECT timestamp, host_id, max_temp 
        FROM it_monitoring.metrics_agg 
        WHERE source='iot' AND max_temp > 0
        ORDER BY timestamp ASC LIMIT 100
    """)
    
    anomaly_data = query("""
        SELECT timestamp, host_id, anomaly_count 
        FROM it_monitoring.metrics_agg 
        WHERE anomaly_count > 0
        ORDER BY timestamp ASC LIMIT 50
    """)
    
    # Парсим статистику
    total_batches = int(stats[0][0]) if stats else 0
    total_msgs = int(stats[0][1]) if stats else 0
    total_anomalies = int(stats[0][2]) if stats else 0
    
    # Подготовка данных для графиков
    cpu_labels = [r[0][11:19] for r in cpu_data]  # HH:MM:SS
    cpu_values = [float(r[2]) for r in cpu_data]
    
    temp_labels = [r[0][11:19] for r in temp_data]
    temp_values = [float(r[2]) for r in temp_data]
    
    anomaly_labels = [r[0][11:19] for r in anomaly_data]
    anomaly_values = [int(r[2]) for r in anomaly_data]
    
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    # HTML шаблон
    html = f"""<!DOCTYPE html>
<html lang="ru">
<head>
    <meta charset="UTF-8">
    <title>IT Monitoring Dashboard</title>
    <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
    <style>
        * {{ margin: 0; padding: 0; box-sizing: border-box; }}
        body {{
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            background: linear-gradient(135deg, #0f0c29 0%, #302b63 50%, #24243e 100%);
            color: #e0e0e0; min-height: 100vh; padding: 30px;
        }}
        .header {{ text-align: center; margin-bottom: 40px; }}
        .header h1 {{
            font-size: 36px; background: linear-gradient(90deg, #00d2ff 0%, #3a7bd5 100%);
            -webkit-background-clip: text; -webkit-text-fill-color: transparent; margin-bottom: 10px;
        }}
        .header p {{ color: #888; font-size: 14px; }}
        
        .stats-grid {{ display: grid; grid-template-columns: repeat(3, 1fr); gap: 20px; margin-bottom: 40px; }}
        .stat-card {{
            background: rgba(255, 255, 255, 0.05); backdrop-filter: blur(10px);
            border: 1px solid rgba(255, 255, 255, 0.1); border-radius: 15px;
            padding: 25px; text-align: center; position: relative; overflow: hidden;
        }}
        .stat-card::before {{
            content: ''; position: absolute; top: 0; left: 0; right: 0; height: 3px;
            background: linear-gradient(90deg, #00d2ff 0%, #3a7bd5 100%);
        }}
        .stat-card.anomaly::before {{ background: linear-gradient(90deg, #ff416c 0%, #ff4b2b 100%); }}
        .stat-card h3 {{ font-size: 12px; text-transform: uppercase; letter-spacing: 2px; color: #888; margin-bottom: 15px; }}
        .stat-card .value {{
            font-size: 42px; font-weight: bold; background: linear-gradient(90deg, #00d2ff 0%, #3a7bd5 100%);
            -webkit-background-clip: text; -webkit-text-fill-color: transparent;
        }}
        .stat-card.anomaly .value {{ background: linear-gradient(90deg, #ff416c 0%, #ff4b2b 100%); -webkit-background-clip: text; -webkit-text-fill-color: transparent; }}
        
        .charts-grid {{ display: grid; grid-template-columns: 1fr 1fr; gap: 20px; }}
        .chart-panel {{
            background: rgba(255, 255, 255, 0.05); backdrop-filter: blur(10px);
            border: 1px solid rgba(255, 255, 255, 0.1); border-radius: 15px; padding: 25px;
        }}
        .chart-panel h2 {{ font-size: 18px; margin-bottom: 20px; color: #00d2ff; }}
        .chart-container {{ position: relative; height: 300px; }}
        
        @media (max-width: 1200px) {{ .stats-grid, .charts-grid {{ grid-template-columns: 1fr; }} }}
    </style>
</head>
<body>
    <div class="header">
        <h1>🖥️ IT Monitoring Dashboard</h1>
        <p>Система мониторинга инфраструктуры и IoT-датчиков | Сгенерировано: {now_str}</p>
    </div>
    
    <div class="stats-grid">
        <div class="stat-card">
            <h3>📦 Всего пакетов данных</h3>
            <div class="value">{total_batches:,}</div>
        </div>
        <div class="stat-card">
            <h3>📨 Всего сообщений</h3>
            <div class="value">{total_msgs:,}</div>
        </div>
        <div class="stat-card anomaly">
            <h3>🔥 Обнаружено аномалий</h3>
            <div class="value">{total_anomalies}</div>
        </div>
    </div>
    
    <div class="charts-grid">
        <div class="chart-panel">
            <h2>💻 Загрузка CPU серверов (%)</h2>
            <div class="chart-container"><canvas id="cpuChart"></canvas></div>
        </div>
        <div class="chart-panel">
            <h2>🌡️ Температура IoT-станков (°C)</h2>
            <div class="chart-container"><canvas id="tempChart"></canvas></div>
        </div>
    </div>
    
    <div style="margin-top: 20px;">
        <div class="chart-panel">
            <h2>🚨 Аномалии во времени</h2>
            <div class="chart-container"><canvas id="anomalyChart"></canvas></div>
        </div>
    </div>

    <script>
        const chartOptions = {{
            responsive: true, maintainAspectRatio: false,
            plugins: {{ legend: {{ labels: {{ color: '#ccc' }} }} }},
            scales: {{
                x: {{ ticks: {{ color: '#888', maxTicksLimit: 10 }}, grid: {{ color: 'rgba(255,255,255,0.05)' }} }},
                y: {{ ticks: {{ color: '#888' }}, grid: {{ color: 'rgba(255,255,255,0.05)' }} }}
            }}
        }};

        // График CPU
        new Chart(document.getElementById('cpuChart'), {{
            type: 'line',
            data: {{
                labels: {json.dumps(cpu_labels)},
                datasets: [{{
                    label: 'CPU %', data: {json.dumps(cpu_values)},
                    borderColor: '#00d2ff', backgroundColor: 'rgba(0, 210, 255, 0.1)',
                    tension: 0.4, fill: true
                }}]
            }},
            options: chartOptions
        }});

        // График Температуры
        new Chart(document.getElementById('tempChart'), {{
            type: 'line',
            data: {{
                labels: {json.dumps(temp_labels)},
                datasets: [{{
                    label: 'Temperature °C', data: {json.dumps(temp_values)},
                    borderColor: '#ff416c', backgroundColor: 'rgba(255, 65, 108, 0.1)',
                    tension: 0.4, fill: true
                }}]
            }},
            options: chartOptions
        }});

        // График Аномалий
        new Chart(document.getElementById('anomalyChart'), {{
            type: 'bar',
            data: {{
                labels: {json.dumps(anomaly_labels)},
                datasets: [{{
                    label: 'Anomaly Count', data: {json.dumps(anomaly_values)},
                    backgroundColor: 'rgba(255, 65, 108, 0.6)', borderColor: '#ff416c', borderWidth: 1
                }}]
            }},
            options: chartOptions
        }});
    </script>
</body>
</html>"""
    
    output_file = 'src/part5_static_dashboard.html'
    with open(output_file, 'w', encoding='utf-8') as f:
        f.write(html)
    
    print("✅ Статичный дашборд успешно сгенерирован!")
    print(f"📁 Файл: {output_file}")
    print(f"📊 Статистика: {total_batches} пакетов, {total_msgs} сообщений, {total_anomalies} аномалий")
    print(f"👉 Открой файл в браузере двойным кликом!")

if __name__ == '__main__':
    generate_static_dashboard()
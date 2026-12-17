from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, avg, max as spark_max, count, when, from_json, to_json, struct
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

# 1. Инициализация Spark
spark = SparkSession.builder \
    .appName("IoT-Streaming-Anomaly-Detection") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
    .config("spark.streaming.stopGracefullyOnShutdown", "true") \
    .getOrCreate()

# 2. Схема данных
schema = StructType([
    StructField("machine_id", StringType()),
    StructField("temperature", DoubleType()),
    StructField("vibration", DoubleType()),
    StructField("timestamp", LongType())
])

print("🚀 Запуск Spark Streaming для мониторинга IoT...")

# 3. Чтение из Kafka
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "iot-sensors") \
    .option("startingOffsets", "latest") \
    .load()

# 4. Парсинг JSON
df_parsed = df_raw.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# 5. Конвертация времени
df_parsed = df_parsed.withColumn("event_time", col("timestamp").cast("timestamp"))

# 6. Оконная агрегация (Tumbling Window 10 сек)
windowed_df = df_parsed \
    .withWatermark("event_time", "1 minute") \
    .groupBy(
        window(col("event_time"), "10 seconds"),
        col("machine_id")
    ).agg(
        avg("temperature").alias("avg_temp"),
        spark_max("temperature").alias("max_temp"),
        avg("vibration").alias("avg_vib"),
        count("*").alias("msg_count")
    )

# 7. Детекция аномалий
result_df = windowed_df.withColumn(
    "is_anomaly",
    when((col("max_temp") > 80) | (col("avg_vib") > 1.0), True).otherwise(False)
)

# 8. Форматирование для Kafka
output_df = result_df.select(
    col("machine_id").cast("string").alias("key"),
    to_json(struct(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("machine_id"),
        col("avg_temp"),
        col("max_temp"),
        col("avg_vib"),
        col("msg_count"),
        col("is_anomaly").cast("int")
    )).alias("value")
)

# 9. Запись в Kafka
query = output_df.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("topic", "iot-aggregates") \
    .option("checkpointLocation", "/tmp/spark-checkpoints/iot-streaming") \
    .outputMode("update") \
    .start()

print("✅ Spark Streaming запущен! Ожидание данных...")
query.awaitTermination()
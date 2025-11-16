from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, avg, current_timestamp,
    struct, to_json, to_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, TimestampType
)

# -------------------------------
# Налаштування
# -------------------------------
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
INPUT_TOPIC  = "building_sensors_lera_01"    # топік із сирими даними
OUTPUT_TOPIC = "sensors_alerts_windowed"     # куди записуємо алерти
ALERTS_CSV_PATH = "alerts_conditions.csv"    # шлях до CSV з умовами алертів

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("WindowedAlerts")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"  # <--- заміни на свою версію!
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# -------------------------------
# 1. Потік із Kafka: id, temperature, humidity, timestamp
# -------------------------------

# Схема для JSON, який надсилає твій sensor_producer
sensor_schema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("timestamp", StringType(), True),   # спочатку як string
    StructField("temperature", IntegerType(), True),
    StructField("humidity", IntegerType(), True),
])

raw_stream = (
    spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "latest")
        .load()
)

parsed_stream = (
    raw_stream
        .selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), sensor_schema).alias("data"))
        .select("data.*")
        .withColumn("event_time_str", col("timestamp"))  # для дебагу, можна потім прибрати
        .withColumn(
            "event_time",
            to_timestamp("timestamp", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS")
        )
)

# маємо стрім з полями: sensor_id, temperature, humidity, event_time

# -------------------------------
# 2. Sliding window + watermark
# -------------------------------
windowed = (
    parsed_stream
        .withWatermark("event_time", "10 seconds")
        .groupBy(window(col("event_time"), "10 seconds", "5 seconds"))
        .agg(
            avg("temperature").alias("t_avg"),
            avg("humidity").alias("h_avg")
        )
)

# ==========================
# 4. ЗЧИТУВАННЯ ФАЙЛА УМОВ АЛЕРТІВ
#    alerts_conditions.csv:
#    id, humidity_min, humidity_max, temperature_min, temperature_max, code, message
# ==========================

alerts_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(ALERTS_CSV_PATH)
)

# Значення -999 означають "не використовується"
# Формуємо умови:
temp_cond = (
    (col("temperature_min") != -999) &
    (col("t_avg") >= col("temperature_min")) &
    (col("t_avg") <= col("temperature_max"))
)

hum_cond = (
    (col("humidity_min") != -999) &
    (col("h_avg") >= col("humidity_min")) &
    (col("h_avg") <= col("humidity_max"))
)

# ==========================
# 5. CROSS JOIN + ФІЛЬТРАЦІЯ
# ==========================

alerts_joined = (
    windowed
    .crossJoin(alerts_df)
    .where(temp_cond | hum_cond)
)

# На цьому етапі маємо:
# window, t_avg, h_avg, id, humidity_min, humidity_max,
# temperature_min, temperature_max, code, message

# ==========================
# 6. ФОРМУЄМО JSON ДЛЯ ВИХОДУ В KAFKA
#    Формат:
#    {
#      "window": {"start": "...", "end": "..."},
#      "t_avg": ...,
#      "h_avg": ...,
#      "code": "104",
#      "message": "It's too hot",
#      "timestamp": "...час формування алерту..."
#    }
# ==========================

from pyspark.sql.functions import current_timestamp

result_df = alerts_joined.select(
    to_json(
        struct(
            struct(
                col("window.start").alias("start"),
                col("window.end").alias("end")
            ).alias("window"),
            col("t_avg"),
            col("h_avg"),
            col("code").cast("string"),
            col("message"),
            current_timestamp().alias("timestamp")
        )
    ).alias("value")
)

# ==========================
# 7. ЗАПИС У KAFKA-ТОПІК
# ==========================

query = (
    result_df
    .selectExpr("CAST(value AS STRING) AS value")
    .writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("topic", OUTPUT_TOPIC)
    .option("checkpointLocation", "./chk_alerts_windowed")  # папка для checkpoint-ів
    .outputMode("append")
    .start()
)

query.awaitTermination()
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, FloatType

# Spark oturumu başlat
spark = SparkSession.builder.appName("WeatherStreamingConsole").getOrCreate()

# Kafka’dan gelen JSON verisinin şeması
schema = StructType([
    StructField("city", StringType(), True),
    StructField("temperature", FloatType(), True),
    StructField("humidity", FloatType(), True),
    StructField("wind_speed", FloatType(), True),
    StructField("local_time", StringType(), True),
    StructField("last_updated", StringType(), True)
])

# Kafka’dan veri oku
kafka_df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "2.tcp.eu.ngrok.io:15348") \
    .option("subscribe", "weather_data") \
    .option("startingOffsets", "latest") \
    .load()

# JSON verisini ayrıştır
json_df = kafka_df.select(from_json(col("value").cast("string"), schema).alias("data"))

# Kolonları ayır ve local_time'ı timestamp’e çevir
weather_df = json_df.select(
    col("data.city").alias("city"),
    col("data.temperature").alias("temperature"),
    col("data.humidity").alias("humidity"),
    col("data.wind_speed").alias("wind_speed"),
    to_timestamp(col("data.local_time"), "yyyy-MM-dd HH:mm").alias("event_time")
)

# 5 dakikalık pencere ile ortalama sıcaklığı hesapla, her 1 dakikada kaydır
avg_temp = weather_df.groupBy(
    window(col("event_time"), "5 minutes", "1 minute"),
    col("city")
).agg(
    avg("temperature").alias("avg_temperature")
)

# Konsola yazdır
console_query = avg_temp.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .start()

console_query.awaitTermination()

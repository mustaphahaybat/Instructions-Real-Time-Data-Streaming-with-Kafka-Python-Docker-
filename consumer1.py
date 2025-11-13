from kafka import KafkaConsumer
import json

# Kafka tüketicisini başlat
consumer = KafkaConsumer(
    'weather_data',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='latest',  # en son mesajlardan başlar
    enable_auto_commit=True
)

print("Kafka'dan hava durumu verileri okunuyor...\n")

# Sürekli dinleme döngüsü
for message in consumer:
    data = message.value
    print(f"Şehir: {data['city']} | Sıcaklık: {data['temperature']}°C | "
          f"Nem: %{data['humidity']} | Rüzgar: {data['wind_speed']} km/s | "
          f"Son Güncelleme: {data['last_updated']}")

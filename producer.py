import requests
from kafka import KafkaProducer
import json
import time

# Host makineden çalıştırıyorsan localhost:9092 kullan
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

API_KEY = 'a27f9ee8eac543a189b182531251111'  # WeatherAPI key’in
CITY = 'Amsterdam'
URL = f'http://api.weatherapi.com/v1/current.json?key={API_KEY}&q={CITY}&aqi=no'

# Topic'i önceden oluşturmayı unutma
# docker exec -it kafka kafka-topics --create --topic weather_data --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

while True:
    try:
        response = requests.get(URL)
        data = response.json()

        weather_data = {
            'city': data['location']['name'],
            'temperature': data['current']['temp_c'],
            'humidity': data['current']['humidity'],
            'wind_speed': data['current']['wind_kph'],
            'local_time': data['location']['localtime'],
            'last_updated': data['current']['last_updated']
        }

        producer.send('weather_data', weather_data)
        print("Sent:", weather_data)

    except Exception as e:
        print("Error:", e)

    time.sleep(60)  # her 60 saniyede bir gönderim

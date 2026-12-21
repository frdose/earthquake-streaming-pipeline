import time
import json
import requests
from kafka import KafkaProducer
from datetime import datetime, timedelta

KAFKA_BROKER = "kafka:9092"
TOPIC = "earthquakes"


def create_producer():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8")
            )
            print("Successfully connected to Kafka!")
            return producer
        except Exception as e:
            print("Kafka not ready yet, retrying in 5 seconds...", e)
            time.sleep(5)

producer = create_producer()
URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"

def stream_data():
    seen_ids = set()
    # Start from 30 days ago and roll forward — simulates real streaming
    current_start = datetime.utcnow() - timedelta(days=30)

    while True:
        try:
            current_end = current_start + timedelta(days=1)
            params = {
                "format":    "geojson",
                "starttime": current_start.strftime("%Y-%m-%d"),
                "endtime":   current_end.strftime("%Y-%m-%d"),
                "minmagnitude": 1.0
            }

            print(f"Fetching earthquakes for {params['starttime']} ...")
            response = requests.get(URL, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()

            features = data.get("features", [])
            new_sent = 0
            for feature in features:
                quake_id = feature.get("id")
                if not quake_id or quake_id in seen_ids:
                    continue
                seen_ids.add(quake_id)

                event = {
                    "id":          quake_id,
                    "mag":         feature["properties"].get("mag"),
                    "place":       feature["properties"].get("place"),
                    "time":        feature["properties"].get("time"),
                    "coordinates": feature["geometry"].get("coordinates")
                }
                producer.send(TOPIC, event)
                new_sent += 1

            producer.flush()
            print(f"Sent {new_sent} new events. Total seen: {len(seen_ids)}")

            # Roll forward one day each cycle
            current_start = current_end

            # If we've caught up to today, restart from 30 days ago
            if current_start >= datetime.utcnow():
                print("Caught up to today — restarting from 30 days ago...")
                current_start = datetime.utcnow() - timedelta(days=30)
                seen_ids.clear()

            time.sleep(20)

        except Exception as e:
            print("Producer Error:", e)
            time.sleep(10)

if __name__ == "__main__":
    stream_data()
from confluent_kafka import Consumer, KafkaError, KafkaException
import json
import pandas as pd
import pickle
import sys
from datetime import datetime
import time
import os
import winsound
# Optional sound modules (use one that works on your OS)


# Kafka config
KAFKA_BROKER = 'localhost:9092'
KAFKA_TOPIC = 'smart_meter_data'
MODEL_PATH = 'C:\\Users\\HARSH PATIL\\kafka-smart-meter\\random_forest_model.pkl'  # Ensure this path is correct

features_physical = [
    'measured_kwh', 'expected_kwh', 'reading_diff_kwh',
    'avg_voltage_V', 'reactive_kvar', 'power_factor',
    'tariff_per_kwh', 'meter_age_years'
]

# Load trained model
try:
    with open(MODEL_PATH, 'rb') as f:
        model = pickle.load(f)
    print(f"[{datetime.now()}] Model loaded from {MODEL_PATH}")
except Exception as e:
    print(f"Error loading model: {e}")
    sys.exit()

# Initialize consumer
consumer_conf = {
    'bootstrap.servers': KAFKA_BROKER,
    'group.id': 'smart_meter_consumer',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(consumer_conf)
consumer.subscribe([KAFKA_TOPIC])
print(f"[{datetime.now()}] Consumer subscribed to topic: {KAFKA_TOPIC}")

# 🔔 Alarm sound function
def play_alarm():
    try:
        # Play 3 beeps: (frequency in Hz, duration in milliseconds)
        winsound.Beep(800, 400)
        winsound.Beep(1000, 400)
        winsound.Beep(1200, 600)
        winsound.Beep(1400, 800)
        winsound.Beep(1600, 1000)
    except Exception as e:
        print(f"[!] Alarm error: {e}")

# Listen for messages
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                raise KafkaException(msg.error())
            continue

        try:
            record = json.loads(msg.value().decode('utf-8'))
        except Exception as e:
            print(f"[{datetime.now()}] Deserialization error: {e}")
            continue

        meter_id = record.get('meter_id', 'Unknown_Meter')

        # Ensure all features exist
        if not all(f in record for f in features_physical):
            missing = [f for f in features_physical if f not in record]
            print(f"[{datetime.now()}] Missing features for Meter {meter_id}: {missing}, skipping.")
            continue

        try:
            features_data = pd.DataFrame([record])[features_physical]
            prediction = model.predict(features_data)
            prob = model.predict_proba(features_data)[0][1]  # probability of theft
            if prediction[0] == 1:
                status = "⚠️ Theft Detected"
                play_alarm()  # 🔔 sound alarm here
            else:
                status = "✅ No Theft Detected"

            print(f"[{datetime.now()}] Meter ID: {meter_id} | Status: {status} | Theft Probability: {prob:.2f}")

            # Optional: slow down logs for readability
            time.sleep(0.5)

        except Exception as e:
            print(f"[{datetime.now()}] Error processing Meter {meter_id}: {e}")

except KeyboardInterrupt:
    print(f"[{datetime.now()}] Consumer stopped by user.")
finally:
    consumer.close()
    print(f"[{datetime.now()}] Consumer closed.")

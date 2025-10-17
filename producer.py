# producer.py
from confluent_kafka import Producer
import json
import pandas as pd
import time

# Kafka config
KAFKA_BROKER = 'localhost:9092'
KAFKA_TOPIC = 'smart_meter_data'
TEST_DATA_PATH = 'C:\\Users\\HARSH PATIL\\kafka-smart-meter\\smartmeter_testing_2000rows.csv' # Update path if necessary

features_physical = ['measured_kwh', 'expected_kwh', 'reading_diff_kwh',
                     'avg_voltage_V', 'reactive_kvar', 'power_factor',
                     'tariff_per_kwh', 'meter_age_years']

def json_serializer(data):
    return json.dumps(data).encode('utf-8')

# Load CSV
try:
    df_test = pd.read_csv(TEST_DATA_PATH)
    print(f"Loaded test data: {len(df_test)} rows")
except FileNotFoundError:
    print(f"Error: {TEST_DATA_PATH} not found.")
    exit()

# Ensure 'meter_id' exists
if 'meter_id' not in df_test.columns:
    df_test['meter_id'] = [f"meter_{i}" for i in range(len(df_test))]

# Ensure all features exist
for feature in features_physical:
    if feature not in df_test.columns:
        df_test[feature] = 0  # fill missing features with default 0

# Initialize producer
producer_conf = {'bootstrap.servers': KAFKA_BROKER}
producer = Producer(producer_conf)
print("Kafka Producer initialized.")

# Delivery callback
def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")

# Send messages with 1-second interval
for idx, row in df_test.iterrows():
    record = row.to_dict()
    producer.produce(KAFKA_TOPIC, value=json_serializer(record), callback=delivery_report)
    producer.poll(0)  # trigger callback
    print(f"Sent record {idx+1} with Meter ID: {record['meter_id']}")
    time.sleep(1)  # 1-second interval

producer.flush()
print("All data sent.")

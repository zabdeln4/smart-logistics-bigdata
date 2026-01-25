import pandas as pd
import json
import time
import os
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import NoBrokersAvailable

# 1. Setup Absolute Paths
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CSV_PATH = os.path.join(BASE_DIR, 'data', 'smart_logistics.csv')

TOPIC_NAME = 'logistics_stream'
KAFKA_BROKER = 'localhost:9092'

def initialize_producer():
    """Attempts to connect to Kafka with retries."""
    print("Connecting to Kafka...")
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=[KAFKA_BROKER],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all' # Ensure data is received by the broker
            )
            return producer
        except NoBrokersAvailable:
            print("Waiting for Kafka broker to be available...")
            time.sleep(5)

def setup_kafka_topic():
    """Ensures the logistics topic exists before streaming starts."""
    try:
        admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)
        topic_list = admin_client.list_topics()
        
        if TOPIC_NAME not in topic_list:
            print(f"Creating topic: {TOPIC_NAME}")
            new_topic = NewTopic(name=TOPIC_NAME, num_partitions=1, replication_factor=1)
            admin_client.create_topics(new_topics=[new_topic])
        else:
            print(f"Topic '{TOPIC_NAME}' already exists.")
        admin_client.close()
    except Exception as e:
        print(f"Note: Could not verify/create topic (it may already exist): {e}")

def stream_simulation():
    # Ensure environment is ready
    if not os.path.exists(CSV_PATH):
        print(f"Error: CSV file not found at {CSV_PATH}")
        return

    setup_kafka_topic()
    producer = initialize_producer()
    
    df = pd.read_csv(CSV_PATH)
    print(f"Simulation Started: Streaming {len(df)} rows from CSV")
    
    try:
        for _, row in df.iterrows():
            payload = {
                "Asset_ID": str(row['Asset_ID']),
                "Waiting_Time": float(row['Waiting_Time']),
                "Traffic_Status": str(row['Traffic_Status']),
                "Shipment_Status": str(row['Shipment_Status'])
            }
            
            # Send data and handle potential delivery errors
            producer.send(TOPIC_NAME, value=payload).add_callback(
                lambda metadata: print(f"Sent {payload['Asset_ID']} to partition {metadata.partition}")
            ).add_errback(
                lambda e: print(f"Error sending data: {e}")
            )
            
            # Simulate real-time arrival
            time.sleep(1) 
            
    except KeyboardInterrupt:
        print("\nStopping simulation...")
    finally:
        producer.flush()
        producer.close()

if __name__ == "__main__":
    stream_simulation()
import pandas as pd
from kafka import KafkaProducer
import json
import time
import os

# --- CONFIGURATION ---
KAFKA_TOPIC = 'financial_transactions'
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']
# Adjust this to speed up/slow down (0.1 = fast, 1.0 = slow)
STREAM_DELAY = 0.5 

# --- 1. SMART PATH HANDLING ---
# Get the directory where THIS script is located (e.g., .../producer/)
script_dir = os.path.dirname(os.path.abspath(__file__))

# Go up one level (..) to project root, then down into 'data' folder
csv_file_path = os.path.join(script_dir, '..', 'data', 'Dataset.csv')

# Verify the file actually exists before crashing
if not os.path.exists(csv_file_path):
    print(f"❌ CRITICAL ERROR: CSV file not found!")
    print(f"   Looking at: {csv_file_path}")
    print("   -> Make sure your folder is named 'data' and file is 'Dataset.csv'")
    exit(1)

# --- 2. INITIALIZE PRODUCER ---
print(f"🔌 Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}...")
try:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda x: json.dumps(x).encode('utf-8')
    )
    print("✅ Connected to Kafka!")
except Exception as e:
    print(f"❌ Kafka Connection Failed: {e}")
    print("   -> Is Docker running? (Run 'docker ps' to check)")
    exit(1)

# --- 3. LOAD AND STREAM ---
print(f"📂 Loading dataset from {csv_file_path}...")

try:
    # Use chunksize to read the file in parts (better for memory)
    chunk_size = 5000
    for chunk in pd.read_csv(csv_file_path, chunksize=chunk_size):
        
        # Sort current chunk by time step just in case
        chunk = chunk.sort_values(by=['step'])
        
        for index, row in chunk.iterrows():
            record = row.to_dict()
            
            # Send to Kafka
            producer.send(KAFKA_TOPIC, value=record)
            
            # Simple progress tracker & speed control
            # Using index form the CSV file, not the loop
            if index % 1000 == 0:
                print(f"🚀 Sent transaction #{index}...")
                time.sleep(STREAM_DELAY) 

except KeyboardInterrupt:
    print("\n🛑 Stopping stream manually.")
except Exception as e:
    print(f"❌ Error during streaming: {e}")
finally:
    producer.flush()
    print("✅ Stream finished.")
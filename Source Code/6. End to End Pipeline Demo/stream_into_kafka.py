import pandas as pd
import json
from kafka import KafkaProducer
import time

# ---------- Step 1: Preprocess CSV to JSON Lines ----------
def preprocess_to_jsonl(csv_file, jsonl_file):
    df = pd.read_csv(csv_file)
    
    # Example: convert each row into a dict
    records = df.to_dict(orient="records")
    
    # Write to JSONL
    with open(jsonl_file, "w") as f:
        for record in records:
            f.write(json.dumps(record) + "\n")

    print(f"Preprocessing complete. Saved {len(records)} records to {jsonl_file}")
    return jsonl_file

# ---------- Step 2: Produce JSON Lines to Kafka ----------
def stream_to_kafka(jsonl_file, topic, bootstrap_servers="localhost:9092", delay=0.01):
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    with open(jsonl_file, "r") as f:
        for line in f:
            record = json.loads(line.strip())
            producer.send(topic, value=record)
            print("Sent:", record)
            time.sleep(delay)  # throttle messages (adjust as needed)

    producer.flush()
    print("All messages sent to Kafka!")

# ---------- Main ----------
if __name__ == "__main__":
    csv_file = "traffic.csv"          # path to Kaggle dataset
    jsonl_file = "traffic.jsonl"
    topic = "traffic-events"

    # Preprocess CSV to JSON Lines
    preprocess_to_jsonl(csv_file, jsonl_file)

    # Stream JSON Lines into Kafka
    stream_to_kafka(jsonl_file, topic)

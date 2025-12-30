from kafka import KafkaProducer
import pandas as pd
import time
import json

file_path = "cleaned_stock_data.csv"
topic = "stock_data"

# Kafka producer setup
producer = KafkaProducer(
    bootstrap_servers="10.128.0.4:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

try:
    df = pd.read_csv(file_path)

    total = len(df)
    print(f"Preparing to send {total} records to Kafka...")

    for i, row in df.iterrows():

        # Convert to the exact JSON schema expected by Spark consumer
        message = {
            "timestamp": str(row["timestamp"]),
            "company": str(row["company_name"]),
            "close": float(row["close"]),
            "volume": float(row["volume"])
        }

        producer.send(topic, message)

        if i % 200 == 0:
            print(f"Sent {i}/{total} messages")

        time.sleep(0.05)   # 20 messages per second (adjust as needed)

    print("All records sent successfully!")

except Exception as e:
    print("Error:", e)

finally:
    producer.flush()
    producer.close()

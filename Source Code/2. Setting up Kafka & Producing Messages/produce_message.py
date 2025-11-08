from kafka import KafkaProducer

# Connect to Kafka broker
producer = KafkaProducer(bootstrap_servers='localhost:9092')

# Send messages
for i in range(10):
    message = f"Event number {i}"
    producer.send("events", value=message.encode("utf-8"))
    print(f"Sent: {message}")

producer.flush()
producer.close()
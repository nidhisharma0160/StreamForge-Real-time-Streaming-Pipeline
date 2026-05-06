import json
import time
import random
from faker import Faker
from confluent_kafka import Producer

fake = Faker()

KAFKA_BROKER = 'kafka:9092'
TOPIC_NAME = 'clickstream'

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

def generate_event():
    return {
        "user_id": fake.uuid4(),
        "event_time": fake.iso8601(),
        "event_type": random.choice(["page_view", "click", "add_to_cart", "purchase"]),
        "url": fake.uri_path(),
        "ip_address": fake.ipv4(),
        "user_agent": fake.user_agent()
    }

def main():
    # Wait for Kafka to be ready
    time.sleep(20)

    conf = {'bootstrap.servers': KAFKA_BROKER}
    producer = Producer(conf)

    print(f"Starting clickstream generator for topic {TOPIC_NAME}...")
    while True:
        event = generate_event()
        producer.produce(
            TOPIC_NAME,
            key=event["user_id"],
            value=json.dumps(event),
            callback=delivery_report
        )
        producer.poll(0)
        time.sleep(random.uniform(0.1, 1.0))

if __name__ == "__main__":
    main()

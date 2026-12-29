import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

ACTIONS = ["VIEW", "SEARCH", "ADD_TO_CART", "REMOVE", "CHECKOUT"]
CATEGORIES = ["Electronics", "Fashion", "Home", "Books", "Beauty"]
DEVICES = ["mobile", "desktop", "tablet"]


def make_event(index: int) -> dict:
    action = random.choices(ACTIONS, weights=[45, 15, 20, 5, 15])[0]
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": f"usr_{random.randint(1, 120):05d}",
        "session_id": f"sess_{random.randint(1, 45):05d}",
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "page_url": f"/{random.choice(['home', 'search', 'product', 'cart', 'checkout'])}",
        "product_category": random.choice(CATEGORIES),
        "action_type": action,
        "dwell_time_sec": round(random.uniform(2, 180), 2),
        "cart_value_usd": round(random.uniform(0, 500), 2),
        "device_type": random.choice(DEVICES),
    }


def main():
    parser = argparse.ArgumentParser(description="Generate and publish synthetic clickstream events.")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="clickstream-raw")
    parser.add_argument("--events", type=int, default=500)
    parser.add_argument("--rate", type=float, default=10, help="Approximate events per second")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda value: value.encode("utf-8"),
        acks="all",
        retries=5,
    )
    delay = 1 / max(args.rate, 0.1)
    try:
        for i in range(args.events):
            event = make_event(i)
            producer.send(args.topic, key=event["user_id"], value=event)
            if (i + 1) % 50 == 0:
                print(f"Published {i + 1}/{args.events} events")
            time.sleep(delay)
        producer.flush()
        print(f"Finished publishing {args.events} events to {args.topic}.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()

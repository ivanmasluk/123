#!/usr/bin/env python3
"""Produce N order events to the topic (with keys)."""

from __future__ import annotations

import argparse
import time
import uuid

import orjson
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

TOPIC = "orders"
BOOTSTRAP = "localhost:9092"


def ensure_topic(partitions: int = 6):
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    md = admin.list_topics(timeout=10)
    if TOPIC in md.topics and not md.topics[TOPIC].error:
        return
    fs = admin.create_topics([NewTopic(TOPIC, num_partitions=partitions, replication_factor=1)])
    for t, f in fs.items():
        try:
            f.result()
            print(f"created {t}")
        except Exception as e:
            if "already" not in str(e).lower():
                print(e)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--count", type=int, default=200)
    p.add_argument("--orders", type=int, default=40)
    args = p.parse_args()

    ensure_topic()
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "enable.idempotence": True})

    for i in range(args.count):
        order_id = f"order-{i % args.orders:04d}"
        event_id = str(uuid.uuid4())
        value = orjson.dumps(
            {
                "event_id": event_id,
                "order_id": order_id,
                "seq": i,
                "status": "created",
                "created_at": time.time(),
            }
        )
        producer.produce(TOPIC, key=order_id.encode(), value=value)
        producer.poll(0)
    producer.flush(30)
    print(f"produced {args.count} events for {args.orders} orders")


if __name__ == "__main__":
    main()

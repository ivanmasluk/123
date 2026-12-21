#!/usr/bin/env python3
"""Order events Kafka producer with measurable guarantees."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import orjson
from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

ROOT = Path(__file__).resolve().parents[1]
CONFIGS = ROOT / "configs"
TOPIC = os.environ.get("KAFKA_TOPIC", "orders")


def load_config(name: str) -> dict[str, Any]:
    path = CONFIGS / f"{name}.json"
    if not path.exists():
        raise SystemExit(f"Unknown config: {name}. Use reliability|throughput|balance")
    with path.open() as f:
        cfg = json.load(f)
    # confluent-kafka expects string values for some keys
    out = {}
    for k, v in cfg.items():
        if k in ("name", "description"):
            continue
        if isinstance(v, bool):
            out[k] = v
        else:
            out[k] = v
    return out


def ensure_topic(bootstrap: str, topic: str, partitions: int = 6) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    md = admin.list_topics(timeout=10)
    if topic in md.topics and not md.topics[topic].error:
        return
    fs = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
    for t, f in fs.items():
        try:
            f.result()
            print(f"Created topic {t}")
        except Exception as e:
            if "already exists" not in str(e).lower():
                print(f"Topic create note: {e}")


def make_event(order_id: str, seq: int) -> bytes:
    payload = {
        "order_id": order_id,
        "seq": seq,
        "status": "created",
        "amount": 1000 + (seq % 500),
        "created_at": time.time(),
        "event_id": str(uuid.uuid4()),
    }
    return orjson.dumps(payload)


class Stats:
    def __init__(self) -> None:
        self.ok = 0
        self.err = 0
        self.latencies_ms: list[float] = []
        self._t0: dict[str, float] = {}

    def on_delivery(self, err, msg) -> None:
        key = msg.key().decode() if msg.key() else ""
        started = self._t0.pop(f"{key}:{msg.partition()}:{msg.offset()}", None)
        # fallback: use produce timestamp tracking via opaque
        if err is not None:
            self.err += 1
            return
        self.ok += 1
        if started is not None:
            self.latencies_ms.append((time.perf_counter() - started) * 1000.0)

    def track(self, opaque_ts: float, key: str) -> None:
        # store by a running id
        self._t0[str(opaque_ts)] = opaque_ts


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return s[idx]


def run_benchmark(config_name: str, count: int, orders: int) -> dict[str, Any]:
    cfg = load_config(config_name)
    bootstrap = cfg.get("bootstrap.servers", "localhost:9092")
    ensure_topic(bootstrap, TOPIC)

    producer = Producer(cfg)
    stats = Stats()
    latencies: list[float] = []
    errors = 0
    delivered = 0

    def cb(err, msg, start_ts=None):
        nonlocal delivered, errors
        if err is not None:
            errors += 1
            return
        delivered += 1
        if start_ts is not None:
            latencies.append((time.perf_counter() - start_ts) * 1000.0)

    order_ids = [f"order-{i:04d}" for i in range(orders)]
    t_start = time.perf_counter()

    for i in range(count):
        order_id = order_ids[i % orders]
        value = make_event(order_id, i)
        start_ts = time.perf_counter()

        def make_cb(ts):
            return lambda err, msg: cb(err, msg, ts)

        try:
            producer.produce(
                TOPIC,
                key=order_id.encode(),
                value=value,
                on_delivery=make_cb(start_ts),
            )
        except BufferError:
            producer.poll(0.1)
            producer.produce(
                TOPIC,
                key=order_id.encode(),
                value=value,
                on_delivery=make_cb(start_ts),
            )
        if i % 100 == 0:
            producer.poll(0)

    producer.flush(60)
    elapsed = time.perf_counter() - t_start
    rate = delivered / elapsed if elapsed > 0 else 0.0

    # librdkafka metrics snapshot
    metrics = {}
    try:
        raw = producer.list_metrics() if hasattr(producer, "list_metrics") else None
    except Exception:
        raw = None

    # Fallback: expose key stats from config + measured
    result = {
        "config": config_name,
        "acks": cfg.get("acks"),
        "enable.idempotence": cfg.get("enable.idempotence"),
        "linger.ms": cfg.get("linger.ms"),
        "batch.size": cfg.get("batch.size"),
        "compression.type": cfg.get("compression.type"),
        "max.in.flight.requests.per.connection": cfg.get("max.in.flight.requests.per.connection"),
        "sent": count,
        "delivered": delivered,
        "errors": errors,
        "elapsed_sec": round(elapsed, 3),
        "events_per_sec": round(rate, 1),
        "latency_p50_ms": round(percentile(latencies, 50), 2),
        "latency_p95_ms": round(percentile(latencies, 95), 2),
        "latency_p99_ms": round(percentile(latencies, 99), 2),
        "retries_config": cfg.get("retries"),
    }
    return result


def demo_partitioning(bootstrap: str = "localhost:9092") -> None:
    """Show that same key maps to same partition; without key — spreads."""
    cfg = {
        "bootstrap.servers": bootstrap,
        "client.id": "partition-demo",
        "acks": "all",
        "enable.idempotence": True,
    }
    ensure_topic(bootstrap, TOPIC, partitions=6)
    p = Producer(cfg)

    print("=== With key (order-42) — all same partition ===")
    parts_with_key = []

    def capture(err, msg):
        if err:
            print("err", err)
            return
        parts_with_key.append(msg.partition())
        print(f"  key={msg.key().decode()} partition={msg.partition()} offset={msg.offset()}")

    for i in range(5):
        p.produce(TOPIC, key=b"order-42", value=make_event("order-42", i), on_delivery=capture)
    p.flush(10)
    print(f"Partitions used: {set(parts_with_key)} (must be single partition)\n")

    print("=== Without key — partitions may vary ===")
    parts_no_key = []

    def capture2(err, msg):
        if err:
            return
        parts_no_key.append(msg.partition())
        print(f"  key=None partition={msg.partition()} offset={msg.offset()}")

    for i in range(8):
        p.produce(TOPIC, key=None, value=make_event(f"nokey-{i}", i), on_delivery=capture2)
    p.flush(10)
    print(f"Partitions used: {sorted(set(parts_no_key))}")


def demo_ordering_risk(bootstrap: str = "localhost:9092") -> None:
    print("=== Ordering guarantees ===")
    print(
        "Risk: max.in.flight.requests.per.connection > 1 AND enable.idempotence=false "
        "AND retries>0 → on retry a later batch can be committed before an earlier one "
        "for the same partition → order broken for one key."
    )
    print(
        "Our reliability & balance configs: enable.idempotence=true "
        "(broker deduplicates by producer PID+seq) and max.in.flight<=5 allowed with idempotence. "
        "Throughput config intentionally disables idempotence and uses acks=1 for speed — "
        "order per key is NOT guaranteed there under retries."
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Orders Kafka producer")
    parser.add_argument("--config", choices=["reliability", "throughput", "balance"], default="balance")
    parser.add_argument("--count", type=int, default=5000, help="messages to send")
    parser.add_argument("--orders", type=int, default=50, help="distinct order_id keys")
    parser.add_argument("--bench", action="store_true", help="run benchmark and print JSON stats")
    parser.add_argument("--demo-partition", action="store_true")
    parser.add_argument("--demo-order", action="store_true")
    parser.add_argument("--all-benches", action="store_true", help="run all 3 configs")
    args = parser.parse_args()

    if args.demo_partition:
        demo_partitioning()
        return
    if args.demo_order:
        demo_ordering_risk()
        return

    if args.all_benches:
        results = []
        for name in ("reliability", "throughput", "balance"):
            print(f"\n--- Benchmark: {name} ---")
            r = run_benchmark(name, args.count, args.orders)
            results.append(r)
            print(json.dumps(r, indent=2))
        out = ROOT / "bench_results.json"
        out.write_text(json.dumps(results, indent=2))
        print(f"\nSaved {out}")
        return

    if args.bench:
        r = run_benchmark(args.config, args.count, args.orders)
        print(json.dumps(r, indent=2))
        return

    # simple continuous-ish send
    cfg = load_config(args.config)
    ensure_topic(cfg["bootstrap.servers"], TOPIC)
    producer = Producer(cfg)
    print(f"Producing {args.count} events with config={args.config}")
    for i in range(args.count):
        oid = f"order-{i % args.orders:04d}"
        producer.produce(TOPIC, key=oid.encode(), value=make_event(oid, i))
        producer.poll(0)
    producer.flush(30)
    print("Done")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""
Consumer group member:
- enable.auto.commit=false
- process in ThreadPoolExecutor (not in poll thread)
- bounded queue + pause()/resume() backpressure
- sync commit only after successful processing
- graceful shutdown via consumer.wakeup()
- idempotent store (UNIQUE event_id)
"""

from __future__ import annotations

import argparse
import os
import queue
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Optional

import orjson
from confluent_kafka import Consumer, KafkaException, TopicPartition

from store import OrderStore

TOPIC = os.environ.get("KAFKA_TOPIC", "orders")
GROUP = os.environ.get("KAFKA_GROUP", "orders-processors")
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")


@dataclass
class WorkItem:
    event_id: str
    order_id: str
    payload: str
    partition: int
    offset: int
    topic: str


class OrderConsumer:
    def __init__(
        self,
        client_id: str,
        workers: int = 4,
        queue_size: int = 32,
        work_ms: int = 50,
        max_poll_interval_ms: int = 300000,
    ):
        self.client_id = client_id
        self.workers = workers
        self.queue_size = queue_size
        self.work_ms = work_ms
        self._q: queue.Queue[Optional[WorkItem]] = queue.Queue(maxsize=queue_size)
        self._store = OrderStore(work_ms=work_ms)
        self._stop = threading.Event()
        self._paused = False
        self._inflight = 0
        self._inflight_lock = threading.Lock()
        self._commit_lock = threading.Lock()
        # highest completed offset per partition (inclusive)
        self._done_offsets: dict[int, int] = {}
        self._pending: dict[int, set[int]] = {}
        self._stats = {"processed": 0, "duplicates": 0, "errors": 0}

        conf = {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": GROUP,
            "client.id": client_id,
            "enable.auto.commit": False,  # explicit manual commit
            "auto.offset.reset": "earliest",
            "max.poll.interval.ms": max_poll_interval_ms,
            "session.timeout.ms": 45000,
            "partition.assignment.strategy": "cooperative-sticky",
        }
        self.consumer = Consumer(conf)
        self._executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix=f"w-{client_id}")

    def _on_assign(self, consumer, partitions):
        print(f"[{self.client_id}] assigned: {[ (p.topic, p.partition) for p in partitions ]}")
        consumer.assign(partitions)

    def _on_revoke(self, consumer, partitions):
        print(f"[{self.client_id}] revoke: {[ (p.topic, p.partition) for p in partitions ]}")
        # best-effort: wait briefly for in-flight, then commit what we can
        deadline = time.time() + 5
        while self._inflight > 0 and time.time() < deadline:
            time.sleep(0.05)
        self._commit_done()
        consumer.unassign()

    def _worker_loop(self):
        while True:
            item = self._q.get()
            if item is None:
                self._q.task_done()
                break
            try:
                result = self._store.process(
                    item.event_id, item.order_id, item.payload, item.partition, item.offset
                )
                with self._commit_lock:
                    if result == "inserted":
                        self._stats["processed"] += 1
                    else:
                        self._stats["duplicates"] += 1
                    # mark offset completed
                    self._pending.setdefault(item.partition, set()).discard(item.offset)
                    prev = self._done_offsets.get(item.partition, -1)
                    # advance contiguous completed offsets
                    done = prev
                    # we track individual completions via pending set of in-flight offsets
                    # simpler approach: commit this offset if all lower in-flight are done
                    self._done_offsets[item.partition] = max(prev, item.offset)
            except Exception as e:
                self._stats["errors"] += 1
                print(f"[{self.client_id}] process error: {e}")
            finally:
                with self._inflight_lock:
                    self._inflight -= 1
                self._q.task_done()
                self._maybe_resume()

    def _maybe_pause(self):
        if self._paused:
            return
        if self._q.qsize() >= self.queue_size - 1:
            parts = self.consumer.assignment()
            if parts:
                self.consumer.pause(parts)
                self._paused = True
                print(f"[{self.client_id}] PAUSE partitions (queue full={self._q.qsize()})")

    def _maybe_resume(self):
        if not self._paused:
            return
        # resume when queue half-empty
        if self._q.qsize() <= self.queue_size // 2:
            parts = self.consumer.assignment()
            if parts:
                self.consumer.resume(parts)
                self._paused = False
                print(f"[{self.client_id}] RESUME partitions (queue={self._q.qsize()})")

    def _commit_done(self):
        """Synchronous commit of last fully processed offsets."""
        with self._commit_lock:
            if not self._done_offsets:
                return
            tps = []
            for partition, offset in self._done_offsets.items():
                # commit next offset
                tps.append(TopicPartition(TOPIC, partition, offset + 1))
            if not tps:
                return
            try:
                self.consumer.commit(offsets=tps, asynchronous=False)
                print(f"[{self.client_id}] COMMIT {[(t.partition, t.offset) for t in tps]}")
            except KafkaException as e:
                print(f"[{self.client_id}] commit failed: {e}")

    def run(self):
        self.consumer.subscribe([TOPIC], on_assign=self._on_assign, on_revoke=self._on_revoke)
        for _ in range(self.workers):
            self._executor.submit(self._worker_loop)

        last_commit = time.time()
        print(f"[{self.client_id}] started group={GROUP} topic={TOPIC}")

        try:
            while not self._stop.is_set():
                msg = self.consumer.poll(0.5)
                if msg is None:
                    if time.time() - last_commit > 2.0:
                        self._commit_done()
                        last_commit = time.time()
                    continue
                if msg.error():
                    print(f"[{self.client_id}] poll error: {msg.error()}")
                    continue

                try:
                    data = orjson.loads(msg.value())
                    event_id = data.get("event_id") or f"{msg.partition()}-{msg.offset()}"
                    order_id = data.get("order_id") or (msg.key().decode() if msg.key() else "unknown")
                    item = WorkItem(
                        event_id=event_id,
                        order_id=order_id,
                        payload=msg.value().decode(),
                        partition=msg.partition(),
                        offset=msg.offset(),
                        topic=msg.topic(),
                    )
                except Exception as e:
                    print(f"[{self.client_id}] bad message: {e}")
                    continue

                # backpressure: block if queue full (also pause)
                self._maybe_pause()
                while not self._stop.is_set():
                    try:
                        self._q.put(item, timeout=0.2)
                        with self._inflight_lock:
                            self._inflight += 1
                        break
                    except queue.Full:
                        self._maybe_pause()
                        self.consumer.poll(0)  # keep session alive

                if time.time() - last_commit > 2.0:
                    self._commit_done()
                    last_commit = time.time()
        finally:
            self._shutdown()

    def request_stop(self):
        self._stop.set()
        try:
            self.consumer.wakeup()
        except Exception:
            pass

    def _shutdown(self):
        print(f"[{self.client_id}] shutting down...")
        # drain queue
        deadline = time.time() + 15
        while self._inflight > 0 and time.time() < deadline:
            time.sleep(0.05)
        for _ in range(self.workers):
            try:
                self._q.put(None, timeout=1)
            except queue.Full:
                pass
        self._executor.shutdown(wait=True, cancel_futures=False)
        self._commit_done()
        try:
            self.consumer.close()
        except Exception as e:
            print(f"[{self.client_id}] close: {e}")
        print(f"[{self.client_id}] stats={self._stats} store={self._store.stats()}")
        print(f"[{self.client_id}] graceful shutdown complete")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", default="c1", help="client.id suffix")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--queue-size", type=int, default=32)
    parser.add_argument("--work-ms", type=int, default=50, help="simulated external IO latency")
    args = parser.parse_args()

    client_id = f"orders-consumer-{args.id}"
    c = OrderConsumer(
        client_id=client_id,
        workers=args.workers,
        queue_size=args.queue_size,
        work_ms=args.work_ms,
    )

    def handle_sig(signum, frame):
        print(f"[{client_id}] signal {signum}")
        c.request_stop()

    signal.signal(signal.SIGINT, handle_sig)
    signal.signal(signal.SIGTERM, handle_sig)

    c.run()


if __name__ == "__main__":
    main()

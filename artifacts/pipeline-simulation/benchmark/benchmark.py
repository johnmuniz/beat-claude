"""
Measures ingestion throughput and end-to-end latency (produce → Redis aggregate visible).

Usage:
  python benchmark/benchmark.py --rate 5000 --duration 20
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import redis
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "producer"))

from event_generator import partition_key  # noqa: E402


import utils.transport
import utils.session
def _iso_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def build_probe_event(tenant_id: str) -> dict:
    uid = f"bench_{uuid.uuid4().hex[:8]}"
    return {
        "event_id": str(uuid.uuid4()),
        "tenant_id": tenant_id,
        "anonymous_id": uid,
        "user_id": None,
        "device_id": f"dev_{uuid.uuid4().hex[:8]}",
        "session_id": f"sess_{uuid.uuid4().hex[:8]}",
        "event_name": "benchmark_probe",
        "event_ts": _iso_now(),
        "properties": {},
        "context": {"sdk_version": "bench"},
        "idempotency_key": str(uuid.uuid4()),
    }


def wait_for_redis_count(r: redis.Redis, key: str, min_count: int, timeout: float) -> float | None:
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        val = r.hget(key, "benchmark_probe")
        if val and int(val) >= min_count:
            return time.monotonic() - start
        time.sleep(0.01)
    return None


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="analytics.events")
    parser.add_argument("--redis", default="redis://localhost:6379/0")
    parser.add_argument("--rate", type=float, default=5000.0)
    parser.add_argument("--duration", type=float, default=20.0)
    args = parser.parse_args()

    try:
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap,
            acks="all",
            linger_ms=5,
            batch_size=65536,
            compression_type="lz4",
            value_serializer=lambda v: json.dumps(v).encode(),
            key_serializer=lambda k: k,
        )
    except NoBrokersAvailable:
        print("Kafka not available")
        raise SystemExit(1)

    r = redis.from_url(args.redis, decode_responses=True)
    tenant_id = "tenant_brief"
    interval = 1.0 / args.rate
    end = time.monotonic() + args.duration
    sent = 0
    latencies: list[float] = []

    print(f"Benchmark rate={args.rate}/sec duration={args.duration}s")

    while time.monotonic() < end:
        t0 = time.monotonic()
        event = build_probe_event(tenant_id)
        minute_bucket = event["event_ts"][:16]
        agg_key = f"t:{tenant_id}:agg:minute:{minute_bucket}"
        before = int(r.hget(agg_key, "benchmark_probe") or 0)

        producer.send(args.topic, key=partition_key(event), value=event)
        producer.flush()

        latency = wait_for_redis_count(r, agg_key, before + 1, timeout=5.0)
        if latency is not None:
            latencies.append(latency)

        sent += 1
        if sent % 1000 == 0:
            print(f"sent={sent}")

        elapsed = time.monotonic() - t0
        sleep_for = interval - elapsed
        if sleep_for > 0:
            time.sleep(sleep_for)

    producer.flush()
    elapsed_total = args.duration
    print("\n--- Results ---")
    print(f"events_sent: {sent} [Benchmarked]")
    print(f"throughput_avg: {sent/elapsed_total:.1f} events/sec [Benchmarked]")
    if latencies:
        print(f"latency_p50: {statistics.median(latencies)*1000:.1f} ms [Benchmarked]")
        print(f"latency_p99: {sorted(latencies)[int(len(latencies)*0.99)-1]*1000:.1f} ms [Benchmarked]")
    else:
        print("latency: no samples (is stream-processor running?) [Observed]")


if __name__ == "__main__":
    main()

"""
Event generator simulating martech SDK traffic.

Default rate: 580 events/sec (50M/day). Use --rate and --duration for scaled runs.
Partition key mirrors production: tenant_id + hash bucket.
"""

from __future__ import annotations

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

TENANTS = [f"tenant_{i:04d}" for i in range(500)]
EVENT_NAMES = [
    "page_view",
    "page_view_pricing",
    "button_click",
    "form_submit",
    "identify",
    "campaign_open",
]


def _iso_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def build_event(tenant_id: str, skew_tenant: str | None) -> dict:
    tid = skew_tenant or tenant_id
    anon = f"anon_{uuid.uuid4().hex[:12]}"
    user_id = anon if random.random() > 0.3 else f"user_{uuid.uuid4().hex[:8]}"
    return {
        "event_id": str(uuid.uuid4()),
        "tenant_id": tid,
        "anonymous_id": anon,
        "user_id": user_id if user_id.startswith("user_") else None,
        "device_id": f"dev_{uuid.uuid4().hex[:8]}",
        "session_id": f"sess_{uuid.uuid4().hex[:8]}",
        "event_name": random.choice(EVENT_NAMES),
        "event_ts": _iso_now(),
        "properties": {"url": "/pricing", "campaign_id": f"cmp_{random.randint(1, 50)}"},
        "context": {"sdk_version": "2.4.1"},
        "idempotency_key": None,
    }


def partition_key(event: dict) -> bytes:
    user_key = event.get("user_id") or event.get("anonymous_id")
    bucket = hash(user_key) % 16
    return f"{event['tenant_id']}:{bucket}".encode()


def run(bootstrap: str, topic: str, rate: float, duration: float, skew: float) -> None:
    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            acks="all",
            linger_ms=5,
            batch_size=32768,
            compression_type="lz4",
            key_serializer=lambda k: k,
            value_serializer=lambda v: json.dumps(v).encode(),
        )
    except NoBrokersAvailable:
        print("Kafka not reachable. Start docker compose first.")
        raise SystemExit(1)

    hot_tenant = TENANTS[0]
    interval = 1.0 / rate
    end = time.monotonic() + duration
    sent = 0
    start = time.monotonic()

    print(f"Generating rate={rate}/sec duration={duration}s topic={topic} skew={skew}")

    while time.monotonic() < end:
        tick_start = time.monotonic()
        skew_tid = hot_tenant if random.random() < skew else None
        event = build_event(random.choice(TENANTS), skew_tid)
        producer.send(topic, key=partition_key(event), value=event)
        sent += 1

        if sent % 5000 == 0:
            elapsed = time.monotonic() - start
            print(f"sent={sent} effective_rate={sent/elapsed:.1f}/sec")

        elapsed_tick = time.monotonic() - tick_start
        sleep_for = interval - elapsed_tick
        if sleep_for > 0:
            time.sleep(sleep_for)

    producer.flush()
    elapsed = time.monotonic() - start
    print(f"Done sent={sent} avg_rate={sent/elapsed:.1f}/sec")


def main() -> None:
    parser = argparse.ArgumentParser(description="Martech event load generator")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="analytics.events")
    parser.add_argument("--rate", type=float, default=580.0, help="Events per second (50M/day ≈ 580)")
    parser.add_argument("--duration", type=float, default=30.0, help="Run duration seconds")
    parser.add_argument("--skew", type=float, default=0.05, help="Fraction to hot tenant")
    args = parser.parse_args()
    run(args.bootstrap, args.topic, args.rate, args.duration, args.skew)


if __name__ == "__main__":
    main()

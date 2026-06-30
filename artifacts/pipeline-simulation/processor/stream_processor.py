"""
Flink-like streaming pipeline mock.

Consumes canonical events from Kafka, deduplicates by (tenant_id, event_id),
maintains session boundaries, evaluates a sample segment rule, and writes
segment membership + per-minute aggregates to Redis.
"""

from __future__ import annotations

import json
import os
import signal
import sys
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import redis
from kafka import KafkaConsumer

SESSION_GAP_SECONDS = 30 * 60
DEDUP_TTL_SECONDS = 72 * 3600


@dataclass
class SessionState:
    session_id: str
    last_event_ts: float
    event_count: int = 0


@dataclass
class ProcessorState:
    seen_events: dict[str, float] = field(default_factory=dict)
    sessions: dict[str, SessionState] = field(default_factory=dict)
    pricing_views: dict[str, int] = field(default_factory=lambda: defaultdict(int))


running = True


def _handle_signal(signum: int, frame: Any) -> None:
    global running
    running = False


def _parse_ts(event_ts: str) -> float:
    return datetime.fromisoformat(event_ts.replace("Z", "+00:00")).timestamp()


def _session_key(tenant_id: str, user_key: str) -> str:
    return f"{tenant_id}:{user_key}"


def _dedup_key(tenant_id: str, event_id: str) -> str:
    return f"{tenant_id}:{event_id}"


def _prune_dedup(state: ProcessorState, now: float) -> None:
    cutoff = now - DEDUP_TTL_SECONDS
    expired = [k for k, ts in state.seen_events.items() if ts < cutoff]
    for k in expired:
        del state.seen_events[k]


def _update_session(state: ProcessorState, tenant_id: str, user_key: str, event_ts: float) -> str:
    key = _session_key(tenant_id, user_key)
    existing = state.sessions.get(key)
    if existing and (event_ts - existing.last_event_ts) <= SESSION_GAP_SECONDS:
        existing.last_event_ts = event_ts
        existing.event_count += 1
        return existing.session_id

    session_id = f"sess_{int(event_ts)}_{user_key[:8]}"
    state.sessions[key] = SessionState(session_id=session_id, last_event_ts=event_ts, event_count=1)
    return session_id


def _evaluate_segment(state: ProcessorState, tenant_id: str, user_key: str, event_name: str) -> bool:
    """Segment: viewed pricing page at least 2 times (simulates CEP rule)."""
    if event_name == "page_view_pricing":
        composite = f"{tenant_id}:{user_key}"
        state.pricing_views[composite] += 1
        return state.pricing_views[composite] >= 2
    return state.pricing_views.get(f"{tenant_id}:{user_key}", 0) >= 2


def _write_redis(r: redis.Redis, tenant_id: str, event: dict[str, Any], session_id: str, in_segment: bool) -> None:
    minute_bucket = event["event_ts"][:16]  # YYYY-MM-DDTHH:MM
    user_key = event.get("user_id") or event.get("anonymous_id")

    pipe = r.pipeline()
    pipe.hincrby(f"t:{tenant_id}:agg:minute:{minute_bucket}", event["event_name"], 1)
    pipe.hincrby(f"t:{tenant_id}:agg:minute:{minute_bucket}", "_total", 1)
    pipe.set(f"t:{tenant_id}:sess:{user_key}", session_id, ex=SESSION_GAP_SECONDS * 2)

    if in_segment:
        pipe.sadd(f"t:{tenant_id}:seg:pricing_intent", user_key)
    pipe.execute()


def process_event(state: ProcessorState, r: redis.Redis, raw: bytes) -> bool:
    event = json.loads(raw)
    tenant_id = event["tenant_id"]
    event_id = event["event_id"]
    user_key = event.get("user_id") or event.get("anonymous_id")

    dedup = _dedup_key(tenant_id, event_id)
    now = time.time()
    if dedup in state.seen_events:
        return False

    state.seen_events[dedup] = now
    event_ts = _parse_ts(event["event_ts"])
    session_id = _update_session(state, tenant_id, user_key, event_ts)
    in_segment = _evaluate_segment(state, tenant_id, user_key, event["event_name"])
    _write_redis(r, tenant_id, event, session_id, in_segment)
    return True


def main() -> None:
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    topic = os.environ.get("KAFKA_TOPIC", "analytics.events")
    group = os.environ.get("CONSUMER_GROUP", "pipeline-sim-v1")
    redis_url = os.environ.get("REDIS_URL", "redis://localhost:6379/0")

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        group_id=group,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda m: m,
    )
    r = redis.from_url(redis_url, decode_responses=True)
    state = ProcessorState()
    processed = 0
    deduped = 0

    print(f"Processor started topic={topic} group={group}", flush=True)

    while running:
        records = consumer.poll(timeout_ms=1000, max_records=500)
        if not records:
            continue

        for _tp, messages in records.items():
            for msg in messages:
                if process_event(state, r, msg.value):
                    processed += 1
                else:
                    deduped += 1

        if processed % 1000 == 0 and processed > 0:
            _prune_dedup(state, time.time())
            print(f"processed={processed} deduped={deduped}", flush=True)

    consumer.close()
    print(f"Shutdown processed={processed} deduped={deduped}", flush=True)


if __name__ == "__main__":
    main()

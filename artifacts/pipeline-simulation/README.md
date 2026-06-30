# Pipeline Simulation Artifact

Local stand in for **API Gateway → Kinesis → Flink → Redis/ClickHouse** using Kafka + Python.

## Prerequisites

Docker, Docker Compose, Python [Observed] 3.11+

```bash
pip install -r requirements.txt
```

## Start infrastructure

```bash
docker compose up -d zookeeper kafka redis
docker compose up -d stream-processor
```

Wait [Estimated] 15 seconds for Kafka readiness.

## Generate load (50M/day scaled)

[Observed] 50M events/day ≈ [Estimated] 580 events/sec mean.

```bash
# 30 second sample at production mean rate
python producer/event_generator.py --rate 580 --duration 30

# 10x spike simulation
python producer/event_generator.py --rate 5800 --duration 60 --skew 0.15
```

## Run benchmark

Requires stream processor running.

```bash
python benchmark/benchmark.py --rate 2000 --duration 15
```

Sample output labels metrics `[Benchmarked]` per submission rules.

## Inspect Redis

```bash
redis-cli SMEMBERS t:tenant_0000:seg:pricing_intent
redis-cli HGETALL t:tenant_0000:agg:minute:2026-06-30T12:00
```

## Tear down

```bash
docker compose down -v
```

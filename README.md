# Beat Claude — Real-Time Analytics Pipeline Submission

Engineering challenge deliverable for a production grade martech analytics rebuild on AWS.

## Contents

| Path | Description |
|------|-------------|
| [docs/analytics-pipeline-design.md](docs/analytics-pipeline-design.md) | Main written report (4 page target): architecture, migration, observability, trade offs, evidence log |
| [artifacts/pipeline-simulation/](artifacts/pipeline-simulation/) | Runnable Docker Compose + Python load generator, stream processor, benchmark |

## Quick start (artifact)

```bash
cd artifacts/pipeline-simulation
pip install -r requirements.txt
docker compose up -d
python producer/event_generator.py --rate 580 --duration 30
python benchmark/benchmark.py --rate 2000 --duration 15
```

## Design headline

SDK unchanged → API Gateway + Kinesis → Managed Flink → ClickHouse + Redis → dashboards under [Observed] 5 seconds, with shadow migration and dual write cutover.

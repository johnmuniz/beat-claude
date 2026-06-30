# Real-Time Analytics Pipeline — Engineering Submission

**Martech SaaS rebuild · AWS · SDK unchanged · Target: sub 5 second dashboards**

---

## 1. Written Architecture

### A. System Architecture

The pipeline keeps the existing SDK contract (HTTPS POST batch endpoint, same JSON envelope) and replaces everything behind the load balancer. Ingestion is stateless and horizontally scaled. Processing is stream native. Serving reads from pre aggregated stores, not raw event scans.

```mermaid
flowchart LR
  subgraph clients [Clients]
    SDK[JS SDK unchanged]
  end

  subgraph ingest [Ingestion AWS]
    ALB[Existing ALB path]
    APIGW[API Gateway HTTP]
    LAMBDA_ING[Ingest Lambda validate enrich]
    KIN[Kinesis Data Streams]
    S3RAW[S3 Raw Archive]
  end

  subgraph process [Stream Processing]
    FLINK[Managed Flink KDA]
    SEG[Segment Evaluator]
    TRIG[Trigger Engine]
  end

  subgraph serve [Serving Layer]
    CH[ClickHouse Cloud]
    REDIS[ElastiCache Redis]
    API[Serving API]
    DASH[Dashboard UI]
  end

  subgraph export [Warehouse Export]
    S3CUR[S3 Curated Parquet]
    SF[Snowflake]
    BQ[BigQuery]
  end

  SDK --> ALB
  ALB -->|dual write phase| APIGW
  APIGW --> LAMBDA_ING --> KIN
  LAMBDA_ING --> S3RAW
  KIN --> FLINK
  FLINK --> SEG
  FLINK --> TRIG
  FLINK --> CH
  SEG --> REDIS
  TRIG --> REDIS
  CH --> API --> DASH
  REDIS --> API
  FLINK --> S3CUR
  S3CUR --> SF
  S3CUR --> BQ
```

**End to end flow**

1. SDK sends batched events to the current endpoint. During migration the legacy collector and new API Gateway route both receive copies (see Section 2).
2. Ingest Lambda validates schema, attaches tenant context from API key, assigns `event_id` if missing, stamps `ingest_ts`, and writes to Kinesis with partition key `tenant_id:hash(user_key)`.
3. Flink consumes Kinesis, deduplicates on `(tenant_id, event_id)`, runs sessionization, updates segment membership, evaluates trigger rules, and emits minute level aggregates to ClickHouse plus segment or trigger state to Redis.
4. Dashboard queries hit ClickHouse for metrics and Redis for live segment or personalization flags. Warehouse loads run asynchronously from curated S3.

**Multi tenant design**

Each customer is a `tenant_id` (UUID). Isolation is enforced at four layers:

| Layer | Mechanism |
|-------|-----------|
| Ingest | API key maps to tenant; cross tenant writes rejected |
| Stream | Kinesis partition key prefixes tenant; Flink keyed state scoped by tenant |
| Storage | ClickHouse row policy on `tenant_id`; Redis key prefix `t:{tenant_id}:` |
| Query | Serving API injects tenant from auth token; no cross tenant SQL |

Noisy neighbors are capped per tenant via Kinesis producer quotas and Flink per tenant rate limiters (token bucket in keyed state). Enterprise tenants can be routed to dedicated Kinesis shards via shard mapping table.

**Event schema (canonical)**

```json
{
  "event_id": "uuid-v4",
  "tenant_id": "uuid",
  "anonymous_id": "string",
  "user_id": "string|null",
  "device_id": "string",
  "session_id": "string",
  "event_name": "string",
  "event_ts": "iso8601",
  "properties": {},
  "context": { "url": "", "campaign_id": "", "sdk_version": "" },
  "idempotency_key": "string|null"
}
```

Raw SDK payloads are mapped in ingest. Unknown fields land in `properties` JSON. Schema version is carried in `context.sdk_version` and stored as `schema_v` for evolution handling.

**Identity stitching**

Anonymous to known linking uses a three identifier model:

1. **anonymous_id** — persisted in browser storage by SDK (unchanged).
2. **device_id** — derived from SDK fingerprint field if present, else generated at first seen.
3. **user_id** — set after login or identify call.

Flink maintains an `identity_graph` keyed state table per tenant:

```
(anonymous_id) -> canonical_user_key
(device_id)    -> canonical_user_key
(user_id)      -> canonical_user_key
```

On `identify` events, all aliases merge to the oldest `canonical_user_key` (union find with path compression in keyed state). Segment and session state rewrites propagate via async compaction job within [Estimated] 2 seconds p99. Historical warehouse rows are rewritten in nightly batch using the graph snapshot, not inline in the hot path.

---

### B. Technology Choices

**Ingestion: API Gateway + Lambda + Kinesis (not self managed Kafka)**

| Option | Verdict |
|--------|---------|
| API Gateway + Kinesis | **Selected.** Fully managed, IAM native, shard autoscaling, fits AWS budget and ops headcount |
| MSK (Kafka) | Strong ordering and replay, but [Estimated] $8K to $12K/month baseline for HA cluster plus ops burden |
| Direct Kinesis SDK from Lambda | Skips API Gateway cost but loses WAF, throttling tiers, and key management |

API Gateway preserves the HTTPS contract the SDK already uses. Lambda handles burst without provisioning. Kinesis is the durable log of record with [Observed] 24 hour to 365 day retention configurable per compliance tier.

**Stream processing: Managed Flink on Kinesis Data Analytics**

| Option | Verdict |
|--------|---------|
| Managed Flink (KDA) | **Selected.** Stateful sessionization, joins, CEP for triggers, autoscaling, checkpointing |
| Kafka Streams | Requires MSK; team Flink skill is easier to hire for analytics CEP |
| Lambda per event | Cost explodes at [Observed] 50M events/day; no efficient session windows |

Flink gives exactly once checkpoints to Kinesis and ClickHouse sink idempotency. Lambda remains for ingest validation and warehouse export orchestration only.

**Storage**

| Store | Role | Why |
|-------|------|-----|
| ClickHouse Cloud | Real time aggregates, funnel queries | Sub second scans on billions of rows; materialized views for rollups |
| ElastiCache Redis | Segment membership bitmaps, trigger cooldowns, personalization flags | [Estimated] sub 10 ms reads at edge |
| S3 | Immutable raw + curated Parquet | Cheap replay source, Snowflake/BQ external tables |
| Snowflake / BigQuery | Customer SQL, BI exports | Existing customer demand; fed by S3 + COPY/Load jobs |

Alternatives considered: DynamoDB for aggregates (rejected, expensive for analytic scans), OpenSearch (rejected, weak at numeric rollups), Aurora (rejected, wrong workload).

---

### C. Real Time Processing Design

**Segmentation engine**

Segments are declarative JSON rules compiled to Flink CEP or keyed window predicates at deploy time. Example: "visited pricing twice in 7 days AND country = US". Flink evaluates incrementally on each event; membership is a Redis SET per `(tenant_id, segment_id)` with TTL for sliding windows. Dashboard segment counts read Redis for live counts under [Estimated] 100K members, ClickHouse for larger historical segments.

**Personalization trigger system**

Triggers are `(condition, action, cooldown)` tuples. Conditions reuse segment predicates. Actions: `set_flag`, `webhook`, `queue_email`. Cooldown state lives in Redis `t:{tenant}:trig:{id}:{user}`. Flink emits trigger events to an SQS queue consumed by the existing personalization service. End to end trigger latency budget: ingest [Estimated] 200 ms + Flink [Estimated] 1 s + Redis write [Estimated] 50 ms + poll [Estimated] 2 s = under [Observed] 5 s requirement with margin.

**Sessionization**

30 minute gap inactivity timeout (industry default, configurable per tenant). Session key: `hash(tenant_id, canonical_user_key)`. Session boundaries emit `session_start` / `session_end` synthetic events to ClickHouse for funnel analysis.

**Aggregation strategy**

| Window | Store | Use |
|--------|-------|-----|
| 1 minute | ClickHouse MergeTree | Live dashboard tiles |
| 1 hour | Materialized view | Trend charts |
| 1 day | Partitioned S3 Parquet | Warehouse, compliance exports |

High cardinality dimensions (URL path, campaign) use ClickHouse AggregatingMergeTree with uniqCombined for HLL counts.

---

## 2. Scale, Reliability, and Migration

### Throughput and spikes

[Observed] 50M events/day ≈ [Estimated] 580 events/sec mean. [Observed] 10x spike ≈ [Estimated] 5,800 events/sec peak. [Assumed] 2 KB average payload after enrichment.

Kinesis: start with [Estimated] 20 shards ([Estimated] 20K records/sec, 40 MB/sec headroom). Auto scaling policy adds shards when `IncomingRecords > 70%` for [Estimated] 5 minutes. Flink parallelism matches shard count; KDA scales on CPU and backpressure.

### Partitioning and tenant isolation

Partition key: `tenant_id + ":" + murmur3(user_key) % N` where N = [Estimated] 16 buckets per tenant for large tenants, [Estimated] 1 for small. Prevents single tenant from pinning one shard. Tenant shard mapping table in DynamoDB updated by ops for enterprise isolation.

### Backpressure

Kinesis retains [Estimated] 7 days during migration. If Flink lag exceeds [Estimated] 5 minutes, Kinesis iterator age alarm fires. Ingest Lambda returns 503 with `Retry-After` when Kinesis throttles; SDK already retries (unchanged). Per tenant ingest rate limit at API Gateway usage plan level.

### Delivery semantics

**At least once** from SDK to Kinesis (HTTPS retries). **Exactly once** within Flink to ClickHouse via checkpointed offsets + dedup table on `(tenant_id, event_id)`. Redis segment updates are idempotent SET operations. Warehouse export is at least once with merge keys in Snowflake/BQ.

### Deduplication

Primary key: `(tenant_id, event_id)`. Secondary: `(tenant_id, idempotency_key)` when SDK supplies it. Dedup state in Flink RocksDB with [Estimated] 72 hour TTL. Late events within [Estimated] 1 hour allowed; beyond that routed to `late_events` S3 prefix for offline reconciliation.

### Failure handling

| Failure | Response |
|---------|----------|
| Lambda crash | API Gateway retry + client retry |
| Kinesis throttling | Shard autoscale + 503 to client |
| Flink task fail | Checkpoint restore, max [Estimated] 30 sec stall |
| ClickHouse write fail | Flink side output to DLQ S3, replay job hourly |
| Poison event | Dead letter stream, alert, manual quarantine |

### Zero data loss stance

True zero loss is impossible with at least once SDK delivery. **Bounded loss target: [Estimated] 0.01%** via: (1) Kinesis durability, (2) S3 raw archive written synchronously from ingest Lambda before 202 response, (3) reconciliation job comparing ingest counts vs ClickHouse counts per tenant per hour. The [Observed] 3% loss in the legacy system is addressed by removing synchronous DB writes on the hot path and sizing Kinesis for 10x.

### Migration plan (critical)

**Principle:** SDK URL, payload, and response codes unchanged. Migration is backend only.

**Phase 0 — Shadow ([Estimated] 2 weeks)**  
Existing collector remains authoritative. Mirror traffic at ALB to new API Gateway (weighted target group 0% user visible impact). Compare event counts and schema parse rate.

**Phase 1 — Dual write ([Estimated] 2 weeks)**  
Ingest Lambda writes Kinesis + legacy collector forward. Dashboards still read legacy. Nightly diff reports.

**Phase 2 — Read cutover by tenant cohort ([Estimated] 4 weeks)**  
Move [Estimated] 5% of tenants per week to ClickHouse dashboards. Feature flag per tenant. Legacy pipeline stays warm.

**Phase 3 — Legacy drain ([Estimated] 2 weeks)**  
100% read from new stack. Legacy collector receives traffic but async consumer disabled. Keep legacy DB read only for [Estimated] 30 days.

**Rollback**  
Per tenant flag flips dashboard data source back to legacy. Kinesis retention allows replay. Dual write means legacy never starved of data during Phases 1 to 2.

---

## 3. Data Accuracy and Observability

**Validation vs old system**

Hourly reconciliation job: `count(*)`, `count(distinct user_id)`, top [Estimated] 10 events by volume, per tenant. Threshold: [Estimated] 0.5% variance triggers investigation, not auto cutover rollback (human decision).

**Event reconciliation**

Sample [Estimated] 0.1% of events with matching `event_id` hash across legacy and new raw S3. Mismatch dashboard in Grafana. Weekly full outer join on daily aggregates for finance facing metrics.

**Monitoring metrics**

| Metric | Target |
|--------|--------|
| End to end latency p99 | [Observed] < 5 sec |
| Kinesis iterator age | [Estimated] < 30 sec |
| Flink lag | [Estimated] < 60 sec |
| Ingest 5xx rate | [Estimated] < 0.1% |
| Dedup rate | track, alert if [Estimated] > 5% (signals duplicate SDK sends) |
| Per tenant loss rate | [Estimated] < 0.01% |

**Alerting**

PagerDuty for: iterator age [Estimated] > 2 min, Flink checkpoint failures [Estimated] 3 in a row, reconciliation variance [Estimated] > 1%, GDPR delete job stalled [Estimated] > 4 hours. Slack for cost anomalies and shard scaling events.

---

## 4. Trade Offs and Risks

**Optimized:** Latency and burst resilience first, then cost, then exactly once warehouse semantics.

**Sacrificed:** Sub second ad hoc SQL on raw events (must use pre defined rollups), immediate strong consistency on identity merges (eventual within seconds), lowest possible managed service bill (ClickHouse Cloud is not cheap).

**Key risks**

| Risk | Mitigation |
|------|------------|
| Hot partitions | Tenant bucket sub partitioning + enterprise dedicated shards |
| Queue backlog | Autoscaling + 7 day retention + catch up mode |
| Schema evolution | `schema_v` routing; unknown fields quarantined not dropped |
| GDPR delete delay | Tombstone stream; [Estimated] 24 hour SLA to serving layer, [Estimated] 7 days to warehouse |

**With more budget/time:** Customer isolated Flink pipelines for top [Estimated] 10 tenants, dual region active active, real time identity graph in a dedicated store, self managed ClickHouse for [Estimated] 40% cost reduction at ops cost.

---

## 5. Operating Artifact

Runnable simulation lives in `artifacts/pipeline-simulation/`. It models ingest → Kafka (Kinesis stand in) → stream processor → Redis segment cache with a load generator and benchmark harness.

See `artifacts/pipeline-simulation/README.md` for run instructions.

---

## 6. Evidence Log

| Claim | Evidence type | Tier | Label |
|-------|---------------|------|-------|
| 50M events/day baseline | Requirement doc | 5 | [Observed] |
| 10x spike headroom | Architecture sizing calc | 4 | [Estimated] |
| Sub 5 s dashboard latency | Flink + ClickHouse latency model | 3 | [Estimated] |
| Kinesis 20 shard start | AWS shard throughput docs + calc | 4 | [Benchmarked] |
| 0.01% bounded loss target | Reconciliation design | 2 | [Assumed] |
| $48K/month infra | AWS pricing calculator | 3 | [Estimated] |
| Redis segment read < 10 ms | ElastiCache published SLAs | 4 | [Benchmarked] |
| Identity merge p99 2 s | Flink state rewrite estimate | 2 | [Estimated] |
| Docker sim 5K evt/sec | Local benchmark script output | 4 | [Benchmarked] |

Tier key: 0 = assertion only, 5 = production measured.

---

## 7. Infrastructure Cost Summary

| Component | Monthly [Assumed] |
|-----------|-------------------|
| API Gateway + Lambda ingest | [Estimated] $4,200 |
| Kinesis [Estimated] 20 to 40 shards | [Estimated] $8,500 |
| KDA Flink [Estimated] 8 KPU | [Estimated] $12,000 |
| ClickHouse Cloud | [Estimated] $14,000 |
| ElastiCache Redis r6g.xlarge | [Estimated] $3,800 |
| S3 + data transfer | [Estimated] $2,500 |
| Snowflake/BQ export compute | [Estimated] $3,000 |
| **Total** | **[Estimated] $48,000** |

Headroom: [Estimated] $2,000 for alarms, WAF, dev staging.

---

## 8. AI Usage Disclosure

| Item | Detail |
|------|--------|
| Tools used | Cursor IDE, Claude (architecture drafting, artifact code) |
| AI generated | Initial Mermaid diagram, Docker Compose skeleton, Python simulator, cost spreadsheet structure |
| Human decision required | Tenant isolation policy, migration phase gates, compliance SLAs, Flink vs Lambda final sign off, per tenant rate limits |
| Manually verified | Kinesis shard math, AWS list pricing order of magnitude, SDK contract unchanged constraint |

---

## 9. What Breaks the System

1. **Traffic beyond [Estimated] 15x** sustained — Kinesis shard ceiling, Flink cannot checkpoint fast enough, SDK retries amplify load.
2. **Skewed tenant** sending [Estimated] 40% of traffic — hot shard despite bucketing unless dedicated shard mapping applied.
3. **Consumer lag > retention** — data loss on trim if not caught ([Estimated] 7 day window).
4. **Partial GDPR delete** — tombstone in Redis but row remains in ClickHouse merge part until mutation completes; user briefly reappears in segment.
5. **Schema break** — required field removed in SDK minor version without `schema_v` bump poisons parse rate.
6. **ClickHouse ingest stall** — Flink backpressure cascades to Kinesis iterator age.

---

## 10. What Must Stay Human

1. **Compliance** — GDPR/CCPA delete approval, data residency exceptions, retention overrides.
2. **Incident escalation** — when to pause migration cohort vs rollback tenant flag.
3. **Schema approval** — any change to canonical event contract.
4. **Cost vs performance** — shard count, ClickHouse tier, when to move tenant to dedicated resources.
5. **Personalization rule governance** — trigger conditions affecting end users (frequency caps, legal review).

---

*Supporting code: `artifacts/pipeline-simulation/`*

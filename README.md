# ArrowLog

> An Apache Arrow + DataFusion columnar temporal query engine for multimodal
> time-series data (scalars, text, and binary blobs) — built in production-grade
> Rust with a hexagonal architecture, GraphQL API, and full observability.

[![CI](https://github.com/ABHIJEET-MUNESHWAR/ArrowLog/actions/workflows/ci.yml/badge.svg)](https://github.com/ABHIJEET-MUNESHWAR/ArrowLog/actions/workflows/ci.yml)
[![Rust](https://img.shields.io/badge/rust-1.95%2B-orange.svg)](https://www.rust-lang.org)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](#license)
[![Stars](https://img.shields.io/github/stars/ABHIJEET-MUNESHWAR/ArrowLog?style=social)](https://github.com/ABHIJEET-MUNESHWAR/ArrowLog/stargazers)
[![Issues](https://img.shields.io/github/issues/ABHIJEET-MUNESHWAR/ArrowLog.svg)](https://github.com/ABHIJEET-MUNESHWAR/ArrowLog/issues)
[![Last commit](https://img.shields.io/github/last-commit/ABHIJEET-MUNESHWAR/ArrowLog.svg)](https://github.com/ABHIJEET-MUNESHWAR/ArrowLog/commits/main)

---

## Table of Contents

- [Why ArrowLog](#why-arrowlog)
- [Highlights](#highlights)
- [Architecture](#architecture)
  - [Crate Layout](#crate-layout)
  - [Ingest Flow](#ingest-flow)
  - [Query Flow](#query-flow)
- [Data Model](#data-model)
- [Quick Start](#quick-start)
- [GraphQL API](#graphql-api)
- [Demo Output](#demo-output)
- [Performance and Complexity](#performance-and-complexity)
- [Observability](#observability)
- [Resilience](#resilience)
- [Testing](#testing)
- [Docker](#docker)
- [Configuration](#configuration)
- [Web Console](#web-console)
- [Project Guidelines Coverage](#project-guidelines-coverage)
- [License](#license)

---

## Why ArrowLog

Physical-AI and robotics workloads produce dense, multimodal time-series: IMU
scalars, camera image blobs, and status labels, all indexed along one or more
timelines. ArrowLog stores this data **columnar** in Apache Arrow record
batches, **partitions** it along the time axis for pruned range scans, and
exposes both a **typed structured query** path and an **ad-hoc SQL** path
(via Apache DataFusion) over a single, consistent Arrow representation.

## Highlights

- **Columnar storage** — records are packed into Arrow `RecordBatch`es with a
  fixed 8-column schema; a single `datafusion` dependency guarantees one
  consistent Arrow version across the stack.
- **Partition pruning** — batches are partitioned by
  `time_point.div_euclid(partition_span)`; range queries seek a `BTreeMap`
  sub-range instead of scanning everything.
- **DataFusion SQL** — read-only `SELECT` / `WITH` statements run against a
  `MemTable` built from live partitions, with predicate/projection pushdown.
- **GraphQL over REST** — batch ingest mutation, structured + aggregate + SQL
  queries, and a live ingest-event subscription (CQRS read side).
- **Hexagonal & composable** — pure domain types, ports/adapters, and a thin
  composition root; the engine depends on traits, never frameworks.
- **Production hardening** — timeouts, retries with jittered backoff, a circuit
  breaker, and a token-bucket rate limiter guard every I/O boundary.
- **Observability** — structured `tracing` spans + Prometheus metrics on every
  request and background task.

## Architecture

ArrowLog follows a ports-and-adapters (hexagonal) design across seven crates.
Dependencies point **inward**: the domain and engine never depend on web or
storage frameworks.

### Crate Layout

```mermaid
flowchart TD
    types[arrowlog-types<br/>pure domain, no IO]
    resilience[arrowlog-resilience<br/>clock, timeout, retry, breaker, rate limit]
    core[arrowlog-core<br/>ports and engine]
    infra[arrowlog-infra<br/>Arrow store, DataFusion, event bus]
    api[arrowlog-api<br/>async-graphql schema]
    node[arrowlog-node<br/>CLI, HTTP server, telemetry]

    types --> core
    resilience --> core
    core --> infra
    types --> infra
    core --> api
    types --> api
    infra --> node
    api --> node
```

### Ingest Flow

```mermaid
flowchart LR
    client[GraphQL client] -->|ingest mutation| api[MutationRoot]
    api --> engine[IngestEngine]
    engine -->|rate limit| limiter[Token bucket]
    engine -->|retry plus timeout| store[ArrowRecordStore]
    store -->|partition by time| batches[Arrow RecordBatches]
    engine -->|publish| bus[BroadcastEventBus]
    bus -->|stream| subscribers[Subscription clients]
```

### Query Flow

```mermaid
flowchart LR
    client[GraphQL client] --> query[QueryRoot]
    query -->|structured| service[QueryService]
    service -->|pruned range| store[ArrowRecordStore]
    query -->|SQL| executor[DataFusionQueryExecutor]
    executor -->|MemTable snapshot| datafusion[DataFusion engine]
    datafusion --> store
```

## Data Model

Every record is a single `(entity_path, timeline, time_point, component, value)`
tuple. The Arrow table `records` has eight columns:

| Column | Arrow type | Notes |
|---|---|---|
| `entity_path` | `Utf8` | e.g. `/robot/imu` |
| `timeline` | `Utf8` | e.g. `log_time` |
| `time_point` | `Int64` | partition key source |
| `component` | `Utf8` | e.g. `accel_x` |
| `value_kind` | `Utf8` | `scalar` \| `text` \| `blob` |
| `scalar` | `Float64` (nullable) | set when kind = scalar |
| `text` | `Utf8` (nullable) | set when kind = text |
| `blob_len` | `Int64` (nullable) | length of binary payload |

## Quick Start

```bash
# Run the built-in multimodal demo (ingest + range + stats + SQL).
cargo run -p arrowlog-node -- demo --steps 3000

# Start the GraphQL server (playground at http://127.0.0.1:8080/graphql).
cargo run -p arrowlog-node -- serve --port 8080
```

## GraphQL API

```graphql
# Ingest a batch of multimodal records.
mutation {
  ingest(records: [
    { entityPath: "/robot/imu", timeline: "log_time", timePoint: 1, component: "accel_x", scalar: 1.5 }
    { entityPath: "/robot/state", timeline: "log_time", timePoint: 1, component: "status", text: "active" }
  ]) { appended newEntities }
}

# Structured, partition-pruned range query.
query {
  rangeQuery(input: { entityPath: "/robot/imu", timeline: "log_time", start: 0, end: 100 }) {
    timePoint component valueKind scalar
  }
}

# Ad-hoc SQL via DataFusion (read-only).
query {
  sql(statement: "SELECT component, COUNT(*) AS n FROM records GROUP BY component") {
    component
  }
}

# Live ingest events (CQRS read side).
subscription {
  ingestEvents { kind count entityPath reason at }
}
```

## Demo Output

Real output from `cargo run -p arrowlog-node -- demo --steps 3000 --image-bytes 256`:

```text
== ArrowLog demo ==
generated records : 9000
appended          : 9000 (3 new entities)
store             : 9000 rows, 3 entities, 1 timelines, 1 partitions
range query rows  : 100
accel_x stats     : count=3000 min=-9.999 max=9.997 mean=-0.208
sql group rows    : 3
```

## Performance and Complexity

| Operation | Complexity | Notes |
|---|---|---|
| `append` batch of n | O(n + P log P) | group by partition, `BTreeMap` insert (P = partitions touched) |
| `range_query` | O(log P + m) | `BTreeMap` sub-range seek + scan of m matching rows in pruned partitions |
| `scalar_stats` | O(m) | single pass over the pruned range |
| `sql` | ~O(rows) | DataFusion vectorized scan with predicate/projection pushdown |
| partition lookup | O(1) | `div_euclid(partition_span)` |

Benchmarks live in [`crates/arrowlog-node/benches/query_bench.rs`](crates/arrowlog-node/benches/query_bench.rs)
and run with `criterion`:

```bash
cargo bench -p arrowlog-node
```

## Observability

- **Tracing**: structured spans; JSON output with `--log-json` (or
  `ARROWLOG_LOG_JSON=1`).
- **Metrics**: Prometheus exposition at `GET /metrics`
  (ingest/query counters). Scrape config in
  [`monitoring/prometheus.yml`](monitoring/prometheus.yml).
- **Health**: `GET /health/live` and `GET /health/ready`.

## Resilience

The `arrowlog-resilience` crate provides a `Clock` abstraction (real +
manual for tests), `with_timeout`, `retry_if` with equal-jitter backoff, a
`CircuitBreaker`, and a token-bucket `RateLimiter`. The ingest path composes
rate-limiting, retry, and timeout around every store write.

## Testing

83 tests across unit, integration, and property suites — all green.

| Crate | Tests |
|---|---|
| arrowlog-types | 16 |
| arrowlog-resilience | 13 |
| arrowlog-core | 16 |
| arrowlog-infra | 20 |
| arrowlog-api | 7 |
| arrowlog-node | 11 |
| **Total** | **83** |

<details>
<summary>Raw test output</summary>

```text
test result: ok. 16 passed; 0 failed  (arrowlog-types)
test result: ok. 13 passed; 0 failed  (arrowlog-resilience)
test result: ok. 16 passed; 0 failed  (arrowlog-core)
test result: ok. 20 passed; 0 failed  (arrowlog-infra)
test result: ok.  7 passed; 0 failed  (arrowlog-api)
test result: ok. 11 passed; 0 failed  (arrowlog-node)
```
</details>

```bash
cargo test --workspace --all-features
```

## Docker

```bash
# Build and run the server.
docker compose up --build arrowlog

# With Prometheus monitoring.
docker compose --profile monitoring up --build
```

## Configuration

All flags have environment-variable equivalents:

| Flag | Env | Default |
|---|---|---|
| `--host` | `ARROWLOG_HOST` | `127.0.0.1` |
| `--port` | `ARROWLOG_PORT` | `8080` |
| `--partition-span` | `ARROWLOG_PARTITION_SPAN` | `1000000` |
| `--event-capacity` | `ARROWLOG_EVENT_CAPACITY` | `1024` |
| `--log-json` | `ARROWLOG_LOG_JSON` | `false` |

## Web Console

A minimal React + Vite + TypeScript console lives in [`frontend/`](frontend/):
live store statistics, a scalar-record ingest form, and an ad-hoc DataFusion SQL
query box with a results table, all wired to the GraphQL API. See
[`frontend/README.md`](frontend/README.md).

```bash
cd frontend && npm install && npm run dev   # proxies /graphql -> :8080
```

## Project Guidelines Coverage

See [EVALUATION.md](EVALUATION.md) for a point-by-point self-assessment against
all 28 engineering guidelines.

## License

Dual-licensed under MIT or Apache-2.0, at your option.

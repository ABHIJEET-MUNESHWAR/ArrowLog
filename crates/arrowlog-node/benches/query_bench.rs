//! Criterion benchmarks for ArrowLog's ingest and query hot paths.
//!
//! Complexity notes:
//! - `append`     : O(n) over the batch; partition insertion is O(P) with a
//!   BTreeMap seek (P = partitions touched).
//! - `range_query`: O(log P + m) where P = partitions and m = rows scanned in
//!   the pruned partition range (partition pruning avoids a full scan).
//! - `sql`        : DataFusion plan + vectorized scan over the projected
//!   columns, ~O(rows) with columnar batching.

use std::sync::Arc;

use arrowlog_core::{EngineConfig, IngestEngine, QueryService};
use arrowlog_infra::{
    generate, ArrowRecordStore, BroadcastEventBus, DataFusionQueryExecutor, GeneratorPlan,
};
use arrowlog_resilience::{RateLimiter, SystemClock};
use arrowlog_types::{ComponentName, EntityPath, RangeQuery, TimePoint, TimeRange, Timeline};
use criterion::{criterion_group, criterion_main, BatchSize, Criterion};
use tokio::runtime::Runtime;

fn build(cfg: EngineConfig) -> (IngestEngine, QueryService, Arc<ArrowRecordStore>) {
    let store = Arc::new(ArrowRecordStore::new(cfg.partition_span));
    let bus = Arc::new(BroadcastEventBus::new(64));
    let limiter = RateLimiter::new(1e12, 1e12, Arc::new(SystemClock::new()));
    let engine = IngestEngine::new(store.clone(), bus, limiter, cfg.clone());
    let executor = Arc::new(DataFusionQueryExecutor::new(store.clone()));
    let query = QueryService::new(store.clone(), executor, cfg);
    (engine, query, store)
}

fn bench_ingest(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let plan = GeneratorPlan {
        steps: 1_000,
        image_bytes: 256,
    };
    let records = generate(plan);
    c.bench_function("ingest_3000_records", |b| {
        b.iter_batched(
            || {
                let (engine, _q, _s) = build(EngineConfig::default());
                (engine, records.clone())
            },
            |(engine, recs)| rt.block_on(async { engine.ingest(recs).await.unwrap() }),
            BatchSize::SmallInput,
        );
    });
}

fn bench_range_query(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let (engine, query, _store) = build(EngineConfig::default());
    rt.block_on(async {
        engine
            .ingest(generate(GeneratorPlan {
                steps: 5_000,
                image_bytes: 64,
            }))
            .await
            .unwrap();
    });
    let q = RangeQuery {
        entity_path: EntityPath::parse("/robot/imu").unwrap(),
        timeline: Timeline::parse("log_time").unwrap(),
        component: Some(ComponentName::parse("accel_x").unwrap()),
        range: TimeRange::new(TimePoint(0), TimePoint(500)),
        limit: 500,
    };
    c.bench_function("range_query_pruned", |b| {
        b.iter(|| rt.block_on(async { query.range_query(&q).await.unwrap() }));
    });
}

fn bench_sql(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let (engine, query, _store) = build(EngineConfig::default());
    rt.block_on(async {
        engine
            .ingest(generate(GeneratorPlan {
                steps: 5_000,
                image_bytes: 64,
            }))
            .await
            .unwrap();
    });
    c.bench_function("sql_filter_scan", |b| {
        b.iter(|| {
            rt.block_on(async {
                query
                    .sql("SELECT time_point, scalar FROM records WHERE scalar > 0.5")
                    .await
                    .unwrap()
            })
        });
    });
}

criterion_group!(benches, bench_ingest, bench_range_query, bench_sql);
criterion_main!(benches);

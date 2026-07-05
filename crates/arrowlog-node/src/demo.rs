//! A self-contained demo: synthesize a multimodal robot stream, ingest it, then
//! run structured, aggregate, and SQL queries and print an ASCII report.

use arrowlog_infra::{generate, GeneratorPlan};
use arrowlog_types::{ComponentName, EntityPath, RangeQuery, TimePoint, TimeRange, Timeline};

use crate::config::{DemoArgs, ServeArgs};
use crate::startup::build_context;

/// Runs the demo pipeline and returns a human-readable report.
pub async fn run_demo(args: DemoArgs) -> anyhow::Result<String> {
    let ctx = build_context(&ServeArgs::default());

    let plan = GeneratorPlan {
        steps: args.steps,
        image_bytes: args.image_bytes,
    };
    let records = generate(plan);
    let generated = records.len();

    let receipt = ctx.ingest.ingest(records).await?;
    let stats = ctx.ingest.stats().await?;

    // Structured range query over the first 100 frames of IMU data.
    let range = RangeQuery {
        entity_path: EntityPath::parse("/robot/imu")?,
        timeline: Timeline::parse("log_time")?,
        component: Some(ComponentName::parse("accel_x")?),
        range: TimeRange::new(TimePoint(0), TimePoint(100)),
        limit: 100,
    };
    let rows = ctx.query.range_query(&range).await?;

    // Aggregate scalar statistics over the whole timeline.
    let scalar_stats = ctx
        .query
        .scalar_stats(
            &EntityPath::parse("/robot/imu")?,
            &Timeline::parse("log_time")?,
            &ComponentName::parse("accel_x")?,
            TimeRange::new(TimePoint(i64::MIN / 2), TimePoint(i64::MAX / 2)),
        )
        .await?;

    // Ad-hoc SQL via DataFusion.
    let sql_rows = ctx
        .query
        .sql("SELECT component, COUNT(*) AS n FROM records GROUP BY component ORDER BY component")
        .await?;

    let mut out = String::new();
    out.push_str("== ArrowLog demo ==\n");
    out.push_str(&format!("generated records : {generated}\n"));
    out.push_str(&format!(
        "appended          : {} ({} new entities)\n",
        receipt.appended, receipt.new_entities
    ));
    out.push_str(&format!(
        "store             : {} rows, {} entities, {} timelines, {} partitions\n",
        stats.rows, stats.entities, stats.timelines, stats.partitions
    ));
    out.push_str(&format!("range query rows  : {}\n", rows.len()));
    if let Some(s) = scalar_stats {
        out.push_str(&format!(
            "accel_x stats     : count={} min={:.3} max={:.3} mean={:.3}\n",
            s.count, s.min, s.max, s.mean
        ));
    }
    out.push_str(&format!("sql group rows    : {}\n", sql_rows.len()));
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn demo_runs_and_reports() {
        let report = run_demo(DemoArgs {
            steps: 50,
            image_bytes: 16,
        })
        .await
        .unwrap();
        assert!(report.contains("ArrowLog demo"));
        assert!(report.contains("appended"));
    }
}

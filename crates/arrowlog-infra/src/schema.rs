//! The Apache Arrow schema for the columnar record table and conversions
//! between domain [`LogRecord`]s and Arrow [`RecordBatch`]es.

use std::sync::Arc;

use arrowlog_types::{ComponentValue, LogRecord, ResultRow};
use datafusion::arrow::array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::error::ArrowError;

/// Logical table name registered with DataFusion.
pub const TABLE_NAME: &str = "records";

/// Column indices, kept in one place so scans and stats agree.
pub mod col {
    /// entity_path column index.
    pub const ENTITY_PATH: usize = 0;
    /// timeline column index.
    pub const TIMELINE: usize = 1;
    /// time_point column index.
    pub const TIME_POINT: usize = 2;
    /// component column index.
    pub const COMPONENT: usize = 3;
    /// value_kind column index.
    pub const VALUE_KIND: usize = 4;
    /// scalar column index.
    pub const SCALAR: usize = 5;
    /// text column index.
    pub const TEXT: usize = 6;
    /// blob_len column index.
    pub const BLOB_LEN: usize = 7;
}

/// Builds the canonical Arrow schema for the temporal record table.
#[must_use]
pub fn record_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("entity_path", DataType::Utf8, false),
        Field::new("timeline", DataType::Utf8, false),
        Field::new("time_point", DataType::Int64, false),
        Field::new("component", DataType::Utf8, false),
        Field::new("value_kind", DataType::Utf8, false),
        Field::new("scalar", DataType::Float64, true),
        Field::new("text", DataType::Utf8, true),
        Field::new("blob_len", DataType::Int64, true),
    ]))
}

/// Converts a slice of domain records into a single columnar [`RecordBatch`].
///
/// # Errors
/// Returns an [`ArrowError`] if the column arrays cannot be assembled (should
/// not happen for well-formed input, but the boundary is honest about it).
pub fn records_to_batch(records: &[LogRecord]) -> Result<RecordBatch, ArrowError> {
    let mut entity = Vec::with_capacity(records.len());
    let mut timeline = Vec::with_capacity(records.len());
    let mut time = Vec::with_capacity(records.len());
    let mut component = Vec::with_capacity(records.len());
    let mut kind = Vec::with_capacity(records.len());
    let mut scalar: Vec<Option<f64>> = Vec::with_capacity(records.len());
    let mut text: Vec<Option<String>> = Vec::with_capacity(records.len());
    let mut blob_len: Vec<Option<i64>> = Vec::with_capacity(records.len());

    for r in records {
        entity.push(r.entity_path.as_str().to_owned());
        timeline.push(r.timeline.as_str().to_owned());
        time.push(r.time_point.value());
        component.push(r.component.as_str().to_owned());
        kind.push(r.value.kind().to_owned());
        match &r.value {
            ComponentValue::Scalar(v) => {
                scalar.push(Some(*v));
                text.push(None);
                blob_len.push(None);
            }
            ComponentValue::Text(s) => {
                scalar.push(None);
                text.push(Some(s.clone()));
                blob_len.push(None);
            }
            ComponentValue::Blob(b) => {
                scalar.push(None);
                text.push(None);
                blob_len.push(Some(b.len() as i64));
            }
        }
    }

    RecordBatch::try_new(
        record_schema(),
        vec![
            Arc::new(StringArray::from(entity)),
            Arc::new(StringArray::from(timeline)),
            Arc::new(Int64Array::from(time)),
            Arc::new(StringArray::from(component)),
            Arc::new(StringArray::from(kind)),
            Arc::new(Float64Array::from(scalar)),
            Arc::new(StringArray::from(text)),
            Arc::new(Int64Array::from(blob_len)),
        ],
    )
}

/// Helper to downcast a column to a concrete array type.
fn as_string(batch: &RecordBatch, idx: usize) -> Option<&StringArray> {
    batch.column(idx).as_any().downcast_ref::<StringArray>()
}
fn as_i64(batch: &RecordBatch, idx: usize) -> Option<&Int64Array> {
    batch.column(idx).as_any().downcast_ref::<Int64Array>()
}
fn as_f64(batch: &RecordBatch, idx: usize) -> Option<&Float64Array> {
    batch.column(idx).as_any().downcast_ref::<Float64Array>()
}

/// Converts a single row of a canonical-schema batch to a [`ResultRow`].
///
/// Reads columns positionally against the canonical schema. Used by the store's
/// structured scan path.
#[must_use]
pub fn row_at(batch: &RecordBatch, i: usize) -> ResultRow {
    let get_str = |idx: usize| -> String {
        as_string(batch, idx)
            .filter(|a| a.is_valid(i))
            .map_or_else(String::new, |a| a.value(i).to_owned())
    };
    let scalar = as_f64(batch, col::SCALAR)
        .filter(|a| a.is_valid(i))
        .map(|a| a.value(i));
    let text = as_string(batch, col::TEXT)
        .filter(|a| a.is_valid(i))
        .map(|a| a.value(i).to_owned());
    let blob_len = as_i64(batch, col::BLOB_LEN)
        .filter(|a| a.is_valid(i))
        .map(|a| a.value(i));

    ResultRow {
        entity_path: get_str(col::ENTITY_PATH),
        timeline: get_str(col::TIMELINE),
        time_point: as_i64(batch, col::TIME_POINT).map_or(0, |a| a.value(i)),
        component: get_str(col::COMPONENT),
        value_kind: get_str(col::VALUE_KIND),
        scalar,
        text,
        blob_len,
    }
}

/// Converts arbitrary DataFusion result batches into [`ResultRow`]s by reading
/// columns *by name* when present (tolerant of projections). Missing columns
/// default; this powers the ad-hoc SQL path.
#[must_use]
pub fn named_rows(batches: &[RecordBatch]) -> Vec<ResultRow> {
    let mut out = Vec::new();
    for batch in batches {
        let schema = batch.schema();
        let idx = |name: &str| schema.index_of(name).ok();
        let s_str = |opt: Option<usize>, i: usize| -> String {
            opt.and_then(|c| batch.column(c).as_any().downcast_ref::<StringArray>())
                .filter(|a| a.is_valid(i))
                .map_or_else(String::new, |a| a.value(i).to_owned())
        };
        let ep = idx("entity_path");
        let tl = idx("timeline");
        let tp = idx("time_point");
        let cp = idx("component");
        let vk = idx("value_kind");
        let sc = idx("scalar");
        let tx = idx("text");
        let bl = idx("blob_len");
        for i in 0..batch.num_rows() {
            out.push(ResultRow {
                entity_path: s_str(ep, i),
                timeline: s_str(tl, i),
                time_point: tp
                    .and_then(|c| batch.column(c).as_any().downcast_ref::<Int64Array>())
                    .filter(|a| a.is_valid(i))
                    .map_or(0, |a| a.value(i)),
                component: s_str(cp, i),
                value_kind: s_str(vk, i),
                scalar: sc
                    .and_then(|c| batch.column(c).as_any().downcast_ref::<Float64Array>())
                    .filter(|a| a.is_valid(i))
                    .map(|a| a.value(i)),
                text: tx
                    .and_then(|c| batch.column(c).as_any().downcast_ref::<StringArray>())
                    .filter(|a| a.is_valid(i))
                    .map(|a| a.value(i).to_owned()),
                blob_len: bl
                    .and_then(|c| batch.column(c).as_any().downcast_ref::<Int64Array>())
                    .filter(|a| a.is_valid(i))
                    .map(|a| a.value(i)),
            });
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrowlog_types::{ComponentName, EntityPath, TimePoint, Timeline};

    fn rec(kind: ComponentValue, t: i64) -> LogRecord {
        LogRecord::new(
            EntityPath::parse("/a").unwrap(),
            Timeline::parse("frame").unwrap(),
            TimePoint(t),
            ComponentName::parse("x").unwrap(),
            kind,
        )
    }

    #[test]
    fn schema_has_eight_columns() {
        assert_eq!(record_schema().fields().len(), 8);
    }

    #[test]
    fn batch_roundtrips_all_kinds() {
        let recs = vec![
            rec(ComponentValue::scalar(1.5).unwrap(), 1),
            rec(ComponentValue::text("hi"), 2),
            rec(ComponentValue::blob(vec![0u8; 4]).unwrap(), 3),
        ];
        let batch = records_to_batch(&recs).unwrap();
        assert_eq!(batch.num_rows(), 3);
        let r0 = row_at(&batch, 0);
        assert_eq!(r0.scalar, Some(1.5));
        assert_eq!(r0.value_kind, "scalar");
        let r1 = row_at(&batch, 1);
        assert_eq!(r1.text.as_deref(), Some("hi"));
        let r2 = row_at(&batch, 2);
        assert_eq!(r2.blob_len, Some(4));
    }

    #[test]
    fn named_rows_reads_by_name() {
        let recs = vec![rec(ComponentValue::scalar(2.0).unwrap(), 5)];
        let batch = records_to_batch(&recs).unwrap();
        let rows = named_rows(&[batch]);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].time_point, 5);
        assert_eq!(rows[0].scalar, Some(2.0));
    }
}

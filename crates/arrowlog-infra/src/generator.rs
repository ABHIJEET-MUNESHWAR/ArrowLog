//! A deterministic synthetic generator of multimodal temporal log data,
//! mirroring a physical-AI workload: a robot logging IMU scalars, camera image
//! blobs, and text status labels across a `log_time` timeline.
//!
//! Deterministic (no RNG dependency) so demos and benchmarks are reproducible.

use arrowlog_types::{ComponentName, ComponentValue, EntityPath, LogRecord, TimePoint, Timeline};

/// Parameters for the synthetic multimodal stream.
#[derive(Debug, Clone, Copy)]
pub struct GeneratorPlan {
    /// Number of timeline steps (frames) to emit.
    pub steps: usize,
    /// Size in bytes of each synthetic camera-image blob.
    pub image_bytes: usize,
}

impl Default for GeneratorPlan {
    fn default() -> Self {
        Self {
            steps: 1_000,
            image_bytes: 512,
        }
    }
}

/// A cheap, deterministic hash used to synthesize varied-but-reproducible values.
fn mix(seed: u64) -> u64 {
    let mut x = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// Generates a reproducible multimodal batch of records for the given plan.
///
/// Each step emits, on the `log_time` timeline:
/// - `/robot/imu.accel_x` — a scalar,
/// - `/robot/camera.image` — a blob,
/// - `/robot/state.status` — a text label.
#[must_use]
pub fn generate(plan: GeneratorPlan) -> Vec<LogRecord> {
    let timeline = Timeline::parse("log_time").expect("valid timeline");
    let imu = EntityPath::parse("/robot/imu").expect("valid path");
    let cam = EntityPath::parse("/robot/camera").expect("valid path");
    let state = EntityPath::parse("/robot/state").expect("valid path");
    let accel = ComponentName::parse("accel_x").expect("valid component");
    let image = ComponentName::parse("image").expect("valid component");
    let status = ComponentName::parse("status").expect("valid component");
    let labels = ["idle", "moving", "turning", "charging"];

    let mut out = Vec::with_capacity(plan.steps * 3);
    for step in 0..plan.steps {
        let t = TimePoint(step as i64);
        let h = mix(step as u64);
        // Scalar in roughly [-10, 10].
        let accel_val = ((h % 20_000) as f64 / 1_000.0) - 10.0;
        out.push(LogRecord::new(
            imu.clone(),
            timeline.clone(),
            t,
            accel.clone(),
            ComponentValue::scalar(accel_val).expect("finite"),
        ));
        // Blob of the requested size (bytes derived from the hash).
        let byte = (h & 0xFF) as u8;
        out.push(LogRecord::new(
            cam.clone(),
            timeline.clone(),
            t,
            image.clone(),
            ComponentValue::blob(vec![byte; plan.image_bytes]).expect("within limit"),
        ));
        // Text label cycling deterministically.
        let label = labels[(h as usize) % labels.len()];
        out.push(LogRecord::new(
            state.clone(),
            timeline.clone(),
            t,
            status.clone(),
            ComponentValue::text(label),
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_three_components_per_step() {
        let recs = generate(GeneratorPlan {
            steps: 5,
            image_bytes: 16,
        });
        assert_eq!(recs.len(), 15);
    }

    #[test]
    fn is_deterministic() {
        let a = generate(GeneratorPlan {
            steps: 10,
            image_bytes: 8,
        });
        let b = generate(GeneratorPlan {
            steps: 10,
            image_bytes: 8,
        });
        assert_eq!(a, b);
    }

    #[test]
    fn scalars_are_finite_and_in_range() {
        let recs = generate(GeneratorPlan {
            steps: 100,
            image_bytes: 8,
        });
        for r in &recs {
            if let ComponentValue::Scalar(v) = &r.value {
                assert!(v.is_finite());
                assert!(*v >= -10.0 && *v <= 10.0);
            }
        }
    }
}

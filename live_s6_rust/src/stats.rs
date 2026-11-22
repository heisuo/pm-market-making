use serde::Serialize;

/// Hyndman-Fan type 7: linear interpolation at (n - 1) * p. Empty series are null.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Distribution {
    pub min: f64,
    pub p10: f64,
    pub p50: f64,
    pub p90: f64,
    pub p95: f64,
    pub p99: f64,
    pub max: f64,
}

pub fn summarize(samples_us: &mut [i64], us_per_unit: f64) -> Option<Distribution> {
    if samples_us.is_empty() {
        return None;
    }
    samples_us.sort_unstable();
    let quantile = |p: f64| {
        let index = (samples_us.len() - 1) as f64 * p;
        let lo = samples_us[index.floor() as usize] as f64;
        let hi = samples_us[index.ceil() as usize] as f64;
        (lo + (hi - lo) * index.fract()) / us_per_unit
    };
    Some(Distribution {
        min: quantile(0.0),
        p10: quantile(0.10),
        p50: quantile(0.50),
        p90: quantile(0.90),
        p95: quantile(0.95),
        p99: quantile(0.99),
        max: quantile(1.0),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_are_interpolated_and_keep_negative_samples() {
        let mut input = [30_000, -10_000, 20_000, 0, 10_000];
        let r = summarize(&mut input, 1_000.0).unwrap();
        for (a, b) in [
            (r.min, -10.0),
            (r.p10, -6.0),
            (r.p50, 10.0),
            (r.p90, 26.0),
            (r.p95, 28.0),
            (r.p99, 29.6),
            (r.max, 30.0),
        ] {
            assert!((a - b).abs() < 1e-10);
        }
        assert_eq!(summarize(&mut [], 1.0), None);
        assert_eq!(summarize(&mut [7], 1.0).unwrap().p99, 7.0);
    }
}

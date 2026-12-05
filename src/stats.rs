//! Small-sample statistics for the query matrix.
//!
//! A percentile is reported only when the sample can distinguish it from the
//! maximum: with fewer than 20 observations the 95th percentile is the largest
//! value, so it is left out instead of printed as a second copy of `max`.

/// A value for a progress line, or `n/a` when there is none.
pub fn shown<T: std::fmt::Display>(value: Option<T>) -> String {
    value.map_or_else(|| "n/a".to_string(), |v| v.to_string())
}

/// A number with one decimal for a progress line, or `n/a`.
pub fn shown_1(value: Option<f64>) -> String {
    value.map_or_else(|| "n/a".to_string(), |v| format!("{v:.1}"))
}

/// The fewest successful samples for which a 95th percentile is reported.
pub const MIN_SAMPLES_FOR_P95: usize = 20;

/// Nearest-rank percentile of an ascending slice: the smallest value with at
/// least `p` of the sample at or below it.
pub fn percentile(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = (p.clamp(0.0, 1.0) * sorted.len() as f64).ceil() as usize;
    Some(sorted[rank.clamp(1, sorted.len()) - 1])
}

/// The 95th percentile, or `None` when the sample is too small to have one.
pub fn p95(sorted: &[f64]) -> Option<f64> {
    if sorted.len() < MIN_SAMPLES_FOR_P95 {
        return None;
    }
    percentile(sorted, 0.95)
}

pub fn mean(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    Some(values.iter().sum::<f64>() / values.len() as f64)
}

/// Sample standard deviation (n - 1); `None` below two values.
pub fn stddev(values: &[f64]) -> Option<f64> {
    if values.len() < 2 {
        return None;
    }
    let m = mean(values)?;
    let var = values.iter().map(|v| (v - m).powi(2)).sum::<f64>() / (values.len() - 1) as f64;
    Some(var.sqrt())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ramp(n: usize) -> Vec<f64> {
        (1..=n).map(|v| v as f64).collect()
    }

    #[test]
    fn p95_is_omitted_below_twenty_samples() {
        for n in 0..MIN_SAMPLES_FOR_P95 {
            assert_eq!(p95(&ramp(n)), None, "n={n}");
        }
    }

    #[test]
    fn p95_is_below_max_from_twenty_samples() {
        for n in [20, 25, 40, 100, 1000] {
            let s = ramp(n);
            let p = p95(&s).unwrap();
            assert!(p < *s.last().unwrap(), "n={n}: p95 {p} must be below max");
        }
        assert_eq!(p95(&ramp(20)), Some(19.0));
        assert_eq!(p95(&ramp(25)), Some(24.0));
        assert_eq!(p95(&ramp(100)), Some(95.0));
    }

    #[test]
    fn absent_values_print_as_not_available() {
        assert_eq!(shown(Some(12u64)), "12");
        assert_eq!(shown(Some(true)), "true");
        assert_eq!(shown::<u64>(None), "n/a");
        assert_eq!(shown_1(Some(12.345)), "12.3");
        assert_eq!(shown_1(None), "n/a");
    }

    #[test]
    fn median_is_nearest_rank() {
        assert_eq!(percentile(&ramp(5), 0.50), Some(3.0));
        assert_eq!(percentile(&ramp(4), 0.50), Some(2.0));
        assert_eq!(percentile(&ramp(1), 0.50), Some(1.0));
        assert_eq!(percentile(&[], 0.50), None);
        assert_eq!(percentile(&ramp(5), 1.0), Some(5.0));
        assert_eq!(percentile(&ramp(5), 0.0), Some(1.0));
    }

    #[test]
    fn mean_and_sample_stddev() {
        assert_eq!(mean(&[]), None);
        assert_eq!(stddev(&[4.0]), None);
        assert_eq!(mean(&[2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]), Some(5.0));
        let sd = stddev(&[2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]).unwrap();
        assert!((sd - 2.138_089_935).abs() < 1e-6);
    }
}

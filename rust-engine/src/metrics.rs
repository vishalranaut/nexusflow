//! Observability & streaming statistics: HDR-style bucketed Histogram with
//! percentiles, sliding-window rate counter, EWMA, Welford Z-score anomaly
//! detector, and thread-safe MetricsRegistry.

use std::collections::BTreeMap;
use std::sync::Mutex;

use crate::types::{current_timestamp_ms, Value};

/// Snapshot of a [`Histogram`] state for reporting and serialization.
#[derive(Debug, Clone, PartialEq)]
pub struct HistogramSnapshot {
    pub count: u64,
    pub sum: f64,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub mean: f64,
    pub stddev: f64,
    pub p50: f64,
    pub p90: f64,
    pub p95: f64,
    pub p99: f64,
}

impl HistogramSnapshot {
    /// Converts this snapshot into a [`Value::Object`].
    pub fn to_value(&self) -> Value {
        let mut map = BTreeMap::new();
        map.insert("count".into(), Value::Int(self.count as i64));
        map.insert("sum".into(), Value::Float(self.sum));
        map.insert("min".into(), self.min.map(Value::Float).unwrap_or(Value::Null));
        map.insert("max".into(), self.max.map(Value::Float).unwrap_or(Value::Null));
        map.insert("mean".into(), Value::Float(self.mean));
        map.insert("stddev".into(), Value::Float(self.stddev));
        map.insert("p50".into(), Value::Float(self.p50));
        map.insert("p90".into(), Value::Float(self.p90));
        map.insert("p95".into(), Value::Float(self.p95));
        map.insert("p99".into(), Value::Float(self.p99));
        Value::Object(map)
    }
}

/// HDR-style logarithmic bucketed histogram with Welford online variance.
#[derive(Debug, Clone)]
pub struct Histogram {
    bucket_bounds: Vec<f64>,
    counts: Vec<u64>,
    overflow_count: u64,
    total_count: u64,
    sum: f64,
    min: Option<f64>,
    max: Option<f64>,
    mean: f64,
    m2: f64,
}

impl Histogram {
    /// Creates a histogram with HDR-style exponentially spaced buckets from `min_bound` up to `max_bound`.
    pub fn with_hdr_bounds(min_bound: f64, max_bound: f64, sub_buckets_per_decade: usize) -> Self {
        let lo = min_bound.max(1e-6);
        let hi = max_bound.max(lo * 2.0);
        let steps = sub_buckets_per_decade.max(1) as f64;
        let factor = 10.0_f64.powf(1.0 / steps);

        let mut bounds = Vec::new();
        let mut cur = lo;
        while cur <= hi {
            bounds.push(cur);
            cur *= factor;
        }
        bounds.push(hi);
        let len = bounds.len();
        Self {
            bucket_bounds: bounds,
            counts: vec![0; len],
            overflow_count: 0,
            total_count: 0,
            sum: 0.0,
            min: None,
            max: None,
            mean: 0.0,
            m2: 0.0,
        }
    }

    /// Creates a histogram with default latency bounds (0.1 ms to 60,000 ms).
    pub fn new() -> Self {
        Self::with_hdr_bounds(0.1, 60_000.0, 8)
    }

    /// Creates a histogram with explicit sorted upper bucket boundaries.
    pub fn with_explicit_bounds(mut bounds: Vec<f64>) -> Self {
        bounds.sort_by(|a, b| a.total_cmp(b));
        bounds.dedup();
        let len = bounds.len();
        Self {
            bucket_bounds: bounds,
            counts: vec![0; len],
            overflow_count: 0,
            total_count: 0,
            sum: 0.0,
            min: None,
            max: None,
            mean: 0.0,
            m2: 0.0,
        }
    }

    /// Records a single observation into the histogram.
    pub fn record(&mut self, value: f64) {
        if !value.is_finite() {
            return;
        }
        self.total_count += 1;
        self.sum += value;
        self.min = Some(match self.min {
            Some(m) => m.min(value),
            None => value,
        });
        self.max = Some(match self.max {
            Some(m) => m.max(value),
            None => value,
        });

        let delta = value - self.mean;
        self.mean += delta / self.total_count as f64;
        let delta2 = value - self.mean;
        self.m2 += delta * delta2;

        match self
            .bucket_bounds
            .binary_search_by(|b| b.total_cmp(&value))
        {
            Ok(idx) => self.counts[idx] += 1,
            Err(idx) if idx < self.counts.len() => self.counts[idx] += 1,
            Err(_) => self.overflow_count += 1,
        }
    }

    /// Total number of recorded observations.
    pub fn count(&self) -> u64 {
        self.total_count
    }

    /// Sum of all recorded observations.
    pub fn sum(&self) -> f64 {
        self.sum
    }

    /// Minimum recorded value, if any.
    pub fn min(&self) -> Option<f64> {
        self.min
    }

    /// Maximum recorded value, if any.
    pub fn max(&self) -> Option<f64> {
        self.max
    }

    /// Arithmetic mean of all recorded observations.
    pub fn mean(&self) -> f64 {
        if self.total_count == 0 {
            0.0
        } else {
            self.mean
        }
    }

    /// Sample standard deviation of all recorded observations.
    pub fn stddev(&self) -> f64 {
        if self.total_count < 2 {
            0.0
        } else {
            (self.m2 / (self.total_count - 1) as f64).sqrt()
        }
    }

    /// Estimates the `p`-th percentile (`0.0 <= p <= 100.0`) via linear bucket interpolation.
    pub fn percentile(&self, p: f64) -> f64 {
        if self.total_count == 0 {
            return 0.0;
        }
        let clamped_p = p.clamp(0.0, 100.0);
        if clamped_p == 0.0 {
            return self.min.unwrap_or(0.0);
        }
        if clamped_p == 100.0 {
            return self.max.unwrap_or(0.0);
        }

        let target = (clamped_p / 100.0) * (self.total_count as f64);
        let mut cumulative = 0.0;
        let mut prev_bound = self.min.unwrap_or(0.0);

        for (idx, &count) in self.counts.iter().enumerate() {
            let upper = self.bucket_bounds[idx];
            if count > 0 {
                let next_cum = cumulative + count as f64;
                if next_cum >= target {
                    let frac = (target - cumulative) / count as f64;
                    let low = prev_bound.max(self.min.unwrap_or(prev_bound));
                    let high = upper.min(self.max.unwrap_or(upper));
                    return low + frac * (high - low).max(0.0);
                }
                cumulative = next_cum;
            }
            prev_bound = upper;
        }
        self.max.unwrap_or(prev_bound)
    }

    /// Produces a [`HistogramSnapshot`] containing summary statistics and key quantiles.
    pub fn snapshot(&self) -> HistogramSnapshot {
        HistogramSnapshot {
            count: self.total_count,
            sum: self.sum,
            min: self.min,
            max: self.max,
            mean: self.mean(),
            stddev: self.stddev(),
            p50: self.percentile(50.0),
            p90: self.percentile(90.0),
            p95: self.percentile(95.0),
            p99: self.percentile(99.0),
        }
    }

    /// Resets all counters and bounds statistics.
    pub fn reset(&mut self) {
        self.counts.fill(0);
        self.overflow_count = 0;
        self.total_count = 0;
        self.sum = 0.0;
        self.min = None;
        self.max = None;
        self.mean = 0.0;
        self.m2 = 0.0;
    }
}

impl Default for Histogram {
    fn default() -> Self {
        Self::new()
    }
}

/// Fixed-memory ring-buffer sliding-window rate counter.
#[derive(Debug, Clone)]
pub struct SlidingWindowCounter {
    window_ms: u64,
    bucket_ms: u64,
    buckets: Vec<(u64, u64)>, // (bucket_index, count)
}

impl SlidingWindowCounter {
    /// Creates a sliding-window counter over `window_ms` divided into `num_buckets` sub-windows.
    pub fn new(window_ms: u64, num_buckets: usize) -> Self {
        let num_buckets = num_buckets.max(1);
        let window_ms = window_ms.max(num_buckets as u64);
        let bucket_ms = (window_ms / num_buckets as u64).max(1);
        Self {
            window_ms,
            bucket_ms,
            buckets: vec![(0, 0); num_buckets],
        }
    }

    /// Records `count` events at `now_ms`.
    pub fn record(&mut self, count: u64, now_ms: u64) {
        let bucket_idx = now_ms / self.bucket_ms;
        let slot = (bucket_idx as usize) % self.buckets.len();
        if self.buckets[slot].0 == bucket_idx {
            self.buckets[slot].1 = self.buckets[slot].1.saturating_add(count);
        } else {
            self.buckets[slot] = (bucket_idx, count);
        }
    }

    /// Returns total events observed within `[now_ms - window_ms, now_ms]`.
    pub fn total_in_window(&self, now_ms: u64) -> u64 {
        let current_bucket = now_ms / self.bucket_ms;
        let num_buckets = self.buckets.len() as u64;
        let min_valid_bucket = current_bucket.saturating_sub(num_buckets - 1);

        self.buckets
            .iter()
            .filter(|&&(b_idx, _)| b_idx >= min_valid_bucket && b_idx <= current_bucket)
            .map(|&(_, c)| c)
            .sum()
    }

    /// Returns the event rate in events per second over the configured window.
    pub fn rate_per_sec(&self, now_ms: u64) -> f64 {
        let total = self.total_in_window(now_ms) as f64;
        total / (self.window_ms as f64 / 1000.0)
    }
}

/// Exponentially Weighted Moving Average (EWMA) tracker.
#[derive(Debug, Clone)]
pub struct Ewma {
    alpha: f64,
    value: Option<f64>,
    samples: u64,
}

impl Ewma {
    /// Creates an EWMA with smoothing factor `alpha` clamped to `(0.0, 1.0]`.
    pub fn new(alpha: f64) -> Self {
        Self {
            alpha: alpha.clamp(1e-6, 1.0),
            value: None,
            samples: 0,
        }
    }

    /// Creates an EWMA from a half-life expressed in number of samples.
    pub fn from_half_life(half_life_samples: f64) -> Self {
        let hl = half_life_samples.max(1.0);
        let alpha = 1.0 - (-std::f64::consts::LN_2 / hl).exp();
        Self::new(alpha)
    }

    /// Incorporates a new sample and returns the updated EWMA value.
    pub fn update(&mut self, sample: f64) -> f64 {
        self.samples += 1;
        let next = match self.value {
            None => sample,
            Some(prev) => self.alpha * sample + (1.0 - self.alpha) * prev,
        };
        self.value = Some(next);
        next
    }

    /// Returns the current EWMA estimate, if at least one sample was observed.
    pub fn get(&self) -> Option<f64> {
        self.value
    }

    /// Number of samples observed.
    pub fn samples(&self) -> u64 {
        self.samples
    }

    /// Clears the EWMA state.
    pub fn reset(&mut self) {
        self.value = None;
        self.samples = 0;
    }
}

/// Result of a Z-score anomaly check for a single observation.
#[derive(Debug, Clone, PartialEq)]
pub struct AnomalyResult {
    pub value: f64,
    pub mean: f64,
    pub stddev: f64,
    pub z_score: f64,
    pub is_anomaly: bool,
}

/// Online Z-score anomaly detector powered by Welford's mean/variance algorithm.
#[derive(Debug, Clone)]
pub struct ZScoreDetector {
    threshold: f64,
    min_samples: u64,
    count: u64,
    mean: f64,
    m2: f64,
}

impl ZScoreDetector {
    /// Creates a detector flagging observations with `|z| > threshold` after `min_samples`.
    pub fn new(threshold: f64, min_samples: u64) -> Self {
        Self {
            threshold: threshold.abs(),
            min_samples: min_samples.max(2),
            count: 0,
            mean: 0.0,
            m2: 0.0,
        }
    }

    /// Evaluates `value` against historical statistics and updates the baseline.
    pub fn observe(&mut self, value: f64) -> AnomalyResult {
        if self.count >= self.min_samples {
            let stddev = self.stddev();
            let z_score = if stddev > 1e-12 {
                (value - self.mean) / stddev
            } else {
                0.0
            };
            let is_anomaly = z_score.abs() > self.threshold;
            let res = AnomalyResult {
                value,
                mean: self.mean,
                stddev,
                z_score,
                is_anomaly,
            };
            self.update_stats(value);
            res
        } else {
            self.update_stats(value);
            AnomalyResult {
                value,
                mean: self.mean,
                stddev: self.stddev(),
                z_score: 0.0,
                is_anomaly: false,
            }
        }
    }

    fn update_stats(&mut self, value: f64) {
        self.count += 1;
        let delta = value - self.mean;
        self.mean += delta / self.count as f64;
        let delta2 = value - self.mean;
        self.m2 += delta * delta2;
    }

    /// Current running mean.
    pub fn mean(&self) -> f64 {
        self.mean
    }

    /// Current running sample standard deviation.
    pub fn stddev(&self) -> f64 {
        if self.count < 2 {
            0.0
        } else {
            (self.m2 / (self.count - 1) as f64).sqrt()
        }
    }

    /// Total observations recorded.
    pub fn count(&self) -> u64 {
        self.count
    }
}

#[derive(Default)]
struct RegistryInner {
    counters: BTreeMap<String, u64>,
    gauges: BTreeMap<String, f64>,
    histograms: BTreeMap<String, Histogram>,
    rates: BTreeMap<String, SlidingWindowCounter>,
    ewmas: BTreeMap<String, Ewma>,
}

/// Thread-safe metrics registry for counters, gauges, histograms, rates, and EWMAs.
pub struct MetricsRegistry {
    inner: Mutex<RegistryInner>,
}

impl Default for MetricsRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl MetricsRegistry {
    /// Creates an empty [`MetricsRegistry`].
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(RegistryInner::default()),
        }
    }

    /// Increments a named monotonic counter by `delta`.
    pub fn inc_counter(&self, name: &str, delta: u64) {
        let mut guard = self.inner.lock().unwrap();
        let entry = guard.counters.entry(name.to_string()).or_insert(0);
        *entry = entry.saturating_add(delta);
    }

    /// Sets a named gauge to `value`.
    pub fn set_gauge(&self, name: &str, value: f64) {
        let mut guard = self.inner.lock().unwrap();
        guard.gauges.insert(name.to_string(), value);
    }

    /// Records a sample into a named [`Histogram`].
    pub fn observe_histogram(&self, name: &str, value: f64) {
        let mut guard = self.inner.lock().unwrap();
        guard
            .histograms
            .entry(name.to_string())
            .or_default()
            .record(value);
    }

    /// Records `count` events in a named 60-second [`SlidingWindowCounter`].
    pub fn record_rate(&self, name: &str, count: u64) {
        let now = current_timestamp_ms();
        let mut guard = self.inner.lock().unwrap();
        guard
            .rates
            .entry(name.to_string())
            .or_insert_with(|| SlidingWindowCounter::new(60_000, 60))
            .record(count, now);
    }

    /// Updates a named [`Ewma`] with `alpha = 0.2` (if newly created) and returns the new value.
    pub fn update_ewma(&self, name: &str, sample: f64) -> f64 {
        let mut guard = self.inner.lock().unwrap();
        guard
            .ewmas
            .entry(name.to_string())
            .or_insert_with(|| Ewma::new(0.2))
            .update(sample)
    }

    /// Exports all metrics as a structured [`Value::Object`].
    pub fn export_json(&self) -> Value {
        let now = current_timestamp_ms();
        let guard = self.inner.lock().unwrap();
        let mut root = BTreeMap::new();

        let counters: BTreeMap<String, Value> = guard
            .counters
            .iter()
            .map(|(k, &v)| (k.clone(), Value::Int(v as i64)))
            .collect();
        root.insert("counters".into(), Value::Object(counters));

        let gauges: BTreeMap<String, Value> = guard
            .gauges
            .iter()
            .map(|(k, &v)| (k.clone(), Value::Float(v)))
            .collect();
        root.insert("gauges".into(), Value::Object(gauges));

        let histograms: BTreeMap<String, Value> = guard
            .histograms
            .iter()
            .map(|(k, h)| (k.clone(), h.snapshot().to_value()))
            .collect();
        root.insert("histograms".into(), Value::Object(histograms));

        let rates: BTreeMap<String, Value> = guard
            .rates
            .iter()
            .map(|(k, r)| (k.clone(), Value::Float(r.rate_per_sec(now))))
            .collect();
        root.insert("rates_per_sec".into(), Value::Object(rates));

        let ewmas: BTreeMap<String, Value> = guard
            .ewmas
            .iter()
            .map(|(k, e)| (k.clone(), e.get().map(Value::Float).unwrap_or(Value::Null)))
            .collect();
        root.insert("ewma".into(), Value::Object(ewmas));

        Value::Object(root)
    }

    /// Exports counters, gauges, and histogram summaries in Prometheus text exposition format.
    pub fn export_prometheus(&self) -> String {
        let guard = self.inner.lock().unwrap();
        let mut out = String::new();
        for (k, v) in &guard.counters {
            out.push_str(&format!("# TYPE {k} counter\n{k} {v}\n"));
        }
        for (k, v) in &guard.gauges {
            out.push_str(&format!("# TYPE {k} gauge\n{k} {v}\n"));
        }
        for (k, h) in &guard.histograms {
            let snap = h.snapshot();
            out.push_str(&format!("# TYPE {k} summary\n"));
            out.push_str(&format!("{k}{{quantile=\"0.5\"}} {}\n", snap.p50));
            out.push_str(&format!("{k}{{quantile=\"0.95\"}} {}\n", snap.p95));
            out.push_str(&format!("{k}{{quantile=\"0.99\"}} {}\n", snap.p99));
            out.push_str(&format!("{k}_sum {}\n", snap.sum));
            out.push_str(&format!("{k}_count {}\n", snap.count));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_percentiles_and_stats() {
        let mut h = Histogram::with_hdr_bounds(1.0, 1000.0, 16);
        for i in 1..=100 {
            h.record(i as f64);
        }
        assert_eq!(h.count(), 100);
        assert_eq!(h.min(), Some(1.0));
        assert_eq!(h.max(), Some(100.0));
        assert!((h.mean() - 50.5).abs() < 1e-6);
        let p50 = h.percentile(50.0);
        let p95 = h.percentile(95.0);
        assert!(p50 >= 40.0 && p50 <= 60.0, "p50={p50}");
        assert!(p95 >= 85.0 && p95 <= 100.0, "p95={p95}");
    }

    #[test]
    fn sliding_window_and_zscore() {
        let mut sw = SlidingWindowCounter::new(10_000, 10);
        sw.record(5, 1_000);
        sw.record(15, 5_000);
        assert_eq!(sw.total_in_window(5_000), 20);
        assert!((sw.rate_per_sec(5_000) - 2.0).abs() < 1e-6);
        // After window expires:
        assert_eq!(sw.total_in_window(20_000), 0);

        let mut det = ZScoreDetector::new(3.0, 5);
        for v in [10.0, 10.5, 9.5, 10.2, 9.8] {
            assert!(!det.observe(v).is_anomaly);
        }
        let spike = det.observe(50.0);
        assert!(spike.is_anomaly);
        assert!(spike.z_score > 3.0);
    }
}

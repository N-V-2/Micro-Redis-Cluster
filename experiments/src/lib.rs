//! Shared helpers for the experiment binaries.

/// SplitMix64: a small, fast, seedable generator. The experiments only need
/// reproducible, well-spread numbers, not cryptographic ones.
#[derive(Clone, Debug)]
pub struct SplitMix64(u64);

impl SplitMix64 {
    pub fn new(seed: u64) -> SplitMix64 {
        SplitMix64(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number in `0..n`. The modulo bias is negligible for the small `n`
    /// used here.
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
}

/// The key the experiments use for index `i`.
pub fn key(i: u64) -> String {
    format!("key:{i}")
}

/// The `q`-quantile (0..=1) of `sorted`, by the nearest-rank method.
pub fn quantile(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    let rank = (q * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

/// Latencies of `requests` (start, latency), corrected for coordinated
/// omission.
///
/// A closed-loop client that waits 500 ms for one reply sends nothing else in
/// that time, so a stall counts as a single slow request however long it
/// lasts. This adds the requests the client would have sent meanwhile, one
/// every `interval`, each waiting until the same reply arrived. Like
/// HdrHistogram, it stops when the remaining wait drops below `interval`:
/// without that, ordinary requests a little slower than the median would add
/// impossibly fast ones. Added requests that would have started at or after
/// `window_end` belong to the next window and are left out. All arguments
/// share one time unit.
pub fn corrected(requests: &[(f64, f64)], interval: f64, window_end: f64) -> Vec<f64> {
    let mut out = Vec::with_capacity(requests.len());
    for &(start, latency) in requests {
        out.push(latency);
        if interval.is_nan() || interval <= 0.0 {
            continue;
        }
        let done = start + latency;
        let mut t = start + interval;
        while done - t >= interval && t < window_end {
            out.push(done - t);
            t += interval;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn correction_adds_the_requests_a_stall_hid() {
        // Ordinary requests are left alone, even those above the interval.
        assert_eq!(corrected(&[(0.0, 1.0)], 1.0, 100.0), vec![1.0]);
        assert_eq!(corrected(&[(0.0, 1.5)], 1.0, 100.0), vec![1.5]);
        // A stall of 4 hides requests that would have waited 3, 2 and 1.
        assert_eq!(
            corrected(&[(10.0, 4.0)], 1.0, 100.0),
            vec![4.0, 3.0, 2.0, 1.0]
        );
        // Only those that start inside the window count.
        assert_eq!(corrected(&[(10.0, 4.0)], 1.0, 12.0), vec![4.0, 3.0]);
        // No usable interval: nothing to add.
        assert_eq!(corrected(&[(10.0, 4.0)], f64::NAN, 100.0), vec![4.0]);
    }

    #[test]
    fn quantile_nearest_rank() {
        let v: Vec<f64> = (1..=100).map(f64::from).collect();
        assert_eq!(quantile(&v, 0.5), 50.0);
        assert_eq!(quantile(&v, 0.99), 99.0);
        assert_eq!(quantile(&v, 1.0), 100.0);
        assert_eq!(quantile(&v, 0.0), 1.0);
        assert!(quantile(&[], 0.5).is_nan());
    }

    #[test]
    fn below_stays_in_range() {
        let mut rng = SplitMix64::new(1);
        assert!((0..1000).all(|_| rng.below(7) < 7));
    }
}

//! Metrics for a v2 write stream.

use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use parking_lot::Mutex;

const LATENCY_RING_CAPACITY: usize = 4096;

/// Fixed-capacity ring of latency samples; overwrites the oldest when full.
#[derive(Debug)]
struct LatencyRing {
    samples: Vec<Duration>,
    next: usize,
}

impl LatencyRing {
    fn new() -> Self {
        Self {
            samples: Vec::with_capacity(LATENCY_RING_CAPACITY),
            next: 0,
        }
    }

    fn push(&mut self, sample: Duration) {
        if self.samples.len() < LATENCY_RING_CAPACITY {
            self.samples.push(sample);
        } else {
            self.samples[self.next] = sample;
        }
        self.next = (self.next + 1) % LATENCY_RING_CAPACITY;
    }

    /// Returns (p50, p99) using nearest-rank, or `None`s when empty.
    fn percentiles(&self) -> (Option<Duration>, Option<Duration>) {
        if self.samples.is_empty() {
            return (None, None);
        }
        let mut sorted = self.samples.clone();
        sorted.sort_unstable();
        let rank = |p: usize| {
            let idx = (sorted.len() * p).div_ceil(100).max(1) - 1;
            sorted[idx]
        };
        (Some(rank(50)), Some(rank(99)))
    }
}

#[derive(Debug)]
pub(crate) struct V2StreamMetrics {
    points_sent: AtomicU64,
    points_acked: AtomicU64,
    points_rejected: AtomicU64,
    bytes_sent: AtomicU64,
    bytes_acked: AtomicU64,
    chunks_sent: AtomicU64,
    chunks_acked: AtomicU64,
    chunks_rejected: AtomicU64,
    chunks_dropped: AtomicU64,
    schemas_declared: AtomicU64,
    reconnects: AtomicU64,
    replayed_chunks: AtomicU64,
    in_flight_chunks: AtomicUsize,
    started_at: Instant,
    latencies: Mutex<LatencyRing>,
}

impl V2StreamMetrics {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            points_sent: AtomicU64::new(0),
            points_acked: AtomicU64::new(0),
            points_rejected: AtomicU64::new(0),
            bytes_sent: AtomicU64::new(0),
            bytes_acked: AtomicU64::new(0),
            chunks_sent: AtomicU64::new(0),
            chunks_acked: AtomicU64::new(0),
            chunks_rejected: AtomicU64::new(0),
            chunks_dropped: AtomicU64::new(0),
            schemas_declared: AtomicU64::new(0),
            reconnects: AtomicU64::new(0),
            replayed_chunks: AtomicU64::new(0),
            in_flight_chunks: AtomicUsize::new(0),
            started_at: Instant::now(),
            latencies: Mutex::new(LatencyRing::new()),
        })
    }

    pub(crate) fn record_chunk_sent(&self, points: usize, bytes: usize) {
        self.points_sent.fetch_add(points as u64, Ordering::Relaxed);
        self.bytes_sent.fetch_add(bytes as u64, Ordering::Relaxed);
        self.chunks_sent.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_chunk_acked(&self, points: usize, bytes: usize, latency: Duration) {
        self.points_acked
            .fetch_add(points as u64, Ordering::Relaxed);
        self.bytes_acked.fetch_add(bytes as u64, Ordering::Relaxed);
        self.chunks_acked.fetch_add(1, Ordering::Relaxed);
        self.latencies.lock().push(latency);
    }

    pub(crate) fn record_chunk_rejected(&self, points: usize) {
        self.points_rejected
            .fetch_add(points as u64, Ordering::Relaxed);
        self.chunks_rejected.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_chunk_dropped(&self, points: usize) {
        self.points_rejected
            .fetch_add(points as u64, Ordering::Relaxed);
        self.chunks_dropped.fetch_add(1, Ordering::Relaxed);
    }

    /// Points rejected client-side before being sent.
    pub(crate) fn record_client_validation_rejected(&self, points: usize) {
        self.points_rejected
            .fetch_add(points as u64, Ordering::Relaxed);
    }

    pub(crate) fn record_schemas_declared(&self, count: usize) {
        self.schemas_declared
            .fetch_add(count as u64, Ordering::Relaxed);
    }

    pub(crate) fn record_reconnect(&self) {
        self.reconnects.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_replayed_chunk(&self) {
        self.replayed_chunks.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn inc_in_flight_chunks(&self) {
        self.in_flight_chunks.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn dec_in_flight_chunks(&self) {
        let mut current = self.in_flight_chunks.load(Ordering::Relaxed);
        while current > 0 {
            match self.in_flight_chunks.compare_exchange_weak(
                current,
                current - 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(next) => current = next,
            }
        }
    }

    pub(crate) fn snapshot(&self, in_flight_bytes: usize) -> V2StreamMetricsSnapshot {
        let (ack_latency_p50, ack_latency_p99) = self.latencies.lock().percentiles();
        V2StreamMetricsSnapshot {
            points_sent: self.points_sent.load(Ordering::Relaxed),
            points_acked: self.points_acked.load(Ordering::Relaxed),
            points_rejected: self.points_rejected.load(Ordering::Relaxed),
            bytes_sent: self.bytes_sent.load(Ordering::Relaxed),
            bytes_acked: self.bytes_acked.load(Ordering::Relaxed),
            chunks_sent: self.chunks_sent.load(Ordering::Relaxed),
            chunks_acked: self.chunks_acked.load(Ordering::Relaxed),
            chunks_rejected: self.chunks_rejected.load(Ordering::Relaxed),
            chunks_dropped: self.chunks_dropped.load(Ordering::Relaxed),
            schemas_declared: self.schemas_declared.load(Ordering::Relaxed),
            in_flight_chunks: self.in_flight_chunks.load(Ordering::Relaxed),
            in_flight_bytes,
            reconnects: self.reconnects.load(Ordering::Relaxed),
            replayed_chunks: self.replayed_chunks.load(Ordering::Relaxed),
            ack_latency_p50,
            ack_latency_p99,
            elapsed: self.started_at.elapsed(),
        }
    }
}

/// Point-in-time view of a v2 stream's metrics.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct V2StreamMetricsSnapshot {
    pub points_sent: u64,
    pub points_acked: u64,
    pub points_rejected: u64,
    pub bytes_sent: u64,
    pub bytes_acked: u64,
    pub chunks_sent: u64,
    pub chunks_acked: u64,
    pub chunks_rejected: u64,
    pub chunks_dropped: u64,
    pub schemas_declared: u64,
    pub in_flight_chunks: usize,
    pub in_flight_bytes: usize,
    pub reconnects: u64,
    pub replayed_chunks: u64,
    pub ack_latency_p50: Option<Duration>,
    pub ack_latency_p99: Option<Duration>,
    pub elapsed: Duration,
}

impl V2StreamMetricsSnapshot {
    /// Acked chunks per second over the stream's lifetime.
    pub fn acks_per_sec(&self) -> f64 {
        let secs = self.elapsed.as_secs_f64();
        if secs == 0.0 {
            0.0
        } else {
            self.chunks_acked as f64 / secs
        }
    }

    /// Acked points per second over the stream's lifetime.
    pub fn points_acked_per_sec(&self) -> f64 {
        let secs = self.elapsed.as_secs_f64();
        if secs == 0.0 {
            0.0
        } else {
            self.points_acked as f64 / secs
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn counters_accumulate() {
        let m = V2StreamMetrics::new();
        m.record_chunk_sent(10, 100);
        m.record_chunk_sent(5, 50);
        m.record_chunk_acked(10, 100, ms(1));
        m.record_chunk_rejected(3);
        m.record_chunk_dropped(2);
        m.record_client_validation_rejected(4);
        m.record_schemas_declared(2);
        m.record_reconnect();
        m.record_replayed_chunk();
        m.inc_in_flight_chunks();
        m.inc_in_flight_chunks();
        m.dec_in_flight_chunks();
        let s = m.snapshot(77);
        assert_eq!(s.points_sent, 15);
        assert_eq!(s.bytes_sent, 150);
        assert_eq!(s.chunks_sent, 2);
        assert_eq!(s.points_acked, 10);
        assert_eq!(s.bytes_acked, 100);
        assert_eq!(s.chunks_acked, 1);
        assert_eq!(s.points_rejected, 9);
        assert_eq!(s.chunks_rejected, 1);
        assert_eq!(s.chunks_dropped, 1);
        assert_eq!(s.schemas_declared, 2);
        assert_eq!(s.reconnects, 1);
        assert_eq!(s.replayed_chunks, 1);
        assert_eq!(s.in_flight_chunks, 1);
        assert_eq!(s.in_flight_bytes, 77);
    }

    #[test]
    fn dec_in_flight_saturates() {
        let m = V2StreamMetrics::new();
        m.dec_in_flight_chunks();
        assert_eq!(m.snapshot(0).in_flight_chunks, 0);
    }

    #[test]
    fn percentiles_empty() {
        let s = V2StreamMetrics::new().snapshot(0);
        assert_eq!(s.ack_latency_p50, None);
        assert_eq!(s.ack_latency_p99, None);
    }

    #[test]
    fn percentiles_single_sample() {
        let m = V2StreamMetrics::new();
        m.record_chunk_acked(1, 1, ms(7));
        let s = m.snapshot(0);
        assert_eq!(s.ack_latency_p50, Some(ms(7)));
        assert_eq!(s.ack_latency_p99, Some(ms(7)));
    }

    #[test]
    fn percentiles_hundred_samples() {
        let m = V2StreamMetrics::new();
        for i in (1..=100).rev() {
            m.record_chunk_acked(1, 1, ms(i));
        }
        let s = m.snapshot(0);
        assert_eq!(s.ack_latency_p50, Some(ms(50)));
        assert_eq!(s.ack_latency_p99, Some(ms(99)));
    }

    #[test]
    fn ring_wraps_and_overwrites_oldest() {
        let m = V2StreamMetrics::new();
        for _ in 0..LATENCY_RING_CAPACITY {
            m.record_chunk_acked(1, 1, ms(1000));
        }
        for _ in 0..LATENCY_RING_CAPACITY {
            m.record_chunk_acked(1, 1, ms(1));
        }
        assert_eq!(m.latencies.lock().samples.len(), LATENCY_RING_CAPACITY);
        let s = m.snapshot(0);
        assert_eq!(s.ack_latency_p50, Some(ms(1)));
        assert_eq!(s.ack_latency_p99, Some(ms(1)));
    }

    #[test]
    fn rate_helpers() {
        let m = V2StreamMetrics::new();
        let mut s = m.snapshot(0);
        s.chunks_acked = 10;
        s.points_acked = 100;
        s.elapsed = Duration::ZERO;
        assert_eq!(s.acks_per_sec(), 0.0);
        assert_eq!(s.points_acked_per_sec(), 0.0);
        s.elapsed = Duration::from_secs(2);
        assert_eq!(s.acks_per_sec(), 5.0);
        assert_eq!(s.points_acked_per_sec(), 50.0);
    }
}

//! Counters and the ack-latency histogram of the v2 transport.

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// Histogram buckets: bucket `i` holds latencies below `2^i` microseconds. The last bucket is
/// open-ended. 2^25 µs is about 34 s.
const LATENCY_BUCKETS: usize = 26;

/// Live counters, shared by the chunk builder, the pool and every stream session.
#[derive(Debug, Default)]
pub(crate) struct WriteStreamMetrics {
    points_sent: AtomicU64,
    bytes_sent: AtomicU64,
    messages_sent: AtomicU64,
    points_acked: AtomicU64,
    bytes_acked: AtomicU64,
    messages_acked: AtomicU64,
    in_flight_messages: AtomicU64,
    reconnects: AtomicU64,
    stream_errors: AtomicU64,
    replayed_messages: AtomicU64,
    rejected_messages: AtomicU64,
    dropped_points: AtomicU64,
    client_rejected_points: AtomicU64,
    ack_latency: [AtomicU64; LATENCY_BUCKETS],
}

impl WriteStreamMetrics {
    /// A chunk was written to a stream for the first time.
    pub fn chunk_sent(&self, points: usize, bytes: usize) {
        self.points_sent.fetch_add(points as u64, Ordering::Relaxed);
        self.bytes_sent.fetch_add(bytes as u64, Ordering::Relaxed);
        self.messages_sent.fetch_add(1, Ordering::Relaxed);
    }

    /// A chunk was written again on a new stream.
    pub fn chunk_replayed(&self) {
        self.replayed_messages.fetch_add(1, Ordering::Relaxed);
    }

    /// The server accepted a chunk. `latency` runs from its latest send to the ack.
    pub fn chunk_acked(&self, points: usize, bytes: usize, latency: Duration) {
        self.points_acked
            .fetch_add(points as u64, Ordering::Relaxed);
        self.bytes_acked.fetch_add(bytes as u64, Ordering::Relaxed);
        self.messages_acked.fetch_add(1, Ordering::Relaxed);
        self.ack_latency[latency_bucket(latency)].fetch_add(1, Ordering::Relaxed);
    }

    /// The server rejected a chunk, or it was dropped as the head of a failed stream.
    pub fn chunk_dropped(&self, points: usize) {
        self.rejected_messages.fetch_add(1, Ordering::Relaxed);
        self.dropped_points
            .fetch_add(points as u64, Ordering::Relaxed);
    }

    /// Points were refused on the client before being sent.
    pub fn points_rejected_before_send(&self, points: usize) {
        self.client_rejected_points
            .fetch_add(points as u64, Ordering::Relaxed);
    }

    /// A stream ended with an error.
    pub fn stream_error(&self) {
        self.stream_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// A new stream was opened to replace one that ended.
    pub fn reconnected(&self) {
        self.reconnects.fetch_add(1, Ordering::Relaxed);
    }

    /// Sets the number of unanswered messages across all streams by a signed step.
    pub fn in_flight_changed(&self, delta: i64) {
        if delta >= 0 {
            self.in_flight_messages
                .fetch_add(delta as u64, Ordering::Relaxed);
        } else {
            self.in_flight_messages
                .fetch_sub(delta.unsigned_abs(), Ordering::Relaxed);
        }
    }

    pub fn snapshot(&self, in_flight_bytes: usize) -> WriteStreamMetricsSnapshot {
        let buckets: [u64; LATENCY_BUCKETS] =
            std::array::from_fn(|i| self.ack_latency[i].load(Ordering::Relaxed));
        WriteStreamMetricsSnapshot {
            points_sent: self.points_sent.load(Ordering::Relaxed),
            bytes_sent: self.bytes_sent.load(Ordering::Relaxed),
            messages_sent: self.messages_sent.load(Ordering::Relaxed),
            points_acked: self.points_acked.load(Ordering::Relaxed),
            bytes_acked: self.bytes_acked.load(Ordering::Relaxed),
            messages_acked: self.messages_acked.load(Ordering::Relaxed),
            in_flight_messages: self.in_flight_messages.load(Ordering::Relaxed),
            in_flight_bytes: in_flight_bytes as u64,
            reconnects: self.reconnects.load(Ordering::Relaxed),
            stream_errors: self.stream_errors.load(Ordering::Relaxed),
            replayed_messages: self.replayed_messages.load(Ordering::Relaxed),
            rejected_messages: self.rejected_messages.load(Ordering::Relaxed),
            dropped_points: self.dropped_points.load(Ordering::Relaxed),
            client_rejected_points: self.client_rejected_points.load(Ordering::Relaxed),
            ack_latency_p50: percentile(&buckets, 0.50),
            ack_latency_p99: percentile(&buckets, 0.99),
        }
    }
}

fn latency_bucket(latency: Duration) -> usize {
    let micros = latency.as_micros().min(u64::MAX as u128) as u64;
    // Smallest i with micros < 2^i.
    let bucket = (u64::BITS - micros.leading_zeros()) as usize;
    bucket.min(LATENCY_BUCKETS - 1)
}

/// The upper bound of the bucket holding the given quantile, or `None` with no samples.
fn percentile(buckets: &[u64; LATENCY_BUCKETS], quantile: f64) -> Option<Duration> {
    let total: u64 = buckets.iter().sum();
    if total == 0 {
        return None;
    }
    let rank = ((total as f64) * quantile).ceil().max(1.0) as u64;
    let mut seen = 0;
    for (i, count) in buckets.iter().enumerate() {
        seen += count;
        if seen >= rank {
            return Some(Duration::from_micros(1 << i));
        }
    }
    Some(Duration::from_micros(1 << (LATENCY_BUCKETS - 1)))
}

/// A point-in-time copy of the v2 transport's counters.
///
/// Counters are totals since the stream was built. Take two snapshots to get a rate. Latency
/// percentiles are upper bounds from a power-of-two histogram over the stream's whole life.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct WriteStreamMetricsSnapshot {
    /// Points in chunks written to a stream, counted once however often they are replayed.
    pub points_sent: u64,
    /// Encoded chunk bytes written, before compression, counted once.
    pub bytes_sent: u64,
    pub messages_sent: u64,
    /// Points in chunks the server accepted.
    pub points_acked: u64,
    pub bytes_acked: u64,
    pub messages_acked: u64,
    /// Messages sent and not yet answered, across all streams.
    pub in_flight_messages: u64,
    /// Bytes held of the global budget: queued, in flight or waiting for replay.
    pub in_flight_bytes: u64,
    /// Streams opened to replace one that ended.
    pub reconnects: u64,
    /// Streams that ended with an error.
    pub stream_errors: u64,
    /// Chunks written again on a new stream.
    pub replayed_messages: u64,
    /// Chunks the server rejected, plus chunks dropped as the head of a failed stream.
    pub rejected_messages: u64,
    /// Points in those chunks.
    pub dropped_points: u64,
    /// Points refused on the client before being sent (limit checks, schema budget).
    pub client_rejected_points: u64,
    pub ack_latency_p50: Option<std::time::Duration>,
    pub ack_latency_p99: Option<std::time::Duration>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latency_buckets_are_powers_of_two_micros() {
        assert_eq!(latency_bucket(Duration::ZERO), 0);
        assert_eq!(latency_bucket(Duration::from_micros(1)), 1);
        assert_eq!(latency_bucket(Duration::from_micros(1023)), 10);
        assert_eq!(latency_bucket(Duration::from_micros(1024)), 11);
        assert_eq!(
            latency_bucket(Duration::from_secs(3600)),
            LATENCY_BUCKETS - 1
        );
    }

    #[test]
    fn percentiles_come_from_the_histogram() {
        let metrics = WriteStreamMetrics::default();
        assert_eq!(metrics.snapshot(0).ack_latency_p50, None);

        for _ in 0..99 {
            metrics.chunk_acked(10, 100, Duration::from_micros(900));
        }
        metrics.chunk_acked(10, 100, Duration::from_millis(500));

        let snapshot = metrics.snapshot(42);
        assert_eq!(snapshot.messages_acked, 100);
        assert_eq!(snapshot.points_acked, 1_000);
        assert_eq!(snapshot.in_flight_bytes, 42);
        assert_eq!(snapshot.ack_latency_p50, Some(Duration::from_micros(1024)));
        assert_eq!(snapshot.ack_latency_p99, Some(Duration::from_micros(1024)));
    }

    #[test]
    fn in_flight_moves_both_ways() {
        let metrics = WriteStreamMetrics::default();
        metrics.in_flight_changed(3);
        metrics.in_flight_changed(-2);
        assert_eq!(metrics.snapshot(0).in_flight_messages, 1);
    }
}

//! Counters and the ack-latency histogram of the v2 transport.

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// Each power of two of microseconds is split into this many equal buckets, so a reported
/// percentile is at most 1/16 above the true value.
const SUB_BUCKETS: usize = 16;
const SUB_BUCKET_BITS: u32 = SUB_BUCKETS.trailing_zeros();
/// Latencies of 2^32 µs (about 71 minutes) and above share the last bucket.
const MAX_LATENCY_BITS: u32 = 32;
/// Buckets `0..16` hold one microsecond each. Above that, every power of two from 2^4 to 2^31
/// has 16 buckets.
const LATENCY_BUCKETS: usize =
    SUB_BUCKETS + (MAX_LATENCY_BITS - SUB_BUCKET_BITS) as usize * SUB_BUCKETS;

/// Live counters, shared by the chunk builder, the pool and every stream session.
#[derive(Debug)]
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

impl Default for WriteStreamMetrics {
    fn default() -> Self {
        Self {
            points_sent: AtomicU64::default(),
            bytes_sent: AtomicU64::default(),
            messages_sent: AtomicU64::default(),
            points_acked: AtomicU64::default(),
            bytes_acked: AtomicU64::default(),
            messages_acked: AtomicU64::default(),
            in_flight_messages: AtomicU64::default(),
            reconnects: AtomicU64::default(),
            stream_errors: AtomicU64::default(),
            replayed_messages: AtomicU64::default(),
            rejected_messages: AtomicU64::default(),
            dropped_points: AtomicU64::default(),
            client_rejected_points: AtomicU64::default(),
            ack_latency: std::array::from_fn(|_| AtomicU64::default()),
        }
    }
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

    /// A chunk was dropped after it was built, sent or not: the server rejected it or refused a
    /// schema it uses, a call ended on it, or its stream's task stopped.
    pub fn chunk_dropped(&self, points: usize) {
        self.rejected_messages.fetch_add(1, Ordering::Relaxed);
        self.dropped_points
            .fetch_add(points as u64, Ordering::Relaxed);
    }

    /// Points were refused on the client before they were built into a chunk.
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
    if micros < SUB_BUCKETS as u64 {
        return micros as usize;
    }
    // 2^bits <= micros < 2^(bits + 1), with bits >= SUB_BUCKET_BITS.
    let bits = u64::BITS - 1 - micros.leading_zeros();
    if bits >= MAX_LATENCY_BITS {
        return LATENCY_BUCKETS - 1;
    }
    let octave = (bits - SUB_BUCKET_BITS) as usize;
    // The SUB_BUCKET_BITS bits below the leading one say which sixteenth of the octave it is.
    let sub = ((micros >> (bits - SUB_BUCKET_BITS)) as usize) & (SUB_BUCKETS - 1);
    SUB_BUCKETS + octave * SUB_BUCKETS + sub
}

/// The exclusive upper bound of a bucket, in microseconds.
fn bucket_upper_bound_micros(bucket: usize) -> u64 {
    if bucket < SUB_BUCKETS {
        return bucket as u64 + 1;
    }
    let octave = ((bucket - SUB_BUCKETS) / SUB_BUCKETS) as u32;
    let sub = ((bucket - SUB_BUCKETS) % SUB_BUCKETS) as u64;
    (SUB_BUCKETS as u64 + sub + 1) << octave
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
            return Some(Duration::from_micros(bucket_upper_bound_micros(i)));
        }
    }
    Some(Duration::from_micros(bucket_upper_bound_micros(
        LATENCY_BUCKETS - 1,
    )))
}

/// A copy of the v2 transport's counters.
///
/// Counters are totals since the stream was built. Take two snapshots to get a rate. The
/// counters are read one after another, so a snapshot taken while the stream is busy can be a
/// chunk apart between fields.
///
/// Every point handed to the stream ends up in exactly one of `points_acked`, `dropped_points`
/// and `client_rejected_points`.
///
/// The latency percentiles cover the accepted chunks of the stream's whole life. Each latency
/// runs from a chunk's latest send to its acceptance, so time spent queued or waiting for
/// replay is not in it. They come from a histogram: a percentile is the upper edge of its
/// bucket, at most 1/16 above the true value. Latencies of 2^32 µs (about 71 minutes) or more
/// are all reported as that.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct WriteStreamMetricsSnapshot {
    /// Points in chunks handed to a call, counted once however often they are replayed.
    pub points_sent: u64,
    /// Encoded bytes of those chunks, before compression, counted once.
    pub bytes_sent: u64,
    /// Chunks handed to a call, counted once. Schema declarations are not counted.
    pub messages_sent: u64,
    /// Points in chunks the server accepted.
    pub points_acked: u64,
    /// Encoded bytes of those chunks, before compression.
    pub bytes_acked: u64,
    /// Chunks the server accepted.
    pub messages_acked: u64,
    /// Messages sent and not yet answered, across all streams: chunks and schema declarations.
    pub in_flight_messages: u64,
    /// Bytes held of the global budget: chunks queued, in flight or waiting for replay.
    pub in_flight_bytes: u64,
    /// Calls opened to replace one that ended, whatever the reason: every call after a
    /// stream's first.
    pub reconnects: u64,
    /// Calls that ended abnormally: one for each
    /// [`StreamError`](crate::listener::WriteStreamEvent::StreamError) event. Routine ends are
    /// not counted.
    pub stream_errors: u64,
    /// Chunks sent again on a new call, counted every time.
    pub replayed_messages: u64,
    /// Chunks dropped after they were built, whatever the reason and whether or not they had
    /// been sent: the server rejected the chunk or refused a schema it uses, a call ended on
    /// it, or its stream's task stopped. A chunk the server rejected for the token is not
    /// dropped, so it is not counted.
    pub rejected_messages: u64,
    /// Points in those chunks.
    pub dropped_points: u64,
    /// Points refused on the client before they were built into a chunk: limit checks, the
    /// schema budget, and channels whose schema the server has refused for good.
    pub client_rejected_points: u64,
    /// `None` until a chunk has been accepted.
    pub ack_latency_p50: Option<std::time::Duration>,
    /// `None` until a chunk has been accepted.
    pub ack_latency_p99: Option<std::time::Duration>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_latencies_have_a_bucket_per_microsecond() {
        assert_eq!(latency_bucket(Duration::ZERO), 0);
        assert_eq!(latency_bucket(Duration::from_micros(1)), 1);
        assert_eq!(latency_bucket(Duration::from_micros(15)), 15);
        assert_eq!(latency_bucket(Duration::from_micros(16)), 16);
        assert_eq!(bucket_upper_bound_micros(0), 1);
        assert_eq!(bucket_upper_bound_micros(15), 16);
        assert_eq!(bucket_upper_bound_micros(16), 17);
    }

    #[test]
    fn every_latency_falls_inside_its_bucket_and_within_a_sixteenth_of_its_bound() {
        let mut micros = 1u64;
        while micros < 1 << MAX_LATENCY_BITS {
            for value in [micros, micros + micros / 3, micros * 2 - 1] {
                let bucket = latency_bucket(Duration::from_micros(value));
                let upper = bucket_upper_bound_micros(bucket);
                assert!(value < upper, "{value} µs is not below its bound {upper}");
                let lower = if bucket == 0 {
                    0
                } else {
                    bucket_upper_bound_micros(bucket - 1)
                };
                assert!(
                    value >= lower,
                    "{value} µs is below its bucket's start {lower}"
                );
                assert!(
                    (upper - value) * 16 <= value.max(16),
                    "{value} µs is reported as {upper}"
                );
            }
            micros *= 2;
        }
    }

    #[test]
    fn buckets_are_contiguous_and_the_last_is_open_ended() {
        for bucket in 1..LATENCY_BUCKETS {
            assert!(bucket_upper_bound_micros(bucket) > bucket_upper_bound_micros(bucket - 1));
        }
        assert_eq!(
            bucket_upper_bound_micros(LATENCY_BUCKETS - 1),
            1 << MAX_LATENCY_BITS
        );
        assert_eq!(
            latency_bucket(Duration::from_secs(24 * 3600)),
            LATENCY_BUCKETS - 1
        );
        assert_eq!(latency_bucket(Duration::MAX), LATENCY_BUCKETS - 1);
    }

    #[test]
    fn percentiles_come_from_the_histogram() {
        let metrics = WriteStreamMetrics::default();
        assert_eq!(metrics.snapshot(0).ack_latency_p50, None);

        for _ in 0..98 {
            metrics.chunk_acked(10, 100, Duration::from_millis(114));
        }
        metrics.chunk_acked(10, 100, Duration::from_millis(200));
        metrics.chunk_acked(10, 100, Duration::from_millis(200));

        let snapshot = metrics.snapshot(42);
        assert_eq!(snapshot.messages_acked, 100);
        assert_eq!(snapshot.points_acked, 1_000);
        assert_eq!(snapshot.in_flight_bytes, 42);
        // 114 ms sits in the bucket [110.592 ms, 114.688 ms), 200 ms in [196.608, 204.8).
        assert_eq!(
            snapshot.ack_latency_p50,
            Some(Duration::from_micros(114_688))
        );
        assert_eq!(
            snapshot.ack_latency_p99,
            Some(Duration::from_micros(204_800))
        );
    }

    #[test]
    fn in_flight_moves_both_ways() {
        let metrics = WriteStreamMetrics::default();
        metrics.in_flight_changed(3);
        metrics.in_flight_changed(-2);
        assert_eq!(metrics.snapshot(0).in_flight_messages, 1);
    }
}

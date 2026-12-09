//! Transport-independent delivery and bandwidth counters for a [`super::NominalDatasetStream`].

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use crate::v2::StreamTransport;
use crate::v2::V2StreamMetricsSnapshot;

/// Delivery and bandwidth counters for the v1 HTTP/file transport.
///
/// Shared by the stream's request dispatchers and the consumers the builder creates: the Core
/// consumer records what it sends and what Core accepts, the fallback wrapper records spills, and
/// the dispatchers record requests the consumer reported as failed.
#[derive(Debug)]
pub(crate) struct V1StreamMetrics {
    points_sent: AtomicU64,
    points_acked: AtomicU64,
    points_spilled_to_fallback: AtomicU64,
    points_failed: AtomicU64,
    uncompressed_bytes_sent: AtomicU64,
    wire_bytes_sent: AtomicU64,
    requests_sent: AtomicU64,
    started_at: Instant,
}

impl V1StreamMetrics {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            points_sent: AtomicU64::new(0),
            points_acked: AtomicU64::new(0),
            points_spilled_to_fallback: AtomicU64::new(0),
            points_failed: AtomicU64::new(0),
            uncompressed_bytes_sent: AtomicU64::new(0),
            wire_bytes_sent: AtomicU64::new(0),
            requests_sent: AtomicU64::new(0),
            started_at: Instant::now(),
        })
    }

    /// Records one request about to be sent to Core.
    pub(crate) fn record_request_sent(
        &self,
        points: usize,
        uncompressed_bytes: usize,
        wire_bytes: usize,
    ) {
        self.points_sent.fetch_add(points as u64, Ordering::Relaxed);
        self.uncompressed_bytes_sent
            .fetch_add(uncompressed_bytes as u64, Ordering::Relaxed);
        self.wire_bytes_sent
            .fetch_add(wire_bytes as u64, Ordering::Relaxed);
        self.requests_sent.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_points_acked(&self, points: usize) {
        self.points_acked
            .fetch_add(points as u64, Ordering::Relaxed);
    }

    pub(crate) fn record_points_spilled(&self, points: usize) {
        self.points_spilled_to_fallback
            .fetch_add(points as u64, Ordering::Relaxed);
    }

    pub(crate) fn record_points_failed(&self, points: usize) {
        self.points_failed
            .fetch_add(points as u64, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> StreamBandwidthSnapshot {
        StreamBandwidthSnapshot {
            transport: StreamTransport::V1Http,
            points_sent: self.points_sent.load(Ordering::Relaxed),
            points_acked: self.points_acked.load(Ordering::Relaxed),
            points_spilled_to_fallback: self.points_spilled_to_fallback.load(Ordering::Relaxed),
            points_failed: self.points_failed.load(Ordering::Relaxed),
            uncompressed_bytes_sent: self.uncompressed_bytes_sent.load(Ordering::Relaxed),
            wire_bytes_sent: self.wire_bytes_sent.load(Ordering::Relaxed),
            requests_or_chunks_sent: self.requests_sent.load(Ordering::Relaxed),
            elapsed: self.started_at.elapsed(),
        }
    }
}

/// Point-in-time delivery and bandwidth view of a stream, uniform across transports.
///
/// On [`StreamTransport::V1Http`], bytes and requests are counted by the Core consumer the
/// builder creates, once per request (HTTP-level retries inside the client are not re-counted);
/// `uncompressed_bytes_sent` is the encoded `WriteRequestNominal` and `wire_bytes_sent` the
/// zstd-compressed request body. Streams without a Core consumer (file-only, or custom consumers
/// passed to [`NominalDatasetStream::new_with_consumer`](super::NominalDatasetStream::new_with_consumer))
/// only count `points_failed`.
///
/// On [`StreamTransport::V2Grpc`], this is derived from [`V2StreamMetricsSnapshot`]:
/// `uncompressed_bytes_sent` is `bytes_sent` (encoded `WriteChunk`s), `wire_bytes_sent` the
/// gRPC-compressed request body bytes (chunks and schema declarations), `points_failed` is
/// `points_rejected`, and `requests_or_chunks_sent` is `chunks_sent`; all include replays.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StreamBandwidthSnapshot {
    pub transport: StreamTransport,
    pub points_sent: u64,
    /// Points Core accepted.
    pub points_acked: u64,
    /// Points written to the file fallback after Core delivery failed.
    pub points_spilled_to_fallback: u64,
    /// Points neither accepted by Core nor written to the file fallback.
    pub points_failed: u64,
    pub uncompressed_bytes_sent: u64,
    pub wire_bytes_sent: u64,
    /// HTTP requests (v1) or `WriteChunk` messages (v2) sent.
    pub requests_or_chunks_sent: u64,
    pub elapsed: Duration,
}

impl StreamBandwidthSnapshot {
    pub(crate) fn from_v2(snapshot: &V2StreamMetricsSnapshot) -> Self {
        Self {
            transport: StreamTransport::V2Grpc,
            points_sent: snapshot.points_sent,
            points_acked: snapshot.points_acked,
            points_spilled_to_fallback: snapshot.points_spilled_to_fallback,
            points_failed: snapshot.points_rejected,
            uncompressed_bytes_sent: snapshot.bytes_sent,
            wire_bytes_sent: snapshot.wire_bytes_sent,
            requests_or_chunks_sent: snapshot.chunks_sent,
            elapsed: snapshot.elapsed,
        }
    }

    /// Uncompressed bytes sent per point sent, or `None` before any point was sent.
    pub fn uncompressed_bytes_per_point(&self) -> Option<f64> {
        ratio(self.uncompressed_bytes_sent, self.points_sent)
    }

    /// Wire bytes sent per point sent, or `None` before any point was sent.
    pub fn wire_bytes_per_point(&self) -> Option<f64> {
        ratio(self.wire_bytes_sent, self.points_sent)
    }

    /// Uncompressed bytes per wire byte (higher is better), or `None` before any byte was sent.
    pub fn compression_ratio(&self) -> Option<f64> {
        ratio(self.uncompressed_bytes_sent, self.wire_bytes_sent)
    }

    /// Wire bytes sent per second over the stream's lifetime.
    pub fn wire_bytes_per_second(&self) -> f64 {
        per_second(self.wire_bytes_sent, self.elapsed)
    }

    /// Points sent per second over the stream's lifetime.
    pub fn points_per_second(&self) -> f64 {
        per_second(self.points_sent, self.elapsed)
    }
}

fn ratio(numerator: u64, denominator: u64) -> Option<f64> {
    (denominator > 0).then(|| numerator as f64 / denominator as f64)
}

fn per_second(count: u64, elapsed: Duration) -> f64 {
    let secs = elapsed.as_secs_f64();
    if secs == 0.0 {
        0.0
    } else {
        count as f64 / secs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn helpers_derive_rates_and_ratios() {
        let metrics = V1StreamMetrics::new();
        let empty = metrics.snapshot();
        assert_eq!(empty.transport, StreamTransport::V1Http);
        assert_eq!(empty.uncompressed_bytes_per_point(), None);
        assert_eq!(empty.wire_bytes_per_point(), None);
        assert_eq!(empty.compression_ratio(), None);

        metrics.record_request_sent(100, 2_000, 500);
        metrics.record_points_acked(60);
        metrics.record_points_spilled(30);
        metrics.record_points_failed(10);
        let mut s = metrics.snapshot();
        assert_eq!(
            (
                s.points_sent,
                s.points_acked,
                s.points_spilled_to_fallback,
                s.points_failed
            ),
            (100, 60, 30, 10)
        );
        assert_eq!(s.requests_or_chunks_sent, 1);
        assert_eq!(s.uncompressed_bytes_per_point(), Some(20.0));
        assert_eq!(s.wire_bytes_per_point(), Some(5.0));
        assert_eq!(s.compression_ratio(), Some(4.0));

        s.elapsed = Duration::ZERO;
        assert_eq!(s.wire_bytes_per_second(), 0.0);
        assert_eq!(s.points_per_second(), 0.0);
        s.elapsed = Duration::from_secs(2);
        assert_eq!(s.wire_bytes_per_second(), 250.0);
        assert_eq!(s.points_per_second(), 50.0);
    }
}

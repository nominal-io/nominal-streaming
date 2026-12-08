//! What happens to points when they leave the v2 pipeline.
//!
//! Every point pushed into a stream is counted in `unflushed_points` until it is *resolved*:
//! accepted by the server, rejected by the server, dropped as the head of a failed stream, or
//! refused on the client before being sent. Dropping the stream waits for that count to reach
//! zero, so each point must be resolved exactly once, through one of the methods here.

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use crate::listener::NominalStreamListener;
use crate::listener::WriteStreamEvent;
use crate::types::ChannelDescriptor;
use crate::write_stream::BuiltChunk;
use crate::write_stream::ByteBudget;
use crate::write_stream::WriteStreamError;
use crate::write_stream::WriteStreamMetrics;
use crate::write_stream::WriteStreamMetricsSnapshot;

/// Shared by the pool, the chunk builder and every stream session.
#[derive(Debug)]
pub(crate) struct Accounting {
    /// Bytes of built chunks that are not resolved yet. The pool acquires; resolving releases.
    pub budget: ByteBudget,
    /// The stream's count of points that are not resolved yet.
    unflushed_points: Arc<AtomicUsize>,
    listeners: Vec<Arc<dyn NominalStreamListener>>,
    pub metrics: WriteStreamMetrics,
}

impl Accounting {
    pub fn new(
        max_in_flight_bytes: usize,
        unflushed_points: Arc<AtomicUsize>,
        listeners: Vec<Arc<dyn NominalStreamListener>>,
    ) -> Self {
        Self {
            budget: ByteBudget::new(max_in_flight_bytes),
            unflushed_points,
            listeners,
            metrics: WriteStreamMetrics::default(),
        }
    }

    /// The server accepted `chunk`. `latency` runs from its latest send to the ack.
    pub fn chunk_accepted(&self, chunk: &BuiltChunk, latency: Duration) {
        self.metrics
            .chunk_acked(chunk.points, chunk.budget_bytes(), latency);
        self.resolve_chunk(chunk);
    }

    /// `chunk` will not reach Core: the server rejected it, its schema declaration was
    /// rejected, or it was the head of a stream that ended on a message the server can't accept.
    pub fn chunk_dropped(&self, chunk: &BuiltChunk, error: &WriteStreamError) {
        self.metrics.chunk_dropped(chunk.points);
        let channels = chunk.channel_points();
        self.notify(&WriteStreamEvent::PointsDropped {
            error,
            channels: &channels,
        });
        self.resolve_chunk(chunk);
    }

    /// Points were refused before being built into a chunk (a limit check, or no room for the
    /// schema). They hold no budget.
    pub fn points_rejected_before_send(
        &self,
        channels: &[(ChannelDescriptor, usize)],
        error: &WriteStreamError,
    ) {
        let points: usize = channels.iter().map(|(_, points)| points).sum();
        if points == 0 {
            return;
        }
        self.metrics.points_rejected_before_send(points);
        self.notify(&WriteStreamEvent::PointsDropped { error, channels });
        self.unflushed_points.fetch_sub(points, Ordering::Release);
    }

    /// A stream ended abnormally. No points are resolved: unacknowledged chunks are replayed.
    pub fn stream_error(&self, stream_index: usize, error: &WriteStreamError) {
        self.metrics.stream_error();
        self.notify(&WriteStreamEvent::StreamError {
            stream_index,
            error,
        });
    }

    pub fn snapshot(&self) -> WriteStreamMetricsSnapshot {
        self.metrics.snapshot(self.budget.in_use())
    }

    fn resolve_chunk(&self, chunk: &BuiltChunk) {
        self.budget.release(chunk.budget_bytes());
        self.unflushed_points
            .fetch_sub(chunk.points, Ordering::Release);
    }

    fn notify(&self, event: &WriteStreamEvent<'_>) {
        for listener in &self.listeners {
            listener.on_write_stream_event(event);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Mutex;

    use bytes::Bytes;
    use nominal_api::tonic::io::nominal::scout::api::proto::WriteRequestNominal;
    use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;
    use nominal_api::tonic::nominal::channel_writer::v2::Schema;

    use super::*;
    use crate::write_stream::ChunkChannel;
    use crate::write_stream::SchemaEntry;
    use crate::write_stream::SchemaKey;

    #[derive(Debug, Default)]
    struct Recorder {
        dropped: Mutex<Vec<(String, usize)>>,
        stream_errors: AtomicUsize,
    }

    impl NominalStreamListener for Recorder {
        fn on_error(&self, _error: &dyn Error, _request: &WriteRequestNominal) {}

        fn on_write_stream_event(&self, event: &WriteStreamEvent<'_>) {
            match event {
                WriteStreamEvent::PointsDropped { channels, .. } => {
                    let mut dropped = self.dropped.lock().unwrap();
                    for (descriptor, points) in channels.iter() {
                        dropped.push((descriptor.name.clone(), *points));
                    }
                }
                WriteStreamEvent::StreamError { .. } => {
                    self.stream_errors.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    fn chunk(name: &str, points: usize, bytes: usize) -> BuiltChunk {
        let descriptor = ChannelDescriptor::new(name);
        BuiltChunk {
            stream_index: 0,
            encoded: Bytes::from(vec![0u8; bytes]),
            channels: vec![ChunkChannel {
                schema: Arc::new(SchemaEntry {
                    id: 1,
                    key: SchemaKey {
                        descriptor,
                        channel_type: ChannelType::Double,
                    },
                    stream_index: 0,
                    proto: Schema::default(),
                    encoded_len: 0,
                }),
                points,
            }],
            points,
        }
    }

    #[test]
    fn every_outcome_resolves_points_and_budget_once() {
        let unflushed = Arc::new(AtomicUsize::new(60));
        let recorder = Arc::new(Recorder::default());
        let accounting = Accounting::new(1_000, Arc::clone(&unflushed), vec![recorder.clone()]);

        let accepted = chunk("a", 10, 100);
        let dropped = chunk("b", 20, 200);
        accounting.budget.acquire(accepted.budget_bytes());
        accounting.budget.acquire(dropped.budget_bytes());

        accounting.chunk_accepted(&accepted, Duration::from_millis(1));
        assert_eq!(unflushed.load(Ordering::Acquire), 50);
        assert_eq!(accounting.budget.in_use(), 200);

        accounting.chunk_dropped(&dropped, &WriteStreamError::Rejected("nope".to_string()));
        assert_eq!(unflushed.load(Ordering::Acquire), 30);
        assert_eq!(accounting.budget.in_use(), 0);

        accounting.points_rejected_before_send(
            &[(ChannelDescriptor::new("c"), 30)],
            &WriteStreamError::LimitExceeded("too long".to_string()),
        );
        assert_eq!(unflushed.load(Ordering::Acquire), 0);

        accounting.stream_error(0, &WriteStreamError::StreamEnded("gone".to_string()));
        assert_eq!(unflushed.load(Ordering::Acquire), 0);

        assert_eq!(
            *recorder.dropped.lock().unwrap(),
            vec![("b".to_string(), 20), ("c".to_string(), 30)]
        );
        assert_eq!(recorder.stream_errors.load(Ordering::Relaxed), 1);

        let snapshot = accounting.snapshot();
        assert_eq!(snapshot.points_acked, 10);
        assert_eq!(snapshot.dropped_points, 20);
        assert_eq!(snapshot.client_rejected_points, 30);
        assert_eq!(snapshot.stream_errors, 1);
    }
}

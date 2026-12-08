//! The stream pool: K sessions and the route from buffered points to them.

use std::collections::HashMap;
use std::sync::Arc;

use conjure_object::ResourceIdentifier;
use nominal_api::tonic::io::nominal::scout::api::proto::points::PointsType;
use tokio::sync::mpsc;

use crate::types::ChannelDescriptor;
use crate::write_stream::chunk::BuildOutput;
use crate::write_stream::chunk::ChunkBuilder;
use crate::write_stream::chunk::RejectedPoints;
use crate::write_stream::session::run_session;
use crate::write_stream::Accounting;
use crate::write_stream::QueuedChunk;
use crate::write_stream::StreamConnector;
use crate::write_stream::WriteStreamError;
use crate::write_stream::WriteStreamMetricsSnapshot;
use crate::write_stream::WriteStreamOpts;

/// Chunks that may wait in front of one session.
///
/// A session takes a chunk only when its in-flight window has room, so a deeper queue adds no
/// throughput. It is kept small so a stalled stream blocks the batch threads after a few chunks
/// even when the chunks are far too small for the byte budget to notice them.
const SESSION_QUEUE_CHUNKS: usize = 4;

/// A fixed set of `opts.streams` sessions for one dataset.
///
/// Dropping the pool closes every session's input. Each session then finishes what it holds and
/// exits. The drop does not wait for them.
#[derive(Debug)]
pub(crate) struct WriteStreamPool {
    builder: ChunkBuilder,
    /// The input of session `i`, at index `i`.
    sessions: Vec<mpsc::Sender<QueuedChunk>>,
    accounting: Arc<Accounting>,
}

impl WriteStreamPool {
    /// Spawns the sessions on `handle`. Nothing connects until there is data to send.
    ///
    /// It may be called from outside a tokio runtime. Called on one of the runtime's own
    /// workers, the last session can't start until that worker is free again, so a caller that
    /// may go on to block the worker should call this from another thread.
    pub fn new(
        handle: &tokio::runtime::Handle,
        connector: Arc<dyn StreamConnector>,
        dataset_rid: &ResourceIdentifier,
        opts: &WriteStreamOpts,
        accounting: Arc<Accounting>,
    ) -> Self {
        let builder = ChunkBuilder::new(dataset_rid, opts);
        let sessions = (0..opts.streams)
            .map(|stream_index| {
                let (chunks_tx, chunks_rx) = mpsc::channel(SESSION_QUEUE_CHUNKS);
                handle.spawn(run_session(
                    stream_index,
                    opts.clone(),
                    Arc::clone(&connector),
                    Arc::clone(&accounting),
                    chunks_rx,
                ));
                chunks_tx
            })
            .collect();
        Self {
            builder,
            sessions,
            accounting,
        }
    }

    /// Builds chunks from the points taken from a series buffer and hands each to its stream.
    ///
    /// Called from the batch threads, never from an async task. It blocks while the global byte
    /// budget is full or a stream's queue is full, which is what makes `push()` block.
    ///
    /// Every point passed in is resolved through the pool's [`Accounting`] exactly once: here
    /// when it is refused or its session is gone, otherwise by the session that takes its chunk.
    pub fn submit(&self, points: HashMap<ChannelDescriptor, PointsType>) {
        route(&self.sessions, &self.accounting, self.builder.build(points));
    }

    pub fn metrics(&self) -> WriteStreamMetricsSnapshot {
        self.accounting.snapshot()
    }
}

/// Reports the points the builder refused and queues each chunk for its session, in order.
fn route(
    sessions: &[mpsc::Sender<QueuedChunk>],
    accounting: &Arc<Accounting>,
    output: BuildOutput,
) {
    let BuildOutput { chunks, rejected } = output;

    // Refused points hold no budget, so they are resolved before anything below can block.
    report_rejected(accounting, rejected);

    // Strictly in the builder's order: a channel is pinned to one stream, so this order is the
    // order its points reach the server in.
    for chunk in chunks {
        accounting.budget.acquire(chunk.budget_bytes());

        let Some(session) = sessions.get(chunk.stream_index) else {
            let error = WriteStreamError::StreamEnded(format!(
                "the pool has no stream {} (it has {})",
                chunk.stream_index,
                sessions.len()
            ));
            accounting.chunk_dropped(&chunk, &error);
            continue;
        };

        // The send fails only when the session's task is gone: its runtime shut down, or it
        // panicked. Nothing will ever take the chunk, so it is resolved here: dropping the
        // stream waits for every point to be resolved.
        let queued = QueuedChunk::new(chunk, Arc::clone(accounting));
        if let Err(mpsc::error::SendError(queued)) = session.blocking_send(queued) {
            let chunk = queued.into_chunk();
            let error = WriteStreamError::StreamEnded(format!(
                "stream {} is no longer running",
                chunk.stream_index
            ));
            accounting.chunk_dropped(&chunk, &error);
        }
    }
}

/// Reports refused points with one event per distinct reason.
///
/// A flush can refuse thousands of channels for the same reason (a stream out of schema room),
/// and listeners should hear about that once, not once per channel.
fn report_rejected(accounting: &Accounting, rejected: Vec<RejectedPoints>) {
    if rejected.is_empty() {
        return;
    }

    let mut groups: Vec<(WriteStreamError, Vec<(ChannelDescriptor, usize)>)> = Vec::new();
    // Keyed by the rendered error because `WriteStreamError` is not `Hash`. Two errors that
    // render the same are the same to whoever reads the report.
    let mut group_of: HashMap<String, usize> = HashMap::new();
    for RejectedPoints {
        descriptor,
        points,
        error,
    } in rejected
    {
        let group = *group_of.entry(error.to_string()).or_insert_with(|| {
            groups.push((error, Vec::new()));
            groups.len() - 1
        });
        groups[group].1.push((descriptor, points));
    }

    for (error, channels) in &groups {
        accounting.points_rejected_before_send(channels, error);
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Mutex;
    use std::thread;
    use std::time::Duration;

    use bytes::Bytes;
    use nominal_api::tonic::io::nominal::scout::api::proto::WriteRequestNominal;
    use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;
    use nominal_api::tonic::nominal::channel_writer::v2::Schema;

    use super::*;
    use crate::listener::NominalStreamListener;
    use crate::listener::WriteStreamEvent;
    use crate::write_stream::BuiltChunk;
    use crate::write_stream::ChunkChannel;
    use crate::write_stream::SchemaEntry;
    use crate::write_stream::SchemaKey;

    /// One `PointsDropped` event: the rendered error and the point count per channel name.
    type Dropped = (String, Vec<(String, usize)>);

    #[derive(Debug, Default)]
    struct Recorder {
        dropped: Mutex<Vec<Dropped>>,
    }

    impl NominalStreamListener for Recorder {
        fn on_error(&self, _error: &dyn Error, _request: &WriteRequestNominal) {}

        fn on_write_stream_event(&self, event: &WriteStreamEvent<'_>) {
            if let WriteStreamEvent::PointsDropped { error, channels } = event {
                self.dropped.lock().unwrap().push((
                    error.to_string(),
                    channels
                        .iter()
                        .map(|(descriptor, points)| (descriptor.name.clone(), *points))
                        .collect(),
                ));
            }
        }
    }

    struct Fixture {
        unflushed: Arc<AtomicUsize>,
        recorder: Arc<Recorder>,
        accounting: Arc<Accounting>,
    }

    fn fixture(budget_bytes: usize, unflushed_points: usize) -> Fixture {
        let unflushed = Arc::new(AtomicUsize::new(unflushed_points));
        let recorder = Arc::new(Recorder::default());
        let accounting = Arc::new(Accounting::new(
            budget_bytes,
            Arc::clone(&unflushed),
            vec![recorder.clone()],
        ));
        Fixture {
            unflushed,
            recorder,
            accounting,
        }
    }

    fn chunk(stream_index: usize, name: &str, points: usize, bytes: usize) -> BuiltChunk {
        BuiltChunk {
            stream_index,
            encoded: Bytes::from(vec![0u8; bytes]),
            channels: vec![ChunkChannel {
                schema: Arc::new(SchemaEntry {
                    id: 1,
                    key: SchemaKey {
                        descriptor: ChannelDescriptor::new(name),
                        channel_type: ChannelType::Double,
                    },
                    stream_index,
                    proto: Schema::default(),
                    encoded_len: 0,
                    refusal: Default::default(),
                }),
                points,
            }],
            points,
        }
    }

    fn rejected(name: &str, points: usize, error: WriteStreamError) -> RejectedPoints {
        RejectedPoints {
            descriptor: ChannelDescriptor::new(name),
            points,
            error,
        }
    }

    fn chunk_name(chunk: &BuiltChunk) -> String {
        chunk.channels[0].schema.key.descriptor.name.clone()
    }

    fn drain(session: &mut mpsc::Receiver<QueuedChunk>) -> Vec<String> {
        std::iter::from_fn(|| session.try_recv().ok())
            .map(|queued| chunk_name(&queued.into_chunk()))
            .collect()
    }

    #[test]
    fn chunks_reach_their_stream_in_the_builders_order() {
        let fixture = fixture(1_000, 60);
        let (tx0, mut rx0) = mpsc::channel(SESSION_QUEUE_CHUNKS);
        let (tx1, mut rx1) = mpsc::channel(SESSION_QUEUE_CHUNKS);

        route(
            &[tx0, tx1],
            &fixture.accounting,
            BuildOutput {
                chunks: vec![
                    chunk(0, "a", 10, 100),
                    chunk(1, "b", 10, 100),
                    chunk(0, "c", 10, 100),
                    chunk(1, "d", 10, 100),
                    chunk(0, "e", 10, 100),
                    chunk(0, "f", 10, 100),
                ],
                rejected: Vec::new(),
            },
        );

        assert_eq!(drain(&mut rx0), ["a", "c", "e", "f"]);
        assert_eq!(drain(&mut rx1), ["b", "d"]);
        // Queued chunks hold their budget and their points until a session resolves them.
        assert_eq!(fixture.accounting.budget.in_use(), 600);
        assert_eq!(fixture.unflushed.load(Ordering::Acquire), 60);
        assert!(fixture.recorder.dropped.lock().unwrap().is_empty());
    }

    #[test]
    fn refused_points_are_reported_once_per_reason() {
        let fixture = fixture(1_000, 70);
        let (tx, mut rx) = mpsc::channel(SESSION_QUEUE_CHUNKS);
        let no_room = || WriteStreamError::SchemaBudgetExhausted {
            stream_index: 0,
            schemas: 1000,
            schema_bytes: 4096,
        };
        let too_long = || WriteStreamError::LimitExceeded("string too long".to_string());

        route(
            &[tx],
            &fixture.accounting,
            BuildOutput {
                chunks: vec![chunk(0, "sent", 10, 100)],
                rejected: vec![
                    rejected("a", 10, no_room()),
                    rejected("b", 20, too_long()),
                    rejected("c", 30, no_room()),
                ],
            },
        );

        assert_eq!(
            *fixture.recorder.dropped.lock().unwrap(),
            vec![
                (
                    no_room().to_string(),
                    vec![("a".to_string(), 10), ("c".to_string(), 30)]
                ),
                (too_long().to_string(), vec![("b".to_string(), 20)]),
            ]
        );
        // The refused points are resolved; the chunk's are still outstanding.
        assert_eq!(fixture.unflushed.load(Ordering::Acquire), 10);
        assert_eq!(fixture.accounting.snapshot().client_rejected_points, 60);
        assert_eq!(fixture.accounting.budget.in_use(), 100);
        assert_eq!(drain(&mut rx), ["sent"]);
    }

    #[test]
    fn route_blocks_while_the_budget_is_full() {
        let fixture = fixture(100, 20);
        let (tx, mut rx) = mpsc::channel(SESSION_QUEUE_CHUNKS);

        let routed = Arc::new(AtomicBool::new(false));
        let router = thread::spawn({
            let accounting = Arc::clone(&fixture.accounting);
            let routed = Arc::clone(&routed);
            move || {
                route(
                    &[tx],
                    &accounting,
                    BuildOutput {
                        chunks: vec![chunk(0, "first", 10, 80), chunk(0, "second", 10, 80)],
                        rejected: Vec::new(),
                    },
                );
                routed.store(true, Ordering::Release);
            }
        });

        // The first chunk is queued; the second does not fit beside it.
        let received = rx.blocking_recv().expect("the first chunk").into_chunk();
        assert_eq!(chunk_name(&received), "first");
        thread::sleep(Duration::from_millis(50));
        assert!(!routed.load(Ordering::Acquire));
        assert!(rx.try_recv().is_err());

        // What a session does when the server answers.
        fixture
            .accounting
            .chunk_accepted(&received, Duration::from_millis(1));

        router.join().unwrap();
        assert!(routed.load(Ordering::Acquire));
        assert_eq!(drain(&mut rx), ["second"]);
        assert_eq!(fixture.accounting.budget.in_use(), 80);
        assert_eq!(fixture.unflushed.load(Ordering::Acquire), 10);
    }

    #[test]
    fn route_blocks_while_a_session_queue_is_full() {
        let fixture = fixture(1_000_000, 30);
        let (tx, mut rx) = mpsc::channel(2);

        let routed = Arc::new(AtomicBool::new(false));
        let router = thread::spawn({
            let accounting = Arc::clone(&fixture.accounting);
            let routed = Arc::clone(&routed);
            move || {
                route(
                    &[tx],
                    &accounting,
                    BuildOutput {
                        chunks: vec![
                            chunk(0, "a", 10, 100),
                            chunk(0, "b", 10, 100),
                            chunk(0, "c", 10, 100),
                        ],
                        rejected: Vec::new(),
                    },
                );
                routed.store(true, Ordering::Release);
            }
        });

        thread::sleep(Duration::from_millis(50));
        assert!(!routed.load(Ordering::Acquire));

        assert_eq!(chunk_name(&rx.blocking_recv().unwrap().into_chunk()), "a");
        router.join().unwrap();
        assert_eq!(drain(&mut rx), ["b", "c"]);
    }

    #[test]
    fn chunks_for_a_session_that_is_gone_are_resolved() {
        let fixture = fixture(1_000, 30);
        let (gone_tx, gone_rx) = mpsc::channel(SESSION_QUEUE_CHUNKS);
        let (live_tx, mut live_rx) = mpsc::channel(SESSION_QUEUE_CHUNKS);
        drop(gone_rx);

        route(
            &[gone_tx, live_tx],
            &fixture.accounting,
            BuildOutput {
                chunks: vec![
                    chunk(0, "lost", 10, 100),
                    chunk(1, "kept", 10, 100),
                    // A stream the pool does not have: a builder bug, but it must not strand
                    // the points.
                    chunk(7, "nowhere", 10, 100),
                ],
                rejected: Vec::new(),
            },
        );

        assert_eq!(drain(&mut live_rx), ["kept"]);
        let dropped = fixture.recorder.dropped.lock().unwrap();
        let channels: Vec<_> = dropped.iter().map(|(_, channels)| channels).collect();
        assert_eq!(
            channels,
            [
                &vec![("lost".to_string(), 10)],
                &vec![("nowhere".to_string(), 10)]
            ]
        );
        assert!(dropped.iter().all(|(error, _)| error.contains("stream")));
        // Only the queued chunk still holds points and budget.
        assert_eq!(fixture.unflushed.load(Ordering::Acquire), 10);
        assert_eq!(fixture.accounting.budget.in_use(), 100);
        assert_eq!(fixture.accounting.snapshot().dropped_points, 20);
    }
}

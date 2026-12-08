//! The stream pool: K sessions and the route from buffered points to them.

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::Arc;

use conjure_object::ResourceIdentifier;
use nominal_api::tonic::io::nominal::scout::api::proto::points::PointsType;
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tracing::warn;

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
/// throughput. The bound is what makes a slow stream produce larger chunks: while the batch
/// thread waits here, points collect in the series buffer and the next flush packs them into
/// fewer, larger chunks. Without it a slow stream would grow a backlog of small chunks that the
/// byte budget is too coarse to notice.
///
/// The cost is that the streams are not independent. Chunks are handed over one at a time, in
/// order, by one thread. Once a stream has a full window (`max_in_flight_messages` chunks
/// unanswered) and this many more queued behind it, that thread blocks on the next chunk for
/// that stream, and no stream gets new data until that stream recovers or its liveness timeout
/// fires and replaces the stalled call. The other streams keep sending only until then: they
/// finish what they already hold and run dry, however much of the byte budget is free.
const SESSION_QUEUE_CHUNKS: usize = 4;

/// A fixed set of `opts.streams` sessions for one dataset.
///
/// Dropping the pool closes every session's input. Each session then finishes what it holds and
/// exits. The drop does not wait for them.
#[derive(Debug)]
pub(crate) struct WriteStreamPool {
    builder: ChunkBuilder,
    /// The input of session `i`, at index `i`.
    sessions: Vec<SessionInput>,
    accounting: Arc<Accounting>,
}

/// The pool's end of one session's queue.
#[derive(Debug)]
struct SessionInput {
    stream_index: usize,
    /// `None` once the session was found to have stopped.
    ///
    /// Holding on to the sender of a stopped session would strand chunks. A session that stops
    /// resolves what is in its queue, but a send that found room just before can put its chunk
    /// in just after, and tokio keeps that chunk for as long as any sender exists. Letting go
    /// of the sender frees the queue, and a [`QueuedChunk`] freed that way reports itself.
    sender: Mutex<Option<mpsc::Sender<QueuedChunk>>>,
}

impl SessionInput {
    fn new(stream_index: usize, sender: mpsc::Sender<QueuedChunk>) -> Self {
        Self {
            stream_index,
            sender: Mutex::new(Some(sender)),
        }
    }

    /// The sender to hand one chunk over with, or `None` if the session has stopped.
    ///
    /// The sender is cloned out so the lock is not held while a send waits for room.
    fn sender(&self) -> Option<SenderLease<'_>> {
        let sender = self.sender.lock().clone()?;
        Some(SenderLease {
            session: self,
            sender,
        })
    }

    fn let_go(&self) {
        // Taken out under the lock and dropped after it: the last sender frees the queue, and
        // the chunks in it then report themselves to listeners.
        let sender = self.sender.lock().take();
        if sender.is_some() {
            warn!(
                stream = self.stream_index,
                "a write stream session stopped; points routed to it from now on are dropped"
            );
        }
    }
}

/// A session's sender, out of the pool for one send.
///
/// Giving it back is where the pool learns that a session stopped, so it is a drop and can't be
/// skipped. It looks at the queue and not at the send's result, because a send can succeed
/// into a queue that was closed while the send was under way, and that chunk is only resolved
/// once every sender is gone: the pool's first, then this one, right after.
struct SenderLease<'a> {
    session: &'a SessionInput,
    sender: mpsc::Sender<QueuedChunk>,
}

impl Deref for SenderLease<'_> {
    type Target = mpsc::Sender<QueuedChunk>;

    fn deref(&self) -> &Self::Target {
        &self.sender
    }
}

impl Drop for SenderLease<'_> {
    fn drop(&mut self) {
        // A failed send means the queue is closed too, so this covers both ways of finding out.
        if self.sender.is_closed() {
            self.session.let_go();
        }
    }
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
                SessionInput::new(stream_index, chunks_tx)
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
    /// Called from a batch thread, never from an async task. It blocks while the global byte
    /// budget is full or a stream's queue is full, which is what makes `push()` block.
    ///
    /// One full stream therefore holds up all of them. A call does not return until every
    /// chunk it built is queued, so once one stream has a full window and a full queue
    /// (`max_in_flight_messages` + [`SESSION_QUEUE_CHUNKS`] chunks), nothing more is handed to
    /// any stream until that stream recovers or its liveness timeout fires and replaces the
    /// stalled call. Until then the other streams send only what they already hold.
    ///
    /// A channel's points reach its stream in the order of the calls that carried them, so
    /// calls that can carry the same channel must not overlap. The stream makes every call
    /// from one batch thread.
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
///
/// It returns once every chunk is queued or resolved. It waits for the byte budget and for
/// room in each chunk's own queue, one chunk at a time. So a stream whose window and queue
/// stay full keeps back the chunks behind it, whichever stream they are for: no stream gets
/// new data until that one recovers or its liveness timeout fires.
fn route(sessions: &[SessionInput], accounting: &Arc<Accounting>, output: BuildOutput) {
    let BuildOutput { chunks, rejected } = output;

    // Refused points hold no budget, so they are resolved before anything below can block.
    report_rejected(accounting, rejected);

    // In the builder's order, which keeps a channel's points in order within this call. Across
    // calls the order is the caller's: two overlapping calls race for the budget and the queue.
    for chunk in chunks {
        // Also for a chunk about to be dropped: resolving it gives the bytes back.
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

        // A session only stops early when its task is gone: its runtime shut down, or it
        // panicked. Nothing will ever take the chunk, and dropping the stream waits for every
        // point to be resolved.
        let Some(sender) = session.sender() else {
            let error = WriteStreamError::StreamEnded(format!(
                "stream {} is no longer running",
                chunk.stream_index
            ));
            accounting.chunk_dropped(&chunk, &error);
            continue;
        };

        // A chunk that comes back unsent reports itself as dropped, here.
        drop(sender.blocking_send(QueuedChunk::new(chunk, Arc::clone(accounting))));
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
    use std::time::Instant;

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

    /// The pool's end and the session's end of a queue of `capacity` chunks.
    fn session(
        stream_index: usize,
        capacity: usize,
    ) -> (SessionInput, mpsc::Receiver<QueuedChunk>) {
        let (sender, receiver) = mpsc::channel(capacity);
        (SessionInput::new(stream_index, sender), receiver)
    }

    /// Takes what is queued, as a session does: the chunks are its to resolve from here on.
    fn drain(session: &mut mpsc::Receiver<QueuedChunk>) -> Vec<String> {
        std::iter::from_fn(|| session.try_recv().ok())
            .map(|queued| chunk_name(&queued.into_chunk()))
            .collect()
    }

    fn has_let_go(session: &SessionInput) -> bool {
        session.sender.lock().is_none()
    }

    #[test]
    fn chunks_reach_their_stream_in_the_builders_order() {
        let fixture = fixture(1_000, 60);
        let (session0, mut rx0) = session(0, SESSION_QUEUE_CHUNKS);
        let (session1, mut rx1) = session(1, SESSION_QUEUE_CHUNKS);

        route(
            &[session0, session1],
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
        let (session, mut rx) = session(0, SESSION_QUEUE_CHUNKS);
        let no_room = || WriteStreamError::SchemaBudgetExhausted {
            stream_index: 0,
            schemas: 1000,
            schema_bytes: 4096,
        };
        let too_long = || WriteStreamError::LimitExceeded("string too long".to_string());

        route(
            &[session],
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
        let (session, mut rx) = session(0, SESSION_QUEUE_CHUNKS);

        let routed = Arc::new(AtomicBool::new(false));
        let router = thread::spawn({
            let accounting = Arc::clone(&fixture.accounting);
            let routed = Arc::clone(&routed);
            move || {
                route(
                    &[session],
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
        let (session, mut rx) = session(0, 2);

        let routed = Arc::new(AtomicBool::new(false));
        let router = thread::spawn({
            let accounting = Arc::clone(&fixture.accounting);
            let routed = Arc::clone(&routed);
            move || {
                route(
                    &[session],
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

    /// What the bounded queue costs, as [`SESSION_QUEUE_CHUNKS`] describes it.
    #[test]
    fn a_stream_with_a_full_queue_holds_back_chunks_for_the_others() {
        let fixture = fixture(1_000_000, 40);
        let (full, mut full_rx) = session(0, 2);
        let (idle, mut idle_rx) = session(1, 2);
        let sessions = [full, idle];

        thread::scope(|scope| {
            let router = scope.spawn(|| {
                route(
                    &sessions,
                    &fixture.accounting,
                    BuildOutput {
                        chunks: vec![
                            chunk(0, "a", 10, 100),
                            chunk(0, "b", 10, 100),
                            chunk(0, "c", 10, 100),
                            chunk(1, "d", 10, 100),
                        ],
                        rejected: Vec::new(),
                    },
                );
            });

            // "c" waits for room behind "a" and "b".
            while fixture.accounting.budget.in_use() != 300 {
                thread::sleep(Duration::from_millis(1));
            }
            thread::sleep(Duration::from_millis(50));
            assert!(!router.is_finished());
            // "d" waits behind "c", though its own stream is idle and the budget all but empty.
            assert!(idle_rx.try_recv().is_err());
            assert_eq!(fixture.accounting.budget.in_use(), 300);

            // The full stream takes one chunk, and both streams get theirs.
            let taken = full_rx.blocking_recv().expect("a queued chunk");
            assert_eq!(chunk_name(&taken.into_chunk()), "a");
            router.join().unwrap();
        });

        assert_eq!(drain(&mut full_rx), ["b", "c"]);
        assert_eq!(drain(&mut idle_rx), ["d"]);
    }

    #[test]
    fn chunks_for_a_session_that_is_gone_are_resolved() {
        let fixture = fixture(1_000, 30);
        let (gone, gone_rx) = session(0, SESSION_QUEUE_CHUNKS);
        let (live, mut live_rx) = session(1, SESSION_QUEUE_CHUNKS);
        let sessions = [gone, live];
        drop(gone_rx);

        route(
            &sessions,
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
        // The failed send cost the pool that session's sender, and no other.
        assert!(has_let_go(&sessions[0]));
        assert!(!has_let_go(&sessions[1]));
    }

    /// A send finds room, the session stops, and only then is the chunk put in. Whatever the
    /// session did about its queue on the way out is over by then, and tokio keeps the chunk
    /// for as long as a sender exists.
    #[test]
    fn a_chunk_put_in_as_its_session_stops_is_resolved() {
        let fixture = fixture(1_000, 10);
        let (session, rx) = session(0, SESSION_QUEUE_CHUNKS);
        let stranded = chunk(0, "stranded", 10, 100);
        fixture.accounting.budget.acquire(stranded.budget_bytes());

        let sender = session.sender().expect("the session is running");
        let room = mpsc::Sender::clone(&sender)
            .try_reserve_owned()
            .expect("the queue is empty");
        drop(rx);
        drop(room.send(QueuedChunk::new(stranded, Arc::clone(&fixture.accounting))));

        // The send worked, and nothing will ever read what it sent.
        assert_eq!(fixture.unflushed.load(Ordering::Acquire), 10);
        assert_eq!(fixture.accounting.budget.in_use(), 100);
        assert!(fixture.recorder.dropped.lock().unwrap().is_empty());
        assert!(!has_let_go(&session));

        // A send is over once its sender is back.
        drop(sender);

        assert!(has_let_go(&session));
        assert_eq!(fixture.unflushed.load(Ordering::Acquire), 0);
        assert_eq!(fixture.accounting.budget.in_use(), 0);
        assert_eq!(fixture.accounting.snapshot().dropped_points, 10);
        let dropped = fixture.recorder.dropped.lock().unwrap();
        assert_eq!(dropped.len(), 1, "{dropped:?}");
        assert_eq!(dropped[0].1, [("stranded".to_string(), 10)]);
        assert!(
            dropped[0].0.contains("stopped before it took the chunk"),
            "{dropped:?}"
        );
    }

    #[test]
    fn a_sender_given_back_to_a_running_session_is_kept() {
        let (session, _rx) = session(0, SESSION_QUEUE_CHUNKS);

        drop(session.sender().expect("the session is running"));

        assert!(!has_let_go(&session));
        assert!(session.sender().is_some());
    }

    #[test]
    fn a_send_waiting_for_room_ends_when_its_session_stops() {
        let fixture = fixture(1_000, 20);
        let (session, rx) = session(0, 1);
        let sessions = [session];

        thread::scope(|scope| {
            let router = scope.spawn(|| {
                route(
                    &sessions,
                    &fixture.accounting,
                    BuildOutput {
                        chunks: vec![chunk(0, "queued", 10, 100), chunk(0, "waiting", 10, 100)],
                        rejected: Vec::new(),
                    },
                );
            });

            // Both chunks hold budget: one is in the queue and the other waits for its place.
            while fixture.accounting.budget.in_use() != 200 {
                thread::sleep(Duration::from_millis(1));
            }
            thread::sleep(Duration::from_millis(50));
            assert!(!router.is_finished());

            drop(rx);
            router.join().unwrap();
        });

        assert!(has_let_go(&sessions[0]));
        assert_eq!(fixture.unflushed.load(Ordering::Acquire), 0);
        assert_eq!(fixture.accounting.budget.in_use(), 0);
        assert_eq!(fixture.accounting.snapshot().dropped_points, 20);
        // The queue gives one chunk up while the send gives the other back, in either order.
        let mut names: Vec<_> = fixture
            .recorder
            .dropped
            .lock()
            .unwrap()
            .iter()
            .flat_map(|(_, channels)| channels.clone())
            .collect();
        names.sort();
        assert_eq!(
            names,
            [("queued".to_string(), 10), ("waiting".to_string(), 10)]
        );
    }

    #[test]
    fn chunks_for_a_session_the_pool_let_go_of_are_dropped_without_a_send() {
        let fixture = fixture(1_000, 40);
        let (gone, gone_rx) = session(0, SESSION_QUEUE_CHUNKS);
        let (live, mut live_rx) = session(1, SESSION_QUEUE_CHUNKS);
        let sessions = [gone, live];
        drop(gone_rx);

        // The send that finds out.
        route(
            &sessions,
            &fixture.accounting,
            BuildOutput {
                chunks: vec![chunk(0, "first", 10, 100)],
                rejected: Vec::new(),
            },
        );
        assert!(has_let_go(&sessions[0]));

        route(
            &sessions,
            &fixture.accounting,
            BuildOutput {
                chunks: vec![
                    chunk(0, "second", 10, 100),
                    chunk(1, "kept", 10, 100),
                    chunk(0, "third", 10, 100),
                ],
                rejected: Vec::new(),
            },
        );

        assert_eq!(drain(&mut live_rx), ["kept"]);
        assert!(!has_let_go(&sessions[1]));
        let dropped = fixture.recorder.dropped.lock().unwrap();
        let channels: Vec<_> = dropped.iter().map(|(_, channels)| channels).collect();
        assert_eq!(
            channels,
            [
                &vec![("first".to_string(), 10)],
                &vec![("second".to_string(), 10)],
                &vec![("third".to_string(), 10)],
            ]
        );
        let stream_ended = WriteStreamError::StreamEnded(String::new()).to_string();
        assert!(
            dropped
                .iter()
                .all(|(error, _)| error.starts_with(&stream_ended)),
            "{dropped:?}"
        );
        for (error, _) in &dropped[1..] {
            assert!(error.contains("stream 0 is no longer running"), "{error}");
        }
        // Only the chunk the running session took still holds points and budget.
        assert_eq!(fixture.unflushed.load(Ordering::Acquire), 10);
        assert_eq!(fixture.accounting.budget.in_use(), 100);
        assert_eq!(fixture.accounting.snapshot().dropped_points, 30);
    }

    /// The whole v2 path: a stream, its batch processors, the pool, real sessions and a server
    /// that records what it is sent.
    mod through_a_stream {
        use nominal_api::tonic::google::protobuf::Timestamp;
        use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoint;

        use super::*;
        use crate::stream::NominalDatasetStream;
        use crate::stream::NominalStreamOpts;
        use crate::write_stream::testing::FakeChannelWriter;
        use crate::write_stream::Transport;

        const FIRST_SECOND: i64 = 1_700_000_000;

        /// `count` points, the `index`-th of them `index` seconds after the first.
        fn doubles(start: usize, count: usize) -> Vec<DoublePoint> {
            (start..start + count)
                .map(|index| DoublePoint {
                    timestamp: Some(Timestamp {
                        seconds: FIRST_SECOND + index as i64,
                        nanos: 0,
                    }),
                    value: index as f64,
                })
                .collect()
        }

        /// The indexes of the points of `channel`, in the order the server received them.
        fn arrived(server: &FakeChannelWriter, channel: &ChannelDescriptor) -> Vec<usize> {
            server
                .timestamps(channel)
                .into_iter()
                .map(|nanos| (nanos / 1_000_000_000 - FIRST_SECOND) as usize)
                .collect()
        }

        fn runtime() -> tokio::runtime::Runtime {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
        }

        fn stream_to(
            server: &Arc<FakeChannelWriter>,
            runtime: &tokio::runtime::Runtime,
            opts: NominalStreamOpts,
        ) -> NominalDatasetStream {
            let dataset = ResourceIdentifier::new(
                "ri.catalog.main.dataset.00000000-0000-0000-0000-000000000000",
            )
            .unwrap();
            NominalDatasetStream::new_with_stream_connector(
                Arc::clone(server) as Arc<dyn StreamConnector>,
                &dataset,
                runtime.handle(),
                Vec::new(),
                opts.with_transport(Transport::V2Grpc),
            )
        }

        /// One producer, one channel, one stream, and a budget that lets one chunk out at a
        /// time. Flushes pile up behind the budget, and they must leave in the order they were
        /// taken from the buffer.
        #[test]
        fn a_channel_stays_in_order_while_flushes_wait_for_the_byte_budget() {
            let runtime = runtime();
            let server = Arc::new(FakeChannelWriter::new());
            server.set_response_delay(Duration::from_millis(300));
            let stream = stream_to(
                &server,
                &runtime,
                NominalStreamOpts::default()
                    .with_max_points_per_record(4)
                    .with_max_request_delay(Duration::from_millis(5))
                    .with_write_stream_opts(
                        WriteStreamOpts::default()
                            .with_streams(1)
                            .with_max_in_flight_bytes(1),
                    ),
            );
            let channel = ChannelDescriptor::new("x");

            // Each batch fills the buffer, and they come faster than the server answers.
            for batch in 0..4 {
                stream.enqueue(&channel, doubles(batch * 4, 4));
                thread::sleep(Duration::from_millis(50));
            }
            drop(stream);

            assert_eq!(arrived(&server, &channel), (0..16).collect::<Vec<_>>());
            assert_eq!(server.channels_out_of_order(), vec![]);
            assert_eq!(server.duplicate_points(), 0);
        }

        #[test]
        fn channels_of_concurrent_producers_stay_in_order_under_a_tiny_budget() {
            const PRODUCERS: usize = 4;
            const BATCHES: usize = 40;
            const BATCH_POINTS: usize = 4;

            let runtime = runtime();
            let server = Arc::new(FakeChannelWriter::new());
            server.set_response_delay(Duration::from_millis(2));
            let stream = stream_to(
                &server,
                &runtime,
                NominalStreamOpts::default()
                    // Two batches fill the buffer, so producers wait for it all the time.
                    .with_max_points_per_record(2 * BATCH_POINTS)
                    .with_max_request_delay(Duration::from_millis(1))
                    .with_write_stream_opts(
                        WriteStreamOpts::default()
                            .with_streams(2)
                            .with_max_in_flight_bytes(1),
                    ),
            );
            let channels: Vec<_> = (0..PRODUCERS)
                .map(|producer| ChannelDescriptor::new(format!("channel-{producer}")))
                .collect();

            thread::scope(|scope| {
                for channel in &channels {
                    let stream = &stream;
                    scope.spawn(move || {
                        for batch in 0..BATCHES {
                            stream.enqueue(channel, doubles(batch * BATCH_POINTS, BATCH_POINTS));
                        }
                    });
                }
            });
            drop(stream);

            let in_order: Vec<_> = (0..BATCHES * BATCH_POINTS).collect();
            for channel in &channels {
                assert_eq!(arrived(&server, channel), in_order, "{}", channel.name);
            }
            assert_eq!(server.channels_out_of_order(), vec![]);
            assert_eq!(server.duplicate_points(), 0);
        }

        /// The sessions stop while chunks are on their way to them. Whichever side a chunk ends
        /// up on, it has to be resolved, or dropping the stream never returns.
        #[test]
        fn sessions_stopped_under_load_strand_no_points() {
            const BATCHES: usize = 2_000;
            const BATCH_POINTS: usize = 16;

            let runtime = runtime();
            let server = Arc::new(FakeChannelWriter::new());
            let stream = stream_to(
                &server,
                &runtime,
                NominalStreamOpts::default()
                    .with_max_points_per_record(BATCH_POINTS)
                    .with_max_request_delay(Duration::from_millis(1))
                    .with_write_stream_opts(WriteStreamOpts::default().with_streams(2)),
            );
            let channels: Vec<_> = (0..4)
                .map(|index| ChannelDescriptor::new(format!("channel-{index}")))
                .collect();

            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let producer = thread::spawn(move || {
                for batch in 0..BATCHES {
                    for channel in &channels {
                        stream.enqueue(channel, doubles(batch * BATCH_POINTS, BATCH_POINTS));
                    }
                }
                drop(stream);
                let _ = done_tx.send(());
            });

            let deadline = Instant::now() + Duration::from_secs(10);
            while server.points_written() == 0 {
                assert!(Instant::now() < deadline, "nothing reached the server");
                thread::sleep(Duration::from_millis(1));
            }
            // Drops the sessions where they stand, with the producer still pushing.
            runtime.shutdown_background();

            done_rx
                .recv_timeout(Duration::from_secs(30))
                .expect("points were stranded when the sessions stopped");
            producer.join().unwrap();
            assert!(server.points_written() <= 4 * BATCHES * BATCH_POINTS);
        }

        /// The second batch processor never gets a point on this path. It still has to notice
        /// that the stream is gone and exit, or the pool it holds would keep every session
        /// waiting for input.
        #[test]
        fn nothing_outlives_a_dropped_stream() {
            let runtime = runtime();
            let server = Arc::new(FakeChannelWriter::new());
            let stream = stream_to(
                &server,
                &runtime,
                NominalStreamOpts::default()
                    .with_max_points_per_record(4)
                    .with_max_request_delay(Duration::from_millis(1)),
            );
            let channel = ChannelDescriptor::new("x");
            for batch in 0..8 {
                stream.enqueue(&channel, doubles(batch * 4, 4));
            }

            drop(stream);

            assert_eq!(arrived(&server, &channel), (0..32).collect::<Vec<_>>());
            // Each session holds the connector, the pool holds the sessions' inputs, and each
            // batch processor holds the pool.
            let deadline = Instant::now() + Duration::from_secs(10);
            while Arc::strong_count(&server) != 1 {
                assert!(
                    Instant::now() < deadline,
                    "a batch processor or a session outlived the stream"
                );
                thread::sleep(Duration::from_millis(1));
            }
        }
    }
}

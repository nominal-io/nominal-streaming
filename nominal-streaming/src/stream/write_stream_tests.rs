//! The v2 gRPC transport behind `NominalDatasetStream`: what the builder accepts, and the path
//! from a writer to an acknowledged chunk against an in-memory server.

use nominal_api::tonic::google::protobuf::Timestamp;
use nominal_api::tonic::google::rpc::Status;
use nominal_api::tonic::nominal::channel_writer::v2::write_stream_response::Response;
use nominal_api::tonic::nominal::channel_writer::v2::Accepted;
use nominal_api::tonic::nominal::channel_writer::v2::Rejected;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamResponse;
use tokio::sync::mpsc;
use tokio::sync::Semaphore;

use super::*;
use crate::listener::WriteStreamEvent;
use crate::write_stream::OutboundBody;
use crate::write_stream::OutboundMessage;
use crate::write_stream::ResponseStream;
use crate::write_stream::WriteStreamError;

fn dataset_rid() -> ResourceIdentifier {
    ResourceIdentifier::new("ri.catalog.main.dataset.00000000-0000-0000-0000-000000000000").unwrap()
}

fn v2_opts() -> NominalStreamOpts {
    NominalStreamOpts::default().with_transport(Transport::V2Grpc)
}

fn core_builder(runtime: &tokio::runtime::Runtime) -> NominalDatasetStreamBuilder {
    NominalDatasetStreamBuilder::new().stream_to_core(
        BearerToken::new("unused").unwrap(),
        dataset_rid(),
        runtime.handle().clone(),
    )
}

fn invalid_reason(result: Result<NominalDatasetStream, StreamBuildError>) -> &'static str {
    match result {
        Err(StreamBuildError::Invalid(reason)) => reason,
        Err(other) => panic!("expected an invalid configuration, got: {other}"),
        Ok(_) => panic!("expected an invalid configuration, got a stream"),
    }
}

// ---------------------------------------------------------------------------------------------
// Builder validation. Each of these has to fail before the transport is built.
// ---------------------------------------------------------------------------------------------

#[test]
fn v2_rejects_stream_to_file_without_creating_it() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("data.avro");

    let result = core_builder(&runtime)
        .stream_to_file(&file)
        .with_options(v2_opts())
        .try_build();

    assert!(invalid_reason(result).contains("stream_to_file"));
    assert!(!file.exists());
}

#[test]
fn v2_rejects_file_fallback() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let directory = tempfile::tempdir().unwrap();

    let result = core_builder(&runtime)
        .with_file_fallback(directory.path().join("fallback.avro"))
        .with_options(v2_opts())
        .try_build();

    assert!(invalid_reason(result).contains("with_file_fallback"));
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
}

#[test]
fn v2_requires_stream_to_core() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("data.avro");

    let file_only = NominalDatasetStreamBuilder::new()
        .stream_to_file(&file)
        .with_options(v2_opts())
        .try_build();
    assert!(invalid_reason(file_only).contains("stream_to_core"));
    assert!(!file.exists());

    let fallback_only = NominalDatasetStreamBuilder::new()
        .with_file_fallback(directory.path().join("fallback.avro"))
        .with_options(v2_opts())
        .try_build();
    invalid_reason(fallback_only);

    let no_target = NominalDatasetStreamBuilder::new()
        .with_options(v2_opts())
        .try_build();
    invalid_reason(no_target);

    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
}

#[rstest::rstest]
#[case::no_streams(WriteStreamOpts::default().with_streams(0), "streams")]
#[case::no_window(
    WriteStreamOpts::default().with_max_in_flight_messages(0),
    "max_in_flight_messages"
)]
#[case::empty_chunks(
    WriteStreamOpts::default().with_target_chunk_bytes(0),
    "target_chunk_bytes"
)]
#[case::chunks_over_the_message_cap(
    WriteStreamOpts::default().with_target_chunk_bytes(50 * 1024 * 1024 + 1),
    "target_chunk_bytes"
)]
#[case::no_budget(
    WriteStreamOpts::default().with_max_in_flight_bytes(0),
    "max_in_flight_bytes"
)]
fn v2_rejects_invalid_write_stream_opts(
    #[case] write_stream: WriteStreamOpts,
    #[case] option: &str,
) {
    let runtime = tokio::runtime::Runtime::new().unwrap();

    let result = core_builder(&runtime)
        .with_options(
            v2_opts()
                // Unused by this transport, so not what the build is refused for.
                .with_request_dispatcher_tasks(0)
                .with_write_stream_opts(write_stream),
        )
        .try_build();

    let reason = invalid_reason(result);
    assert!(reason.contains(option), "{reason}");
}

#[test]
fn v2_rejects_a_zero_record_limit() {
    let runtime = tokio::runtime::Runtime::new().unwrap();

    let result = core_builder(&runtime)
        .with_options(v2_opts().with_max_points_per_record(0))
        .try_build();

    assert!(invalid_reason(result).contains("max_points_per_record"));
}

#[test]
fn v1_ignores_write_stream_opts_and_reports_no_write_stream_metrics() {
    let directory = tempfile::tempdir().unwrap();

    let stream = NominalDatasetStreamBuilder::new()
        .stream_to_file(directory.path().join("data.avro"))
        .with_options(
            NominalStreamOpts::default()
                .with_write_stream_opts(WriteStreamOpts::default().with_streams(0)),
        )
        .try_build()
        .expect("write_stream options only matter to the v2 transport");

    assert_eq!(stream.write_stream_metrics(), None);
}

#[test]
fn stream_can_be_shared_across_threads() {
    // Writers on several threads borrow one stream, and the Python bindings move it between
    // threads. The stream pool is now part of it and has to allow both.
    fn assert_send_and_sync<T: Send + Sync>() {}
    assert_send_and_sync::<NominalDatasetStream>();
}

// ---------------------------------------------------------------------------------------------
// End to end, against a server that lives in the `StreamConnector`.
// ---------------------------------------------------------------------------------------------

/// How the server answers a chunk. Schema declarations are always accepted at once.
#[derive(Debug)]
enum Answer {
    Accept,
    /// Accept, but only after taking a permit: the test decides when each chunk is answered.
    /// Closing the semaphore answers everything from then on.
    AcceptWhenReleased(Arc<Semaphore>),
    Reject,
}

/// A stand-in for channel-writer's `WriteStream`: like the real server it reads one message,
/// answers it, and only then reads the next.
#[derive(Debug)]
struct ScriptedServer {
    answer: Answer,
    /// Chunks read off any call, counted when read, before they are answered.
    chunks: AtomicUsize,
    chunk_read: crossbeam_channel::Sender<()>,
}

impl ScriptedServer {
    /// Returns the server and a channel that gets one message per chunk the server reads.
    fn new(answer: Answer) -> (Arc<Self>, crossbeam_channel::Receiver<()>) {
        let (chunk_read, chunk_read_rx) = crossbeam_channel::unbounded();
        let server = Arc::new(Self {
            answer,
            chunks: AtomicUsize::new(0),
            chunk_read,
        });
        (server, chunk_read_rx)
    }

    fn chunks(&self) -> usize {
        self.chunks.load(Ordering::Acquire)
    }

    async fn answer(&self, message: &OutboundMessage) -> WriteStreamResponse {
        let accepted = Response::Accepted(Accepted {
            sequence_numbers: vec![message.sequence_number],
        });
        let response = match &message.body {
            OutboundBody::DeclareSchemas(_) => accepted,
            OutboundBody::Chunk(_) => {
                self.chunks.fetch_add(1, Ordering::AcqRel);
                let _ = self.chunk_read.send(());
                match &self.answer {
                    Answer::Accept => accepted,
                    Answer::AcceptWhenReleased(gate) => {
                        if let Ok(permit) = gate.acquire().await {
                            permit.forget();
                        }
                        accepted
                    }
                    Answer::Reject => Response::Rejected(Rejected {
                        sequence_number: message.sequence_number,
                        status: Some(Status {
                            code: tonic::Code::InvalidArgument as i32,
                            message: "scripted rejection".to_string(),
                            details: Vec::new(),
                        }),
                    }),
                }
            }
        };
        WriteStreamResponse {
            response: Some(response),
        }
    }
}

/// Lets a test hand out answers one at a time. Dropping it answers everything, also when an
/// assertion fails, so a failed test does not strand its stream behind the gate.
struct Gate(Arc<Semaphore>);

impl Gate {
    fn release(&self, chunks: usize) {
        self.0.add_permits(chunks);
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.0.close();
    }
}

fn gated_server() -> (Arc<ScriptedServer>, Gate, crossbeam_channel::Receiver<()>) {
    let gate = Arc::new(Semaphore::new(0));
    let (server, chunk_read) = ScriptedServer::new(Answer::AcceptWhenReleased(Arc::clone(&gate)));
    (server, Gate(gate), chunk_read)
}

// The connector is the `Arc`, not the server, so a test can keep its own handle on the server.
impl StreamConnector for Arc<ScriptedServer> {
    fn open(&self, requests: mpsc::Receiver<OutboundMessage>) -> ResponseStream {
        // The call ends cleanly once the client half-closes it by dropping its sender.
        Box::pin(futures::stream::unfold(
            (Arc::clone(self), requests),
            |(server, mut requests)| async move {
                let message = requests.recv().await?;
                let response = server.answer(&message).await;
                Some((Ok(response), (server, requests)))
            },
        ))
    }
}

/// Counts what the transport reports to listeners.
#[derive(Debug, Default)]
struct Recorder {
    dropped_points: AtomicUsize,
    rejected_by_server: AtomicUsize,
    stream_errors: AtomicUsize,
}

impl NominalStreamListener for Recorder {
    fn on_error(&self, _error: &dyn std::error::Error, _request: &WriteRequestNominal) {}

    fn on_write_stream_event(&self, event: &WriteStreamEvent<'_>) {
        match event {
            WriteStreamEvent::PointsDropped { error, channels } => {
                let points: usize = channels.iter().map(|(_, points)| points).sum();
                self.dropped_points.fetch_add(points, Ordering::AcqRel);
                if matches!(error, WriteStreamError::Rejected(_)) {
                    self.rejected_by_server.fetch_add(points, Ordering::AcqRel);
                }
            }
            WriteStreamEvent::StreamError { .. } => {
                self.stream_errors.fetch_add(1, Ordering::AcqRel);
            }
        }
    }
}

/// A runtime with its own worker threads: the sessions have to keep running while a test
/// thread is blocked in `push()` or in the stream's drop.
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn write_stream(
    runtime: &tokio::runtime::Runtime,
    server: &Arc<ScriptedServer>,
    listeners: Vec<Arc<dyn NominalStreamListener>>,
    opts: NominalStreamOpts,
) -> NominalDatasetStream {
    write_stream_on(runtime.handle(), server, listeners, opts)
}

fn write_stream_on(
    handle: &tokio::runtime::Handle,
    server: &Arc<ScriptedServer>,
    listeners: Vec<Arc<dyn NominalStreamListener>>,
    opts: NominalStreamOpts,
) -> NominalDatasetStream {
    NominalDatasetStream::new_with_stream_connector(
        Arc::new(Arc::clone(server)),
        &dataset_rid(),
        handle,
        listeners,
        opts,
    )
}

/// The stream's pool, to read its counters after the stream itself is gone.
fn pool_of(stream: &NominalDatasetStream) -> Arc<WriteStreamPool> {
    Arc::clone(stream.write_stream.as_ref().expect("a v2 stream"))
}

fn timestamp(index: usize) -> Timestamp {
    Timestamp {
        seconds: 1_700_000_000 + index as i64,
        nanos: 0,
    }
}

fn doubles(start: usize, count: usize) -> Vec<DoublePoint> {
    (start..start + count)
        .map(|index| DoublePoint {
            timestamp: Some(timestamp(index)),
            value: index as f64,
        })
        .collect()
}

/// Drops the stream on another thread, so a stream that never drains fails the test instead
/// of hanging it.
fn drop_within(stream: NominalDatasetStream, limit: Duration) {
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        drop(stream);
        let _ = done_tx.send(());
    });
    done_rx
        .recv_timeout(limit)
        .expect("dropping the stream did not return");
}

#[test]
#[ignore = "needs the session and chunk builder"]
fn pushed_points_are_all_acknowledged_before_drop_returns() {
    const WRITER_POINTS: usize = 5_000;
    const ENQUEUED_POINTS: usize = 1_000;
    let total = (WRITER_POINTS + 3 * ENQUEUED_POINTS) as u64;

    let runtime = runtime();
    let (server, _chunk_read) = ScriptedServer::new(Answer::Accept);
    let recorder = Arc::new(Recorder::default());
    let stream = write_stream(
        &runtime,
        &server,
        vec![recorder.clone()],
        // Small buffers, so the points leave in many flushes from both batch processors.
        v2_opts().with_max_points_per_record(500),
    );
    let pool = pool_of(&stream);

    let mut writer = stream.double_writer(ChannelDescriptor::with_tags("speed", [("unit", "a")]));
    for index in 0..WRITER_POINTS {
        writer.push(
            Duration::from_secs(1_700_000_000) + Duration::from_millis(index as u64),
            index as f64,
        );
    }
    drop(writer);
    stream.enqueue(
        &ChannelDescriptor::new("pressure"),
        doubles(0, ENQUEUED_POINTS),
    );
    stream.enqueue(
        &ChannelDescriptor::new("count"),
        (0..ENQUEUED_POINTS)
            .map(|index| IntegerPoint {
                timestamp: Some(timestamp(index)),
                value: index as i64,
            })
            .collect::<Vec<_>>(),
    );
    stream.enqueue(
        &ChannelDescriptor::new("state"),
        (0..ENQUEUED_POINTS)
            .map(|index| StringPoint {
                timestamp: Some(timestamp(index)),
                value: format!("state-{}", index % 7),
            })
            .collect::<Vec<_>>(),
    );

    drop_within(stream, Duration::from_secs(30));

    // Drop returned, so every point was resolved. All of them by an ack:
    let metrics = pool.metrics();
    assert_eq!(metrics.points_acked, total);
    assert_eq!(metrics.dropped_points, 0);
    assert_eq!(metrics.client_rejected_points, 0);
    assert_eq!(metrics.in_flight_bytes, 0);
    assert_eq!(metrics.messages_acked, server.chunks() as u64);
    assert_eq!(recorder.dropped_points.load(Ordering::Acquire), 0);
    assert_eq!(recorder.stream_errors.load(Ordering::Acquire), 0);

    // With the stream gone, this is the last hold on the pool. Letting go of it closes the
    // sessions' inputs, and each session then ends and lets go of the server.
    drop(pool);
    let deadline = Instant::now() + Duration::from_secs(10);
    while Arc::strong_count(&server) != 1 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        Arc::strong_count(&server),
        1,
        "the batch processors or the sessions outlived the stream"
    );
}

#[test]
#[ignore = "needs the session and chunk builder"]
fn concurrent_producers_lose_no_points_under_backpressure() {
    const PRODUCERS: usize = 8;
    const BATCHES: usize = 100;
    const POINTS_PER_BATCH: usize = 8;

    let runtime = runtime();
    let (server, _chunk_read) = ScriptedServer::new(Answer::Accept);
    let stream = write_stream(
        &runtime,
        &server,
        Vec::new(),
        v2_opts()
            .with_max_points_per_record(64)
            .with_max_request_delay(Duration::from_millis(1))
            // A budget of a few chunks, so the batch processors keep running into it.
            .with_write_stream_opts(WriteStreamOpts::default().with_max_in_flight_bytes(4 * 1024)),
    );
    let pool = pool_of(&stream);

    let start = std::sync::Barrier::new(PRODUCERS);
    thread::scope(|scope| {
        for producer in 0..PRODUCERS {
            let stream = &stream;
            let start = &start;
            scope.spawn(move || {
                let channel = ChannelDescriptor::new(format!("producer-{producer}"));
                let mut writer = stream.double_writer(channel.clone());
                start.wait();
                for batch in 0..BATCHES {
                    let first = batch * POINTS_PER_BATCH;
                    let points = doubles(first, POINTS_PER_BATCH);
                    match producer % 3 {
                        0 => stream.enqueue(&channel, points),
                        1 => stream.enqueue_many(vec![(channel.clone(), points.into_points())]),
                        _ => {
                            for index in first..first + POINTS_PER_BATCH {
                                writer.push(
                                    Duration::from_secs(1_700_000_000 + index as u64),
                                    index as f64,
                                );
                            }
                        }
                    }
                }
            });
        }
    });

    drop_within(stream, Duration::from_secs(60));

    let metrics = pool.metrics();
    assert_eq!(
        metrics.points_acked,
        (PRODUCERS * BATCHES * POINTS_PER_BATCH) as u64
    );
    assert_eq!(metrics.dropped_points, 0);
    assert_eq!(metrics.client_rejected_points, 0);
    assert_eq!(metrics.in_flight_bytes, 0);
}

#[test]
#[ignore = "needs the session and chunk builder"]
fn points_pushed_after_the_runtime_is_gone_are_dropped_and_reported() {
    const POINTS: usize = 100;

    let runtime = runtime();
    let (server, _chunk_read) = ScriptedServer::new(Answer::Accept);
    let recorder = Arc::new(Recorder::default());
    let stream = write_stream(&runtime, &server, vec![recorder.clone()], v2_opts());
    let pool = pool_of(&stream);

    // Waits for the workers to stop, which ends the idle sessions and closes their inputs.
    drop(runtime);

    stream.enqueue(&ChannelDescriptor::new("pressure"), doubles(0, POINTS));

    // Nothing will ever answer these points, and the drop must still return.
    drop_within(stream, Duration::from_secs(30));

    let metrics = pool.metrics();
    assert_eq!(metrics.points_acked, 0);
    assert_eq!(metrics.dropped_points, POINTS as u64);
    assert_eq!(metrics.in_flight_bytes, 0);
    assert_eq!(recorder.dropped_points.load(Ordering::Acquire), POINTS);
    assert_eq!(server.chunks(), 0);
}

#[test]
#[ignore = "needs the session and chunk builder"]
fn write_stream_metrics_report_acknowledged_points() {
    const POINTS: usize = 2_000;

    let runtime = runtime();
    let (server, _chunk_read) = ScriptedServer::new(Answer::Accept);
    let stream = write_stream(
        &runtime,
        &server,
        Vec::new(),
        v2_opts().with_max_request_delay(Duration::from_millis(5)),
    );

    let idle = stream.write_stream_metrics().expect("a v2 stream");
    assert_eq!(idle.points_sent, 0);
    assert_eq!(idle.points_acked, 0);
    assert_eq!(idle.ack_latency_p50, None);

    stream.enqueue(&ChannelDescriptor::new("pressure"), doubles(0, POINTS));

    // The stream stays open: the flush deadline alone has to get the points out. Wait on the
    // stream's own count, which is the last thing an ack updates; the counters are not updated
    // as one, so a snapshot taken mid-ack can show some of them ahead of others.
    let deadline = Instant::now() + Duration::from_secs(10);
    while stream.unflushed_points.load(Ordering::Acquire) != 0 {
        assert!(
            Instant::now() < deadline,
            "points were not resolved in time: {:?}",
            stream.write_stream_metrics()
        );
        thread::sleep(Duration::from_millis(1));
    }

    let metrics = stream.write_stream_metrics().expect("a v2 stream");
    assert_eq!(metrics.points_acked, POINTS as u64);
    assert_eq!(metrics.points_sent, POINTS as u64);
    assert!(metrics.messages_acked >= 1);
    assert_eq!(metrics.messages_acked, server.chunks() as u64);
    assert!(metrics.bytes_acked > 0);
    assert_eq!(metrics.in_flight_bytes, 0);
    assert_eq!(metrics.dropped_points, 0);
    assert_eq!(metrics.client_rejected_points, 0);
    assert!(metrics.ack_latency_p50.is_some());

    drop_within(stream, Duration::from_secs(10));
}

#[test]
#[ignore = "needs the session and chunk builder"]
fn push_blocks_on_a_full_byte_budget_and_resumes_when_the_server_answers() {
    const POINTS_PER_BATCH: usize = 4;
    const BATCHES: usize = 24;

    let runtime = runtime();
    let (server, gate, chunk_read) = gated_server();
    let stream = write_stream(
        &runtime,
        &server,
        Vec::new(),
        v2_opts()
            // One batch fills a buffer, so a writer has to wait once both buffers are full and
            // both batch processors are stuck behind the budget.
            .with_max_points_per_record(POINTS_PER_BATCH)
            .with_max_request_delay(Duration::from_millis(1))
            .with_write_stream_opts(
                WriteStreamOpts::default()
                    // Smaller than any chunk: a chunk is let in only when nothing else is
                    // unanswered, so the server holds at most one at a time.
                    .with_max_in_flight_bytes(1)
                    // Holding an answer back must not look like a dead stream.
                    .with_liveness_timeout(Duration::from_secs(300)),
            ),
    );
    let pool = pool_of(&stream);

    let (admitted_tx, admitted_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let producer = thread::spawn(move || {
        // One channel, so every flush is one chunk.
        let channel = ChannelDescriptor::new("pressure");
        for batch in 0..BATCHES {
            stream.enqueue(
                &channel,
                doubles(batch * POINTS_PER_BATCH, POINTS_PER_BATCH),
            );
            let _ = admitted_tx.send(());
        }
        drop(stream);
        let _ = done_tx.send(());
    });

    chunk_read
        .recv_timeout(Duration::from_secs(10))
        .expect("no chunk reached the server");
    thread::sleep(Duration::from_millis(100));
    let admitted = admitted_rx.try_iter().count();
    assert!(admitted > 0);
    assert!(
        admitted < BATCHES,
        "every batch was admitted past a full byte budget"
    );
    assert_eq!(server.chunks(), 1, "the budget let a second chunk through");
    assert_eq!(pool.metrics().messages_acked, 0);

    gate.release(1);
    chunk_read
        .recv_timeout(Duration::from_secs(10))
        .expect("an answer did not let the next chunk through");
    thread::sleep(Duration::from_millis(100));
    let admitted = admitted + admitted_rx.try_iter().count();
    assert!(admitted < BATCHES, "one answer let every batch through");
    assert_eq!(server.chunks(), 2);
    assert!(
        done_rx.try_recv().is_err(),
        "the stream was dropped with points unanswered"
    );

    drop(gate);
    done_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("the producer and the stream did not finish once the server answered");
    producer.join().unwrap();

    let metrics = pool.metrics();
    assert_eq!(metrics.points_acked, (BATCHES * POINTS_PER_BATCH) as u64);
    assert_eq!(metrics.dropped_points, 0);
    assert_eq!(metrics.client_rejected_points, 0);
    assert_eq!(metrics.in_flight_bytes, 0);
}

#[test]
#[ignore = "needs the session and chunk builder"]
fn rejected_chunks_reach_listeners_and_still_let_drop_return() {
    const POINTS: usize = 300;

    let runtime = runtime();
    let (server, _chunk_read) = ScriptedServer::new(Answer::Reject);
    let recorder = Arc::new(Recorder::default());
    let stream = write_stream(&runtime, &server, vec![recorder.clone()], v2_opts());
    let pool = pool_of(&stream);

    stream.enqueue(&ChannelDescriptor::new("pressure"), doubles(0, POINTS));

    drop_within(stream, Duration::from_secs(30));

    let metrics = pool.metrics();
    assert_eq!(metrics.points_acked, 0);
    assert_eq!(metrics.dropped_points, POINTS as u64);
    assert_eq!(metrics.in_flight_bytes, 0);
    assert_eq!(recorder.dropped_points.load(Ordering::Acquire), POINTS);
    assert_eq!(recorder.rejected_by_server.load(Ordering::Acquire), POINTS);
}

#[test]
#[ignore = "needs the session and chunk builder"]
fn a_stream_built_and_dropped_inside_a_runtime_task_drains() {
    const CHANNELS: usize = 64;
    const POINTS_PER_CHANNEL: usize = 10;

    let runtime = runtime();
    let (server, _chunk_read) = ScriptedServer::new(Answer::Accept);
    let handle = runtime.handle().clone();
    let (done_tx, done_rx) = std::sync::mpsc::channel();

    // Built, filled and dropped in one poll: the task never yields, so it holds one of the
    // runtime's workers from before the sessions first run until the stream has drained.
    runtime.spawn(async move {
        let stream = write_stream_on(&handle, &server, Vec::new(), v2_opts());
        let pool = pool_of(&stream);
        // Enough channels that every stream of the pool has something to send.
        for channel in 0..CHANNELS {
            stream.enqueue(
                &ChannelDescriptor::new(format!("channel-{channel}")),
                doubles(0, POINTS_PER_CHANNEL),
            );
        }
        drop(stream);
        let _ = done_tx.send(pool.metrics());
    });

    let drained = done_rx.recv_timeout(Duration::from_secs(30));
    // A worker still stuck in the stream's drop would hang the runtime's own drop as well, and
    // the test with it.
    runtime.shutdown_background();
    let metrics = drained.expect("a stream dropped on a runtime worker did not drain");
    assert_eq!(metrics.points_acked, (CHANNELS * POINTS_PER_CHANNEL) as u64);
    assert_eq!(metrics.dropped_points, 0);
}

#[test]
#[ignore = "needs the tonic transport, session and chunk builder"]
fn an_idle_v2_stream_builds_and_drops_without_a_server() {
    let runtime = runtime();

    // Nothing connects until there is data, and nothing listens on this port if something does.
    let stream = core_builder(&runtime)
        .with_options(v2_opts().with_base_api_url("http://127.0.0.1:9/api"))
        .try_build()
        .expect("a core-only v2 stream");

    let metrics = stream.write_stream_metrics().expect("a v2 stream");
    assert_eq!(metrics.points_sent, 0);
    assert_eq!(metrics.in_flight_bytes, 0);

    drop_within(stream, Duration::from_secs(10));
}

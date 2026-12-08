//! The v2 transport from end to end, against the in-memory server.
//!
//! Each module of the transport has unit tests against the contract in the parent module. These
//! tests run the modules together: points go in through a [`NominalDatasetStream`]'s writers,
//! pass the write buffers, the batch threads, the chunk builder, the pool and its sessions, and
//! arrive at a [`FakeChannelWriter`]. What is asserted is what the RFC promises a user: which
//! points reach the server, in what order, what listeners hear, and that dropping the stream
//! returns.
//!
//! The batch threads are plain threads on the real clock, so these tests can't run on tokio's
//! paused clock. Nothing here sleeps to line things up. A test waits for a condition with a
//! deadline ([`wait_for`]), and where the order of events matters it holds the client's requests
//! back on their way to the server ([`Hold`]) and lets them through one step at a time.
//!
//! Every test body runs under [`bounded`], so a stream that never drains fails its test instead
//! of hanging the suite.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc::RecvTimeoutError;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use conjure_object::ResourceIdentifier;
use nominal_api::tonic::google::protobuf::Timestamp;
use nominal_api::tonic::io::nominal::scout::api::proto::points::PointsType;
use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StringPoint;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;
use nominal_api::tonic::nominal::channel_writer::v2::DeclareSchemas;
use parking_lot::Mutex;
use prost::Message;
use rstest::rstest;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tokio::sync::Semaphore;
use tonic::Code;
use tonic::Status;

use crate::listener::NominalStreamListener;
use crate::stream::NominalDatasetStream;
use crate::stream::NominalStreamOpts;
use crate::types::ChannelDescriptor;
use crate::types::IntoPoints;
use crate::write_stream::testing::chunk_timestamps;
use crate::write_stream::testing::lifetime_expired;
use crate::write_stream::testing::message_too_large;
use crate::write_stream::testing::shutting_down;
use crate::write_stream::testing::CallEnd;
use crate::write_stream::testing::Chaos;
use crate::write_stream::testing::DroppedPoints;
use crate::write_stream::testing::End;
use crate::write_stream::testing::FakeChannelWriter;
use crate::write_stream::testing::Outcome;
use crate::write_stream::testing::PointValue;
use crate::write_stream::testing::ReceivedRequest;
use crate::write_stream::testing::RecordingListener;
use crate::write_stream::testing::TEST_DATASET_RID;
use crate::write_stream::OutboundMessage;
use crate::write_stream::ResponseStream;
use crate::write_stream::StreamConnector;
use crate::write_stream::Transport;
use crate::write_stream::WriteStreamError;
use crate::write_stream::WriteStreamMetricsSnapshot;
use crate::write_stream::WriteStreamOpts;
use crate::write_stream::MAX_SCHEMAS_PER_STREAM;
use crate::write_stream::MAX_SCHEMA_BYTES_PER_STREAM;
use crate::write_stream::MAX_VALUES_PER_COLUMN;

// ---------------------------------------------------------------------------------------------
// Bounds. A hang is a failure, so nothing waits without one.
// ---------------------------------------------------------------------------------------------

/// How long a test waits for something that takes a healthy stream milliseconds.
pub(super) const PATIENCE: Duration = Duration::from_secs(30);

/// How long a whole test may take before it counts as hung.
const TEST_LIMIT: Duration = Duration::from_secs(180);

/// How long a test watches for something that must not happen: a blocked `push()` returning, or
/// the stream's drop returning with points unanswered. Longer only makes a wrong pass less
/// likely; a correct stream never fails these.
pub(super) const WATCH: Duration = Duration::from_millis(300);

/// Runs a test body on a thread of its own and fails the test if it is not done within the
/// limit, so that a stream that never drains, or a producer that never gets through, is a
/// failed test and not a suite that never ends. A body that panics fails the test as usual.
pub(super) fn bounded(body: impl FnOnce() + Send + 'static) {
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let test = thread::Builder::new()
        .name("write-stream-test-body".to_string())
        .spawn(move || {
            body();
            let _ = done_tx.send(());
        })
        .expect("failed to start the test body");
    match done_rx.recv_timeout(TEST_LIMIT) {
        // Done, or panicked: joining passes the panic on.
        Ok(()) | Err(RecvTimeoutError::Disconnected) => {
            if let Err(panic) = test.join() {
                std::panic::resume_unwind(panic);
            }
        }
        Err(RecvTimeoutError::Timeout) => {
            panic!("the test hung: it was not done after {TEST_LIMIT:?}")
        }
    }
}

/// Polls `check` until it returns `Ok`, and fails the test with the last `Err` if that takes
/// longer than [`PATIENCE`].
pub(super) fn wait_for<T>(what: &str, mut check: impl FnMut() -> Result<T, String>) -> T {
    let deadline = Instant::now() + PATIENCE;
    loop {
        match check() {
            Ok(value) => return value,
            Err(state) if Instant::now() >= deadline => {
                panic!("timed out waiting for {what}: {state}")
            }
            Err(_) => thread::sleep(Duration::from_millis(1)),
        }
    }
}

/// Polls `check` until it holds or `limit` has passed, and returns whether it held. For what a
/// test wants to see happen but must clean up after either way.
pub(super) fn happens_within(limit: Duration, mut check: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + limit;
    loop {
        if check() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(1));
    }
}

/// Drops the stream on another thread. The receiver gets a message once the drop has returned.
pub(super) fn drop_in_background(stream: NominalDatasetStream) -> std::sync::mpsc::Receiver<()> {
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        drop(stream);
        let _ = done_tx.send(());
    });
    done_rx
}

/// Drops the stream, which waits for every point to be resolved, and fails the test if the drop
/// does not return.
pub(super) fn drop_within(stream: NominalDatasetStream, limit: Duration) {
    drop_in_background(stream)
        .recv_timeout(limit)
        .expect("dropping the stream did not return");
}

/// Waits until every one of `pushed` points is acknowledged, dropped or refused and nothing is in
/// flight, and returns the counters as they are then.
///
/// The stream stays open meanwhile: the flush deadline alone has to get the points out. The
/// counters are not updated as one, so they are only read once they agree.
pub(super) fn settled(stream: &NominalDatasetStream, pushed: usize) -> WriteStreamMetricsSnapshot {
    wait_for("every point to be acknowledged, dropped or refused", || {
        let metrics = stream.write_stream_metrics().expect("a v2 stream");
        let resolved =
            metrics.points_acked + metrics.dropped_points + metrics.client_rejected_points;
        if resolved == pushed as u64
            && metrics.in_flight_bytes == 0
            && metrics.in_flight_messages == 0
        {
            Ok(metrics)
        } else {
            Err(format!("{pushed} points pushed, {metrics:?}"))
        }
    })
}

/// A runtime with its own worker threads: the sessions have to keep running while a test thread
/// is blocked in `push()` or in the stream's drop.
pub(super) fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("failed to start a runtime")
}

// ---------------------------------------------------------------------------------------------
// The link between the stream and the server.
// ---------------------------------------------------------------------------------------------

/// Holds the client's requests back on their way to the server until the test lets them through.
///
/// To the client this is a server that has gone quiet: what it sent is not answered. The
/// requests are taken off the client's queue as they come, the way a transport's buffers take
/// them, so the client can fill its in-flight window behind a held request.
#[derive(Debug)]
struct Hold {
    /// One permit per request allowed through. Closed means everything is.
    permits: Semaphore,
    /// Calls whose requests go no further for now, by their index on the server.
    frozen: watch::Sender<HashSet<usize>>,
}

impl Hold {
    /// Holds every request back until the test lets it through.
    fn everything() -> Arc<Self> {
        Arc::new(Self {
            permits: Semaphore::new(0),
            frozen: watch::Sender::new(HashSet::new()),
        })
    }

    /// Holds nothing back, until the test freezes a call.
    fn nothing() -> Arc<Self> {
        let hold = Self::everything();
        hold.lift();
        hold
    }

    /// Lets the next `requests` requests reach the server, in the order they were sent.
    fn release(&self, requests: usize) {
        self.permits.add_permits(requests);
    }

    /// Lets everything through from now on, except on a frozen call.
    fn lift(&self) {
        self.permits.close();
    }

    /// Stops one call's requests where they are. Its server reads no more of them, so to the
    /// client that one stream has gone quiet while the others answer.
    fn freeze(&self, call: usize) {
        self.frozen.send_modify(|frozen| {
            frozen.insert(call);
        });
    }

    /// Lets a frozen call's requests go on.
    fn thaw(&self, call: usize) {
        self.frozen.send_modify(|frozen| {
            frozen.remove(&call);
        });
    }
}

/// The connector a stream under test gets: the in-memory server, with the time of every call
/// noted, and with the requests held back if the test asked for that.
struct Link {
    server: FakeChannelWriter,
    hold: Option<Arc<Hold>>,
    opened_at: Mutex<Vec<Instant>>,
}

impl Link {
    /// When each call was opened, in order.
    fn opened_at(&self) -> Vec<Instant> {
        self.opened_at.lock().clone()
    }
}

impl StreamConnector for Link {
    fn open(&self, requests: mpsc::Receiver<OutboundMessage>) -> ResponseStream {
        // Held until the server has the call, so that both number the calls alike.
        let mut opened_at = self.opened_at.lock();
        let call = opened_at.len();
        opened_at.push(Instant::now());
        let Some(hold) = self.hold.clone() else {
            return self.server.open(requests);
        };
        let (to_server, at_server) = mpsc::channel(1);
        let responses = self.server.open(at_server);
        tokio::spawn(carry(call, requests, to_server, hold));
        responses
    }
}

/// Carries the requests of the call with this index from the client to the server, as far as
/// `hold` allows.
async fn carry(
    call: usize,
    mut requests: mpsc::Receiver<OutboundMessage>,
    to_server: mpsc::Sender<OutboundMessage>,
    hold: Arc<Hold>,
) {
    let mut frozen = hold.frozen.subscribe();
    let mut in_transit = VecDeque::new();
    let mut client_open = true;
    loop {
        if !client_open && in_transit.is_empty() {
            // Everything the client sent has arrived, so its half-close may.
            return;
        }
        let may_go = !in_transit.is_empty() && !frozen.borrow_and_update().contains(&call);
        tokio::select! {
            // The server ended the call. Returning drops `requests`, which is how the client
            // learns that the transport takes no more.
            () = to_server.closed() => return,
            message = requests.recv(), if client_open => match message {
                Some(message) => in_transit.push_back(message),
                None => client_open = false,
            },
            // Frozen or thawed: look again. `hold` keeps the sender, so this can't fail.
            _ = frozen.changed() => {}
            // A permit that is not used goes back, so cancelling this branch loses nothing.
            permit = hold.permits.acquire(), if may_go => {
                if let Ok(permit) = permit {
                    permit.forget();
                }
                let Some(message) = in_transit.pop_front() else {
                    continue;
                };
                if to_server.send(message).await.is_err() {
                    return;
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// The stream under test.
// ---------------------------------------------------------------------------------------------

/// Stream options for the v2 transport with a flush deadline short enough for tests.
fn v2_opts() -> NominalStreamOpts {
    NominalStreamOpts::default()
        .with_transport(Transport::V2Grpc)
        .with_max_request_delay(Duration::from_millis(1))
}

/// Transport options with a backoff short enough for tests.
fn write_stream_opts() -> WriteStreamOpts {
    WriteStreamOpts::default()
        .with_reconnect_backoff(Duration::from_millis(2), Duration::from_millis(20))
}

/// One stream, so every chunk is on the same call and the order of calls is the order of events.
fn one_stream() -> WriteStreamOpts {
    write_stream_opts().with_streams(1)
}

struct Fixture {
    // Declared first, so it is dropped first: the sessions need the runtime to drain it.
    stream: Option<NominalDatasetStream>,
    server: FakeChannelWriter,
    link: Arc<Link>,
    listener: Arc<RecordingListener>,
    _runtime: tokio::runtime::Runtime,
}

impl Fixture {
    /// A stream connected straight to the server.
    fn start(opts: NominalStreamOpts) -> Self {
        Self::build(TEST_DATASET_RID, opts, None)
    }

    /// A stream for some other resource than the test dataset.
    fn start_for(rid: &str, opts: NominalStreamOpts) -> Self {
        Self::build(rid, opts, None)
    }

    /// A stream whose requests are held back until the test lets them through.
    fn held(opts: NominalStreamOpts) -> (Self, Arc<Hold>) {
        let hold = Hold::everything();
        (
            Self::build(TEST_DATASET_RID, opts, Some(Arc::clone(&hold))),
            hold,
        )
    }

    /// A stream whose requests flow until the test freezes one of its calls.
    fn freezable(opts: NominalStreamOpts) -> (Self, Arc<Hold>) {
        let hold = Hold::nothing();
        (
            Self::build(TEST_DATASET_RID, opts, Some(Arc::clone(&hold))),
            hold,
        )
    }

    fn build(rid: &str, opts: NominalStreamOpts, hold: Option<Arc<Hold>>) -> Self {
        let runtime = runtime();
        let server = FakeChannelWriter::new();
        let link = Arc::new(Link {
            server: server.clone(),
            hold,
            opened_at: Mutex::new(Vec::new()),
        });
        let listener = Arc::new(RecordingListener::default());
        let listeners: Vec<Arc<dyn NominalStreamListener>> = vec![listener.clone()];
        let stream = NominalDatasetStream::new_with_stream_connector(
            link.clone(),
            &ResourceIdentifier::new(rid).expect("a valid rid"),
            runtime.handle(),
            listeners,
            opts,
        );
        Self {
            stream: Some(stream),
            server,
            link,
            listener,
            _runtime: runtime,
        }
    }

    fn stream(&self) -> &NominalDatasetStream {
        self.stream.as_ref().expect("the stream is closed")
    }

    fn metrics(&self) -> WriteStreamMetricsSnapshot {
        self.stream().write_stream_metrics().expect("a v2 stream")
    }

    fn settled(&self, pushed: usize) -> WriteStreamMetricsSnapshot {
        settled(self.stream(), pushed)
    }

    /// Hands the stream one batch and waits until the pool has built it and taken its first
    /// chunk's bytes from the budget. The next batch then starts a new chunk.
    ///
    /// Only for a stream whose requests are held back or frozen: nothing is answered meanwhile,
    /// so the bytes in use can only grow.
    fn queue(&self, batch: Vec<(ChannelDescriptor, PointsType)>) {
        let before = self.metrics().in_flight_bytes;
        self.stream().enqueue_many(batch);
        wait_for("a batch to be built into a chunk", || {
            let now = self.metrics().in_flight_bytes;
            if now > before {
                Ok(())
            } else {
                Err(format!("{now} bytes in flight, as before"))
            }
        });
    }

    /// Hands the stream one batch and waits until `resolved` points in all are acknowledged,
    /// dropped or refused. The next batch then starts a new chunk.
    fn deliver(&self, batch: Vec<(ChannelDescriptor, PointsType)>, resolved: usize) {
        self.stream().enqueue_many(batch);
        self.settled(resolved);
    }

    /// Drops the stream and fails the test if that does not return.
    fn close(&mut self) {
        if let Some(stream) = self.stream.take() {
            drop_within(stream, PATIENCE);
        }
    }

    /// Starts dropping the stream. The receiver gets a message once the drop has returned.
    fn start_closing(&mut self) -> std::sync::mpsc::Receiver<()> {
        drop_in_background(self.stream.take().expect("the stream is closed"))
    }

    /// The `PointsDropped` events so far, each with its channels sorted: a chunk lists its
    /// channels in the order of a hash map.
    fn dropped(&self) -> Vec<DroppedPoints> {
        let mut dropped = self.listener.dropped();
        for event in &mut dropped {
            event.channels.sort();
        }
        dropped
    }

    /// Points reported dropped so far, per channel.
    fn dropped_per_channel(&self) -> HashMap<ChannelDescriptor, usize> {
        let mut per_channel = HashMap::new();
        for event in self.listener.dropped() {
            for (channel, points) in event.channels {
                *per_channel.entry(channel).or_default() += points;
            }
        }
        per_channel
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if thread::panicking() {
            // The stream's drop waits for every point, and a test that has already failed may
            // have left points that nothing will answer. Leak the stream so that the failure is
            // reported instead of a hang.
            std::mem::forget(self.stream.take());
        } else {
            self.close();
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Points.
// ---------------------------------------------------------------------------------------------

/// The points a test expects on the server, in the shape of
/// [`FakeChannelWriter::written_points`].
pub(super) type Points = BTreeMap<(ChannelDescriptor, ChannelType), Vec<(i64, PointValue)>>;

/// The timestamp of a channel's point `index`, in unix nanoseconds. A millisecond apart, with
/// odd nanoseconds so that both fields of the proto timestamp carry something.
pub(super) fn nanos(index: usize) -> i64 {
    1_700_000_000_000_000_007 + index as i64 * 1_000_000
}

pub(super) fn timestamp(index: usize) -> Timestamp {
    let nanos = nanos(index);
    Timestamp {
        seconds: nanos / 1_000_000_000,
        nanos: (nanos % 1_000_000_000) as i32,
    }
}

/// The timestamp of point `index` as a writer takes it.
pub(super) fn at(index: usize) -> Duration {
    Duration::from_nanos(nanos(index) as u64)
}

/// Double points `range`, each with its index as its value.
pub(super) fn doubles(range: Range<usize>) -> Vec<DoublePoint> {
    range
        .map(|index| DoublePoint {
            timestamp: Some(timestamp(index)),
            value: index as f64,
        })
        .collect()
}

/// What [`doubles`] looks like on the server.
pub(super) fn double_points(range: Range<usize>) -> Vec<(i64, PointValue)> {
    range
        .map(|index| (nanos(index), PointValue::double(index as f64)))
        .collect()
}

pub(super) fn batch(
    channel: &ChannelDescriptor,
    points: impl IntoPoints,
) -> (ChannelDescriptor, PointsType) {
    (channel.clone(), points.into_points())
}

pub(super) fn double_key(channel: &ChannelDescriptor) -> (ChannelDescriptor, ChannelType) {
    (channel.clone(), ChannelType::Double)
}

// Values with the awkward cases mixed in, as a function of the point's index.

fn double_value(index: usize) -> f64 {
    match index % 8 {
        0 => f64::NAN,
        1 => f64::INFINITY,
        2 => f64::NEG_INFINITY,
        3 => -0.0,
        // Subnormal.
        4 => f64::MIN_POSITIVE / 4.0,
        5 => f64::MAX,
        _ => index as f64 * 0.25 - 3.0,
    }
}

fn integer_value(index: usize) -> i64 {
    match index % 5 {
        0 => i64::MIN,
        1 => i64::MAX,
        2 => -1,
        3 => 0,
        _ => index as i64 * 1_000_003,
    }
}

fn uint64_value(index: usize) -> u64 {
    match index % 4 {
        0 => u64::MAX,
        1 => 0,
        _ => index as u64 * 7,
    }
}

fn string_value(index: usize) -> String {
    match index % 4 {
        0 => String::new(),
        // Two, three and four bytes per character.
        1 => "naïve — 日本語 \u{20000}".to_string(),
        _ => format!("state-{index}"),
    }
}

fn struct_value(index: usize) -> String {
    format!(r#"{{"index":{index},"nested":{{"ok":true}},"label":"é{index}"}}"#)
}

fn double_array_value(index: usize) -> Vec<f64> {
    match index % 6 {
        0 => Vec::new(),
        // The most an array may hold, and far more than a chunk's byte target here.
        1 => (0..999).map(|element| element as f64 + 0.5).collect(),
        _ => vec![index as f64, f64::NAN, -1.5],
    }
}

fn string_array_value(index: usize) -> Vec<String> {
    match index % 4 {
        0 => Vec::new(),
        // An empty element, and one of the most bytes an element may have.
        1 => vec![String::new(), "é".repeat(128)],
        _ => vec![format!("a{index}"), "b".to_string()],
    }
}

/// Three channels of one name: without tags, with one tag and with two.
fn tagged_three_ways(name: &str) -> [ChannelDescriptor; 3] {
    [
        ChannelDescriptor::new(name),
        ChannelDescriptor::with_tags(name, [("site", "a")]),
        ChannelDescriptor::with_tags(name, [("site", "b"), ("rig", "7")]),
    ]
}

/// Pushes `points` points to each of 21 channels through the stream's writers: every point type,
/// each on three channels of one name that differ in their tags. Returns what the server should
/// then hold, and how many points that is.
pub(super) fn push_every_type(stream: &NominalDatasetStream, points: usize) -> (Points, usize) {
    let mut expected = Points::new();
    let mut pushed = 0;
    let mut doubles = tagged_three_ways("double").map(|c| (stream.double_writer(c.clone()), c));
    let mut integers = tagged_three_ways("integer").map(|c| (stream.integer_writer(c.clone()), c));
    let mut uint64s = tagged_three_ways("uint64").map(|c| (stream.uint64_writer(c.clone()), c));
    let mut strings = tagged_three_ways("string").map(|c| (stream.string_writer(c.clone()), c));
    let mut structs = tagged_three_ways("struct").map(|c| (stream.struct_writer(c.clone()), c));
    let mut double_arrays =
        tagged_three_ways("double_array").map(|c| (stream.double_array_writer(c.clone()), c));
    let mut string_arrays =
        tagged_three_ways("string_array").map(|c| (stream.string_array_writer(c.clone()), c));

    // Point by point across every channel, the way a sampling loop writes.
    for index in 0..points {
        let mut expect = |channel: &ChannelDescriptor, kind, value| {
            expected
                .entry((channel.clone(), kind))
                .or_default()
                .push((nanos(index), value));
            pushed += 1;
        };
        for (offset, (writer, channel)) in doubles.iter_mut().enumerate() {
            let value = double_value(index + offset);
            writer.push(at(index), value);
            expect(channel, ChannelType::Double, PointValue::double(value));
        }
        for (offset, (writer, channel)) in integers.iter_mut().enumerate() {
            let value = integer_value(index + offset);
            writer.push(at(index), value);
            expect(channel, ChannelType::Int64, PointValue::Int(value));
        }
        for (offset, (writer, channel)) in uint64s.iter_mut().enumerate() {
            let value = uint64_value(index + offset);
            writer.push(at(index), value);
            expect(channel, ChannelType::Uint64, PointValue::Uint64(value));
        }
        for (offset, (writer, channel)) in strings.iter_mut().enumerate() {
            let value = string_value(index + offset);
            writer.push(at(index), value.clone());
            expect(channel, ChannelType::String, PointValue::String(value));
        }
        for (offset, (writer, channel)) in structs.iter_mut().enumerate() {
            let value = struct_value(index + offset);
            writer.push(at(index), value.clone());
            expect(channel, ChannelType::Struct, PointValue::Struct(value));
        }
        for (offset, (writer, channel)) in double_arrays.iter_mut().enumerate() {
            let value = double_array_value(index + offset);
            expect(
                channel,
                ChannelType::DoubleArray,
                PointValue::double_array(&value),
            );
            writer.push(at(index), value);
        }
        for (offset, (writer, channel)) in string_arrays.iter_mut().enumerate() {
            let value = string_array_value(index + offset);
            writer.push(at(index), value.clone());
            expect(
                channel,
                ChannelType::StringArray,
                PointValue::StringArray(value),
            );
        }
    }
    // The writers flush what they still hold as they go out of scope here.
    (expected, pushed)
}

/// Checks that each call numbered its messages from 1 without a gap, which the server requires.
fn assert_sequence_numbers_count_up(server: &FakeChannelWriter) {
    for (index, call) in server.calls().iter().enumerate() {
        let expected: Vec<u64> = (1..=call.messages.len() as u64).collect();
        assert_eq!(call.sequence_numbers(), expected, "call {index}");
    }
}

// ---------------------------------------------------------------------------------------------
// The ordinary path.
// ---------------------------------------------------------------------------------------------

#[test]
fn every_point_type_round_trips_exactly_once_and_in_order() {
    bounded(|| {
        const POINTS: usize = 48;
        const WINDOW: usize = 3;

        let mut fixture = Fixture::start(
            v2_opts().with_write_stream_opts(
                write_stream_opts()
                    .with_max_in_flight_messages(WINDOW)
                    // A few points per chunk, so every channel is cut into many chunks, and the
                    // largest values are over the target on their own.
                    .with_target_chunk_bytes(512),
            ),
        );
        let (expected, pushed) = push_every_type(fixture.stream(), POINTS);
        assert_eq!(pushed, 7 * 3 * POINTS);

        let metrics = fixture.settled(pushed);
        fixture.close();

        // Exactly once, in order, under the right channel, tags and type, with the value pushed.
        let written = fixture.server.written_points();
        assert_eq!(
            written.keys().collect::<Vec<_>>(),
            expected.keys().collect::<Vec<_>>()
        );
        for (key, points) in &expected {
            assert_eq!(&written[key], points, "{key:?}");
        }
        assert_eq!(fixture.server.duplicate_points(), 0);
        assert_eq!(fixture.server.channels_out_of_order(), vec![]);

        // Every schema was accepted before a chunk used it, and says what the client set.
        assert_eq!(
            fixture.server.declare_before_use_violations(),
            Vec::<String>::new()
        );
        let mut ids: HashMap<(ChannelDescriptor, ChannelType), HashSet<u32>> = HashMap::new();
        for column in fixture.server.written_columns() {
            assert_eq!(column.schema.dataset_rid, TEST_DATASET_RID);
            assert_eq!(column.schema.unit, None);
            assert_eq!(column.schema.session_name, None);
            assert_eq!(column.data.schema_id, column.schema.schema_id);
            ids.entry((column.channel(), column.channel_type()))
                .or_default()
                .insert(column.schema.schema_id);
        }
        // One schema per channel, tag set and type, and no id shared between two.
        assert_eq!(ids.len(), expected.len());
        assert!(ids.values().all(|ids| ids.len() == 1), "{ids:?}");
        let distinct: HashSet<u32> = ids.values().flatten().copied().collect();
        assert_eq!(distinct.len(), expected.len());

        assert_sequence_numbers_count_up(&fixture.server);
        assert!(fixture.server.max_outstanding() <= WINDOW);
        // One call per stream that had something to send, and none of them replaced.
        assert!((1..=4).contains(&fixture.server.calls_opened()));
        assert_eq!(metrics.reconnects, 0);
        assert_eq!(metrics.points_acked, pushed as u64);
        assert_eq!(fixture.listener.dropped(), vec![]);
        assert_eq!(fixture.listener.stream_errors(), vec![]);
    });
}

#[test]
fn a_channel_name_reused_with_another_type_gets_its_own_schema() {
    bounded(|| {
        const POINTS: usize = 20;

        let mut fixture = Fixture::start(v2_opts().with_write_stream_opts(write_stream_opts()));
        // One name, three tag sets, three types.
        let as_double = ChannelDescriptor::with_tags("signal", [("source", "adc")]);
        let as_string = ChannelDescriptor::with_tags("signal", [("source", "decoder")]);
        let as_integer = ChannelDescriptor::new("signal");
        {
            let stream = fixture.stream();
            let mut doubles = stream.double_writer(as_double.clone());
            let mut strings = stream.string_writer(as_string.clone());
            let mut integers = stream.integer_writer(as_integer.clone());
            for index in 0..POINTS {
                doubles.push(at(index), index as f64);
                strings.push(at(index), format!("s{index}"));
                integers.push(at(index), index as i64);
            }
        }
        fixture.settled(3 * POINTS);
        fixture.close();

        let expected: Points = [
            (
                (as_double, ChannelType::Double),
                (0..POINTS)
                    .map(|index| (nanos(index), PointValue::double(index as f64)))
                    .collect(),
            ),
            (
                (as_string, ChannelType::String),
                (0..POINTS)
                    .map(|index| (nanos(index), PointValue::String(format!("s{index}"))))
                    .collect(),
            ),
            (
                (as_integer, ChannelType::Int64),
                (0..POINTS)
                    .map(|index| (nanos(index), PointValue::Int(index as i64)))
                    .collect(),
            ),
        ]
        .into();
        assert_eq!(fixture.server.written_points(), expected);

        let ids: HashSet<u32> = fixture
            .server
            .written_columns()
            .iter()
            .map(|column| column.schema.schema_id)
            .collect();
        assert_eq!(ids.len(), 3, "three schemas for three descriptors");
        assert_eq!(fixture.listener.dropped(), vec![]);
        assert_eq!(fixture.listener.stream_errors(), vec![]);
    });
}

/// RFC §8.1 Q5: the schema key includes the type, so a channel that changes type gets a new
/// schema and not a `CHANNEL_TYPE_MISMATCH`.
#[test]
fn a_channel_that_changes_type_gets_a_second_schema_and_no_mismatch() {
    bounded(|| {
        const POINTS: usize = 10;

        let mut fixture = Fixture::start(v2_opts().with_write_stream_opts(one_stream()));
        let channel = ChannelDescriptor::with_tags("mode", [("site", "a")]);

        // Each batch is answered before the next is pushed: a write buffer holds one type per
        // channel, and panics in `push()` on a second, as it does on the v1 transport.
        fixture.deliver(vec![batch(&channel, doubles(0..POINTS))], POINTS);
        let strings: Vec<StringPoint> = (POINTS..2 * POINTS)
            .map(|index| StringPoint {
                timestamp: Some(timestamp(index)),
                value: format!("mode-{index}"),
            })
            .collect();
        fixture.deliver(vec![batch(&channel, strings)], 2 * POINTS);
        // And back: the first schema is still there to use.
        fixture.deliver(
            vec![batch(&channel, doubles(2 * POINTS..3 * POINTS))],
            3 * POINTS,
        );
        let metrics = fixture.settled(3 * POINTS);
        fixture.close();

        let mut as_double = double_points(0..POINTS);
        as_double.extend(double_points(2 * POINTS..3 * POINTS));
        let expected: Points = [
            ((channel.clone(), ChannelType::Double), as_double),
            (
                (channel, ChannelType::String),
                (POINTS..2 * POINTS)
                    .map(|index| (nanos(index), PointValue::String(format!("mode-{index}"))))
                    .collect(),
            ),
        ]
        .into();
        assert_eq!(fixture.server.written_points(), expected);
        let ids: BTreeSet<(i32, u32)> = fixture
            .server
            .written_columns()
            .iter()
            .map(|column| (column.schema.r#type, column.schema.schema_id))
            .collect();
        assert_eq!(ids.len(), 2, "one schema per type: {ids:?}");

        assert_eq!(metrics.points_acked, 3 * POINTS as u64);
        assert_eq!(fixture.server.calls_opened(), 1);
        assert_eq!(fixture.listener.dropped(), vec![]);
        assert_eq!(fixture.listener.stream_errors(), vec![]);
    });
}

/// RFC §5.1: at most 50,000 values per column, and a channel appears once per chunk, so a long
/// run of one channel is cut into chunks of at most that many points.
#[test]
fn a_long_run_of_one_channel_is_cut_at_the_column_limit() {
    bounded(|| {
        const POINTS: usize = 2 * MAX_VALUES_PER_COLUMN + 20_000;

        let mut fixture = Fixture::start(
            v2_opts()
                // One flush, of more than one buffer's worth.
                .with_max_points_per_record(POINTS)
                .with_write_stream_opts(
                    // Far from the byte target, so the value count is what cuts the chunks.
                    one_stream().with_target_chunk_bytes(16 * 1024 * 1024),
                ),
        );
        let channel = ChannelDescriptor::new("vibration");
        fixture.stream().enqueue(&channel, doubles(0..POINTS));
        let metrics = fixture.settled(POINTS);
        fixture.close();

        let chunk_sizes: Vec<usize> = fixture.server.calls()[0]
            .chunks()
            .iter()
            .map(|chunk| match &chunk.request {
                ReceivedRequest::Chunk { points, .. } => *points,
                other => panic!("not a chunk: {other:?}"),
            })
            .collect();
        assert_eq!(
            chunk_sizes,
            [MAX_VALUES_PER_COLUMN, MAX_VALUES_PER_COLUMN, 20_000]
        );
        assert_eq!(
            fixture.server.written_points()[&double_key(&channel)],
            double_points(0..POINTS)
        );
        assert_eq!(metrics.messages_acked, 3);
        assert_eq!(fixture.listener.dropped(), vec![]);
    });
}

#[test]
fn a_clean_run_reports_consistent_metrics() {
    bounded(|| {
        const CHANNELS: usize = 8;
        const POINTS: usize = 500;
        let pushed = CHANNELS * POINTS;

        let mut fixture = Fixture::start(
            v2_opts().with_write_stream_opts(write_stream_opts().with_target_chunk_bytes(4096)),
        );
        let idle = fixture.metrics();
        assert_eq!(idle, WriteStreamMetricsSnapshot::default());

        {
            let stream = fixture.stream();
            let mut writers: Vec<_> = (0..CHANNELS)
                .map(|channel| stream.double_writer(ChannelDescriptor::new(format!("c{channel}"))))
                .collect();
            for index in 0..POINTS {
                for writer in &mut writers {
                    writer.push(at(index), index as f64);
                }
            }
        }
        let metrics = fixture.settled(pushed);
        fixture.close();

        assert_eq!(metrics.points_sent, pushed as u64);
        assert_eq!(metrics.points_acked, pushed as u64);
        assert!(metrics.messages_sent >= CHANNELS as u64 * 2, "{metrics:?}");
        assert_eq!(metrics.messages_acked, metrics.messages_sent);
        assert!(metrics.bytes_sent > 0);
        assert_eq!(metrics.bytes_acked, metrics.bytes_sent);
        assert_eq!(metrics.in_flight_messages, 0);
        assert_eq!(metrics.in_flight_bytes, 0);
        assert_eq!(metrics.reconnects, 0);
        assert_eq!(metrics.stream_errors, 0);
        assert_eq!(metrics.replayed_messages, 0);
        assert_eq!(metrics.rejected_messages, 0);
        assert_eq!(metrics.dropped_points, 0);
        assert_eq!(metrics.client_rejected_points, 0);
        let p50 = metrics.ack_latency_p50.expect("acks were measured");
        let p99 = metrics.ack_latency_p99.expect("acks were measured");
        assert!(p50 > Duration::ZERO);
        assert!(p50 <= p99, "p50 {p50:?}, p99 {p99:?}");

        // The counters agree with what the server saw.
        let accepted_chunks: usize = fixture
            .server
            .calls()
            .iter()
            .map(|call| call.chunks().len())
            .sum();
        assert_eq!(metrics.messages_acked, accepted_chunks as u64);
        assert_eq!(fixture.server.points_written(), pushed);
        assert_eq!(fixture.server.duplicate_points(), 0);
        assert_eq!(fixture.listener.dropped(), vec![]);
        assert_eq!(fixture.listener.stream_errors(), vec![]);
    });
}

// ---------------------------------------------------------------------------------------------
// Streams that end: lifetime expiry, drain, a lost ack, silence.
// ---------------------------------------------------------------------------------------------

/// RFC §6.1, "Stream end and reconnect": on lifetime expiry, drain or an idle close the client
/// opens a new stream right away, declares its schemas again and replays what was not answered,
/// in order. These are how healthy streams end, so listeners hear nothing.
#[rstest]
#[case::lifetime_expiry(End::Status(lifetime_expired()))]
#[case::server_drain(End::Status(shutting_down()))]
#[case::clean_close(End::Clean)]
fn a_routine_stream_end_is_replayed_in_order_and_reported_to_nobody(#[case] end: End) {
    bounded(move || {
        const BATCHES: usize = 6;
        const POINTS: usize = 10;
        const WINDOW: usize = 4;

        let (mut fixture, hold) = Fixture::held(
            v2_opts().with_write_stream_opts(one_stream().with_max_in_flight_messages(WINDOW)),
        );
        let ended = match &end {
            End::Status(status) => CallEnd::Status(status.code()),
            End::Clean => CallEnd::Closed,
        };
        // The first call ends right after its third answer: a declaration and two chunks.
        fixture.server.end_calls_after(1, 3, end);

        let channel = ChannelDescriptor::with_tags("pressure", [("site", "a")]);
        for index in 0..BATCHES {
            let points = doubles(index * POINTS..(index + 1) * POINTS);
            fixture.queue(vec![batch(&channel, points)]);
        }

        // The declaration arrives and is accepted, and a window of chunks follows it out.
        hold.release(1);
        wait_for("a window of chunks to be sent", || {
            let sent = fixture.metrics().messages_sent;
            (sent == WINDOW as u64)
                .then_some(())
                .ok_or(format!("{sent} chunks sent"))
        });
        // Two of them arrive. The server answers both and ends the call, with the other two
        // sent and not read.
        hold.release(2);
        wait_for("the server to end the first call", || {
            fixture.server.calls()[0]
                .end
                .map(|_| ())
                .ok_or("still open".to_string())
        });
        hold.lift();

        let metrics = fixture.settled(BATCHES * POINTS);
        fixture.close();

        // Nothing lost, nothing twice, in order.
        let expected: Points = [(double_key(&channel), double_points(0..BATCHES * POINTS))].into();
        assert_eq!(fixture.server.written_points(), expected);

        let calls = fixture.server.calls();
        assert_eq!(calls.len(), 2, "{calls:?}");
        assert_eq!(calls[0].end, Some(ended));
        assert_eq!(calls[0].declarations().len(), 1);
        assert_eq!(calls[0].chunks().len(), 2);
        // The new call starts with the declaration again, and then carries the rest.
        assert!(calls[1].messages[0].is_declaration(), "{:?}", calls[1]);
        assert_eq!(calls[1].declarations().len(), 1);
        assert_eq!(calls[1].chunks().len(), BATCHES - 2);
        assert!(calls
            .iter()
            .flat_map(|call| &call.messages)
            .all(|message| message.outcome == Outcome::Accepted));
        assert_sequence_numbers_count_up(&fixture.server);

        assert_eq!(metrics.points_acked, (BATCHES * POINTS) as u64);
        assert_eq!(metrics.messages_sent, BATCHES as u64);
        assert_eq!(metrics.reconnects, 1);
        // The two chunks that were sent and not read, at least. A fifth may have followed them
        // out when the first answer made room.
        assert!((2..=3).contains(&metrics.replayed_messages), "{metrics:?}");
        assert_eq!(metrics.dropped_points, 0);
        assert_eq!(metrics.stream_errors, 0);
        assert_eq!(fixture.listener.dropped(), vec![]);
        assert_eq!(fixture.listener.stream_errors(), vec![]);
    });
}

/// RFC §6.1, "Stream end and reconnect": on drain, "open a new stream right away", and "use
/// capped exponential backoff for repeated failures". One drain is not a repeated failure.
///
/// The session does this on purpose: a call that has not had a chunk answered is not taken to
/// have worked, so its end is followed by the backoff. Whether pass 1 may do that after a
/// routine end is a question for the RFC's authors.
#[test]
#[ignore = "question: a stream that is drained before its first chunk is answered waits out \
            the backoff before it reconnects"]
fn a_stream_drained_before_its_first_chunk_is_answered_reconnects_right_away() {
    bounded(|| {
        const POINTS: usize = 10;
        const BACKOFF: Duration = Duration::from_millis(400);

        let mut fixture = Fixture::start(
            v2_opts().with_write_stream_opts(
                WriteStreamOpts::default()
                    .with_streams(1)
                    .with_reconnect_backoff(BACKOFF, BACKOFF),
            ),
        );
        // The server accepts the declaration and starts to drain.
        fixture
            .server
            .end_calls_after(1, 1, End::Status(shutting_down()));
        let channel = ChannelDescriptor::new("pressure");
        fixture.stream().enqueue(&channel, doubles(0..POINTS));
        let metrics = fixture.settled(POINTS);
        fixture.close();

        // Nothing is lost and nobody is told, either way.
        let expected: Points = [(double_key(&channel), double_points(0..POINTS))].into();
        assert_eq!(fixture.server.written_points(), expected);
        assert_eq!(metrics.reconnects, 1);
        assert_eq!(fixture.listener.dropped(), vec![]);
        assert_eq!(fixture.listener.stream_errors(), vec![]);

        let opened_at = fixture.link.opened_at();
        assert_eq!(opened_at.len(), 2);
        let waited = opened_at[1].duration_since(opened_at[0]);
        assert!(
            waited < BACKOFF,
            "the stream waited {waited:?} to reconnect after one drain"
        );
    });
}

/// RFC §6.4, collision case 2: the server wrote the chunk and the stream died before the answer.
/// The replay writes it again. That is at-least-once delivery: nothing is lost, and the chunk is
/// acknowledged to the user once.
#[test]
fn a_lost_ack_is_replayed_so_the_chunk_is_written_twice_and_resolved_once() {
    bounded(|| {
        const POINTS: usize = 25;

        let mut fixture = Fixture::start(v2_opts().with_write_stream_opts(one_stream()));
        fixture.server.lose_acks(1);
        let channel = ChannelDescriptor::new("pressure");

        fixture.deliver(vec![batch(&channel, doubles(0..POINTS))], POINTS);
        fixture.deliver(
            vec![batch(&channel, doubles(POINTS..2 * POINTS))],
            2 * POINTS,
        );
        let metrics = fixture.settled(2 * POINTS);
        fixture.close();

        // The first chunk twice, then the second.
        let mut expected = double_points(0..POINTS);
        expected.extend(double_points(0..POINTS));
        expected.extend(double_points(POINTS..2 * POINTS));
        assert_eq!(
            fixture.server.written_points()[&double_key(&channel)],
            expected
        );
        assert_eq!(fixture.server.duplicate_points(), POINTS);
        assert_eq!(fixture.server.channels_out_of_order(), vec![]);

        let calls = fixture.server.calls();
        assert_eq!(calls.len(), 2, "{calls:?}");
        assert_eq!(calls[0].chunks()[0].outcome, Outcome::AckLost);
        assert!(calls[1].messages[0].is_declaration());

        assert_eq!(metrics.points_acked, 2 * POINTS as u64);
        assert_eq!(metrics.points_sent, 2 * POINTS as u64);
        assert_eq!(metrics.reconnects, 1);
        assert_eq!(metrics.replayed_messages, 1);
        assert_eq!(metrics.dropped_points, 0);
        assert_eq!(fixture.listener.dropped(), vec![]);
    });
}

/// RFC §6.4, "Timeouts and retries": no answer for the oldest message within the liveness
/// timeout means the stream is dead. It is cancelled, and everything unanswered is replayed on a
/// new one. Nothing is sent again on the silent stream.
#[test]
fn a_silent_stream_is_given_up_after_the_liveness_timeout_and_replayed() {
    bounded(|| {
        const POINTS: usize = 25;
        const LIVENESS: Duration = Duration::from_millis(250);

        let mut fixture = Fixture::start(
            v2_opts().with_write_stream_opts(one_stream().with_liveness_timeout(LIVENESS)),
        );
        // The first call answers the declaration, writes the chunk, and then says nothing more.
        fixture.server.stall_calls(1, 1);
        let channel = ChannelDescriptor::new("pressure");

        let pushed_at = Instant::now();
        fixture.deliver(vec![batch(&channel, doubles(0..POINTS))], POINTS);
        let waited = pushed_at.elapsed();
        let metrics = fixture.settled(POINTS);
        fixture.close();

        assert!(
            waited >= LIVENESS,
            "acknowledged after {waited:?}, before the liveness timeout"
        );
        let calls = fixture.server.calls();
        assert_eq!(calls.len(), 2, "{calls:?}");
        // The chunk went out once on the silent call. The client waited; it did not resend.
        assert_eq!(calls[0].messages.len(), 2);
        assert_eq!(calls[0].chunks()[0].outcome, Outcome::Stalled);
        assert_eq!(calls[0].end, Some(CallEnd::Cancelled));

        let mut expected = double_points(0..POINTS);
        expected.extend(double_points(0..POINTS));
        assert_eq!(
            fixture.server.written_points()[&double_key(&channel)],
            expected
        );
        assert_eq!(metrics.points_acked, POINTS as u64);
        assert_eq!(metrics.reconnects, 1);
        assert_eq!(metrics.replayed_messages, 1);
        assert_eq!(metrics.dropped_points, 0);
        assert_eq!(fixture.listener.dropped(), vec![]);
        assert_eq!(
            fixture.listener.stream_errors(),
            vec![(0, WriteStreamError::LivenessTimeout(LIVENESS))]
        );
    });
}

/// RFC §6.1, "Stream end and reconnect": "Use capped exponential backoff for repeated failures",
/// and §6.4: "keep trying". A call that fails to open resolved nothing, so nothing is lost.
///
/// The RFC also says to open a new stream "right away" when one ends. The client waits the
/// initial delay even after a first failure that resolved nothing. This test takes no side on
/// that: it requires the delays that both readings share, from the second failure on.
#[test]
fn failed_opens_back_off_are_reported_and_lose_nothing() {
    bounded(|| {
        const POINTS: usize = 40;
        const FAILURES: usize = 8;
        const INITIAL: Duration = Duration::from_millis(20);
        const MAX: Duration = Duration::from_millis(80);

        let mut fixture = Fixture::start(
            v2_opts().with_write_stream_opts(
                WriteStreamOpts::default()
                    .with_streams(1)
                    .with_reconnect_backoff(INITIAL, MAX),
            ),
        );
        fixture
            .server
            .fail_opens(FAILURES, Status::unavailable("connection refused"));
        let channel = ChannelDescriptor::new("pressure");
        fixture.stream().enqueue(&channel, doubles(0..POINTS));
        let metrics = fixture.settled(POINTS);
        fixture.close();

        let opened_at = fixture.link.opened_at();
        assert_eq!(opened_at.len(), FAILURES + 1);
        let gaps: Vec<Duration> = opened_at
            .windows(2)
            .map(|pair| pair[1].duration_since(pair[0]))
            .collect();
        // The wait after the second failure is at least the initial delay, and each one after
        // it twice the last, up to the maximum. A timer never fires early, so a gap is never
        // shorter than its delay.
        let delays = [0, 20, 40, 80, 80, 80, 80, 80].map(Duration::from_millis);
        for (failure, (gap, delay)) in gaps.iter().zip(delays).enumerate() {
            assert!(
                *gap >= delay,
                "the call after failure {} opened after {gap:?}, sooner than {delay:?}: {gaps:?}",
                failure + 1
            );
        }
        // The maximum holds. Without it the last wait would be over a second, and with it 80 ms.
        // The bound is far from both on purpose: a loaded machine makes gaps longer.
        assert!(gaps[FAILURES - 1] < Duration::from_millis(800), "{gaps:?}");

        assert_eq!(
            fixture.server.written_points()[&double_key(&channel)],
            double_points(0..POINTS)
        );
        assert_eq!(metrics.points_acked, POINTS as u64);
        assert_eq!(metrics.reconnects, FAILURES as u64);
        assert_eq!(metrics.stream_errors, FAILURES as u64);
        assert_eq!(metrics.replayed_messages, 0, "nothing was sent before");
        assert_eq!(fixture.listener.dropped(), vec![]);
        let errors = fixture.listener.stream_errors();
        assert_eq!(errors.len(), FAILURES);
        for (stream_index, error) in errors {
            assert_eq!(stream_index, 0);
            assert_eq!(
                error,
                WriteStreamError::StreamEnded("UNAVAILABLE: connection refused".to_string())
            );
        }
    });
}

// ---------------------------------------------------------------------------------------------
// Chunks the server does not take.
// ---------------------------------------------------------------------------------------------

/// Four chunks sent on one call and not read by the server yet, the second of which `mark`
/// picks out. To let the server read them, thaw call 0.
///
/// Both channels are declared and have their point 0 on the server before that. Chunk 1 holds
/// points 1..11 of `a`. Chunk 2 holds 11..21 of `a` and 1..6 of `b`. Chunk 3 holds 21..31 of
/// `a`. Chunk 4 holds 6..11 of `b`. That is 42 points in all, 15 of them in chunk 2.
fn four_chunks_in_flight(
    mark: impl FnOnce(&FakeChannelWriter),
) -> (Fixture, Arc<Hold>, ChannelDescriptor, ChannelDescriptor) {
    let (fixture, hold) = Fixture::freezable(v2_opts().with_write_stream_opts(one_stream()));
    mark(&fixture.server);
    let a = ChannelDescriptor::with_tags("a", [("site", "x")]);
    let b = ChannelDescriptor::new("b");

    // With the schemas declared, nothing but the four chunks is sent from here on.
    fixture.deliver(vec![batch(&a, doubles(0..1)), batch(&b, doubles(0..1))], 2);
    hold.freeze(0);

    fixture.queue(vec![batch(&a, doubles(1..11))]);
    fixture.queue(vec![batch(&a, doubles(11..21)), batch(&b, doubles(1..6))]);
    fixture.queue(vec![batch(&a, doubles(21..31))]);
    fixture.queue(vec![batch(&b, doubles(6..11))]);
    wait_for("a window of four chunks to be sent", || {
        // The chunk that declared the channels, and these four.
        let sent = fixture.metrics().messages_sent;
        (sent == 5)
            .then_some(())
            .ok_or(format!("{sent} chunks sent"))
    });
    (fixture, hold, a, b)
}

/// Whether a chunk is the second of [`four_chunks_in_flight`].
fn is_the_second_chunk(timestamps: &[i64]) -> bool {
    timestamps.contains(&nanos(15))
}

/// RFC §6.4, "Stream-ending validation failures", client rule 2: when a stream ends with
/// `INVALID_ARGUMENT`, or with the oversized-message `RESOURCE_EXHAUSTED`, the culprit is the
/// oldest unanswered message. It is dropped and reported with its point counts, and never
/// replayed. Everything behind it is.
#[rstest]
#[case::failed_validation("INVALID_ARGUMENT: injected validation failure", false)]
#[case::over_the_size_limit(
    "RESOURCE_EXHAUSTED: gRPC message exceeds maximum size 52428800: 60000000",
    true
)]
fn a_chunk_the_stream_ends_on_is_dropped_alone_and_the_rest_is_replayed(
    #[case] status: &'static str,
    #[case] oversized: bool,
) {
    bounded(move || {
        let (mut fixture, hold, a, b) = four_chunks_in_flight(|server| {
            if oversized {
                assert_eq!(message_too_large().code(), Code::ResourceExhausted);
                server.treat_chunks_as_oversized_when(|chunk| {
                    is_the_second_chunk(&chunk_timestamps(chunk))
                });
            } else {
                server.fail_validation_of_chunks_when(|chunk| {
                    is_the_second_chunk(&chunk_timestamps(chunk))
                });
            }
        });
        hold.thaw(0);
        let metrics = fixture.settled(42);
        fixture.close();

        // Exactly the second chunk's points, per channel, and nothing else.
        let poison = WriteStreamError::PoisonMessage(status.to_string());
        assert_eq!(
            fixture.dropped(),
            vec![DroppedPoints {
                error: poison,
                channels: vec![(a.clone(), 10), (b.clone(), 5)],
            }]
        );
        // The rest arrived once, in order.
        let mut of_a = double_points(0..11);
        of_a.extend(double_points(21..31));
        let mut of_b = double_points(0..1);
        of_b.extend(double_points(6..11));
        let expected: Points = [(double_key(&a), of_a), (double_key(&b), of_b)].into();
        assert_eq!(fixture.server.written_points(), expected);

        // The bad chunk ended one call and was not sent on another.
        let calls = fixture.server.calls();
        assert_eq!(calls.len(), 2, "{calls:?}");
        assert_eq!(calls[0].chunks().len(), 3);
        let ended_on: Vec<_> = calls
            .iter()
            .flat_map(|call| &call.messages)
            .filter(|message| matches!(message.outcome, Outcome::EndedCall(_)))
            .collect();
        assert_eq!(ended_on.len(), 1, "{calls:?}");
        assert!(calls[1].messages[0].is_declaration());
        assert_eq!(calls[1].chunks().len(), 2);

        assert_eq!(metrics.points_acked, 27);
        assert_eq!(metrics.dropped_points, 15);
        assert_eq!(metrics.rejected_messages, 1);
        assert_eq!(metrics.client_rejected_points, 0);
        assert_eq!(metrics.reconnects, 1);
        // The third and fourth chunk were sent behind the bad one, and are sent again.
        assert_eq!(metrics.replayed_messages, 2);
        assert_eq!(
            fixture.listener.stream_errors(),
            vec![(0, WriteStreamError::StreamEnded(status.to_string()))]
        );
    });
}

/// RFC §2 and §6.1, "Acks": a `Rejected` answers that one message and does not end the stream.
/// The chunk's points are reported per channel, and what is behind it flows on.
#[test]
fn a_rejected_chunk_is_reported_and_later_chunks_follow_on_the_same_stream() {
    bounded(|| {
        let (mut fixture, hold, a, b) = four_chunks_in_flight(|server| {
            server.reject_chunks_when(
                Status::invalid_argument("Values must match the channel's declared type."),
                |chunk| is_the_second_chunk(&chunk_timestamps(chunk)),
            );
        });
        hold.thaw(0);
        let metrics = fixture.settled(42);
        fixture.close();

        assert_eq!(
            fixture.dropped(),
            vec![DroppedPoints {
                error: WriteStreamError::Rejected(
                    "INVALID_ARGUMENT: Values must match the channel's declared type.".to_string()
                ),
                channels: vec![(a.clone(), 10), (b.clone(), 5)],
            }]
        );
        let mut of_a = double_points(0..11);
        of_a.extend(double_points(21..31));
        let mut of_b = double_points(0..1);
        of_b.extend(double_points(6..11));
        let expected: Points = [(double_key(&a), of_a), (double_key(&b), of_b)].into();
        assert_eq!(fixture.server.written_points(), expected);

        // One call carried every chunk, in the order they were pushed.
        let calls = fixture.server.calls();
        assert_eq!(calls.len(), 1, "{calls:?}");
        let outcomes: Vec<Outcome> = calls[0].chunks().iter().map(|c| c.outcome).collect();
        assert_eq!(
            outcomes,
            [
                Outcome::Accepted,
                Outcome::Accepted,
                Outcome::Rejected(Code::InvalidArgument),
                Outcome::Accepted,
                Outcome::Accepted
            ]
        );
        assert_eq!(metrics.points_acked, 27);
        assert_eq!(metrics.dropped_points, 15);
        assert_eq!(metrics.rejected_messages, 1);
        assert_eq!(metrics.reconnects, 0);
        assert_eq!(metrics.replayed_messages, 0);
        assert_eq!(metrics.stream_errors, 0);
        assert_eq!(fixture.listener.stream_errors(), vec![]);
    });
}

/// RFC §6.4, collision case 5: a refused declaration must not cascade. The server applies a
/// declaration whole or not at all, so the client declares the schemas of a refused declaration
/// again one at a time. The one that is refused on its own takes the chunks that use it, and
/// nothing else.
#[rstest]
#[case::answered_with_rejected(false, "PERMISSION_DENIED: no access to this channel")]
#[case::failing_validation(true, "INVALID_ARGUMENT: injected validation failure")]
fn a_refused_schema_is_singled_out_and_takes_only_the_chunks_that_use_it(
    #[case] ends_the_stream: bool,
    #[case] status: &'static str,
) {
    bounded(move || {
        let mut fixture = Fixture::start(v2_opts().with_write_stream_opts(one_stream()));
        let names_the_bad_channel = |declaration: &DeclareSchemas| {
            declaration
                .schemas
                .iter()
                .any(|schema| schema.channel == "bad")
        };
        if ends_the_stream {
            fixture
                .server
                .fail_validation_of_declarations_when(names_the_bad_channel);
        } else {
            fixture.server.reject_declarations_when(
                Status::permission_denied("no access to this channel"),
                names_the_bad_channel,
            );
        }
        let good = [
            ChannelDescriptor::new("good-1"),
            ChannelDescriptor::with_tags("good-2", [("site", "a")]),
        ];
        let bad = ChannelDescriptor::new("bad");

        // One flush makes one chunk and one declaration of three schemas, refused as a whole.
        let first = vec![
            batch(&good[0], doubles(0..5)),
            batch(&good[1], doubles(0..5)),
            batch(&bad, doubles(0..5)),
        ];
        fixture.deliver(first, 15);
        // The good channels go on.
        let second = vec![
            batch(&good[0], doubles(5..10)),
            batch(&good[1], doubles(5..10)),
        ];
        fixture.deliver(second, 25);
        // The bad one is refused again, and the good ones still go on after that.
        fixture.deliver(vec![batch(&bad, doubles(5..10))], 30);
        fixture.deliver(vec![batch(&good[0], doubles(10..15))], 35);
        let metrics = fixture.settled(35);
        fixture.close();

        let refused = WriteStreamError::DeclarationRejected(status.to_string());
        assert_eq!(
            fixture.dropped(),
            vec![
                // The first chunk held all three channels, and a chunk goes whole or not at all.
                DroppedPoints {
                    error: refused.clone(),
                    channels: vec![(bad.clone(), 5), (good[0].clone(), 5), (good[1].clone(), 5)],
                },
                DroppedPoints {
                    error: refused,
                    channels: vec![(bad.clone(), 5)],
                },
            ]
        );
        let expected: Points = [
            (double_key(&good[0]), double_points(5..15)),
            (double_key(&good[1]), double_points(5..10)),
        ]
        .into();
        assert_eq!(fixture.server.written_points(), expected);
        assert_eq!(
            fixture.server.declare_before_use_violations(),
            Vec::<String>::new()
        );

        assert_eq!(metrics.points_acked, 15);
        assert_eq!(metrics.dropped_points, 20);
        assert_eq!(metrics.client_rejected_points, 0);
        let stream_errors = fixture.listener.stream_errors();
        if ends_the_stream {
            // The declaration of three, the bad schema on its own, and the bad schema again.
            let ended = WriteStreamError::StreamEnded(status.to_string());
            assert_eq!(stream_errors, vec![(0, ended); 3]);
        } else {
            assert_eq!(stream_errors, vec![]);
            assert_eq!(fixture.server.calls_opened(), 1);
            assert_eq!(metrics.reconnects, 0);
        }
    });
}

/// RFC §6.4, client rule 1: a value over a proto limit would end the whole stream, so it is
/// refused on the client, reported, and never sent. The points around it are.
#[test]
fn values_over_a_limit_are_refused_on_the_client_and_the_rest_deliver() {
    bounded(|| {
        let mut fixture = Fixture::start(v2_opts().with_write_stream_opts(one_stream()));
        let strings = ChannelDescriptor::new("strings");
        let structs = ChannelDescriptor::new("structs");
        let double_arrays = ChannelDescriptor::new("double_arrays");
        let string_arrays = ChannelDescriptor::new("string_arrays");
        let only_bad = ChannelDescriptor::new("only_bad");
        let nameless = ChannelDescriptor::new("");
        let overtagged = ChannelDescriptor::with_tags(
            "overtagged",
            (0..65).map(|tag| (format!("tag-{tag}"), "value".to_string())),
        );
        let long_tag = ChannelDescriptor::with_tags("long_tag", [("note", "v".repeat(4097))]);
        {
            let stream = fixture.stream();
            let mut writer = stream.string_writer(strings.clone());
            writer.push(at(0), "s".repeat(65_536));
            writer.push(at(1), "s".repeat(65_537));
            writer.push(at(2), "fine");
            let mut writer = stream.struct_writer(structs.clone());
            writer.push(at(0), format!(r#"{{"k":"{}"}}"#, "v".repeat(65_536)));
            writer.push(at(1), r#"{"k":"v"}"#);
            let mut writer = stream.double_array_writer(double_arrays.clone());
            writer.push(at(0), vec![1.0; 999]);
            writer.push(at(1), vec![1.0; 1000]);
            let mut writer = stream.string_array_writer(string_arrays.clone());
            writer.push(at(0), vec!["e".repeat(256)]);
            writer.push(at(1), vec!["e".repeat(257)]);
            writer.push(at(2), vec!["e"; 1000]);
            // A channel with nothing to send once its only point is refused.
            stream
                .string_writer(only_bad.clone())
                .push(at(0), "s".repeat(65_537));
            // Channels no schema can be declared for.
            stream.double_writer(nameless.clone()).push(at(0), 1.0);
            stream.double_writer(overtagged.clone()).push(at(0), 1.0);
            let mut writer = stream.double_writer(long_tag.clone());
            writer.push(at(0), 1.0);
            writer.push(at(1), 2.0);
        }
        let metrics = fixture.settled(15);
        fixture.close();

        let expected: Points = [
            (
                (strings.clone(), ChannelType::String),
                vec![
                    (nanos(0), PointValue::String("s".repeat(65_536))),
                    (nanos(2), PointValue::String("fine".to_string())),
                ],
            ),
            (
                (structs.clone(), ChannelType::Struct),
                vec![(nanos(1), PointValue::Struct(r#"{"k":"v"}"#.to_string()))],
            ),
            (
                (double_arrays.clone(), ChannelType::DoubleArray),
                vec![(nanos(0), PointValue::double_array(&[1.0; 999]))],
            ),
            (
                (string_arrays.clone(), ChannelType::StringArray),
                vec![(nanos(0), PointValue::StringArray(vec!["e".repeat(256)]))],
            ),
        ]
        .into();
        assert_eq!(fixture.server.written_points(), expected);

        // Every refused point is reported with its channel, for a limit, and nothing else is.
        let mut refused: Vec<(ChannelDescriptor, usize, String)> = Vec::new();
        for event in fixture.listener.dropped() {
            let WriteStreamError::LimitExceeded(limit) = &event.error else {
                panic!("dropped for something other than a limit: {event:?}");
            };
            for (channel, points) in event.channels {
                refused.push((channel, points, limit.clone()));
            }
        }
        refused.sort();
        let mut expected_refusals = [
            (strings, 1, "a string value is longer than 65536 bytes"),
            (only_bad, 1, "a string value is longer than 65536 bytes"),
            (structs, 1, "a struct value is longer than 65536 bytes"),
            (double_arrays, 1, "an array has more than 999 elements"),
            (
                string_arrays.clone(),
                1,
                "a string in an array is longer than 256 bytes",
            ),
            (string_arrays, 1, "an array has more than 999 elements"),
            (nameless, 1, "the channel name is empty"),
            (overtagged, 1, "the channel has more than 64 tags"),
            (long_tag, 2, "a tag value is longer than 4096 bytes"),
        ]
        .map(|(channel, points, limit)| (channel, points, limit.to_string()))
        .to_vec();
        expected_refusals.sort();
        assert_eq!(refused, expected_refusals);

        assert_eq!(metrics.client_rejected_points, 10);
        assert_eq!(metrics.points_acked, 5);
        assert_eq!(metrics.dropped_points, 0);
        // Nothing that was sent upset the server.
        assert_eq!(fixture.server.calls_opened(), 1);
        assert_eq!(metrics.stream_errors, 0);
    });
}

/// RFC §6.1, "Pool size and scope (pass 1)": a new schema key that would push its stream over
/// 1000 schemas is rejected at `push()` and reported to listeners. Channels never move.
#[test]
fn channels_beyond_the_schema_budget_are_refused_and_the_first_thousand_deliver() {
    bounded(|| {
        const EXCESS: usize = 100;
        let name = |index: usize| ChannelDescriptor::new(format!("channel-{index:04}"));

        let mut fixture = Fixture::start(v2_opts().with_write_stream_opts(one_stream()));

        // A thousand channels fill the only stream's schema budget exactly.
        let first: Vec<_> = (0..MAX_SCHEMAS_PER_STREAM)
            .map(|index| batch(&name(index), doubles(0..1)))
            .collect();
        fixture.deliver(first, MAX_SCHEMAS_PER_STREAM);
        assert_eq!(fixture.listener.dropped(), vec![]);

        // A hundred more have nowhere to go. The first thousand still do.
        let mut second: Vec<_> = (0..MAX_SCHEMAS_PER_STREAM + EXCESS)
            .map(|index| batch(&name(index), doubles(1..3)))
            .collect();
        // Not in the order the channels were made in, so the refusals are not a tail.
        second.reverse();
        let pushed = MAX_SCHEMAS_PER_STREAM + 2 * (MAX_SCHEMAS_PER_STREAM + EXCESS);
        fixture.deliver(second, pushed);
        let metrics = fixture.settled(pushed);
        fixture.close();

        // The excess, and only the excess, is reported, for the budget.
        let mut refused: BTreeMap<ChannelDescriptor, usize> = BTreeMap::new();
        for event in fixture.listener.dropped() {
            assert!(
                matches!(
                    event.error,
                    WriteStreamError::SchemaBudgetExhausted {
                        stream_index: 0,
                        schemas: MAX_SCHEMAS_PER_STREAM,
                        ..
                    }
                ),
                "{:?}",
                event.error
            );
            for (channel, points) in event.channels {
                *refused.entry(channel).or_default() += points;
            }
        }
        let excess: BTreeMap<ChannelDescriptor, usize> = (MAX_SCHEMAS_PER_STREAM
            ..MAX_SCHEMAS_PER_STREAM + EXCESS)
            .map(|index| (name(index), 2))
            .collect();
        assert_eq!(refused, excess);

        // The first thousand got all three of their points, in order.
        let expected: Points = (0..MAX_SCHEMAS_PER_STREAM)
            .map(|index| (double_key(&name(index)), double_points(0..3)))
            .collect();
        assert_eq!(fixture.server.written_points(), expected);

        assert_eq!(metrics.points_acked, 3 * MAX_SCHEMAS_PER_STREAM as u64);
        assert_eq!(metrics.client_rejected_points, 2 * EXCESS as u64);
        assert_eq!(metrics.dropped_points, 0);
        // The server never saw a declaration it had to refuse.
        let calls = fixture.server.calls();
        assert_eq!(calls.len(), 1);
        assert!(calls[0]
            .messages
            .iter()
            .all(|message| message.outcome == Outcome::Accepted));
        let declared: usize = calls[0]
            .declarations()
            .iter()
            .map(|declaration| match &declaration.request {
                ReceivedRequest::DeclareSchemas(ids) => ids.len(),
                other => panic!("not a declaration: {other:?}"),
            })
            .sum();
        assert_eq!(declared, MAX_SCHEMAS_PER_STREAM);
        assert_eq!(fixture.listener.stream_errors(), vec![]);
    });
}

/// RFC §6.1, "Pool size and scope (pass 1)": the other half of the budget, 8 MiB of schemas per
/// stream. The client has to count the bytes the way the server does, or the server refuses a
/// declaration the client let through.
#[test]
fn channels_beyond_the_schema_byte_budget_are_refused_and_the_rest_deliver() {
    bounded(|| {
        const CHANNELS: usize = 40;
        // Sixty tags of 4,000 bytes make about 240 kB of schema, so about 34 channels fit.
        let channel = |index: usize| {
            ChannelDescriptor::with_tags(
                format!("channel-{index:02}"),
                (0..60).map(|tag| (format!("tag-{tag:02}"), "v".repeat(4_000))),
            )
        };

        let mut fixture = Fixture::start(v2_opts().with_write_stream_opts(one_stream()));
        // One channel at a time, so that they come to the budget in this order.
        for index in 0..CHANNELS {
            fixture.deliver(vec![batch(&channel(index), doubles(0..2))], 2 * (index + 1));
        }
        // The channels that got in still do.
        fixture.deliver(
            (0..CHANNELS)
                .map(|index| batch(&channel(index), doubles(2..3)))
                .collect(),
            3 * CHANNELS,
        );
        let metrics = fixture.settled(3 * CHANNELS);
        fixture.close();

        // Every schema here is the same size, so the budget holds a whole number of them.
        let columns = fixture.server.written_columns();
        let schema_bytes = columns[0].schema.encoded_len();
        assert!(columns
            .iter()
            .all(|column| column.schema.encoded_len() == schema_bytes));
        let fit = MAX_SCHEMA_BYTES_PER_STREAM / schema_bytes;
        assert!((1..CHANNELS).contains(&fit), "{fit} schemas fit");

        let expected: Points = (0..fit)
            .map(|index| (double_key(&channel(index)), double_points(0..3)))
            .collect();
        assert_eq!(fixture.server.written_points(), expected);

        let mut refused: BTreeMap<ChannelDescriptor, usize> = BTreeMap::new();
        for event in fixture.listener.dropped() {
            assert_eq!(
                event.error,
                WriteStreamError::SchemaBudgetExhausted {
                    stream_index: 0,
                    schemas: fit,
                    schema_bytes: fit * schema_bytes,
                }
            );
            for (channel, points) in event.channels {
                *refused.entry(channel).or_default() += points;
            }
        }
        let excess: BTreeMap<ChannelDescriptor, usize> =
            (fit..CHANNELS).map(|index| (channel(index), 3)).collect();
        assert_eq!(refused, excess);

        assert_eq!(metrics.points_acked, 3 * fit as u64);
        assert_eq!(metrics.client_rejected_points, 3 * (CHANNELS - fit) as u64);
        assert_eq!(metrics.dropped_points, 0);
        // The server never saw a declaration it had to refuse.
        let calls = fixture.server.calls();
        assert_eq!(calls.len(), 1);
        assert!(calls[0]
            .messages
            .iter()
            .all(|message| message.outcome == Outcome::Accepted));
        assert_eq!(fixture.listener.stream_errors(), vec![]);
    });
}

/// A stream can be built for any resource identifier, and channel-writer takes points only for
/// a dataset: `Schema.dataset_rid` has to match `ri.catalog.<instance>.dataset.<id>`, or the
/// declaration ends its stream. So such a stream sends nothing, says so for every point, and can
/// still be dropped.
#[test]
fn a_stream_for_something_that_is_not_a_dataset_reports_every_point_and_sends_nothing() {
    bounded(|| {
        const POINTS: usize = 10;

        let mut fixture = Fixture::start_for(
            "ri.catalog.main.video.write-stream-test",
            v2_opts().with_write_stream_opts(write_stream_opts()),
        );
        let channels = tagged_three_ways("temperature");
        {
            let stream = fixture.stream();
            let mut writers = channels.clone().map(|c| stream.double_writer(c));
            for index in 0..POINTS {
                for writer in &mut writers {
                    writer.push(at(index), index as f64);
                }
            }
        }
        let metrics = fixture.settled(3 * POINTS);
        fixture.close();

        assert_eq!(fixture.server.calls_opened(), 0);
        for event in fixture.listener.dropped() {
            assert_eq!(
                event.error,
                WriteStreamError::LimitExceeded(
                    "the dataset rid is not of the form ri.catalog.<instance>.dataset.<id>"
                        .to_string()
                )
            );
        }
        let refused: HashMap<ChannelDescriptor, usize> =
            channels.iter().map(|c| (c.clone(), POINTS)).collect();
        assert_eq!(fixture.dropped_per_channel(), refused);
        assert_eq!(metrics.client_rejected_points, 3 * POINTS as u64);
        assert_eq!(metrics.points_sent, 0);
        assert_eq!(fixture.listener.stream_errors(), vec![]);
    });
}

// ---------------------------------------------------------------------------------------------
// Backpressure and shutdown.
// ---------------------------------------------------------------------------------------------

/// RFC §6.1, "Flow control" (pass 1): `push()` blocks when the byte budget is full. Nothing is
/// dropped, and an answer from the server lets the producer on.
#[test]
fn a_full_byte_budget_blocks_the_producer_until_the_server_answers() {
    bounded(|| {
        const POINTS: usize = 2_000;
        const BUFFER: usize = 16;

        let (mut fixture, hold) = Fixture::held(
            v2_opts()
                .with_max_points_per_record(BUFFER)
                .with_write_stream_opts(
                    one_stream()
                        // Smaller than any chunk: one is let in only when nothing else is
                        // unanswered.
                        .with_max_in_flight_bytes(1)
                        // Being held back must not look like a dead stream.
                        .with_liveness_timeout(Duration::from_secs(600)),
                ),
        );
        let channel = ChannelDescriptor::new("pressure");
        let pushed = AtomicUsize::new(0);

        // What the producer had got to, and what had come of it, while nothing was answered.
        let (got_through, admitted, while_full, on_server) = thread::scope(|scope| {
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let (stream, pushed) = (fixture.stream(), &pushed);
            let mut writer = stream.double_writer(channel.clone());
            scope.spawn(move || {
                for index in 0..POINTS {
                    writer.push(at(index), index as f64);
                    pushed.fetch_add(1, Ordering::Release);
                }
                drop(writer);
                let _ = done_tx.send(());
            });

            let got_through = done_rx.recv_timeout(WATCH).is_ok();
            let admitted = pushed.load(Ordering::Acquire);
            let while_full = fixture.metrics();
            let on_server = fixture.server.points_written();

            // The scope ends when the producer does, so let it go on before anything is checked.
            hold.lift();
            if !got_through {
                done_rx
                    .recv_timeout(PATIENCE)
                    .expect("the producer stayed blocked after the server answered");
            }
            (got_through, admitted, while_full, on_server)
        });

        // With nothing answered, the producer got as far as the buffers reach and stopped.
        assert!(
            !got_through,
            "the producer pushed every point past a full byte budget"
        );
        // What can be held: the writer's own batch, two write buffers, a batch in each batch
        // thread's hands, and the chunk that was let in. Two more for good measure.
        assert!(
            admitted <= 8 * BUFFER,
            "{admitted} points were taken with the byte budget full"
        );
        assert_eq!(while_full.points_acked, 0);
        assert_eq!(
            while_full.dropped_points + while_full.client_rejected_points,
            0
        );
        assert_eq!(on_server, 0);

        let metrics = fixture.settled(POINTS);
        fixture.close();

        // Every point arrived once. (Their order is the subject of
        // `a_later_chunk_never_overtakes_an_earlier_one_of_its_channel`.)
        let mut written = fixture.server.written_points()[&double_key(&channel)].clone();
        written.sort_by_key(|(timestamp, _)| *timestamp);
        assert_eq!(written, double_points(0..POINTS));
        assert_eq!(metrics.points_acked, POINTS as u64);
        assert_eq!(metrics.dropped_points, 0);
        assert_eq!(metrics.client_rejected_points, 0);
        assert_eq!(fixture.listener.dropped(), vec![]);
        assert_eq!(fixture.listener.stream_errors(), vec![]);
    });
}

/// RFC §6.1, "flush()/close() (pass 1)": wait until every message is acknowledged, with no
/// deadline.
#[test]
fn drop_waits_for_a_stalled_server_and_returns_once_it_answers() {
    bounded(|| {
        const POINTS: usize = 300;

        let (mut fixture, hold) = Fixture::held(v2_opts().with_write_stream_opts(
            write_stream_opts().with_liveness_timeout(Duration::from_secs(600)),
        ));
        let channels = tagged_three_ways("temperature");
        {
            let stream = fixture.stream();
            let mut writers = channels.clone().map(|c| stream.double_writer(c));
            for index in 0..POINTS {
                for writer in &mut writers {
                    writer.push(at(index), index as f64);
                }
            }
        }

        let closed = fixture.start_closing();
        assert!(
            closed.recv_timeout(WATCH).is_err(),
            "the stream was dropped with points unanswered"
        );
        assert_eq!(fixture.server.points_written(), 0);
        assert_eq!(fixture.listener.dropped(), vec![]);

        hold.lift();
        closed
            .recv_timeout(PATIENCE)
            .expect("dropping the stream did not return once the server answered");

        // The drop returned, so every point was resolved. By an answer, every one of them: the
        // server has each once, the client took every answer, and nothing was reported.
        let expected: Points = channels
            .iter()
            .map(|channel| (double_key(channel), double_points(0..POINTS)))
            .collect();
        assert_eq!(fixture.server.written_points(), expected);
        for call in fixture.server.calls() {
            for message in &call.messages {
                assert_eq!(message.outcome, Outcome::Accepted);
                assert!(message.client_sent_when_answered.is_some(), "{message:?}");
            }
        }
        assert_eq!(fixture.listener.dropped(), vec![]);
        assert_eq!(fixture.listener.stream_errors(), vec![]);
    });
}

/// RFC §6.4, collision case 8: "flush() or close() during a reconnect. 'Everything
/// acknowledged' has to include messages waiting to be replayed, not just those in flight."
#[test]
fn drop_during_a_reconnect_waits_for_the_replay() {
    bounded(|| {
        const BATCHES: usize = 5;
        const POINTS: usize = 10;
        const BACKOFF: Duration = Duration::from_millis(50);

        let (mut fixture, hold) = Fixture::held(
            v2_opts().with_write_stream_opts(
                WriteStreamOpts::default()
                    .with_streams(1)
                    .with_reconnect_backoff(BACKOFF, BACKOFF),
            ),
        );
        // The first call takes the declaration and one chunk and then fails, and the next two
        // calls don't open at all.
        fixture.server.end_calls_after(
            1,
            2,
            End::Status(Status::internal("the server made a mistake")),
        );
        let channel = ChannelDescriptor::new("pressure");
        for index in 0..BATCHES {
            let points = doubles(index * POINTS..(index + 1) * POINTS);
            fixture.queue(vec![batch(&channel, points)]);
        }
        wait_for("the first call to open", || {
            (fixture.server.calls_opened() == 1)
                .then_some(())
                .ok_or("no call yet".to_string())
        });
        fixture
            .server
            .fail_opens(2, Status::unavailable("connection refused"));

        // The drop starts with nothing answered, and the server only then starts to fail.
        let closed = fixture.start_closing();
        hold.lift();
        closed
            .recv_timeout(PATIENCE)
            .expect("dropping the stream did not return");

        // It returned, so everything is on the server: what the failed call had answered, and
        // what was waiting through two failed attempts and their backoff to be sent again.
        let expected: Points = [(double_key(&channel), double_points(0..BATCHES * POINTS))].into();
        assert_eq!(fixture.server.written_points(), expected);
        let calls = fixture.server.calls();
        assert_eq!(calls.len(), 4, "{calls:?}");
        assert_eq!(calls[0].end, Some(CallEnd::Status(Code::Internal)));
        assert_eq!(calls[0].chunks().len(), 1);
        assert_eq!(calls[1].end, Some(CallEnd::FailedToOpen(Code::Unavailable)));
        assert_eq!(calls[2].end, Some(CallEnd::FailedToOpen(Code::Unavailable)));
        assert_eq!(calls[3].chunks().len(), BATCHES - 1);
        let waited = fixture.link.opened_at()[3].duration_since(fixture.link.opened_at()[1]);
        assert!(waited >= 2 * BACKOFF, "retried after {waited:?}");

        assert_eq!(fixture.listener.dropped(), vec![]);
        let refused = WriteStreamError::StreamEnded("UNAVAILABLE: connection refused".to_string());
        assert_eq!(
            fixture.listener.stream_errors(),
            vec![
                (
                    0,
                    WriteStreamError::StreamEnded(
                        "INTERNAL: the server made a mistake".to_string()
                    )
                ),
                (0, refused.clone()),
                (0, refused),
            ]
        );
    });
}

/// RFC §6.1, "Stream end and reconnect": "Other streams keep sending meanwhile." And "Flow
/// control": what holds `push()` back is the byte budget, which is nowhere near full here.
///
/// The pool does this on purpose (`SESSION_QUEUE_CHUNKS`): a batch thread waits for room in the
/// queue of the stream its next chunk belongs to, whatever else it has to hand out. Whether pass
/// 1 may do that is a question for the RFC's authors, and this test is what the question is
/// about.
#[test]
#[ignore = "question: a stream that stops answering holds up every other stream once nine of \
            its chunks wait, with the byte budget all but empty"]
fn a_stalled_stream_does_not_hold_up_channels_on_another_stream() {
    bounded(|| {
        const CANDIDATES: usize = 8;
        const BACKLOG: usize = 2_000;
        const POINTS: usize = 10;

        let (mut fixture, hold) = Fixture::freezable(
            v2_opts().with_write_stream_opts(
                write_stream_opts()
                    .with_streams(2)
                    // A dozen points per chunk, so the backlog is far more chunks than a
                    // stream's window and queue hold. It is still only some 50 kB.
                    .with_target_chunk_bytes(256)
                    // The quiet stream is not given up meanwhile.
                    .with_liveness_timeout(Duration::from_secs(600)),
            ),
        );

        // Find two channels that are pinned to different streams, by where their points go.
        let candidates: Vec<ChannelDescriptor> = (0..CANDIDATES)
            .map(|index| ChannelDescriptor::new(format!("channel-{index}")))
            .collect();
        fixture.deliver(
            candidates
                .iter()
                .map(|channel| batch(channel, doubles(0..1)))
                .collect(),
            CANDIDATES,
        );
        let call_of: HashMap<ChannelDescriptor, usize> = fixture
            .server
            .written_columns()
            .iter()
            .map(|column| (column.channel(), column.call))
            .collect();
        let stalled = &candidates[0];
        let healthy = candidates
            .iter()
            .find(|channel| call_of[*channel] != call_of[stalled])
            .expect("eight channels are not all pinned to one of two streams");

        // One stream's server goes quiet, with a backlog queued for it.
        hold.freeze(call_of[stalled]);
        fixture.stream().enqueue(stalled, doubles(1..1 + BACKLOG));
        wait_for("the backlog to be built into chunks", || {
            let in_flight = fixture.metrics().in_flight_bytes;
            (in_flight > 0)
                .then_some(())
                .ok_or("nothing in flight yet".to_string())
        });

        // Points for the other stream, whose server answers at once, are pushed meanwhile.
        fixture.stream().enqueue(healthy, doubles(1..1 + POINTS));
        let delivered = happens_within(Duration::from_secs(5), || {
            fixture.server.timestamps(healthy).len() == 1 + POINTS
        });
        let in_use = fixture.metrics().in_flight_bytes;

        // Whatever came of that, the quiet stream goes on, so that the stream can be closed.
        hold.thaw(call_of[stalled]);
        let pushed = CANDIDATES + BACKLOG + POINTS;
        let metrics = fixture.settled(pushed);
        fixture.close();

        assert!(
            delivered,
            "points for a healthy stream waited behind a stalled one, with {in_use} bytes of a \
             64 MiB budget in use"
        );
        assert_eq!(metrics.points_acked, pushed as u64);
        assert_eq!(fixture.server.duplicate_points(), 0);
        assert_eq!(fixture.listener.dropped(), vec![]);
        assert_eq!(fixture.listener.stream_errors(), vec![]);
    });
}

/// RFC §6.1, "Assigning channels to streams": a schema key is pinned to one stream, so "data for
/// a channel then arrives in order". §8 Q2 allows one exception, a replay. There is none here.
#[test]
#[ignore = "bug: the byte budget lets a later chunk of a channel overtake an earlier one held \
            by the other batch thread"]
fn a_later_chunk_never_overtakes_an_earlier_one_of_its_channel() {
    bounded(|| {
        // 3 kB values, and a budget that holds one of them and little else.
        const LARGE: usize = 3_000;
        const BUDGET: usize = 4_096;
        let string = |index: usize, len: usize| StringPoint {
            timestamp: Some(timestamp(index)),
            value: "x".repeat(len),
        };

        let (mut fixture, hold) = Fixture::held(
            v2_opts()
                // Two points fill a write buffer, so a third goes to the other buffer.
                .with_max_points_per_record(2)
                .with_write_stream_opts(
                    one_stream()
                        .with_max_in_flight_bytes(BUDGET)
                        .with_liveness_timeout(Duration::from_secs(600)),
                ),
        );
        let filler = ChannelDescriptor::new("filler");
        let channel = ChannelDescriptor::new("events");

        // 1. A chunk of another channel takes most of the budget and is not answered yet.
        fixture.queue(vec![batch(&filler, vec![string(0, LARGE)])]);

        // 2. The channel's first point is too large for what is left of the budget, so the
        //    batch thread that took it waits for room. The point without a timestamp is refused
        //    just before that wait, which is how the test knows the thread has got there.
        let first = vec![
            string(1, LARGE),
            StringPoint {
                timestamp: None,
                value: String::new(),
            },
        ];
        fixture.stream().enqueue(&channel, first);
        wait_for("the first batch thread to reach the byte budget", || {
            (fixture.listener.dropped().len() == 1)
                .then_some(())
                .ok_or("the point without a timestamp is not refused yet".to_string())
        });

        // 3. Two more points fill the buffer that thread would empty next.
        fixture
            .stream()
            .enqueue(&channel, vec![string(2, LARGE), string(3, 8)]);

        // 4. So the channel's latest point lands in the other buffer. Its chunk is small, fits
        //    the budget, and is queued for the stream at once: ahead of points 1 to 3.
        let before = fixture.metrics().in_flight_bytes;
        fixture.stream().enqueue(&channel, vec![string(4, 8)]);
        wait_for("the second batch thread to queue its chunk", || {
            let now = fixture.metrics().in_flight_bytes;
            (now > before)
                .then_some(())
                .ok_or(format!("{now} bytes in flight, as before"))
        });

        // 5. The server answers, the budget frees up, and the held points follow.
        hold.lift();
        let metrics = fixture.settled(6);
        fixture.close();

        assert_eq!(metrics.points_acked, 5);
        assert_eq!(metrics.client_rejected_points, 1);
        assert_eq!(metrics.reconnects, 0, "nothing was replayed");
        let arrived: Vec<i64> = fixture.server.timestamps(&channel);
        assert_eq!(
            arrived,
            [nanos(1), nanos(2), nanos(3), nanos(4)],
            "the channel's points arrived out of order"
        );
        assert_eq!(fixture.server.channels_out_of_order(), vec![]);
    });
}

// ---------------------------------------------------------------------------------------------
// Random faults.
// ---------------------------------------------------------------------------------------------

/// Which faults a chaos run draws from, and so what may be asserted of every point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Faults {
    /// Calls fail to open, end after an answer, lose an answer or go silent. Nothing is refused,
    /// so every point must arrive, some more than once.
    StreamsDie,
    /// Calls fail to open and end after an answer, and chunks and declarations are rejected or
    /// end the call. No answer is lost, so every point is either on the server, once, or
    /// reported dropped, and never both.
    ChunksAreRefused,
    /// Everything at once. A chunk can then be written, lose its answer, and be rejected when it
    /// is replayed, so a point may be both on the server and reported dropped. It is never
    /// neither.
    Everything,
}

impl Faults {
    fn chaos(self, seed: u64) -> Chaos {
        let dying = Chaos {
            seed,
            fail_open: 0.2,
            end_after_response: 0.05,
            max_response_delay: Duration::from_micros(500),
            ..Chaos::default()
        };
        match self {
            Faults::StreamsDie => Chaos {
                lose_ack: 0.04,
                stall: 0.005,
                ..dying
            },
            Faults::ChunksAreRefused => Chaos {
                reject_chunk: 0.04,
                reject_declaration: 0.05,
                poison: 0.03,
                ..dying
            },
            Faults::Everything => Chaos {
                lose_ack: 0.03,
                stall: 0.005,
                reject_chunk: 0.03,
                reject_declaration: 0.05,
                poison: 0.02,
                ..dying
            },
        }
    }

    fn loses_answers(self) -> bool {
        self != Faults::ChunksAreRefused
    }

    fn refuses_chunks(self) -> bool {
        self != Faults::StreamsDie
    }
}

/// What a chaos run met, summed over the seeds, to show that the seeds exercised the faults.
#[derive(Debug, Default)]
struct Met {
    reconnects: u64,
    replayed_messages: u64,
    stream_errors: u64,
    dropped_points: u64,
    duplicate_points: usize,
}

/// Several producers on several channels each, against a server that fails at random.
///
/// The seed fixes what the server draws, and not how the threads interleave, so two runs of one
/// seed need not meet the same faults. What is asserted holds however they interleave.
fn chaos_run(faults: Faults, seed: u64, met: &mut Met) {
    const PRODUCERS: usize = 4;
    const CHANNELS: usize = 3;
    const POINTS: usize = 150;
    let pushed = PRODUCERS * CHANNELS * POINTS;

    let mut fixture = Fixture::start(
        v2_opts()
            // Small buffers, so both batch threads work and producers wait for them.
            .with_max_points_per_record(64)
            .with_write_stream_opts(
                WriteStreamOpts::default()
                    .with_streams(3)
                    .with_max_in_flight_messages(1 + (seed % 4) as usize)
                    // A dozen points per chunk, so a run is a few hundred messages.
                    .with_target_chunk_bytes(256)
                    // A few chunks' worth, so the producers keep running into the budget.
                    .with_max_in_flight_bytes(2048)
                    .with_reconnect_backoff(Duration::from_millis(1), Duration::from_millis(4))
                    .with_liveness_timeout(if faults.loses_answers() {
                        // What gets a silent call replaced.
                        Duration::from_millis(50)
                    } else {
                        // No call goes silent, and a call given up early could be answered
                        // after all, which would put its chunk on the server twice.
                        Duration::from_secs(600)
                    }),
            ),
    );
    fixture.server.set_chaos(faults.chaos(seed));
    let channel = |producer: usize, channel: usize| {
        ChannelDescriptor::with_tags(
            format!("channel-{channel}"),
            [("producer", producer.to_string())],
        )
    };

    thread::scope(|scope| {
        for producer in 0..PRODUCERS {
            let stream = fixture.stream();
            scope.spawn(move || {
                let mut writers: Vec<_> = (0..CHANNELS)
                    .map(|index| stream.double_writer(channel(producer, index)))
                    .collect();
                for index in 0..POINTS {
                    for writer in &mut writers {
                        writer.push(at(index), index as f64);
                    }
                }
            });
        }
    });

    // The totals agree: every point is resolved once, and nothing is left in flight.
    fixture.settled(pushed);
    // And the counters agree with what the listener heard. A call can still end after the last
    // point is resolved, and an error is counted and reported in two steps, so this looks until
    // the two agree and fails if they never do.
    let metrics = wait_for("the counters and the listener to agree", || {
        let metrics = fixture.metrics();
        let errors = fixture.listener.stream_errors().len() as u64;
        let drops = fixture.listener.dropped().len() as u64;
        if metrics.stream_errors == errors && metrics.rejected_messages == drops {
            Ok(metrics)
        } else {
            Err(format!(
                "{faults:?}, seed {seed}: the listener heard {errors} stream errors and \
                 {drops} drops, {metrics:?}"
            ))
        }
    });
    fixture.close();
    let context = format!("{faults:?}, seed {seed}: {metrics:?}");

    let all: HashSet<i64> = (0..POINTS).map(nanos).collect();
    let written = fixture.server.written();
    let dropped = fixture.dropped_per_channel();
    let mut dropped_total = 0;
    for producer in 0..PRODUCERS {
        for index in 0..CHANNELS {
            let channel = channel(producer, index);
            let arrived = written.get(&channel).cloned().unwrap_or_default();
            let distinct: HashSet<i64> = arrived.iter().copied().collect();
            assert!(distinct.is_subset(&all), "{context}: {channel:?}");
            let dropped = dropped.get(&channel).copied().unwrap_or(0);
            dropped_total += dropped;
            match faults {
                Faults::StreamsDie => {
                    assert_eq!(distinct, all, "{context}: {channel:?} lost points");
                    assert_eq!(dropped, 0, "{context}: {channel:?}");
                }
                Faults::ChunksAreRefused => {
                    assert_eq!(
                        arrived.len(),
                        distinct.len(),
                        "{context}: {channel:?} twice"
                    );
                    assert_eq!(
                        distinct.len() + dropped,
                        POINTS,
                        "{context}: {channel:?} has points that are neither on the server nor \
                         reported, or both"
                    );
                }
                Faults::Everything => {
                    assert!(
                        distinct.len() + dropped >= POINTS,
                        "{context}: {channel:?} has points that are neither on the server nor \
                         reported"
                    );
                    assert!(dropped <= POINTS, "{context}: {channel:?}");
                }
            }
        }
    }
    assert!(written.len() <= PRODUCERS * CHANNELS, "{context}");

    assert_eq!(metrics.dropped_points, dropped_total as u64, "{context}");
    assert_eq!(metrics.client_rejected_points, 0, "{context}");
    assert_eq!(
        metrics.points_acked + metrics.dropped_points,
        pushed as u64,
        "{context}"
    );
    assert_eq!(metrics.in_flight_messages, 0, "{context}");
    assert_eq!(metrics.in_flight_bytes, 0, "{context}");
    if !faults.loses_answers() {
        assert_eq!(
            metrics.points_acked,
            fixture.server.points_written() as u64,
            "{context}"
        );
    }
    if !faults.refuses_chunks() {
        assert_eq!(metrics.points_acked, pushed as u64, "{context}");
        assert_eq!(metrics.rejected_messages, 0, "{context}");
    }
    for event in fixture.listener.dropped() {
        assert!(
            matches!(
                event.error,
                WriteStreamError::Rejected(_)
                    | WriteStreamError::DeclarationRejected(_)
                    | WriteStreamError::PoisonMessage(_)
            ),
            "{context}: dropped for no reason the server gave: {event:?}"
        );
    }
    assert_sequence_numbers_count_up(&fixture.server);

    met.reconnects += metrics.reconnects;
    met.replayed_messages += metrics.replayed_messages;
    met.stream_errors += metrics.stream_errors;
    met.dropped_points += metrics.dropped_points;
    met.duplicate_points += fixture.server.duplicate_points();
}

#[rstest]
#[case::streams_die(Faults::StreamsDie)]
#[case::chunks_are_refused(Faults::ChunksAreRefused)]
#[case::everything(Faults::Everything)]
fn every_point_is_accounted_for_under_random_faults(#[case] faults: Faults) {
    bounded(move || {
        let mut met = Met::default();
        for seed in 1..=20 {
            chaos_run(faults, seed, &mut met);
        }
        // The seeds did meet the faults they were meant to.
        assert!(met.reconnects > 0, "{met:?}");
        assert!(met.replayed_messages > 0, "{met:?}");
        assert!(met.stream_errors > 0, "{met:?}");
        assert_eq!(met.dropped_points > 0, faults.refuses_chunks(), "{met:?}");
        if faults.loses_answers() {
            assert!(met.duplicate_points > 0, "{met:?}");
        } else {
            assert_eq!(met.duplicate_points, 0, "{met:?}");
        }
    });
}

//! The v2 transport on a real wire.
//!
//! The stream is built the way a user builds one, with [`NominalDatasetStream::builder`], and
//! speaks gRPC over HTTP/2 on loopback to a [`TestServer`]. So these tests cover what the
//! in-memory server of [`end_to_end_tests`](super::end_to_end_tests) can't: the builder, the
//! tonic channel, the request metadata, compression, and a connection that goes away.
//!
//! The server here is a script and not a model of channel-writer. It answers what a test tells
//! it to, and [`accepted_points`] checks what it was sent.

use std::collections::HashMap;
use std::collections::HashSet;
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use conjure_object::BearerToken;
use conjure_object::ResourceIdentifier;
use nominal_api::tonic::nominal::channel_writer::v2::write_stream_request::Request;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;
use nominal_api::tonic::nominal::channel_writer::v2::Schema;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamRequest;
use parking_lot::Mutex;
use rstest::rstest;
use tonic::metadata::MetadataMap;
use tonic::Code;
use tonic::Status;

use crate::client::ProductAgent;
use crate::stream::NominalDatasetStream;
use crate::stream::NominalStreamOpts;
use crate::types::ChannelDescriptor;
use crate::write_stream::end_to_end_tests::batch;
use crate::write_stream::end_to_end_tests::bounded;
use crate::write_stream::end_to_end_tests::double_key;
use crate::write_stream::end_to_end_tests::double_points;
use crate::write_stream::end_to_end_tests::doubles;
use crate::write_stream::end_to_end_tests::drop_within;
use crate::write_stream::end_to_end_tests::happens_within;
use crate::write_stream::end_to_end_tests::nanos;
use crate::write_stream::end_to_end_tests::push_every_type;
use crate::write_stream::end_to_end_tests::runtime;
use crate::write_stream::end_to_end_tests::settled;
use crate::write_stream::end_to_end_tests::wait_for;
use crate::write_stream::end_to_end_tests::Points;
use crate::write_stream::end_to_end_tests::PATIENCE;
use crate::write_stream::end_to_end_tests::WATCH;
use crate::write_stream::testing::chunk_timestamps;
use crate::write_stream::testing::column_points;
use crate::write_stream::testing::validation_error;
use crate::write_stream::testing::DroppedPoints;
use crate::write_stream::testing::PointValue;
use crate::write_stream::testing::RecordingListener;
use crate::write_stream::testing::WrittenColumn;
use crate::write_stream::testing::TEST_DATASET_RID;
use crate::write_stream::transport::test_server::Call;
use crate::write_stream::transport::test_server::ClosedPort;
use crate::write_stream::transport::test_server::TestServer;
use crate::write_stream::Transport;
use crate::write_stream::WriteStreamCompression;
use crate::write_stream::WriteStreamError;
use crate::write_stream::WriteStreamMetricsSnapshot;
use crate::write_stream::WriteStreamOpts;

/// A token no server knows. It only has to arrive as it was given.
const TOKEN: &str = "test-token";

const WRITE_STREAM_PATH: &str =
    "/nominal.channel_writer.v2.NominalChannelWriterService/WriteStream";

// ---------------------------------------------------------------------------------------------
// The server's script, and what it saw.
// ---------------------------------------------------------------------------------------------

/// What the server does with a call as it opens, or with a message it has read.
enum Reply {
    /// Lets the call in, or answers the message with `Accepted`.
    Accept,
    /// Answers the message with `Accepted` after taking this long over it.
    AcceptAfter(Duration),
    /// Answers the message with `Rejected`. The call stays open.
    Reject(Code, &'static str),
    /// Ends the call with a status and no answer.
    End(Status),
    /// Never answers the message, and keeps the call open until the client gives it up.
    Silence,
}

/// One call as the server saw it.
#[derive(Debug, Clone)]
struct SeenCall {
    arrived_at: Instant,
    /// When the server ended the call with a status, if it did.
    ended_at: Option<Instant>,
    /// Whether the client reset the call while the server kept a message unanswered.
    given_up_by_client: bool,
    path: String,
    metadata: MetadataMap,
    /// Every request the server read, in order, and whether it answered `Accepted`.
    requests: Vec<(WriteStreamRequest, bool)>,
}

impl SeenCall {
    fn header(&self, name: &str) -> Option<&str> {
        self.metadata
            .get(name)
            .map(|value| value.to_str().expect("a header in ASCII"))
    }
}

/// Every call a server has seen, in the order they arrived.
#[derive(Default)]
struct Seen {
    calls: Mutex<Vec<SeenCall>>,
}

impl Seen {
    fn calls(&self) -> Vec<SeenCall> {
        self.calls.lock().clone()
    }
}

/// Has `server` answer every call from now on as `reply` says, and note what it sees.
///
/// `reply` is asked once with the call's index and `None` as the call opens, and then once per
/// message the server reads.
fn serve<R>(server: &mut TestServer, reply: R) -> Arc<Seen>
where
    R: Fn(usize, Option<&WriteStreamRequest>) -> Reply + Send + Sync + 'static,
{
    let seen = Arc::new(Seen::default());
    let reply = Arc::new(reply);
    let log = Arc::clone(&seen);
    server.handle_calls(move |call| answer(call, Arc::clone(&log), Arc::clone(&reply)));
    seen
}

/// Has `server` accept everything.
fn accept_everything(server: &mut TestServer) -> Arc<Seen> {
    serve(server, |_, _| Reply::Accept)
}

async fn answer<R>(mut call: Call, seen: Arc<Seen>, reply: Arc<R>)
where
    R: Fn(usize, Option<&WriteStreamRequest>) -> Reply + Send + Sync + 'static,
{
    let index = {
        let mut calls = seen.calls.lock();
        calls.push(SeenCall {
            arrived_at: Instant::now(),
            ended_at: None,
            given_up_by_client: false,
            path: call.uri.path().to_string(),
            metadata: call.metadata.clone(),
            requests: Vec::new(),
        });
        calls.len() - 1
    };
    if let Reply::End(status) = reply(index, None) {
        seen.calls.lock()[index].ended_at = Some(Instant::now());
        call.fail(status).await;
        return;
    }
    // One message at a time, like channel-writer: the next is read once this one is answered.
    while let Ok(Some(request)) = call.next_request().await {
        let sequence_number = request.sequence_number;
        let verdict = reply(index, Some(&request));
        // Noted before the answer goes out, so a client that has the answer finds the note.
        let accepted = matches!(verdict, Reply::Accept | Reply::AcceptAfter(_));
        seen.calls.lock()[index].requests.push((request, accepted));
        let client_is_there = match verdict {
            Reply::Accept => call.accept([sequence_number]).await,
            Reply::AcceptAfter(delay) => {
                // Nothing is read meanwhile, so what the client sends backs up on the wire.
                tokio::time::sleep(delay).await;
                call.accept([sequence_number]).await
            }
            Reply::Silence => {
                call.client_gone().await;
                seen.calls.lock()[index].given_up_by_client = true;
                return;
            }
            Reply::Reject(code, message) => call.reject(sequence_number, code, message).await,
            Reply::End(status) => {
                seen.calls.lock()[index].ended_at = Some(Instant::now());
                call.fail(status).await;
                return;
            }
        };
        if !client_is_there {
            return;
        }
    }
}

/// Whether `request` is a chunk that holds the point with this index of some channel.
fn holds_point(request: &WriteStreamRequest, index: usize) -> bool {
    match &request.request {
        Some(Request::Chunk(chunk)) => chunk_timestamps(chunk).contains(&nanos(index)),
        _ => false,
    }
}

fn is_declaration(request: &WriteStreamRequest) -> bool {
    matches!(request.request, Some(Request::DeclareSchemas(_)))
}

/// The points of the chunks the server accepted, per channel and type, in the order they
/// arrived.
///
/// On the way it checks what channel-writer would: that each call numbers its messages from 1,
/// that every message passes the proto's validation rules, that a chunk only uses schemas an
/// earlier message of its call declared and the server accepted, that no schema id is declared
/// twice on a call, that a column's values are of its schema's type, and that every schema
/// names the dataset the stream was built for.
fn accepted_points(calls: &[SeenCall]) -> Points {
    let mut points = Points::new();
    for (index, call) in calls.iter().enumerate() {
        let mut declared: HashMap<u32, Schema> = HashMap::new();
        for (position, (request, accepted)) in call.requests.iter().enumerate() {
            assert_eq!(
                request.sequence_number,
                position as u64 + 1,
                "call {index}: sequence numbers count up from 1"
            );
            assert_eq!(validation_error(request), None, "call {index}");
            match request.request.as_ref().expect("a validated request") {
                Request::DeclareSchemas(declaration) => {
                    for schema in &declaration.schemas {
                        assert_eq!(schema.dataset_rid, TEST_DATASET_RID);
                        assert_eq!(schema.unit, None);
                        assert_eq!(schema.session_name, None);
                        if *accepted {
                            let before = declared.insert(schema.schema_id, schema.clone());
                            assert_eq!(before, None, "call {index}: a schema id is declared twice");
                        }
                    }
                }
                Request::Chunk(chunk) => {
                    for column in &chunk.channels {
                        let schema = declared.get(&column.schema_id).unwrap_or_else(|| {
                            panic!(
                                "call {index}: message {} uses schema {} before declaring it",
                                request.sequence_number, column.schema_id
                            )
                        });
                        let written = WrittenColumn {
                            call: index,
                            schema: schema.clone(),
                            data: column.clone(),
                        };
                        let column_points = column_points(column);
                        for (_, value) in &column_points {
                            assert_eq!(
                                type_of(value),
                                written.channel_type(),
                                "call {index}: a value of another type than its schema's"
                            );
                        }
                        if *accepted {
                            points
                                .entry((written.channel(), written.channel_type()))
                                .or_default()
                                .extend(column_points);
                        }
                    }
                }
            }
        }
    }
    points
}

fn type_of(value: &PointValue) -> ChannelType {
    match value {
        PointValue::Double(_) => ChannelType::Double,
        PointValue::String(_) => ChannelType::String,
        PointValue::Int(_) => ChannelType::Int64,
        PointValue::Uint64(_) => ChannelType::Uint64,
        PointValue::DoubleArray(_) => ChannelType::DoubleArray,
        PointValue::StringArray(_) => ChannelType::StringArray,
        PointValue::Struct(_) => ChannelType::Struct,
    }
}

// ---------------------------------------------------------------------------------------------
// The client.
// ---------------------------------------------------------------------------------------------

/// Stream options with a flush deadline short enough for tests. [`Client::connect`] adds the
/// transport and the server's address.
fn opts(write_stream: WriteStreamOpts) -> NominalStreamOpts {
    NominalStreamOpts::default()
        .with_max_request_delay(Duration::from_millis(1))
        .with_write_stream_opts(write_stream)
}

/// One stream, so every chunk is on the same call, with a backoff short enough for tests.
fn one_stream() -> WriteStreamOpts {
    WriteStreamOpts::default()
        .with_streams(1)
        .with_reconnect_backoff(Duration::from_millis(2), Duration::from_millis(20))
}

/// A stream from the public builder, and what it reports.
struct Client {
    // Declared first, so it is dropped first: the sessions need the runtime to drain it.
    stream: Option<NominalDatasetStream>,
    listener: Arc<RecordingListener>,
    runtime: tokio::runtime::Runtime,
}

impl Client {
    fn connect(base_api_url: &str, opts: NominalStreamOpts) -> Self {
        let runtime = runtime();
        let listener = Arc::new(RecordingListener::default());
        let stream = NominalDatasetStream::builder()
            .stream_to_core(
                BearerToken::new(TOKEN).expect("a valid token"),
                ResourceIdentifier::new(TEST_DATASET_RID).expect("a valid rid"),
                runtime.handle().clone(),
            )
            .with_options(
                opts.with_transport(Transport::V2Grpc)
                    .with_base_api_url(base_api_url),
            )
            .add_listener(listener.clone())
            .try_build()
            .expect("a v2 stream builds without connecting");
        Self {
            stream: Some(stream),
            listener,
            runtime,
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

    /// Drops the stream and fails the test if that does not return.
    fn close(&mut self) {
        if let Some(stream) = self.stream.take() {
            drop_within(stream, PATIENCE);
        }
    }

    /// Runs a step of a server's script from the test body, and fails the test if it does not
    /// finish.
    fn wait<T>(&self, what: &str, step: impl Future<Output = T>) -> T {
        self.runtime.block_on(async {
            tokio::time::timeout(PATIENCE, step)
                .await
                .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
        })
    }

    /// The `PointsDropped` events so far, each with its channels sorted.
    fn dropped(&self) -> Vec<DroppedPoints> {
        let mut dropped = self.listener.dropped();
        for event in &mut dropped {
            event.channels.sort();
        }
        dropped
    }
}

impl Drop for Client {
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
// The ordinary path.
// ---------------------------------------------------------------------------------------------

#[test]
fn points_pushed_through_the_builder_arrive_declared_and_intact() {
    bounded(|| {
        const POINTS: usize = 40;

        let mut server = TestServer::start();
        let seen = accept_everything(&mut server);
        // The base URL as users give it: the v1 API is under /api, and the gRPC route is not.
        let mut client = Client::connect(
            &format!("{}/api", server.url()),
            opts(WriteStreamOpts::default().with_target_chunk_bytes(2048)),
        );
        let (expected, pushed) = push_every_type(client.stream(), POINTS);
        let metrics = client.settled(pushed);
        client.close();

        let calls = seen.calls();
        // One call per stream that had something to send, all of them on one connection.
        assert!((1..=4).contains(&calls.len()), "{} calls", calls.len());
        assert_eq!(server.connections(), 1);
        for call in &calls {
            assert_eq!(call.path, WRITE_STREAM_PATH);
            assert_eq!(call.header("content-type"), Some("application/grpc"));
            assert_eq!(call.header("grpc-encoding"), None);
            assert!(
                is_declaration(&call.requests[0].0),
                "{:?}",
                call.requests[0]
            );
            assert!(call.requests.iter().all(|(_, accepted)| *accepted));
        }

        // Exactly once, in order, under the right channel, tags and type, with the value pushed.
        let written = accepted_points(&calls);
        assert_eq!(
            written.keys().collect::<Vec<_>>(),
            expected.keys().collect::<Vec<_>>()
        );
        for (key, points) in &expected {
            assert_eq!(&written[key], points, "{key:?}");
        }

        assert_eq!(metrics.points_sent, pushed as u64);
        assert_eq!(metrics.points_acked, pushed as u64);
        assert_eq!(metrics.messages_acked, metrics.messages_sent);
        assert_eq!(metrics.reconnects, 0);
        assert_eq!(metrics.replayed_messages, 0);
        assert!(metrics
            .ack_latency_p50
            .is_some_and(|p50| p50 > Duration::ZERO));
        assert_eq!(client.listener.dropped(), vec![]);
        assert_eq!(client.listener.stream_errors(), vec![]);
    });
}

/// RFC §2, "Auth: the normal bearer token", and §6.1, "Connectivity": "the bearer token in
/// metadata".
#[rstest]
#[case::the_crates_own_agent(None, "nominal-streaming/{version} tonic/")]
#[case::a_product_agent(
    Some(("nominal-matlab", "0.3.0")),
    "nominal-matlab/0.3.0 nominal-streaming/{version} tonic/"
)]
fn every_call_carries_the_bearer_token_and_the_user_agent(
    #[case] product: Option<(&'static str, &'static str)>,
    #[case] user_agent: &'static str,
) {
    bounded(move || {
        const CHANNELS: usize = 32;

        let mut server = TestServer::start();
        let seen = accept_everything(&mut server);
        let mut opts = opts(WriteStreamOpts::default());
        if let Some((name, version)) = product {
            opts = opts.with_user_agent(ProductAgent::new(name, version).expect("a valid agent"));
        }
        let mut client = Client::connect(&server.url(), opts);
        // Enough channels that more than one of the four streams gets some.
        let batches = (0..CHANNELS)
            .map(|channel| {
                batch(
                    &ChannelDescriptor::new(format!("channel-{channel}")),
                    doubles(0..5),
                )
            })
            .collect();
        client.stream().enqueue_many(batches);
        client.settled(CHANNELS * 5);
        client.close();

        let calls = seen.calls();
        assert!(calls.len() > 1, "{} calls", calls.len());
        let user_agent = user_agent.replace("{version}", env!("CARGO_PKG_VERSION"));
        for call in &calls {
            assert_eq!(call.header("authorization"), Some("Bearer test-token"));
            let sent = call.header("user-agent").expect("a user agent");
            assert!(sent.starts_with(&user_agent), "{sent}");
        }
        assert_eq!(accepted_points(&calls).len(), CHANNELS);
        assert_eq!(client.listener.stream_errors(), vec![]);
    });
}

#[test]
fn gzip_compressed_points_round_trip() {
    bounded(|| {
        const POINTS: usize = 20;
        const SAMPLES: usize = 30_000;

        let mut server = TestServer::start();
        let seen = accept_everything(&mut server);
        let mut client = Client::connect(
            &server.url(),
            opts(WriteStreamOpts::default().with_compression(WriteStreamCompression::Gzip)),
        );
        // Every type, with values that compress badly and well, and one column large enough
        // that its message is far more than one HTTP/2 frame.
        let (mut expected, pushed) = push_every_type(client.stream(), POINTS);
        let samples = ChannelDescriptor::with_tags("samples", [("rate", "1kHz")]);
        client.stream().enqueue(&samples, doubles(0..SAMPLES));
        expected.insert(double_key(&samples), double_points(0..SAMPLES));
        let metrics = client.settled(pushed + SAMPLES);
        client.close();

        let calls = seen.calls();
        for call in &calls {
            assert_eq!(call.header("grpc-encoding"), Some("gzip"));
        }
        let written = accepted_points(&calls);
        assert_eq!(
            written.keys().collect::<Vec<_>>(),
            expected.keys().collect::<Vec<_>>()
        );
        for (key, points) in &expected {
            assert_eq!(&written[key], points, "{key:?}");
        }
        assert_eq!(metrics.points_acked, (pushed + SAMPLES) as u64);
        assert_eq!(client.listener.dropped(), vec![]);
        assert_eq!(client.listener.stream_errors(), vec![]);
    });
}

/// A server that takes its time, with megabytes sent ahead of what it has read. HTTP/2 flow
/// control then stops the client in the middle of a message, and it has to go on reading answers
/// to get going again.
#[test]
fn a_slow_server_gets_every_chunk_through_flow_control() {
    bounded(|| {
        // Some 9 MB encoded: nine chunks, each cut at the 50,000 values a column may hold.
        const POINTS: usize = 400_000;

        let mut server = TestServer::start();
        let seen = serve(&mut server, |_, request| match request {
            Some(_) => Reply::AcceptAfter(Duration::from_millis(15)),
            None => Reply::Accept,
        });
        let mut client = Client::connect(
            &server.url(),
            opts(
                WriteStreamOpts::default()
                    .with_streams(1)
                    .with_max_in_flight_messages(4),
            ),
        );
        let channel = ChannelDescriptor::new("vibration");
        client.stream().enqueue(&channel, doubles(0..POINTS));
        let metrics = client.settled(POINTS);
        client.close();

        let calls = seen.calls();
        assert_eq!(calls.len(), 1);
        let written = accepted_points(&calls);
        assert!(written[&double_key(&channel)] == double_points(0..POINTS));
        assert!(metrics.messages_acked >= 8, "{metrics:?}");
        assert!(metrics.bytes_acked > 8_000_000, "{metrics:?}");
        assert_eq!(metrics.reconnects, 0);
        assert_eq!(client.listener.dropped(), vec![]);
        assert_eq!(client.listener.stream_errors(), vec![]);
    });
}

// ---------------------------------------------------------------------------------------------
// A server that goes away, or is not there yet.
// ---------------------------------------------------------------------------------------------

/// RFC §6.1, "Stream end and reconnect": on a transport error, open a new stream, declare its
/// schemas again, and replay what was not acknowledged, in order.
#[test]
fn a_server_killed_with_chunks_unanswered_gets_them_again_when_it_is_back() {
    bounded(|| {
        let mut server = TestServer::start();
        let mut client = Client::connect(
            &server.url(),
            opts(one_stream().with_liveness_timeout(Duration::from_secs(600))),
        );
        let channel = ChannelDescriptor::with_tags("pressure", [("site", "a")]);

        // The first server takes the declaration and one chunk.
        client.stream().enqueue(&channel, doubles(0..10));
        let mut call = client.wait("the first call", server.next_call());
        let declaration = client
            .wait("the declaration", call.next_request())
            .expect("the call is open")
            .expect("a request");
        assert!(is_declaration(&declaration), "{declaration:?}");
        assert!(client.wait(
            "an answer to go out",
            call.accept([declaration.sequence_number])
        ));
        let first = client
            .wait("the first chunk", call.next_request())
            .expect("the call is open")
            .expect("a request");
        assert!(
            holds_point(&first, 0) && holds_point(&first, 9),
            "{first:?}"
        );
        assert!(client.wait("an answer to go out", call.accept([first.sequence_number])));
        client.settled(10);

        // It reads a second chunk and dies before answering it, with a third sent behind.
        client.stream().enqueue(&channel, doubles(10..20));
        let second = client
            .wait("the second chunk", call.next_request())
            .expect("the call is open")
            .expect("a request");
        assert!(holds_point(&second, 10), "{second:?}");
        client.stream().enqueue(&channel, doubles(20..30));
        wait_for("the third chunk to be sent", || {
            let sent = client.metrics().messages_sent;
            (sent == 3)
                .then_some(())
                .ok_or(format!("{sent} chunks sent"))
        });
        assert_eq!(client.metrics().points_acked, 10);

        let mut server = server.restart();
        drop(call);
        let seen = accept_everything(&mut server);

        // The stream is still open, and delivers what it held and what comes after.
        let metrics = client.settled(30);
        client.stream().enqueue(&channel, doubles(30..40));
        let metrics_after = client.settled(40);
        client.close();

        // The new server got the declaration again, and then everything the old one had not
        // answered, once and in order.
        let calls = seen.calls();
        let expected: Points = [(double_key(&channel), double_points(10..40))].into();
        assert_eq!(accepted_points(&calls), expected);
        let last = calls.last().expect("a call to the new server");
        assert!(
            is_declaration(&last.requests[0].0),
            "{:?}",
            last.requests[0]
        );
        assert_eq!(last.header("authorization"), Some("Bearer test-token"));

        assert_eq!(metrics.points_acked, 30);
        assert_eq!(metrics.dropped_points, 0);
        assert!(metrics.reconnects >= 1, "{metrics:?}");
        // The second and third chunk were sent to the old server, and sent again.
        assert_eq!(metrics.replayed_messages, 2, "{metrics:?}");
        assert_eq!(metrics_after.points_acked, 40);
        assert_eq!(metrics_after.reconnects, metrics.reconnects);
        assert_eq!(client.listener.dropped(), vec![]);
        // A lost connection may be reported, as the end of a stream and nothing worse.
        for (stream_index, error) in client.listener.stream_errors() {
            assert_eq!(stream_index, 0);
            assert!(
                matches!(error, WriteStreamError::StreamEnded(_)),
                "{error:?}"
            );
        }
    });
}

/// A connection that is lost while nothing is unanswered has cost nothing: there is nothing to
/// replay and nothing to drop. The call is replaced when there is data again, and listeners,
/// who are told of streams that failed, have nothing to hear about.
///
/// The session does this for a call whose transport stops taking requests while its response
/// stream stays silent. A tonic channel reports the loss the other way round: the response
/// stream ends first, with `UNKNOWN: h2 protocol error: error reading a body from connection`.
#[test]
#[ignore = "bug: a connection lost while the stream is idle is reported to listeners as \
            StreamEnded(\"UNKNOWN: h2 protocol error: error reading a body from connection\"), \
            with nothing unanswered"]
fn a_connection_lost_while_the_stream_is_idle_is_replaced_without_an_error() {
    bounded(|| {
        let mut server = TestServer::start();
        let first = accept_everything(&mut server);
        let mut client = Client::connect(&server.url(), opts(one_stream()));
        let channel = ChannelDescriptor::with_tags("pressure", [("site", "a")]);
        client.stream().enqueue(&channel, doubles(0..10));
        client.settled(10);

        // The server goes away with every chunk answered, and comes back.
        let mut server = server.restart();
        let second = accept_everything(&mut server);
        // A client that takes this in its stride gives no sign of having noticed, so there is
        // nothing to wait for but the time it takes: far less than this, on loopback.
        let reported_while_idle =
            happens_within(WATCH, || !client.listener.stream_errors().is_empty());

        // The stream is still open, and delivers what comes next on a new call.
        client.stream().enqueue(&channel, doubles(10..20));
        let metrics = client.settled(20);
        client.close();

        assert!(
            !reported_while_idle,
            "a lost connection was reported with nothing unanswered: {:?}",
            client.listener.stream_errors()
        );
        assert_eq!(client.listener.stream_errors(), vec![]);
        assert_eq!(client.listener.dropped(), vec![]);

        let expected: Points = [(double_key(&channel), double_points(0..10))].into();
        assert_eq!(accepted_points(&first.calls()), expected);
        let calls = second.calls();
        assert_eq!(calls.len(), 1);
        assert!(is_declaration(&calls[0].requests[0].0), "{:?}", calls[0]);
        let expected: Points = [(double_key(&channel), double_points(10..20))].into();
        assert_eq!(accepted_points(&calls), expected);
        assert_eq!(metrics.points_acked, 20);
        assert_eq!(metrics.dropped_points, 0);
        assert_eq!(metrics.reconnects, 1);
        // Nothing was unanswered, so nothing was sent twice.
        assert_eq!(metrics.replayed_messages, 0);
    });
}

/// RFC §6.4, "Timeouts and retries": a stream whose oldest message waits longer than the
/// liveness timeout is dead. "Cancel it, open a new stream, declare schemas again, and replay
/// the whole queue."
#[test]
fn a_call_the_server_stops_answering_is_reset_and_replayed_on_a_new_one() {
    bounded(|| {
        const LIVENESS: Duration = Duration::from_millis(250);

        let mut server = TestServer::start();
        // The first call takes one chunk, and never answers the next.
        let seen = serve(&mut server, |call, request| match request {
            Some(request) if call == 0 && holds_point(request, 10) => Reply::Silence,
            _ => Reply::Accept,
        });
        let mut client = Client::connect(
            &server.url(),
            opts(one_stream().with_liveness_timeout(LIVENESS)),
        );
        let channel = ChannelDescriptor::new("pressure");
        client.stream().enqueue(&channel, doubles(0..10));
        client.settled(10);
        let pushed_at = Instant::now();
        client.stream().enqueue(&channel, doubles(10..20));
        let metrics = client.settled(20);
        let waited = pushed_at.elapsed();
        client.close();

        assert!(
            waited >= LIVENESS,
            "acknowledged after {waited:?}, before the liveness timeout"
        );
        assert_eq!(
            client.listener.stream_errors(),
            vec![(0, WriteStreamError::LivenessTimeout(LIVENESS))]
        );
        assert_eq!(client.listener.dropped(), vec![]);

        // The silent call was reset, not left open, and its chunk went out again on a new call
        // of the same connection, behind a new declaration.
        let calls = seen.calls();
        assert_eq!(calls.len(), 2);
        wait_for("the server to see the first call reset", || {
            seen.calls()[0]
                .given_up_by_client
                .then_some(())
                .ok_or("the call is still open".to_string())
        });
        assert_eq!(server.connections(), 1);
        assert!(is_declaration(&calls[1].requests[0].0), "{:?}", calls[1]);
        let expected: Points = [(double_key(&channel), double_points(0..20))].into();
        assert_eq!(accepted_points(&calls), expected);
        assert_eq!(metrics.points_acked, 20);
        assert_eq!(metrics.reconnects, 1);
        assert_eq!(metrics.replayed_messages, 1);
    });
}

/// RFC §6.4: "capped exponential backoff, and keep trying". Nothing is dropped while there is
/// no server to say no to it.
#[test]
fn points_pushed_before_the_server_is_up_arrive_once_it_is() {
    bounded(|| {
        const POINTS: usize = 50;

        let port = ClosedPort::reserve();
        let mut client = Client::connect(
            &port.url(),
            // Where a closed port ignores connections instead of refusing them, an attempt
            // takes this long to fail.
            opts(one_stream().with_connect_timeout(Duration::from_millis(100))),
        );
        let channel = ChannelDescriptor::new("pressure");
        client.stream().enqueue(&channel, doubles(0..POINTS));

        wait_for("a second attempt to connect to fail", || {
            let errors = client.listener.stream_errors().len();
            (errors >= 2)
                .then_some(())
                .ok_or(format!("{errors} stream errors"))
        });
        let metrics = client.metrics();
        assert_eq!(metrics.points_acked, 0);
        assert_eq!(metrics.dropped_points, 0);
        assert!(metrics.in_flight_bytes > 0, "{metrics:?}");

        let mut server = TestServer::start_on(port);
        let seen = accept_everything(&mut server);
        let metrics = client.settled(POINTS);
        client.close();

        let expected: Points = [(double_key(&channel), double_points(0..POINTS))].into();
        assert_eq!(accepted_points(&seen.calls()), expected);
        assert_eq!(metrics.points_acked, POINTS as u64);
        assert!(metrics.reconnects >= 2, "{metrics:?}");
        assert_eq!(client.listener.dropped(), vec![]);
        for (stream_index, error) in client.listener.stream_errors() {
            assert_eq!(stream_index, 0);
            assert!(
                matches!(&error, WriteStreamError::StreamEnded(text) if text.starts_with("UNAVAILABLE: ")),
                "{error:?}"
            );
        }
    });
}

// ---------------------------------------------------------------------------------------------
// A token the server does not take.
// ---------------------------------------------------------------------------------------------

/// RFC §6.1, "Auth (pass 1)": "the token is fixed when the stream object is built. A mid-stream
/// `UNAUTHENTICATED` or `PERMISSION_DENIED` is reported to listeners and the stream reconnects
/// with backoff." And §2: "Unauthenticated streams are rejected when they open."
///
/// The points wait meanwhile. Nothing is dropped, so a stream whose token is never taken never
/// finishes its drop: the gap §6.1 names under "flush()/close()".
#[rstest]
#[case::unauthenticated(Code::Unauthenticated, "UNAUTHENTICATED")]
#[case::permission_denied(Code::PermissionDenied, "PERMISSION_DENIED")]
fn calls_refused_for_the_token_are_reported_and_retried_with_backoff(
    #[case] code: Code,
    #[case] code_name: &'static str,
) {
    bounded(move || {
        const POINTS: usize = 20;
        const REFUSALS: usize = 5;
        const INITIAL: Duration = Duration::from_millis(20);
        const MAX: Duration = Duration::from_millis(80);

        let mut server = TestServer::start();
        let seen = serve(&mut server, move |call, request| match request {
            None if call < REFUSALS => Reply::End(Status::new(code, "the token is not valid")),
            _ => Reply::Accept,
        });
        let mut client = Client::connect(
            &server.url(),
            opts(
                WriteStreamOpts::default()
                    .with_streams(1)
                    .with_reconnect_backoff(INITIAL, MAX),
            ),
        );
        let channel = ChannelDescriptor::new("pressure");
        client.stream().enqueue(&channel, doubles(0..POINTS));
        let metrics = client.settled(POINTS);
        client.close();

        // Every refusal reached the listener as what it is.
        let refused = WriteStreamError::Auth(format!("{code_name}: the token is not valid"));
        assert_eq!(
            client.listener.stream_errors(),
            vec![(0, refused); REFUSALS]
        );
        assert_eq!(client.listener.dropped(), vec![]);

        // The same token every time, each attempt later than the last by the backoff: a wait
        // that doubles up to the maximum. A timer never fires early, and the server notes a
        // call before it refuses it, so a gap is never shorter than its delay.
        let calls = seen.calls();
        assert_eq!(calls.len(), REFUSALS + 1);
        for call in &calls {
            assert_eq!(call.header("authorization"), Some("Bearer test-token"));
        }
        let gaps: Vec<Duration> = calls
            .windows(2)
            .map(|pair| pair[1].arrived_at.duration_since(pair[0].arrived_at))
            .collect();
        let delays = [20, 40, 80, 80, 80].map(Duration::from_millis);
        for (refusal, (gap, delay)) in gaps.iter().zip(delays).enumerate() {
            assert!(
                *gap >= delay,
                "the call after refusal {} came after {gap:?}, sooner than {delay:?}: {gaps:?}",
                refusal + 1
            );
        }

        // Once the server takes the token, everything arrives.
        let expected: Points = [(double_key(&channel), double_points(0..POINTS))].into();
        assert_eq!(accepted_points(&calls), expected);
        assert_eq!(metrics.points_acked, POINTS as u64);
        assert_eq!(metrics.dropped_points, 0);
        assert_eq!(metrics.reconnects, REFUSALS as u64);
        assert_eq!(metrics.stream_errors, REFUSALS as u64);
    });
}

/// RFC §6.1, "Auth (pass 1)", for a call that had been working: the end is reported, the stream
/// reconnects after the backoff and not at once, and what was unanswered is sent again.
#[test]
fn a_call_ended_for_the_token_mid_stream_is_reported_and_replayed_after_the_backoff() {
    bounded(|| {
        const INITIAL: Duration = Duration::from_millis(60);

        let mut server = TestServer::start();
        // The first call takes a chunk, and ends on the next one it reads.
        let seen = serve(&mut server, |call, request| match request {
            Some(request) if call == 0 && holds_point(request, 10) => {
                Reply::End(Status::permission_denied("the token has expired"))
            }
            _ => Reply::Accept,
        });
        let mut client = Client::connect(
            &server.url(),
            opts(
                WriteStreamOpts::default()
                    .with_streams(1)
                    .with_reconnect_backoff(INITIAL, INITIAL),
            ),
        );
        let channel = ChannelDescriptor::new("pressure");
        client.stream().enqueue(&channel, doubles(0..10));
        client.settled(10);
        client.stream().enqueue(&channel, doubles(10..20));
        let metrics = client.settled(20);
        client.close();

        assert_eq!(
            client.listener.stream_errors(),
            vec![(
                0,
                WriteStreamError::Auth("PERMISSION_DENIED: the token has expired".to_string())
            )]
        );
        assert_eq!(client.listener.dropped(), vec![]);

        let calls = seen.calls();
        assert_eq!(calls.len(), 2);
        let ended_at = calls[0].ended_at.expect("the server ended the first call");
        let waited = calls[1].arrived_at.duration_since(ended_at);
        assert!(
            waited >= INITIAL,
            "reconnected {waited:?} after the token was refused, without backing off"
        );
        assert_eq!(calls[1].header("authorization"), Some("Bearer test-token"));

        // The chunk the call ended on is not a bad chunk. It is sent again, and arrives.
        let expected: Points = [(double_key(&channel), double_points(0..20))].into();
        assert_eq!(accepted_points(&calls), expected);
        assert_eq!(metrics.points_acked, 20);
        assert_eq!(metrics.dropped_points, 0);
        assert_eq!(metrics.reconnects, 1);
        assert_eq!(metrics.replayed_messages, 1);
    });
}

/// RFC §8 Q6: a token that expires mid-stream "fails every chunk until the client reconnects
/// with a new one". The server answers each chunk with `Rejected` and an auth code, and keeps
/// the call open.
///
/// Such an answer says nothing about the chunk it answers, so the chunk is not dropped. The
/// client treats it as §6.1 treats a call that ends for the token: it gives the call up, reports
/// `Auth`, and sends everything again on a new call after the backoff. Pass 1 can't change the
/// token, so the new call carries the same one, and the points wait until the server takes it.
#[test]
fn chunks_rejected_for_the_token_are_kept_and_arrive_once_the_server_takes_it() {
    bounded(|| {
        const REFUSALS: usize = 4;
        const INITIAL: Duration = Duration::from_millis(20);
        const MAX: Duration = Duration::from_millis(80);

        let mut server = TestServer::start();
        // The token expires right after the first chunk. A call is judged as it opens, the way
        // a token is: one that opens before the test says the token is good again has every
        // later chunk rejected, for as long as it lives.
        let token_is_good = Arc::new(AtomicBool::new(false));
        let refusing = Mutex::new(HashSet::new());
        let seen = {
            let token_is_good = Arc::clone(&token_is_good);
            serve(&mut server, move |call, request| match request {
                None => {
                    if !token_is_good.load(Ordering::Acquire) {
                        refusing.lock().insert(call);
                    }
                    Reply::Accept
                }
                Some(request)
                    if refusing.lock().contains(&call)
                        && !is_declaration(request)
                        && !holds_point(request, 0) =>
                {
                    Reply::Reject(Code::Unauthenticated, "the token has expired")
                }
                Some(_) => Reply::Accept,
            })
        };
        let mut client = Client::connect(
            &server.url(),
            opts(
                WriteStreamOpts::default()
                    .with_streams(1)
                    .with_reconnect_backoff(INITIAL, MAX),
            ),
        );
        let channel = ChannelDescriptor::with_tags("pressure", [("site", "a")]);

        // The stream works, and then the token expires under it.
        client.stream().enqueue(&channel, doubles(0..10));
        client.settled(10);
        client.stream().enqueue(&channel, doubles(10..20));
        wait_for("the server to refuse the token on four calls", || {
            let refusals = client.listener.stream_errors().len();
            (refusals >= REFUSALS)
                .then_some(())
                .ok_or(format!("{refusals} stream errors"))
        });
        // Nothing was given up meanwhile, and nothing more got through.
        let refused = client.metrics();
        assert_eq!(refused.points_acked, 10);
        assert_eq!(refused.dropped_points, 0);
        assert_eq!(refused.rejected_messages, 0);
        assert!(refused.in_flight_bytes > 0, "{refused:?}");
        assert_eq!(client.dropped(), vec![]);

        // What is pushed while the token is refused is kept as well. Then the server takes the
        // token again.
        client.stream().enqueue(&channel, doubles(20..30));
        token_is_good.store(true, Ordering::Release);
        let metrics = client.settled(30);
        client.close();

        // Every refusal reached the listener as what it is, and no chunk was reported dropped.
        let errors = client.listener.stream_errors();
        assert!(errors.len() >= REFUSALS, "{errors:?}");
        let refused = WriteStreamError::Auth("UNAUTHENTICATED: the token has expired".to_string());
        for error in &errors {
            assert_eq!(error, &(0, refused.clone()));
        }
        assert_eq!(client.dropped(), vec![]);

        // One call for each refusal and one that worked, with the same token every time. Each
        // came later than the one before it by the backoff: a wait that doubles up to the
        // maximum, and does not start over, since no chunk was accepted in between. A timer
        // never fires early, and the server notes a call before it answers on it, so a gap is
        // never shorter than its delay.
        let calls = seen.calls();
        assert_eq!(calls.len(), errors.len() + 1);
        for call in &calls {
            assert_eq!(call.header("authorization"), Some("Bearer test-token"));
        }
        for (refusal, pair) in calls.windows(2).enumerate() {
            let gap = pair[1].arrived_at.duration_since(pair[0].arrived_at);
            let delay = MAX.min(INITIAL * 2u32.pow(refusal.min(8) as u32));
            assert!(
                gap >= delay,
                "the call after refusal {} came after {gap:?}, sooner than {delay:?}",
                refusal + 1
            );
        }

        // Once the server takes the token, everything arrives, once and in order.
        let expected: Points = [(double_key(&channel), double_points(0..30))].into();
        assert_eq!(accepted_points(&calls), expected);
        assert_eq!(metrics.points_acked, 30);
        assert_eq!(metrics.dropped_points, 0);
        assert_eq!(metrics.client_rejected_points, 0);
        assert_eq!(metrics.rejected_messages, 0);
        assert_eq!(metrics.reconnects, errors.len() as u64);
        assert_eq!(metrics.stream_errors, errors.len() as u64);
        // The chunk the token was first refused on went out again on every call after that.
        assert!(
            metrics.replayed_messages >= errors.len() as u64,
            "{metrics:?}"
        );
    });
}

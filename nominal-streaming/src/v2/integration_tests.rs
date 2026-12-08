//! End-to-end integration and fault-injection tests for the v2 gRPC `WriteStream` transport
//! against a real in-process `tonic` HTTP/2 server over `127.0.0.1:0`.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::convert::Infallible;
use std::error::Error;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use conjure_object::BearerToken;
use conjure_object::ResourceIdentifier;
use http::Request;
use http::Response;
use nominal_api::tonic::google::protobuf::Timestamp;
use nominal_api::tonic::google::rpc::Status as RpcStatus;
use nominal_api::tonic::io::nominal::scout::api::proto::WriteRequestNominal;
use nominal_api::tonic::nominal::channel_writer::v2::channel_data::Data;
use nominal_api::tonic::nominal::channel_writer::v2::values::Values as ProtoValues;
use nominal_api::tonic::nominal::channel_writer::v2::write_stream_request::Request as WsRequest;
use nominal_api::tonic::nominal::channel_writer::v2::write_stream_response::Response as WsResponse;
use nominal_api::tonic::nominal::channel_writer::v2::Accepted;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;
use nominal_api::tonic::nominal::channel_writer::v2::Rejected;
use nominal_api::tonic::nominal::channel_writer::v2::Schema;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamRequest;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamResponse;
use parking_lot::Mutex;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::body::Body;
use tonic::codec::CompressionEncoding;
use tonic::codec::ProstCodec;
use tonic::codec::Streaming;
use tonic::server::Grpc;
use tonic::server::NamedService;
use tonic::server::StreamingService;
use tonic::transport::Server;
use tonic::Code;
use tonic::Status;

use crate::listener::NominalStreamListener;
use crate::stream::NominalDatasetStream;
use crate::stream::NominalDatasetStreamBuilder;
use crate::stream::NominalStreamOpts;
use crate::types::ChannelDescriptor;
use crate::v2::StreamTransport;
use crate::v2::V2Compression;
use crate::v2::V2StreamError;
use crate::v2::V2StreamErrorKind;
use crate::v2::V2StreamOpts;

/// Fault actions a mock server can inject on a stream open or on incoming chunk requests.
#[derive(Clone, Debug)]
enum MockAction {
    /// Respond `Accepted` normally.
    Accept,
    /// Respond `Accepted` after sleeping `Duration`.
    AcceptDelayed(Duration),
    /// Respond `Accepted` then end the stream with lifetime `RESOURCE_EXHAUSTED`.
    AcceptThenLifetimeExpire,
    /// Respond `Accepted` then end the stream with drain `UNAVAILABLE`.
    AcceptThenDrain,
    /// End the stream immediately with `INVALID_ARGUMENT` (simulating `ValidationInterceptor`).
    EndInvalidArgument(String),
    /// End the stream immediately with oversized-message `RESOURCE_EXHAUSTED`.
    EndOversized,
    /// Return a per-message `Rejected` response and keep the stream open.
    Reject { code: i32, message: String },
    /// Hang without responding until the client cancels (triggers liveness timeout).
    Hang,
    /// End the stream with `UNAUTHENTICATED` (simulating mid-stream token expiry).
    EndUnauthenticated,
}

#[derive(Debug, Default)]
struct RecordedChunk {
    channel: String,
    tags: HashMap<String, String>,
    channel_type: i32,
    point_count: usize,
    double_values: Vec<f64>,
}

#[derive(Debug, Default)]
struct MockServerState {
    streams_opened: AtomicUsize,
    chunk_actions: Mutex<VecDeque<MockAction>>,
    open_errors: Mutex<VecDeque<Status>>,
    recorded_chunks: Mutex<Vec<RecordedChunk>>,
    seen_auth_headers: Mutex<Vec<String>>,
    seen_user_agents: Mutex<Vec<String>>,
    seen_ai_agents: Mutex<Vec<String>>,
    seen_encodings: Mutex<Vec<Option<String>>>,
    sequence_violations: AtomicUsize,
    undeclared_schema_violations: AtomicUsize,
}

impl MockServerState {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn push_chunk_actions(&self, actions: impl IntoIterator<Item = MockAction>) {
        self.chunk_actions.lock().extend(actions);
    }

    fn total_recorded_points(&self) -> usize {
        self.recorded_chunks
            .lock()
            .iter()
            .map(|c| c.point_count)
            .sum()
    }

    fn recorded_doubles_for(&self, channel: &str) -> Vec<f64> {
        self.recorded_chunks
            .lock()
            .iter()
            .filter(|c| c.channel == channel)
            .flat_map(|c| c.double_values.iter().copied())
            .collect()
    }
}

#[derive(Clone)]
struct MockChannelWriterSvc {
    state: Arc<MockServerState>,
}

impl NamedService for MockChannelWriterSvc {
    const NAME: &'static str = "nominal.channel_writer.v2.NominalChannelWriterService";
}

struct WriteStreamHandler {
    state: Arc<MockServerState>,
}

impl StreamingService<WriteStreamRequest> for WriteStreamHandler {
    type Response = WriteStreamResponse;
    type ResponseStream = ReceiverStream<Result<WriteStreamResponse, Status>>;
    type Future =
        Pin<Box<dyn Future<Output = Result<tonic::Response<Self::ResponseStream>, Status>> + Send>>;

    fn call(&mut self, request: tonic::Request<Streaming<WriteStreamRequest>>) -> Self::Future {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            state.streams_opened.fetch_add(1, Ordering::SeqCst);

            if let Some(auth) = request.metadata().get("authorization") {
                if let Ok(s) = auth.to_str() {
                    state.seen_auth_headers.lock().push(s.to_string());
                }
            }
            if let Some(ua) = request.metadata().get("user-agent") {
                if let Ok(s) = ua.to_str() {
                    state.seen_user_agents.lock().push(s.to_string());
                }
            }
            if let Some(ai) = request.metadata().get("x-nominal-ai-agent") {
                if let Ok(s) = ai.to_str() {
                    state.seen_ai_agents.lock().push(s.to_string());
                }
            }
            let enc = request
                .metadata()
                .get("grpc-encoding")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            state.seen_encodings.lock().push(enc);

            if let Some(err) = state.open_errors.lock().pop_front() {
                return Err(err);
            }

            let mut inbound = request.into_inner();
            let (tx, rx) = mpsc::channel::<Result<WriteStreamResponse, Status>>(16);

            tokio::spawn(async move {
                let mut last_seq: u64 = 0;
                let mut schemas: HashMap<u32, Schema> = HashMap::new();

                while let Ok(Some(msg)) = inbound.message().await {
                    if msg.sequence_number == 0 || msg.sequence_number <= last_seq {
                        state.sequence_violations.fetch_add(1, Ordering::SeqCst);
                        let _ = tx
                            .send(Ok(WriteStreamResponse {
                                response: Some(WsResponse::Rejected(Rejected {
                                    sequence_number: msg.sequence_number,
                                    status: Some(RpcStatus {
                                        code: Code::InvalidArgument as i32,
                                        message: "sequence_number must increase".to_string(),
                                        details: Vec::new(),
                                    }),
                                })),
                            }))
                            .await;
                        continue;
                    }
                    last_seq = msg.sequence_number;

                    match msg.request {
                        Some(WsRequest::DeclareSchemas(decl)) => {
                            for schema in decl.schemas {
                                schemas.insert(schema.schema_id, schema);
                            }
                            let _ = tx
                                .send(Ok(WriteStreamResponse {
                                    response: Some(WsResponse::Accepted(Accepted {
                                        sequence_numbers: vec![msg.sequence_number],
                                    })),
                                }))
                                .await;
                        }
                        Some(WsRequest::Chunk(chunk)) => {
                            let action = state
                                .chunk_actions
                                .lock()
                                .pop_front()
                                .unwrap_or(MockAction::Accept);

                            match action {
                                MockAction::EndInvalidArgument(reason) => {
                                    let _ = tx.send(Err(Status::invalid_argument(reason))).await;
                                    return;
                                }
                                MockAction::EndOversized => {
                                    let _ = tx
                                        .send(Err(Status::resource_exhausted(
                                            "gRPC message exceeds maximum size 52428800",
                                        )))
                                        .await;
                                    return;
                                }
                                MockAction::EndUnauthenticated => {
                                    let _ = tx
                                        .send(Err(Status::unauthenticated("token expired")))
                                        .await;
                                    return;
                                }
                                MockAction::Hang => {
                                    // Hold stream open until client cancels / closes.
                                    while inbound.message().await.ok().flatten().is_some() {}
                                    return;
                                }
                                MockAction::Reject { code, message } => {
                                    let _ = tx
                                        .send(Ok(WriteStreamResponse {
                                            response: Some(WsResponse::Rejected(Rejected {
                                                sequence_number: msg.sequence_number,
                                                status: Some(RpcStatus {
                                                    code,
                                                    message,
                                                    details: Vec::new(),
                                                }),
                                            })),
                                        }))
                                        .await;
                                    continue;
                                }
                                MockAction::Accept
                                | MockAction::AcceptDelayed(_)
                                | MockAction::AcceptThenLifetimeExpire
                                | MockAction::AcceptThenDrain => {
                                    if let MockAction::AcceptDelayed(delay) = action {
                                        tokio::time::sleep(delay).await;
                                    }

                                    let mut missing = false;
                                    let mut batch_records = Vec::new();
                                    for ch in &chunk.channels {
                                        let Some(schema) = schemas.get(&ch.schema_id) else {
                                            missing = true;
                                            state
                                                .undeclared_schema_violations
                                                .fetch_add(1, Ordering::SeqCst);
                                            break;
                                        };
                                        let (point_count, double_values) = match &ch.data {
                                            Some(Data::Points(pd)) => {
                                                let vals = pd
                                                    .values
                                                    .as_ref()
                                                    .and_then(|v| v.values.as_ref());
                                                match vals {
                                                    Some(ProtoValues::Doubles(d)) => {
                                                        (d.values.len(), d.values.clone())
                                                    }
                                                    Some(ProtoValues::Strings(s)) => {
                                                        (s.values.len(), Vec::new())
                                                    }
                                                    Some(ProtoValues::Ints(i)) => {
                                                        (i.values.len(), Vec::new())
                                                    }
                                                    Some(ProtoValues::Uint64s(u)) => {
                                                        (u.values.len(), Vec::new())
                                                    }
                                                    Some(ProtoValues::DoubleArrays(a)) => {
                                                        (a.arrays.len(), Vec::new())
                                                    }
                                                    Some(ProtoValues::StringArrays(a)) => {
                                                        (a.arrays.len(), Vec::new())
                                                    }
                                                    Some(ProtoValues::Structs(s)) => {
                                                        (s.values.len(), Vec::new())
                                                    }
                                                    None => (0, Vec::new()),
                                                }
                                            }
                                            _ => (0, Vec::new()),
                                        };
                                        batch_records.push(RecordedChunk {
                                            channel: schema.channel.clone(),
                                            tags: schema.tags.clone(),
                                            channel_type: schema.r#type,
                                            point_count,
                                            double_values,
                                        });
                                    }

                                    if missing {
                                        let _ = tx
                                            .send(Ok(WriteStreamResponse {
                                                response: Some(WsResponse::Rejected(Rejected {
                                                    sequence_number: msg.sequence_number,
                                                    status: Some(RpcStatus {
                                                        code: Code::InvalidArgument as i32,
                                                        message: "SCHEMA_NOT_DECLARED".to_string(),
                                                        details: Vec::new(),
                                                    }),
                                                })),
                                            }))
                                            .await;
                                        continue;
                                    }

                                    state.recorded_chunks.lock().extend(batch_records);

                                    let _ = tx
                                        .send(Ok(WriteStreamResponse {
                                            response: Some(WsResponse::Accepted(Accepted {
                                                sequence_numbers: vec![msg.sequence_number],
                                            })),
                                        }))
                                        .await;

                                    match action {
                                        MockAction::AcceptThenLifetimeExpire => {
                                            let _ = tx
                                                .send(Err(Status::resource_exhausted(
                                                    "The stream reached its maximum lifetime; open a new stream",
                                                )))
                                                .await;
                                            return;
                                        }
                                        MockAction::AcceptThenDrain => {
                                            let _ = tx
                                                .send(Err(Status::unavailable(
                                                    "The server is shutting down; open a new stream",
                                                )))
                                                .await;
                                            return;
                                        }
                                        _ => {}
                                    }
                                }
                            }
                        }
                        None => {
                            let _ = tx
                                .send(Err(Status::invalid_argument("request oneof not set")))
                                .await;
                            return;
                        }
                    }
                }
            });

            Ok(tonic::Response::new(ReceiverStream::new(rx)))
        })
    }
}

impl tonic::codegen::Service<Request<Body>> for MockChannelWriterSvc {
    type Response = Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: Request<Body>) -> Self::Future {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let path = req.uri().path();
            if path == "/nominal.channel_writer.v2.NominalChannelWriterService/WriteStream" {
                let mut grpc = Grpc::new(ProstCodec::default())
                    .accept_compressed(CompressionEncoding::Gzip)
                    .accept_compressed(CompressionEncoding::Zstd);
                let res = grpc.streaming(WriteStreamHandler { state }, req).await;
                Ok(res)
            } else {
                Ok(Status::unimplemented(format!("unknown path {path}")).into_http())
            }
        })
    }
}

async fn start_mock_server() -> (String, Arc<MockServerState>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = MockServerState::new();
    let svc = MockChannelWriterSvc {
        state: Arc::clone(&state),
    };
    let handle = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(svc)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    (format!("http://{addr}/api"), state, handle)
}

#[derive(Debug, Default)]
struct RecordingListener {
    v2_errors: std::sync::Mutex<Vec<V2StreamError>>,
}

impl RecordingListener {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn errors(&self) -> Vec<V2StreamError> {
        self.v2_errors.lock().unwrap().clone()
    }
}

impl NominalStreamListener for RecordingListener {
    fn on_error(&self, _error: &dyn Error, _request: &WriteRequestNominal) {}

    fn on_v2_error(&self, error: &V2StreamError) {
        self.v2_errors.lock().unwrap().push(error.clone());
    }
}

fn test_token() -> BearerToken {
    BearerToken::new("test-secret-token").unwrap()
}

fn test_dataset_rid() -> ResourceIdentifier {
    ResourceIdentifier::new("ri.catalog.main.dataset.00000000-0000-0000-0000-000000000001").unwrap()
}

fn build_v2_stream(
    base_url: &str,
    v2_opts: V2StreamOpts,
    listener: Arc<RecordingListener>,
) -> NominalDatasetStream {
    let opts = NominalStreamOpts::default()
        .with_base_api_url(base_url)
        .with_max_request_delay(Duration::from_millis(20))
        .with_max_points_per_record(10_000)
        .with_transport(StreamTransport::V2Grpc)
        .with_v2_opts(v2_opts);
    NominalDatasetStreamBuilder::new()
        .stream_to_core(
            test_token(),
            test_dataset_rid(),
            tokio::runtime::Handle::current(),
        )
        .with_options(opts)
        .add_listener(listener)
        .build()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_streams_all_seven_point_types_with_metadata_and_tags() {
    let (base_url, state, server) = start_mock_server().await;
    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default().with_pool_size(2),
        Arc::clone(&listener),
    );

    let ts = Duration::from_secs(1_700_000_000);
    {
        let mut w = stream.double_writer(ChannelDescriptor::with_tags("temp", [("unit", "c")]));
        for i in 0..10 {
            w.push(ts + Duration::from_millis(i), i as f64 * 1.5);
        }
    }
    {
        let mut w = stream.string_writer(ChannelDescriptor::new("mode"));
        w.push(ts, "nominal");
        w.push(ts + Duration::from_millis(1), "boost");
    }
    {
        let mut w = stream.integer_writer(ChannelDescriptor::new("count"));
        w.push(ts, -42);
    }
    {
        let mut w = stream.uint64_writer(ChannelDescriptor::new("seq_u64"));
        w.push(ts, u64::MAX);
    }
    {
        let mut w = stream.double_array_writer(ChannelDescriptor::new("vec_f64"));
        w.push(ts, vec![1.0, 2.0, 3.0]);
    }
    {
        let mut w = stream.string_array_writer(ChannelDescriptor::new("vec_str"));
        w.push(ts, ["a", "b"]);
    }
    {
        let mut w = stream.struct_writer(ChannelDescriptor::new("meta"));
        w.push(ts, r#"{"ok":true}"#);
    }

    stream.flush_async().await;
    let metrics = stream.v2_metrics().expect("v2 metrics present");
    assert_eq!(metrics.points_acked, 17);
    assert_eq!(metrics.points_rejected, 0);
    assert!(metrics.schemas_declared >= 7);
    assert!(metrics.ack_latency_p50.is_some());
    assert_eq!(metrics.in_flight_chunks, 0);
    assert_eq!(metrics.in_flight_bytes, 0);

    drop(stream);

    assert_eq!(state.total_recorded_points(), 17);
    assert!(state
        .recorded_chunks
        .lock()
        .iter()
        .any(|c| c.channel == "temp" && c.tags.get("unit").map(String::as_str) == Some("c")));
    assert_eq!(state.sequence_violations.load(Ordering::SeqCst), 0);
    assert_eq!(state.undeclared_schema_violations.load(Ordering::SeqCst), 0);
    assert!(listener.errors().is_empty());

    let auths = state.seen_auth_headers.lock().clone();
    assert!(!auths.is_empty());
    assert!(auths.iter().all(|h| h == "Bearer test-secret-token"));
    let uas = state.seen_user_agents.lock().clone();
    assert!(uas.iter().all(|u| u.contains("nominal-streaming/")));
    let ais = state.seen_ai_agents.lock().clone();
    assert!(!ais.is_empty());

    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_supports_gzip_compression() {
    let (base_url, state, server) = start_mock_server().await;
    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_compression(V2Compression::Gzip),
        Arc::clone(&listener),
    );

    {
        let mut w = stream.double_writer(ChannelDescriptor::new("compressed_ch"));
        for i in 0..500 {
            w.push(Duration::from_secs(1_700_000_000 + i), 42.0);
        }
    }

    stream.flush_async().await;
    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 500);
    drop(stream);

    let encodings = state.seen_encodings.lock().clone();
    assert!(encodings.iter().any(|e| e.as_deref() == Some("gzip")));
    assert_eq!(state.total_recorded_points(), 500);
    assert!(listener.errors().is_empty());
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_supports_zstd_compression() {
    let (base_url, state, server) = start_mock_server().await;
    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_compression(V2Compression::Zstd),
        Arc::clone(&listener),
    );

    {
        let mut w = stream.double_writer(ChannelDescriptor::new("zstd_ch"));
        for i in 0..500 {
            w.push(Duration::from_secs(1_700_000_000 + i), i as f64);
        }
    }
    stream.flush_async().await;

    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 500);
    drop(stream);

    let encodings = state.seen_encodings.lock().clone();
    assert!(encodings.iter().any(|e| e.as_deref() == Some("zstd")));
    assert_eq!(state.total_recorded_points(), 500);
    assert!(listener.errors().is_empty());
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_reconnects_redeclares_and_replays_across_lifetime_expiry_and_drain() {
    let (base_url, state, server) = start_mock_server().await;
    // Chunk 1 triggers lifetime expiry, chunk 2 triggers server drain, chunk 3 succeeds.
    state.push_chunk_actions([
        MockAction::AcceptThenLifetimeExpire,
        MockAction::AcceptThenDrain,
        MockAction::Accept,
    ]);

    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default().with_pool_size(1),
        Arc::clone(&listener),
    );

    let ch = ChannelDescriptor::new("telemetry");
    for batch in 0..3u64 {
        {
            let mut w = stream.double_writer(ch.clone());
            w.push(Duration::from_secs(1_700_000_000 + batch), batch as f64);
        }
        stream.flush_async().await;
    }

    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 3);
    assert!(
        metrics.reconnects >= 2,
        "expected >= 2 reconnects, got {}",
        metrics.reconnects
    );
    assert!(
        metrics.schemas_declared >= 3,
        "schemas must be redeclared on each new stream"
    );
    drop(stream);

    assert_eq!(state.recorded_doubles_for("telemetry"), vec![0.0, 1.0, 2.0]);
    assert_eq!(state.undeclared_schema_violations.load(Ordering::SeqCst), 0);
    assert!(listener.errors().is_empty());
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_drops_head_on_invalid_argument_and_replays_rest() {
    let (base_url, state, server) = start_mock_server().await;
    // First chunk causes ValidationInterceptor INVALID_ARGUMENT (ends stream);
    // remaining chunks must be replayed on a new stream.
    state.push_chunk_actions([
        MockAction::EndInvalidArgument("buf.validate violation on head chunk".to_string()),
        MockAction::Accept,
        MockAction::Accept,
    ]);

    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_max_chunk_bytes(256)
            .with_global_byte_budget(1024 * 1024)
            .with_initial_reconnect_backoff(Duration::from_millis(10)),
        Arc::clone(&listener),
    );

    let ch = ChannelDescriptor::new("sensor");
    // Enqueue enough points to split into multiple chunks under 256-byte chunk cap.
    {
        let mut w = stream.double_writer(ch.clone());
        for i in 0..25u64 {
            w.push(Duration::from_secs(1_700_000_000 + i), i as f64);
        }
    }

    stream.flush_async().await;
    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.chunks_dropped, 1);
    assert!(
        metrics.points_acked > 0,
        "remaining chunks must still be delivered"
    );
    assert_eq!(metrics.points_acked + metrics.points_rejected, 25);
    assert_eq!(metrics.in_flight_bytes, 0);
    drop(stream);

    let errors = listener.errors();
    assert!(
        errors
            .iter()
            .any(|e| e.kind == V2StreamErrorKind::StreamValidationHeadDropped
                && e.total_affected_points() > 0),
        "expected StreamValidationHeadDropped in {errors:?}"
    );
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_drops_head_on_oversized_resource_exhausted_and_replays_rest() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([MockAction::EndOversized, MockAction::Accept]);

    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_max_chunk_bytes(256)
            .with_global_byte_budget(1024 * 1024)
            .with_initial_reconnect_backoff(Duration::from_millis(10)),
        Arc::clone(&listener),
    );

    let ch = ChannelDescriptor::new("oversized");
    {
        let mut w = stream.double_writer(ch);
        for i in 0..25u64 {
            w.push(Duration::from_secs(1_700_000_000 + i), i as f64);
        }
    }

    stream.flush_async().await;
    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.chunks_dropped, 1);
    assert!(metrics.points_acked > 0);
    assert_eq!(metrics.points_acked + metrics.points_rejected, 25);
    drop(stream);

    let errors = listener.errors();
    assert!(
        errors
            .iter()
            .any(|e| e.kind == V2StreamErrorKind::OversizedMessageHeadDropped),
        "expected OversizedMessageHeadDropped in {errors:?}"
    );
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_reports_per_message_rejected_and_keeps_stream_open() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([
        MockAction::Reject {
            code: Code::InvalidArgument as i32,
            message: "CHANNEL_TYPE_MISMATCH".to_string(),
        },
        MockAction::Accept,
    ]);

    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default().with_pool_size(1),
        Arc::clone(&listener),
    );

    let ch = ChannelDescriptor::new("rej");
    {
        let mut w = stream.double_writer(ch.clone());
        w.push(Duration::from_secs(1), 1.0);
        w.push(Duration::from_secs(2), 2.0);
    }
    stream.flush_async().await;
    {
        let mut w = stream.double_writer(ch);
        w.push(Duration::from_secs(3), 3.0);
    }
    stream.flush_async().await;

    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.chunks_rejected, 1);
    assert_eq!(metrics.points_rejected, 2);
    assert_eq!(metrics.points_acked, 1);
    assert_eq!(
        metrics.reconnects, 0,
        "per-message Rejected must keep stream open"
    );
    drop(stream);

    assert_eq!(state.streams_opened.load(Ordering::SeqCst), 1);
    let errors = listener.errors();
    assert!(errors
        .iter()
        .any(|e| e.kind == V2StreamErrorKind::ServerRejected && e.total_affected_points() == 2));
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_liveness_timeout_cancels_hung_stream_and_replays() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([MockAction::Hang, MockAction::Accept]);

    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_liveness_timeout(Duration::from_millis(120))
            .with_initial_reconnect_backoff(Duration::from_millis(10)),
        Arc::clone(&listener),
    );

    {
        let mut w = stream.double_writer(ChannelDescriptor::new("liveness"));
        w.push(Duration::from_secs(10), 99.0);
    }

    tokio::time::timeout(Duration::from_secs(5), stream.flush_async())
        .await
        .expect("liveness timeout must reconnect and deliver");

    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 1);
    assert!(metrics.reconnects >= 1);
    assert!(metrics.replayed_chunks >= 1);
    drop(stream);

    assert_eq!(state.recorded_doubles_for("liveness"), vec![99.0]);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_reports_mid_stream_auth_failure_and_recovers_on_reconnect() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([MockAction::EndUnauthenticated, MockAction::Accept]);

    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_initial_reconnect_backoff(Duration::from_millis(15)),
        Arc::clone(&listener),
    );

    {
        let mut w = stream.double_writer(ChannelDescriptor::new("auth_ch"));
        w.push(Duration::from_secs(1), 7.0);
    }

    tokio::time::timeout(Duration::from_secs(5), stream.flush_async())
        .await
        .expect("stream must reconnect and deliver after transient auth failure");

    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 1);
    assert!(metrics.reconnects >= 1);
    drop(stream);

    assert!(listener
        .errors()
        .iter()
        .any(|e| e.kind == V2StreamErrorKind::Auth));
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_handles_type_flapping_and_client_side_validation_without_sending_bad_data() {
    let (base_url, state, server) = start_mock_server().await;
    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default().with_pool_size(2),
        Arc::clone(&listener),
    );

    let ts = Duration::from_secs(1_700_000_000);
    let ch = ChannelDescriptor::new("flapping");
    // Same channel name pushed as int, double, and string gets distinct schema keys.
    stream.integer_writer(ch.clone()).push(ts, 1);
    stream.double_writer(ch.clone()).push(ts, 2.5);
    stream.string_writer(ch.clone()).push(ts, "three");

    // Client-side validation rejects oversized string (>64 KiB) and empty channel name.
    stream
        .string_writer(ChannelDescriptor::new("too_big_str"))
        .push(ts, "x".repeat(65_537));
    stream
        .double_writer(ChannelDescriptor::new(""))
        .push(ts, 1.0);
    // Oversized double array (>999 elements).
    stream
        .double_array_writer(ChannelDescriptor::new("too_big_arr"))
        .push(ts, vec![0.0; 1_000]);

    stream.flush_async().await;
    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 3);
    assert_eq!(metrics.points_rejected, 3);
    drop(stream);

    let errors = listener.errors();
    assert_eq!(errors.len(), 3);
    assert!(errors
        .iter()
        .all(|e| e.kind == V2StreamErrorKind::ClientValidation));

    let chunks = state.recorded_chunks.lock();
    assert_eq!(chunks.len(), 3);
    let mut types: Vec<i32> = chunks.iter().map(|c| c.channel_type).collect();
    types.sort();
    assert_eq!(
        types,
        vec![
            ChannelType::Double as i32,
            ChannelType::String as i32,
            ChannelType::Int64 as i32
        ]
    );
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_enforces_1000_schema_limit_per_stream_at_push_time() {
    let (base_url, state, server) = start_mock_server().await;
    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default().with_pool_size(1),
        Arc::clone(&listener),
    );

    let ts = Timestamp {
        seconds: 1_700_000_000,
        nanos: 0,
    };
    for i in 0..1_005 {
        stream.enqueue(
            &ChannelDescriptor::new(format!("ch_{i}")),
            vec![crate::prelude::DoublePoint {
                timestamp: Some(ts),
                value: i as f64,
            }],
        );
    }

    stream.flush_async().await;
    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 1_000);
    assert_eq!(metrics.points_rejected, 5);
    drop(stream);

    assert_eq!(state.total_recorded_points(), 1_000);
    let errors = listener.errors();
    assert_eq!(errors.len(), 5);
    assert!(errors
        .iter()
        .all(|e| e.kind == V2StreamErrorKind::SchemaBudgetExceeded));
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_builder_rejects_unsupported_file_combinations() {
    let base_opts = NominalStreamOpts::default().with_transport(StreamTransport::V2Grpc);

    // Requires stream_to_core.
    let err = NominalDatasetStreamBuilder::new()
        .stream_to_file("/tmp/unused.avro")
        .with_options(base_opts.clone())
        .try_build()
        .err()
        .expect("v2 without core must fail");
    assert!(err.to_string().contains("stream_to_core"));

    // Rejects file_fallback in pass 1.
    let err = NominalDatasetStreamBuilder::new()
        .stream_to_core(
            test_token(),
            test_dataset_rid(),
            tokio::runtime::Handle::current(),
        )
        .with_file_fallback("/tmp/unused_fallback.avro")
        .with_options(base_opts)
        .try_build()
        .err()
        .expect("v2 with file_fallback must fail in pass 1");
    assert!(err.to_string().contains("file_fallback"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_backpressure_blocks_until_acks_release_budget() {
    let (base_url, state, server) = start_mock_server().await;
    // Delay the first chunk ack so the tiny budget fills up and blocks a producer.
    state.push_chunk_actions([
        MockAction::AcceptDelayed(Duration::from_millis(120)),
        MockAction::Accept,
    ]);

    let listener = RecordingListener::new();
    let stream = Arc::new(build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_max_chunk_bytes(1024)
            .with_global_byte_budget(1024),
        Arc::clone(&listener),
    ));

    let s = Arc::clone(&stream);
    let producer = tokio::task::spawn_blocking(move || {
        let ch = ChannelDescriptor::new("bp");
        for batch in 0..4u64 {
            let mut w = s.double_writer(ch.clone());
            for i in 0..40u64 {
                w.push((batch * 40 + i) as i64 * 1_000_000, i as f64);
            }
        }
    });

    tokio::time::timeout(Duration::from_secs(5), producer)
        .await
        .expect("producer must unblock once acks free budget")
        .unwrap();

    stream.flush_async().await;
    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 160);
    assert_eq!(metrics.in_flight_bytes, 0);
    drop(stream);
    assert_eq!(state.total_recorded_points(), 160);
    server.abort();
}

#[tokio::test]
async fn v2_builder_rejects_current_thread_runtime() {
    let opts = NominalStreamOpts::default()
        .with_base_api_url("http://127.0.0.1:1/api")
        .with_transport(StreamTransport::V2Grpc);

    let err = NominalDatasetStreamBuilder::new()
        .stream_to_core(
            test_token(),
            test_dataset_rid(),
            tokio::runtime::Handle::current(),
        )
        .with_options(opts)
        .try_build()
        .err()
        .expect("v2 must reject current_thread runtime");
    assert!(err.to_string().contains("multi-thread"));
}

#[test]
fn v2_drop_does_not_hang_if_runtime_shuts_down_first() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let opts = NominalStreamOpts::default()
        .with_base_api_url("http://127.0.0.1:1/api")
        .with_transport(StreamTransport::V2Grpc)
        .with_v2_opts(V2StreamOpts::default().with_pool_size(2));

    let stream = NominalDatasetStreamBuilder::new()
        .stream_to_core(test_token(), test_dataset_rid(), rt.handle().clone())
        .with_options(opts)
        .build();

    rt.shutdown_background();

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        drop(stream);
        let _ = done_tx.send(());
    });

    done_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("dropping v2 stream after runtime shutdown must not hang");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_builder_rejects_invalid_dataset_rid() {
    let opts = NominalStreamOpts::default()
        .with_base_api_url("http://127.0.0.1:1/api")
        .with_transport(StreamTransport::V2Grpc);
    let non_dataset_rid = ResourceIdentifier::new("ri.scout.main.run.1234").unwrap();

    let err = NominalDatasetStreamBuilder::new()
        .stream_to_core(
            test_token(),
            non_dataset_rid,
            tokio::runtime::Handle::current(),
        )
        .with_options(opts)
        .try_build()
        .err()
        .expect("v2 must reject non-dataset RID at build time");
    assert!(err.to_string().contains("dataset rid"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_per_message_unauthenticated_rejection_replays_without_dropping() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([
        MockAction::Reject {
            code: Code::Unauthenticated as i32,
            message: "token expired".to_string(),
        },
        MockAction::Accept,
    ]);

    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_initial_reconnect_backoff(Duration::from_millis(20))
            .with_max_reconnect_backoff(Duration::from_millis(50)),
        Arc::clone(&listener),
    );

    let ch = ChannelDescriptor::new("auth_replay");
    {
        let mut w = stream.double_writer(ch.clone());
        w.push(1_000_000_000_i64, 1.0);
        w.push(2_000_000_000_i64, 2.0);
    }

    stream.flush_async().await;
    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 2);
    assert_eq!(metrics.points_rejected, 0);
    assert_eq!(metrics.chunks_rejected, 0);
    assert_eq!(metrics.chunks_dropped, 0);
    assert!(metrics.replayed_chunks >= 1);
    assert_eq!(metrics.in_flight_bytes, 0);
    drop(stream);

    assert_eq!(state.recorded_doubles_for("auth_replay"), vec![1.0, 2.0]);
    assert!(listener
        .errors()
        .iter()
        .any(|e| e.kind == V2StreamErrorKind::Auth));
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_flush_during_reconnect_backoff_waits_for_replay() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([MockAction::EndUnauthenticated, MockAction::Accept]);

    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_initial_reconnect_backoff(Duration::from_millis(120))
            .with_max_reconnect_backoff(Duration::from_millis(200)),
        Arc::clone(&listener),
    );

    let ch = ChannelDescriptor::new("flush_backoff");
    {
        let mut w = stream.double_writer(ch.clone());
        w.push(1_000_000_000_i64, 42.0);
    }
    // Give the first attempt time to hit EndUnauthenticated and enter reconnect backoff.
    tokio::time::sleep(Duration::from_millis(40)).await;
    stream.flush_async().await;

    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 1);
    assert_eq!(metrics.in_flight_bytes, 0);
    assert!(metrics.reconnects >= 1);
    drop(stream);

    assert_eq!(state.recorded_doubles_for("flush_backoff"), vec![42.0]);
    server.abort();
}

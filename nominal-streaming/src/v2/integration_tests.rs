//! End-to-end integration and fault-injection tests for the v2 gRPC `WriteStream` transport
//! against a real in-process `tonic` HTTP/2 server over `127.0.0.1:0`.

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::convert::Infallible;
use std::error::Error;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;
use std::time::Instant;

use apache_avro::types::Value as AvroValue;
use conjure_object::BearerToken;
use conjure_object::ResourceIdentifier;
use http::Request;
use http::Response;
use nominal_api::tonic::google::protobuf::Timestamp;
use nominal_api::tonic::google::rpc::Status as RpcStatus;
use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoint;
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
use crate::stream::points_len;
use crate::stream::NominalDatasetStream;
use crate::stream::NominalDatasetStreamBuilder;
use crate::stream::NominalStreamOpts;
use crate::stream::StreamBandwidthSnapshot;
use crate::types::ChannelDescriptor;
use crate::types::IntoPoints;
use crate::types::IntoTimestamp;
use crate::v2::status_details;
use crate::v2::StreamTransport;
use crate::v2::V2Compression;
use crate::v2::V2StreamError;
use crate::v2::V2StreamErrorKind;
use crate::v2::V2StreamMetricsSnapshot;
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
    /// End the stream with a `RESOURCE_EXHAUSTED` that carries neither details nor the gRPC
    /// size wording, as the transport sends for an oversized message.
    EndResourceExhaustedBare,
    /// Return a per-message `Rejected` response and keep the stream open.
    Reject { code: i32, message: String },
    /// Like [`Self::Reject`], with `google.rpc.Status` details attached.
    RejectWithDetails {
        code: Code,
        details: Vec<nominal_api::tonic::google::protobuf::Any>,
    },
    /// Hang without responding until the client cancels (triggers liveness timeout).
    Hang,
    /// End the stream with `UNAUTHENTICATED` (simulating mid-stream token expiry).
    EndUnauthenticated,
    /// End the stream with `UNAVAILABLE` without accepting the chunk.
    EndUnavailable,
    /// Acknowledge the chunk with a sequence number it was never sent with.
    AckWrongSequence,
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
    chunks_received: AtomicUsize,
    /// Channel names of every `DeclareSchemas` request received, in order.
    declarations: Mutex<Vec<Vec<String>>>,
    /// Declarations containing any of these channels are rejected with `INVALID_ARGUMENT`.
    refused_channels: Mutex<HashSet<String>>,
    /// Chunks containing any of these channels are never answered (the call hangs).
    hang_channels: Mutex<HashSet<String>>,
    /// Response headers sent on every accepted stream.
    response_headers: Mutex<Vec<(&'static str, String)>>,
    /// The next declarations are rejected with these details, one each.
    declaration_rejections: Mutex<VecDeque<DeclarationRejection>>,
    /// Encoded size of every chunk request received.
    chunk_request_bytes: Mutex<Vec<usize>>,
}

#[derive(Debug)]
struct DeclarationRejection {
    code: Code,
    details: Vec<nominal_api::tonic::google::protobuf::Any>,
    /// Whether the server keeps the schemas anyway, as when they were already in use.
    register_anyway: bool,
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

            let response_headers = state.response_headers.lock().clone();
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
                            let channels: Vec<String> =
                                decl.schemas.iter().map(|s| s.channel.clone()).collect();
                            state.declarations.lock().push(channels.clone());
                            let rejection = state.declaration_rejections.lock().pop_front();
                            if let Some(rejection) = rejection {
                                if rejection.register_anyway {
                                    for schema in decl.schemas {
                                        schemas.insert(schema.schema_id, schema);
                                    }
                                }
                                let _ = tx
                                    .send(Ok(WriteStreamResponse {
                                        response: Some(WsResponse::Rejected(Rejected {
                                            sequence_number: msg.sequence_number,
                                            status: Some(RpcStatus {
                                                code: rejection.code as i32,
                                                message: String::new(),
                                                details: rejection.details,
                                            }),
                                        })),
                                    }))
                                    .await;
                                continue;
                            }
                            let refused = {
                                let refused_channels = state.refused_channels.lock();
                                channels.iter().any(|c| refused_channels.contains(c))
                            };
                            if refused {
                                let _ = tx
                                    .send(Ok(rejected_response(
                                        msg.sequence_number,
                                        Code::InvalidArgument,
                                        "SCHEMA_INVALID",
                                    )))
                                    .await;
                                continue;
                            }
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
                            state.chunks_received.fetch_add(1, Ordering::SeqCst);
                            state
                                .chunk_request_bytes
                                .lock()
                                .push(prost::Message::encoded_len(&chunk));
                            let hangs = {
                                let hang_channels = state.hang_channels.lock();
                                chunk.channels.iter().any(|ch| {
                                    schemas
                                        .get(&ch.schema_id)
                                        .is_some_and(|s| hang_channels.contains(&s.channel))
                                })
                            };
                            let action = if hangs {
                                MockAction::Hang
                            } else {
                                state
                                    .chunk_actions
                                    .lock()
                                    .pop_front()
                                    .unwrap_or(MockAction::Accept)
                            };

                            match action {
                                MockAction::EndUnavailable => {
                                    let _ =
                                        tx.send(Err(Status::unavailable("connection reset"))).await;
                                    return;
                                }
                                MockAction::AckWrongSequence => {
                                    let _ = tx
                                        .send(Ok(WriteStreamResponse {
                                            response: Some(WsResponse::Accepted(Accepted {
                                                sequence_numbers: vec![msg.sequence_number + 99],
                                            })),
                                        }))
                                        .await;
                                    continue;
                                }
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
                                MockAction::EndResourceExhaustedBare => {
                                    let _ = tx.send(Err(Status::resource_exhausted(""))).await;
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
                                MockAction::RejectWithDetails { code, details } => {
                                    let _ = tx
                                        .send(Ok(WriteStreamResponse {
                                            response: Some(WsResponse::Rejected(Rejected {
                                                sequence_number: msg.sequence_number,
                                                status: Some(RpcStatus {
                                                    code: code as i32,
                                                    message: String::new(),
                                                    details,
                                                }),
                                            })),
                                        }))
                                        .await;
                                    continue;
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

            let mut response = tonic::Response::new(ReceiverStream::new(rx));
            for (name, value) in response_headers {
                if let Ok(value) = value.parse() {
                    response.metadata_mut().insert(name, value);
                }
            }
            Ok(response)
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
    build_v2_stream_with(base_url, v2_opts, listener, None)
}

fn build_v2_stream_with<L: NominalStreamListener + 'static>(
    base_url: &str,
    v2_opts: V2StreamOpts,
    listener: Arc<L>,
    file_fallback: Option<&Path>,
) -> NominalDatasetStream {
    let opts = NominalStreamOpts::default()
        .with_base_api_url(base_url)
        .with_max_request_delay(Duration::from_millis(20))
        .with_max_points_per_record(10_000)
        .with_transport(StreamTransport::V2Grpc)
        .with_v2_opts(v2_opts);
    let mut builder = NominalDatasetStreamBuilder::new()
        .stream_to_core(
            test_token(),
            test_dataset_rid(),
            tokio::runtime::Handle::current(),
        )
        .with_options(opts)
        .add_listener(listener);
    if let Some(path) = file_fallback {
        builder = builder.with_file_fallback(path);
    }
    builder.build()
}

/// Fast retry and reconnect settings so failure-path tests finish in milliseconds.
fn fast_retry_opts() -> V2StreamOpts {
    V2StreamOpts::default()
        .with_pool_size(1)
        .with_initial_reconnect_backoff(Duration::from_millis(5))
        .with_max_reconnect_backoff(Duration::from_millis(20))
}

fn rejected_response(sequence_number: u64, code: Code, message: &str) -> WriteStreamResponse {
    WriteStreamResponse {
        response: Some(WsResponse::Rejected(Rejected {
            sequence_number,
            status: Some(RpcStatus {
                code: code as i32,
                message: message.to_string(),
                details: Vec::new(),
            }),
        })),
    }
}

/// One decoded record of a file fallback, with union values unwrapped.
#[derive(Debug)]
struct FallbackRecord {
    channel: String,
    timestamps: Vec<i64>,
    values: Vec<AvroValue>,
    tags: HashMap<String, String>,
}

impl FallbackRecord {
    fn doubles(&self) -> Vec<f64> {
        self.values
            .iter()
            .map(|v| match v {
                AvroValue::Double(d) => *d,
                other => panic!("expected a double, got {other:?}"),
            })
            .collect()
    }
}

/// Returns the `.avro` files in `dir`. The fallback file name gets the stream's start time
/// appended, so tests look it up by extension.
fn fallback_files(dir: &Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "avro"))
        .collect()
}

/// Decodes every record of the single fallback file in `dir`.
fn read_fallback_records(dir: &Path) -> Vec<FallbackRecord> {
    let files = fallback_files(dir);
    assert_eq!(files.len(), 1, "expected one fallback file, got {files:?}");
    let reader = apache_avro::Reader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
    reader
        .map(|record| {
            let AvroValue::Record(fields) = record.unwrap() else {
                panic!("fallback entries must be records");
            };
            let fields: HashMap<String, AvroValue> = fields.into_iter().collect();
            let AvroValue::String(channel) = &fields["channel"] else {
                panic!("channel must be a string");
            };
            let AvroValue::Array(timestamps) = &fields["timestamps"] else {
                panic!("timestamps must be an array");
            };
            let AvroValue::Array(values) = &fields["values"] else {
                panic!("values must be an array");
            };
            let AvroValue::Map(tags) = &fields["tags"] else {
                panic!("tags must be a map");
            };
            FallbackRecord {
                channel: channel.clone(),
                timestamps: timestamps
                    .iter()
                    .map(|t| match t {
                        AvroValue::Long(t) => *t,
                        other => panic!("timestamps must be longs, got {other:?}"),
                    })
                    .collect(),
                values: values
                    .iter()
                    .map(|v| match v {
                        AvroValue::Union(_, inner) => (**inner).clone(),
                        other => other.clone(),
                    })
                    .collect(),
                tags: tags
                    .iter()
                    .map(|(k, v)| match v {
                        AvroValue::String(v) => (k.clone(), v.clone()),
                        other => panic!("tag values must be strings, got {other:?}"),
                    })
                    .collect(),
            }
        })
        .collect()
}

/// Polls `condition` until it holds, failing the test after five seconds.
async fn wait_until(what: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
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
async fn v2_oversized_head_is_resent_in_halves_without_losing_points() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([MockAction::EndOversized]);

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

    {
        let mut w = stream.double_writer(ChannelDescriptor::new("oversized"));
        for i in 0..25u64 {
            w.push(Duration::from_secs(1_700_000_000 + i), i as f64);
        }
    }

    stream.flush_async().await;
    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.chunks_dropped, 0);
    assert_eq!(metrics.points_acked, 25);
    let mut values = state.recorded_doubles_for("oversized");
    values.sort_by(f64::total_cmp);
    assert_eq!(values, (0..25).map(|i| i as f64).collect::<Vec<_>>());
    assert!(listener.errors().is_empty(), "{:?}", listener.errors());
    drop(stream);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_oversized_single_point_is_dropped_and_the_rest_replayed() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([MockAction::EndOversized]);

    let listener = RecordingListener::new();
    let stream = build_v2_stream(&base_url, fast_retry_opts(), Arc::clone(&listener));

    stream
        .double_writer(ChannelDescriptor::new("huge"))
        .push(Duration::from_secs(BASE_SECS), 1.0);
    stream.flush_async().await;
    stream
        .double_writer(ChannelDescriptor::new("after"))
        .push(Duration::from_secs(BASE_SECS), 2.0);
    stream.flush_async().await;

    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.chunks_dropped, 1);
    assert_eq!(state.recorded_doubles_for("after"), vec![2.0]);
    assert!(listener
        .errors()
        .iter()
        .any(|e| e.kind == V2StreamErrorKind::OversizedMessageHeadDropped));
    drop(stream);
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
async fn v2_enforces_the_configured_schema_limit_per_stream_at_push_time() {
    let (base_url, state, server) = start_mock_server().await;
    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_max_schemas_per_stream(1_000),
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

    // Rejects stream_to_file alongside stream_to_core.
    let err = NominalDatasetStreamBuilder::new()
        .stream_to_core(
            test_token(),
            test_dataset_rid(),
            tokio::runtime::Handle::current(),
        )
        .stream_to_file("/tmp/unused.avro")
        .with_options(base_opts.clone())
        .try_build()
        .err()
        .expect("v2 with stream_to_file must fail");
    assert!(err.to_string().contains("stream_to_file"));

    // Accepts file_fallback; the lazy fallback file is only created on first use.
    let dir = tempfile::tempdir().unwrap();
    let stream = NominalDatasetStreamBuilder::new()
        .stream_to_core(
            test_token(),
            test_dataset_rid(),
            tokio::runtime::Handle::current(),
        )
        .with_file_fallback(dir.path().join("fallback.avro"))
        .with_options(base_opts)
        .try_build()
        .expect("v2 with file_fallback must build");
    drop(stream);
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

/// The terminal status channel-writer sends with `reason` and optional details.
fn status_with_details(
    code: Code,
    details: Vec<nominal_api::tonic::google::protobuf::Any>,
) -> Status {
    let rpc = RpcStatus {
        code: code as i32,
        message: String::new(),
        details,
    };
    Status::with_details(code, "", prost::Message::encode_to_vec(&rpc).into())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_dataset_access_denied_rejection_fails_at_once_without_retrying() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([MockAction::RejectWithDetails {
        code: Code::PermissionDenied,
        details: vec![status_details::error_info("DATASET_ACCESS_DENIED", &[])],
    }]);
    let listener = RecordingListener::new();
    let stream = build_v2_stream(&base_url, fast_retry_opts(), Arc::clone(&listener));

    stream
        .double_writer(ChannelDescriptor::new("denied"))
        .push(Duration::from_secs(BASE_SECS), 1.0);
    stream.flush_async().await;

    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 0);
    assert_eq!(state.chunks_received.load(Ordering::SeqCst), 1);
    assert!(listener
        .errors()
        .iter()
        .any(|e| e.kind == V2StreamErrorKind::Auth && !e.affected_channels.is_empty()));
    drop(stream);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_throttled_chunk_waits_the_server_retry_delay() {
    let (base_url, state, server) = start_mock_server().await;
    let retry_delay = Duration::from_millis(400);
    state.push_chunk_actions([MockAction::RejectWithDetails {
        code: Code::ResourceExhausted,
        details: vec![
            status_details::error_info("THROTTLED", &[("limit", "INGEST_BACKPRESSURE")]),
            status_details::retry_info(retry_delay),
        ],
    }]);
    let stream = build_v2_stream(&base_url, fast_retry_opts(), RecordingListener::new());

    let started = Instant::now();
    stream
        .double_writer(ChannelDescriptor::new("throttled"))
        .push(Duration::from_secs(BASE_SECS), 1.0);
    stream.flush_async().await;

    assert!(started.elapsed() >= retry_delay, "{:?}", started.elapsed());
    assert_eq!(stream.v2_metrics().unwrap().points_acked, 1);
    assert_eq!(state.chunks_received.load(Ordering::SeqCst), 2);
    drop(stream);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_throttled_columns_are_held_while_the_rest_of_the_chunk_is_sent() {
    let (base_url, state, server) = start_mock_server().await;
    let retry_delay = Duration::from_secs(1);
    state.push_chunk_actions([MockAction::RejectWithDetails {
        code: Code::ResourceExhausted,
        details: vec![
            status_details::error_info("THROTTLED", &[("limit", "NEW_CHANNEL_CREATION")]),
            status_details::retry_info(retry_delay),
            status_details::bad_request(&["chunk.channels[1]"]),
        ],
    }]);
    let stream = build_v2_stream(&base_url, fast_retry_opts(), RecordingListener::new());

    let started = Instant::now();
    stream
        .double_writer(ChannelDescriptor::new("existing"))
        .push(Duration::from_secs(BASE_SECS), 1.0);
    stream
        .double_writer(ChannelDescriptor::new("new"))
        .push(Duration::from_secs(BASE_SECS), 2.0);
    while state.recorded_doubles_for("existing").is_empty() {
        assert!(
            started.elapsed() < retry_delay,
            "existing column waited out the throttle"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(state.recorded_doubles_for("new").is_empty());

    stream.flush_async().await;

    assert!(started.elapsed() >= retry_delay, "{:?}", started.elapsed());
    assert_eq!(state.recorded_doubles_for("existing"), vec![1.0]);
    assert_eq!(state.recorded_doubles_for("new"), vec![2.0]);
    assert_eq!(state.chunks_received.load(Ordering::SeqCst), 3);
    assert_eq!(stream.v2_metrics().unwrap().points_acked, 2);
    drop(stream);
    server.abort();
}

fn declarations_of(state: &MockServerState, channel: &str) -> usize {
    state
        .declarations
        .lock()
        .iter()
        .filter(|declared| declared.iter().any(|name| name == channel))
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_invalid_column_is_dropped_and_refused_while_the_rest_is_resent() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([MockAction::RejectWithDetails {
        code: Code::InvalidArgument,
        details: vec![status_details::bad_request_with_reasons(&[(
            "chunk.channels[1]",
            "CHANNEL_TYPE_MISMATCH",
        )])],
    }]);
    let listener = RecordingListener::new();
    let stream = build_v2_stream(&base_url, fast_retry_opts(), Arc::clone(&listener));

    stream
        .double_writer(ChannelDescriptor::new("good"))
        .push(Duration::from_secs(BASE_SECS), 1.0);
    stream
        .double_writer(ChannelDescriptor::new("mistyped"))
        .push(Duration::from_secs(BASE_SECS), 2.0);
    stream.flush_async().await;
    stream
        .double_writer(ChannelDescriptor::new("mistyped"))
        .push(Duration::from_secs(BASE_SECS + 1), 3.0);
    stream.flush_async().await;

    assert_eq!(state.recorded_doubles_for("good"), vec![1.0]);
    assert!(state.recorded_doubles_for("mistyped").is_empty());
    assert_eq!(declarations_of(&state, "mistyped"), 1);
    assert_eq!(state.chunks_received.load(Ordering::SeqCst), 2);
    assert!(listener.errors().iter().any(|e| {
        e.kind == V2StreamErrorKind::ServerRejected
            && e.affected_channels
                .iter()
                .all(|c| c.channel.name == "mistyped")
    }));
    drop(stream);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_invalid_points_are_dropped_and_the_rest_of_their_column_is_resent() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([MockAction::RejectWithDetails {
        code: Code::InvalidArgument,
        details: vec![status_details::bad_request(&[
            "chunk.channels[0].points.axes.time.timestamps[1]",
        ])],
    }]);
    let stream = build_v2_stream(&base_url, fast_retry_opts(), RecordingListener::new());

    let mut writer = stream.double_writer(ChannelDescriptor::new("mostly_valid"));
    for (offset, value) in [1.0, 2.0, 3.0].into_iter().enumerate() {
        writer.push(Duration::from_secs(BASE_SECS + offset as u64), value);
    }
    drop(writer);
    stream.flush_async().await;

    assert_eq!(state.recorded_doubles_for("mostly_valid"), vec![1.0, 3.0]);
    assert_eq!(stream.v2_metrics().unwrap().points_acked, 2);
    drop(stream);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_column_rejected_as_undeclared_is_declared_again_and_resent() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([MockAction::RejectWithDetails {
        code: Code::InvalidArgument,
        details: vec![status_details::bad_request_with_reasons(&[(
            "chunk.channels[0]",
            "SCHEMA_NOT_DECLARED",
        )])],
    }]);
    let stream = build_v2_stream(&base_url, fast_retry_opts(), RecordingListener::new());

    stream
        .double_writer(ChannelDescriptor::new("forgotten"))
        .push(Duration::from_secs(BASE_SECS), 1.0);
    stream.flush_async().await;

    assert_eq!(state.recorded_doubles_for("forgotten"), vec![1.0]);
    assert_eq!(declarations_of(&state, "forgotten"), 2);
    drop(stream);
    server.abort();
}

const NEW_SERVER_HEADERS: [(&str, &str); 2] = [
    ("x-nominal-max-message-bytes", "52428800"),
    ("x-nominal-max-schema-bytes", "8388608"),
];

fn advertise_limits(state: &MockServerState, headers: &[(&'static str, &str)]) {
    *state.response_headers.lock() = headers
        .iter()
        .map(|(name, value)| (*name, value.to_string()))
        .collect();
}

async fn wait_for_doubles(state: &MockServerState, channel: &str, expected: &[f64]) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while state.recorded_doubles_for(channel) != expected {
        assert!(
            Instant::now() < deadline,
            "{channel} recorded {:?}",
            state.recorded_doubles_for(channel)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_chunks_shrink_to_the_advertised_max_message_bytes() {
    const ADVERTISED_MAX_MESSAGE_BYTES: usize = 300;
    let (base_url, state, server) = start_mock_server().await;
    advertise_limits(
        &state,
        &[(
            "x-nominal-max-message-bytes",
            &ADVERTISED_MAX_MESSAGE_BYTES.to_string(),
        )],
    );
    let stream = build_v2_stream(&base_url, fast_retry_opts(), RecordingListener::new());

    stream
        .double_writer(ChannelDescriptor::new("limited"))
        .push(Duration::from_secs(BASE_SECS), 0.0);
    stream.flush_async().await;
    {
        let mut writer = stream.double_writer(ChannelDescriptor::new("limited"));
        for i in 1..200u64 {
            writer.push(Duration::from_secs(BASE_SECS + i), i as f64);
        }
    }
    stream.flush_async().await;

    assert_eq!(state.recorded_doubles_for("limited").len(), 200);
    let sizes = state.chunk_request_bytes.lock().clone();
    assert!(sizes.len() > 2, "{sizes:?}");
    assert!(
        sizes[1..]
            .iter()
            .all(|&bytes| bytes <= ADVERTISED_MAX_MESSAGE_BYTES),
        "{sizes:?}"
    );
    drop(stream);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_bare_resource_exhausted_from_a_new_server_splits_the_head() {
    let (base_url, state, server) = start_mock_server().await;
    advertise_limits(&state, &NEW_SERVER_HEADERS);
    state.push_chunk_actions([MockAction::EndResourceExhaustedBare]);
    let stream = build_v2_stream(&base_url, fast_retry_opts(), RecordingListener::new());

    {
        let mut writer = stream.double_writer(ChannelDescriptor::new("big"));
        for i in 0..10u64 {
            writer.push(Duration::from_secs(BASE_SECS + i), i as f64);
        }
    }
    stream.flush_async().await;

    assert_eq!(state.chunks_received.load(Ordering::SeqCst), 3);
    assert_eq!(state.recorded_doubles_for("big").len(), 10);
    drop(stream);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_bare_resource_exhausted_from_an_old_server_replays_the_head_whole() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([MockAction::EndResourceExhaustedBare]);
    let stream = build_v2_stream(&base_url, fast_retry_opts(), RecordingListener::new());

    {
        let mut writer = stream.double_writer(ChannelDescriptor::new("big"));
        for i in 0..10u64 {
            writer.push(Duration::from_secs(BASE_SECS + i), i as f64);
        }
    }
    stream.flush_async().await;

    assert_eq!(state.chunks_received.load(Ordering::SeqCst), 2);
    assert_eq!(state.recorded_doubles_for("big").len(), 10);
    drop(stream);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_schema_ids_already_in_use_are_not_declared_again() {
    let (base_url, state, server) = start_mock_server().await;
    state
        .declaration_rejections
        .lock()
        .push_back(DeclarationRejection {
            code: Code::InvalidArgument,
            details: vec![
                status_details::error_info("SCHEMA_ID_IN_USE", &[]),
                status_details::bad_request(&["declare_schemas.schemas[0]"]),
            ],
            register_anyway: true,
        });
    let stream = build_v2_stream(&base_url, fast_retry_opts(), RecordingListener::new());

    stream
        .double_writer(ChannelDescriptor::new("held"))
        .push(Duration::from_secs(BASE_SECS), 1.0);
    stream
        .double_writer(ChannelDescriptor::new("fresh"))
        .push(Duration::from_secs(BASE_SECS), 2.0);
    stream.flush_async().await;

    assert_eq!(declarations_of(&state, "held"), 1);
    assert_eq!(declarations_of(&state, "fresh"), 2);
    assert_eq!(state.recorded_doubles_for("held"), vec![1.0]);
    assert_eq!(state.recorded_doubles_for("fresh"), vec![2.0]);
    assert_eq!(state.undeclared_schema_violations.load(Ordering::SeqCst), 0);
    drop(stream);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_schemas_over_the_server_schema_budget_move_to_another_stream() {
    let (base_url, state, server) = start_mock_server().await;
    state
        .declaration_rejections
        .lock()
        .push_back(DeclarationRejection {
            code: Code::ResourceExhausted,
            details: vec![status_details::error_info(
                "SCHEMA_LIMIT_EXCEEDED",
                &[("maxSchemaBytes", "8388608"), ("schemaBytes", "8388608")],
            )],
            register_anyway: false,
        });
    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        fast_retry_opts().with_pool_size(2),
        Arc::clone(&listener),
    );

    stream
        .double_writer(ChannelDescriptor::new("first"))
        .push(Duration::from_secs(BASE_SECS), 1.0);
    stream
        .double_writer(ChannelDescriptor::new("second"))
        .push(Duration::from_secs(BASE_SECS), 2.0);
    stream.flush_async().await;
    wait_for_doubles(&state, "first", &[1.0]).await;
    wait_for_doubles(&state, "second", &[2.0]).await;

    assert_eq!(state.streams_opened.load(Ordering::SeqCst), 2);
    assert!(listener.errors().is_empty(), "{:?}", listener.errors());
    drop(stream);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_stream_throttled_at_open_reconnects_after_the_server_retry_delay() {
    let (base_url, state, server) = start_mock_server().await;
    let retry_delay = Duration::from_millis(400);
    state.open_errors.lock().push_back(status_with_details(
        Code::ResourceExhausted,
        vec![
            status_details::error_info("THROTTLED", &[("limit", "SERVER_INFLIGHT")]),
            status_details::retry_info(retry_delay),
        ],
    ));
    let stream = build_v2_stream(&base_url, fast_retry_opts(), RecordingListener::new());

    let started = Instant::now();
    stream
        .double_writer(ChannelDescriptor::new("inflight"))
        .push(Duration::from_secs(BASE_SECS), 1.0);
    stream.flush_async().await;

    assert!(started.elapsed() >= retry_delay, "{:?}", started.elapsed());
    assert_eq!(stream.v2_metrics().unwrap().points_acked, 1);
    assert_eq!(state.streams_opened.load(Ordering::SeqCst), 2);
    drop(stream);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_lifetime_expiry_reconnects_without_backoff_even_before_a_chunk_is_accepted() {
    let (base_url, state, server) = start_mock_server().await;
    state.open_errors.lock().push_back(status_with_details(
        Code::ResourceExhausted,
        vec![status_details::error_info("STREAM_LIFETIME_EXPIRED", &[])],
    ));
    let backoff = Duration::from_secs(5);
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_initial_reconnect_backoff(backoff)
            .with_max_reconnect_backoff(backoff),
        RecordingListener::new(),
    );

    let started = Instant::now();
    stream
        .double_writer(ChannelDescriptor::new("rotated"))
        .push(Duration::from_secs(BASE_SECS), 1.0);
    stream.flush_async().await;

    assert!(started.elapsed() < backoff / 2, "{:?}", started.elapsed());
    assert_eq!(stream.v2_metrics().unwrap().points_acked, 1);
    drop(stream);
    server.abort();
}

fn throttled() -> MockAction {
    MockAction::Reject {
        code: Code::ResourceExhausted as i32,
        message: "rate limited".to_string(),
    }
}

const BASE_SECS: u64 = 1_700_000_000;

fn nanos_at(secs_offset: u64) -> i64 {
    (BASE_SECS + secs_offset) as i64 * 1_000_000_000
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_spills_to_file_fallback_once_throttle_retries_are_exhausted() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions(vec![throttled(); 3]);
    let dir = tempfile::tempdir().unwrap();
    let listener = RecordingListener::new();
    let stream = build_v2_stream_with(
        &base_url,
        fast_retry_opts().with_max_chunk_retries(2),
        Arc::clone(&listener),
        Some(&dir.path().join("fallback.avro")),
    );

    {
        let mut w =
            stream.double_writer(ChannelDescriptor::with_tags("throttled", [("unit", "c")]));
        for i in 0..5u64 {
            w.push(Duration::from_secs(BASE_SECS + i), i as f64 * 0.5);
        }
    }
    stream.flush_async().await;

    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(
        state.chunks_received.load(Ordering::SeqCst),
        3,
        "one attempt plus max_chunk_retries"
    );
    assert_eq!(metrics.points_acked, 0);
    assert_eq!(metrics.points_spilled_to_fallback, 5);
    assert_eq!(metrics.points_rejected, 0);
    assert_eq!(metrics.in_flight_bytes, 0);
    let bandwidth = stream.bandwidth_snapshot();
    assert_eq!(bandwidth.points_spilled_to_fallback, 5);
    assert_eq!(bandwidth.points_failed, 0);
    assert_eq!(
        state.streams_opened.load(Ordering::SeqCst),
        1,
        "per-message throttling must not reconnect"
    );
    drop(stream);

    let records = read_fallback_records(dir.path());
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].channel, "throttled");
    assert_eq!(
        records[0].tags,
        HashMap::from([("unit".to_string(), "c".to_string())])
    );
    assert_eq!(
        records[0].timestamps,
        (0..5).map(nanos_at).collect::<Vec<_>>()
    );
    assert_eq!(records[0].doubles(), vec![0.0, 0.5, 1.0, 1.5, 2.0]);

    let errors = listener.errors();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0].kind, V2StreamErrorKind::ServerRejected);
    assert_eq!(errors[0].status_code, Some(Code::ResourceExhausted as i32));
    assert_eq!(errors[0].total_affected_points(), 5);
    assert!(errors[0].spilled_to_fallback);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_transient_throttle_recovers_without_touching_file_fallback() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([throttled(), throttled()]);
    let dir = tempfile::tempdir().unwrap();
    let listener = RecordingListener::new();
    let stream = build_v2_stream_with(
        &base_url,
        fast_retry_opts().with_max_chunk_retries(3),
        Arc::clone(&listener),
        Some(&dir.path().join("fallback.avro")),
    );

    {
        let mut w = stream.double_writer(ChannelDescriptor::new("recovers"));
        for i in 0..5u64 {
            w.push(Duration::from_secs(BASE_SECS + i), i as f64);
        }
    }
    stream.flush_async().await;

    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 5);
    assert_eq!(metrics.points_spilled_to_fallback, 0);
    assert_eq!(metrics.points_rejected, 0);
    assert_eq!(state.chunks_received.load(Ordering::SeqCst), 3);
    drop(stream);

    assert_eq!(
        state.recorded_doubles_for("recovers"),
        vec![0.0, 1.0, 2.0, 3.0, 4.0]
    );
    assert!(listener.errors().is_empty());
    assert!(
        fallback_files(dir.path()).is_empty(),
        "the fallback file must only be created when something is spilled"
    );
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_close_timeout_spills_unacked_and_buffered_points_without_hanging() {
    let (base_url, state, server) = start_mock_server().await;
    state.hang_channels.lock().insert("stuck".to_string());
    let dir = tempfile::tempdir().unwrap();
    let listener = RecordingListener::new();
    let stream = build_v2_stream_with(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_max_chunk_bytes(256)
            .with_global_byte_budget(1024 * 1024)
            .with_close_timeout(Duration::from_millis(200)),
        Arc::clone(&listener),
        Some(&dir.path().join("fallback.avro")),
    );

    let ch = ChannelDescriptor::new("stuck");
    {
        let mut w = stream.double_writer(ch.clone());
        for i in 0..25u64 {
            w.push(Duration::from_secs(BASE_SECS + i), i as f64);
        }
    }
    let started = Instant::now();
    assert!(
        !stream
            .flush_async_with_timeout(Duration::from_millis(150))
            .await,
        "flush must report that the server never acknowledged"
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    // Still buffered (never drained into a chunk) when the stream is dropped.
    {
        let mut w = stream.double_writer(ch);
        for i in 25..30u64 {
            w.push(Duration::from_secs(BASE_SECS + i), i as f64);
        }
    }

    let started = Instant::now();
    drop(stream);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "drop must give up after close_timeout, took {:?}",
        started.elapsed()
    );

    let records = read_fallback_records(dir.path());
    assert!(records.iter().all(|r| r.channel == "stuck"));
    let mut spilled: Vec<(i64, f64)> = records
        .iter()
        .flat_map(|r| r.timestamps.iter().copied().zip(r.doubles()))
        .collect();
    spilled.sort_by_key(|(ts, _)| *ts);
    assert_eq!(
        spilled,
        (0..30u64)
            .map(|i| (nanos_at(i), i as f64))
            .collect::<Vec<_>>()
    );

    let errors = listener.errors();
    assert!(errors
        .iter()
        .all(|e| e.kind == V2StreamErrorKind::CloseTimeout && e.spilled_to_fallback));
    assert_eq!(
        errors
            .iter()
            .map(V2StreamError::total_affected_points)
            .sum::<usize>(),
        30
    );
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_unimplemented_stops_without_retrying_and_spills_all_point_types() {
    let (base_url, state, server) = start_mock_server().await;
    state
        .open_errors
        .lock()
        .push_back(Status::unimplemented("Method not found: WriteStream"));
    let dir = tempfile::tempdir().unwrap();
    let listener = RecordingListener::new();
    let stream = build_v2_stream_with(
        &base_url,
        fast_retry_opts(),
        Arc::clone(&listener),
        Some(&dir.path().join("fallback.avro")),
    );

    let ts = Duration::from_secs(BASE_SECS);
    {
        let mut w = stream.double_writer(ChannelDescriptor::with_tags("temp", [("unit", "c")]));
        w.push(ts, 1.5);
        w.push(ts + Duration::from_secs(1), -2.0);
    }
    stream
        .integer_writer(ChannelDescriptor::new("count"))
        .push(ts, -42);
    stream
        .uint64_writer(ChannelDescriptor::new("seq_u64"))
        .push(ts, u64::MAX);
    stream
        .string_writer(ChannelDescriptor::new("mode"))
        .push(ts, "nominal");
    stream
        .struct_writer(ChannelDescriptor::new("meta"))
        .push(ts, r#"{"ok":true}"#);
    stream
        .double_array_writer(ChannelDescriptor::new("vec_f64"))
        .push(ts, vec![1.0, 2.0]);
    stream
        .string_array_writer(ChannelDescriptor::new("vec_str"))
        .push(ts, ["a", "b"]);

    assert!(
        stream
            .flush_async_with_timeout(Duration::from_secs(2))
            .await,
        "UNIMPLEMENTED must resolve outstanding points instead of retrying"
    );
    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_spilled_to_fallback, 8);
    assert_eq!(metrics.points_acked, 0);
    assert_eq!(metrics.points_rejected, 0);
    drop(stream);

    assert_eq!(
        state.streams_opened.load(Ordering::SeqCst),
        1,
        "an UNIMPLEMENTED call must not be reopened"
    );
    assert_eq!(state.chunks_received.load(Ordering::SeqCst), 0);
    let errors = listener.errors();
    assert!(!errors.is_empty());
    assert!(errors
        .iter()
        .all(|e| e.kind == V2StreamErrorKind::StreamEnded
            && e.status_code == Some(Code::Unimplemented as i32)
            && e.spilled_to_fallback));

    let records: HashMap<String, FallbackRecord> = read_fallback_records(dir.path())
        .into_iter()
        .map(|r| (r.channel.clone(), r))
        .collect();
    assert_eq!(records.len(), 7, "{records:?}");
    let t0 = nanos_at(0);
    let temp = &records["temp"];
    assert_eq!(temp.timestamps, vec![t0, nanos_at(1)]);
    assert_eq!(temp.doubles(), vec![1.5, -2.0]);
    assert_eq!(temp.tags.get("unit").map(String::as_str), Some("c"));

    let single = |channel: &str| {
        let record = &records[channel];
        assert_eq!(record.timestamps, vec![t0], "{channel}");
        assert!(record.tags.is_empty(), "{channel}");
        assert_eq!(record.values.len(), 1, "{channel}");
        record.values[0].clone()
    };
    let items = |values: Vec<AvroValue>| {
        AvroValue::Record(vec![("items".to_string(), AvroValue::Array(values))])
    };
    assert_eq!(single("count"), AvroValue::Long(-42));
    // The v1 Avro schema has no unsigned type, so u64 values are stored bit-for-bit as longs.
    assert_eq!(single("seq_u64"), AvroValue::Long(u64::MAX as i64));
    assert_eq!(single("mode"), AvroValue::String("nominal".to_string()));
    assert_eq!(
        single("meta"),
        AvroValue::Record(vec![(
            "json".to_string(),
            AvroValue::String(r#"{"ok":true}"#.to_string())
        )])
    );
    assert_eq!(
        single("vec_f64"),
        items(vec![AvroValue::Double(1.0), AvroValue::Double(2.0)])
    );
    assert_eq!(
        single("vec_str"),
        items(vec![
            AvroValue::String("a".to_string()),
            AvroValue::String("b".to_string())
        ])
    );
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_permission_denied_retries_are_bounded_then_spill_to_fallback() {
    let (base_url, state, server) = start_mock_server().await;
    let denied = MockAction::Reject {
        code: Code::PermissionDenied as i32,
        message: "no write access to dataset".to_string(),
    };
    state.push_chunk_actions(vec![denied; 3]);
    let dir = tempfile::tempdir().unwrap();
    let listener = RecordingListener::new();
    let stream = build_v2_stream_with(
        &base_url,
        fast_retry_opts().with_max_chunk_retries(2),
        Arc::clone(&listener),
        Some(&dir.path().join("fallback.avro")),
    );

    {
        let mut w = stream.double_writer(ChannelDescriptor::new("denied"));
        for i in 0..3u64 {
            w.push(Duration::from_secs(BASE_SECS + i), i as f64);
        }
    }
    assert!(
        stream
            .flush_async_with_timeout(Duration::from_secs(2))
            .await,
        "auth failures must stop after max_chunk_retries"
    );
    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 0);
    assert_eq!(metrics.points_spilled_to_fallback, 3);
    assert_eq!(metrics.points_rejected, 0);
    drop(stream);

    // Each auth failure replays on a new call; nothing is retried after the third.
    assert_eq!(state.chunks_received.load(Ordering::SeqCst), 3);
    assert_eq!(state.streams_opened.load(Ordering::SeqCst), 3);
    let errors = listener.errors();
    assert!(errors.iter().all(|e| e.kind == V2StreamErrorKind::Auth));
    assert!(
        errors
            .iter()
            .any(|e| e.spilled_to_fallback && e.total_affected_points() == 3),
        "{errors:?}"
    );
    let records = read_fallback_records(dir.path());
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].doubles(), vec![0.0, 1.0, 2.0]);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_isolates_refused_schema_and_never_declares_it_again() {
    let (base_url, state, server) = start_mock_server().await;
    state.refused_channels.lock().insert("bad_ch".to_string());
    let listener = RecordingListener::new();
    // A long batching delay keeps the channels buffered together until the flush, so `bad_ch`
    // is first declared in a batch with healthy schemas. The assertions below hold for any chunk
    // boundaries, so they do not depend on that timing.
    let opts = NominalStreamOpts::default()
        .with_base_api_url(&base_url)
        .with_max_request_delay(Duration::from_secs(3600))
        .with_transport(StreamTransport::V2Grpc)
        .with_v2_opts(fast_retry_opts());
    let stream = NominalDatasetStreamBuilder::new()
        .stream_to_core(
            test_token(),
            test_dataset_rid(),
            tokio::runtime::Handle::current(),
        )
        .with_options(opts)
        .add_listener(Arc::clone(&listener) as Arc<dyn NominalStreamListener>)
        .build();
    // Let the stream task finish its startup batching tick and the flush wake-up before
    // buffering, so the three channels very likely share one chunk.
    stream.flush_async().await;
    tokio::time::sleep(Duration::from_millis(20)).await;

    let ts = Duration::from_secs(BASE_SECS);
    for name in ["good_a", "bad_ch", "good_b"] {
        stream
            .double_writer(ChannelDescriptor::new(name))
            .push(ts, 1.0);
    }
    stream.flush_async().await;

    let phase_one = stream.v2_metrics().unwrap();
    // Only the chunk carrying `bad_ch` is given up on; it is reported, never retried.
    assert!(phase_one.points_server_rejected >= 1);
    assert_eq!(phase_one.points_acked + phase_one.points_server_rejected, 3);
    assert!(listener
        .errors()
        .iter()
        .any(|e| e.kind == V2StreamErrorKind::DeclarationRejected
            && e.affected_channels
                .iter()
                .any(|c| c.channel.name == "bad_ch")));

    // `good_a` and `good_b` stay usable; `bad_ch` is now rejected at enqueue time.
    let phase_one_declarations = state.declarations.lock().len();
    for (name, value) in [("good_a", 2.0), ("bad_ch", 2.0), ("good_b", 3.0)] {
        stream
            .double_writer(ChannelDescriptor::new(name))
            .push(ts + Duration::from_secs(1), value);
    }
    stream.flush_async().await;

    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, phase_one.points_acked + 2);
    assert_eq!(metrics.points_client_rejected, 1);
    drop(stream);

    assert!(state.recorded_doubles_for("good_a").ends_with(&[2.0]));
    assert!(state.recorded_doubles_for("good_b").ends_with(&[3.0]));
    assert!(state.recorded_doubles_for("bad_ch").is_empty());
    assert_eq!(state.undeclared_schema_violations.load(Ordering::SeqCst), 0);

    let declarations = state.declarations.lock().clone();
    // The batch holding `bad_ch` was rejected as a whole...
    let batch = declarations
        .iter()
        .position(|d| d.len() > 1 && d.iter().any(|c| c == "bad_ch"))
        .unwrap_or_else(|| panic!("expected a multi-schema batch with bad_ch: {declarations:?}"));
    // ...then every schema in it was declared alone, so only `bad_ch` was refused.
    for channel in &declarations[batch] {
        assert!(
            declarations[batch + 1..]
                .iter()
                .any(|d| d.len() == 1 && &d[0] == channel),
            "{channel} must be declared alone after the batch failed: {declarations:?}"
        );
    }
    assert_eq!(
        declarations
            .iter()
            .filter(|d| d.len() == 1 && d[0] == "bad_ch")
            .count(),
        1,
        "a refused schema must never be declared again: {declarations:?}"
    );
    assert!(
        declarations[phase_one_declarations..]
            .iter()
            .all(|d| !d.iter().any(|c| c == "bad_ch")),
        "{declarations:?}"
    );
    let client_rejected = listener.errors().into_iter().any(|e| {
        e.kind == V2StreamErrorKind::DeclarationRejected
            && e.status_code.is_none()
            && e.affected_channels[0].channel.name == "bad_ch"
            && e.total_affected_points() == 1
    });
    assert!(client_rejected);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_reconnects_immediately_only_after_an_accepted_chunk() {
    // Calls that end before accepting any chunk back off between attempts.
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([
        MockAction::EndUnavailable,
        MockAction::EndUnavailable,
        MockAction::EndUnavailable,
    ]);
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_initial_reconnect_backoff(Duration::from_millis(60))
            .with_max_reconnect_backoff(Duration::from_millis(60)),
        RecordingListener::new(),
    );
    stream
        .double_writer(ChannelDescriptor::new("flaky"))
        .push(Duration::from_secs(BASE_SECS), 1.0);
    let started = Instant::now();
    assert!(
        stream
            .flush_async_with_timeout(Duration::from_secs(5))
            .await
    );
    let elapsed = started.elapsed();
    assert_eq!(stream.v2_metrics().unwrap().points_acked, 1);
    drop(stream);
    assert_eq!(state.streams_opened.load(Ordering::SeqCst), 4);
    // Three jittered backoffs of at least half of 60 ms each.
    assert!(
        elapsed >= Duration::from_millis(90),
        "reconnects must back off when no chunk was accepted, took {elapsed:?}"
    );
    assert_eq!(state.recorded_doubles_for("flaky"), vec![1.0]);
    server.abort();

    // A call that accepted a chunk before draining reconnects without the (long) backoff.
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([MockAction::AcceptThenDrain]);
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_initial_reconnect_backoff(Duration::from_secs(2))
            .with_max_reconnect_backoff(Duration::from_secs(2)),
        RecordingListener::new(),
    );
    let ch = ChannelDescriptor::new("draining");
    stream
        .double_writer(ch.clone())
        .push(Duration::from_secs(BASE_SECS), 1.0);
    stream.flush_async().await;
    stream
        .double_writer(ch)
        .push(Duration::from_secs(BASE_SECS + 1), 2.0);
    assert!(
        stream
            .flush_async_with_timeout(Duration::from_millis(900))
            .await,
        "a drained call that accepted a chunk must reconnect immediately"
    );
    assert_eq!(stream.v2_metrics().unwrap().points_acked, 2);
    drop(stream);
    assert_eq!(state.streams_opened.load(Ordering::SeqCst), 2);
    assert_eq!(state.recorded_doubles_for("draining"), vec![1.0, 2.0]);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_out_of_order_ack_reconnects_and_replays_without_loss() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([MockAction::AckWrongSequence]);
    let listener = RecordingListener::new();
    let stream = build_v2_stream(&base_url, fast_retry_opts(), Arc::clone(&listener));

    {
        let mut w = stream.double_writer(ChannelDescriptor::new("ordered"));
        for i in 0..3u64 {
            w.push(Duration::from_secs(BASE_SECS + i), i as f64);
        }
    }
    assert!(
        stream
            .flush_async_with_timeout(Duration::from_secs(5))
            .await
    );

    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 3);
    assert_eq!(metrics.points_rejected, 0);
    assert_eq!(metrics.reconnects, 1);
    assert!(metrics.replayed_chunks >= 1);
    drop(stream);

    assert_eq!(state.streams_opened.load(Ordering::SeqCst), 2);
    assert_eq!(state.recorded_doubles_for("ordered"), vec![0.0, 1.0, 2.0]);
    // The replay redeclared its schema on the new call.
    assert_eq!(state.undeclared_schema_violations.load(Ordering::SeqCst), 0);
    assert_eq!(state.declarations.lock().len(), 2);
    assert!(listener.errors().is_empty());
    server.abort();
}

#[derive(Debug, Default)]
struct PanickingListener {
    calls: AtomicUsize,
}

impl NominalStreamListener for PanickingListener {
    fn on_error(&self, _error: &dyn Error, _request: &WriteRequestNominal) {}

    fn on_v2_error(&self, _error: &V2StreamError) {
        self.calls.fetch_add(1, Ordering::SeqCst);
        panic!("listener bug");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_panicking_listener_does_not_strand_stream_or_leak_budget() {
    let (base_url, state, server) = start_mock_server().await;
    state.push_chunk_actions([MockAction::Reject {
        code: Code::InvalidArgument as i32,
        message: "CHANNEL_TYPE_MISMATCH".to_string(),
    }]);
    let listener = Arc::new(PanickingListener::default());
    let stream = build_v2_stream_with(&base_url, fast_retry_opts(), Arc::clone(&listener), None);

    let ch = ChannelDescriptor::new("panicky");
    // Client-side rejection notifies the listener on the producer thread.
    stream
        .double_writer(ChannelDescriptor::new(""))
        .push(Duration::from_secs(BASE_SECS), 0.0);
    // Server-side rejection notifies the listener on the stream task.
    stream
        .double_writer(ch.clone())
        .push(Duration::from_secs(BASE_SECS), 1.0);
    assert!(
        stream
            .flush_async_with_timeout(Duration::from_secs(5))
            .await
    );
    stream
        .double_writer(ch)
        .push(Duration::from_secs(BASE_SECS + 1), 2.0);
    assert!(
        stream
            .flush_async_with_timeout(Duration::from_secs(5))
            .await,
        "the stream task must survive a panicking listener"
    );

    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 1);
    assert_eq!(metrics.points_rejected, 2);
    assert_eq!(metrics.in_flight_bytes, 0);
    drop(stream);

    assert_eq!(listener.calls.load(Ordering::SeqCst), 2);
    assert_eq!(state.recorded_doubles_for("panicky"), vec![2.0]);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_stalled_stream_does_not_block_other_streams_in_the_pool() {
    let (base_url, state, server) = start_mock_server().await;
    state.hang_channels.lock().insert("stalled".to_string());
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(2)
            .with_max_schemas_per_stream(1)
            .with_max_in_flight_per_stream(1)
            .with_max_ready_chunks_per_stream(1)
            .with_close_timeout(Duration::from_millis(200)),
        RecordingListener::new(),
    );

    // One schema per stream, so `stalled` and `flowing` get their own streams.
    for i in 0..5u64 {
        let ts = Duration::from_secs(BASE_SECS + i);
        stream
            .double_writer(ChannelDescriptor::new("stalled"))
            .push(ts, i as f64);
        stream
            .double_writer(ChannelDescriptor::new("flowing"))
            .push(ts, i as f64);
        let expected = i as usize + 1;
        wait_until("the healthy stream to keep delivering", || {
            state.recorded_doubles_for("flowing").len() == expected
        })
        .await;
    }

    assert!(
        !stream
            .flush_async_with_timeout(Duration::from_millis(100))
            .await
    );
    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 5);
    assert!(state.recorded_doubles_for("stalled").is_empty());
    drop(stream);

    assert_eq!(
        state.recorded_doubles_for("flowing"),
        vec![0.0, 1.0, 2.0, 3.0, 4.0]
    );
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_per_stream_budget_isolates_healthy_streams_when_stalled_stream_is_full() {
    let (base_url, state, server) = start_mock_server().await;
    state.hang_channels.lock().insert("stalled".to_string());
    // 2 streams with 4 KiB total budget => 2 KiB per stream.
    let stream = Arc::new(build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(2)
            .with_max_schemas_per_stream(1)
            .with_max_chunk_bytes(1024)
            .with_global_byte_budget(4096)
            .with_max_in_flight_per_stream(1)
            .with_max_ready_chunks_per_stream(1)
            .with_liveness_timeout(Duration::from_millis(250))
            .with_initial_reconnect_backoff(Duration::from_millis(10))
            .with_max_reconnect_backoff(Duration::from_millis(20))
            .with_close_timeout(Duration::from_millis(200)),
        RecordingListener::new(),
    ));

    // One schema per stream, so the two channels land on streams 0 and 1.
    stream
        .double_writer(ChannelDescriptor::new("stalled"))
        .push(Duration::from_secs(BASE_SECS), 0.0);
    stream
        .double_writer(ChannelDescriptor::new("flowing"))
        .push(Duration::from_secs(BASE_SECS), 0.0);
    wait_until("initial flowing point acked", || {
        state.recorded_doubles_for("flowing").len() == 1
    })
    .await;

    // Flood the stalled stream on a background thread until it blocks on its own per-stream budget.
    let stalled_stream = Arc::clone(&stream);
    let stalled_pushed = Arc::new(AtomicUsize::new(0));
    let stalled_pushed_clone = Arc::clone(&stalled_pushed);
    let stop_stalled = Arc::new(AtomicBool::new(false));
    let stop_stalled_clone = Arc::clone(&stop_stalled);
    let stalled_producer = tokio::task::spawn_blocking(move || {
        let ch = ChannelDescriptor::new("stalled");
        for batch in 1..200u64 {
            if stop_stalled_clone.load(Ordering::SeqCst) {
                break;
            }
            let mut w = stalled_stream.double_writer(ch.clone());
            for j in 0..30u64 {
                w.push(Duration::from_secs(BASE_SECS + batch * 100 + j), j as f64);
            }
            drop(w);
            stalled_pushed_clone.fetch_add(1, Ordering::SeqCst);
        }
    });

    // Wait until the stalled producer stops making progress (blocked on stream 0's 2 KiB budget).
    tokio::time::sleep(Duration::from_millis(120)).await;
    let pushed_before = stalled_pushed.load(Ordering::SeqCst);
    assert!(
        pushed_before > 0 && pushed_before < 199,
        "stalled producer should block on its own per-stream budget, pushed {pushed_before}"
    );

    // Pushing to the healthy stream must NOT block even while stream 0's budget is completely full.
    let healthy_stream = Arc::clone(&stream);
    let healthy_done = tokio::time::timeout(
        Duration::from_secs(2),
        tokio::task::spawn_blocking(move || {
            let ch = ChannelDescriptor::new("flowing");
            for i in 1..=20u64 {
                let mut w = healthy_stream.double_writer(ch.clone());
                w.push(Duration::from_secs(BASE_SECS + i), i as f64);
            }
        }),
    )
    .await;
    assert!(
        healthy_done.is_ok(),
        "healthy stream enqueue must not block when sibling stream budget is full"
    );

    wait_until("all healthy stream points delivered", || {
        state.recorded_doubles_for("flowing").len() == 21
    })
    .await;

    // Un-hang stream 0 so its liveness timeout reconnects to the healthy server, drains the
    // blocked producer cleanly, and verifies recovery too.
    stop_stalled.store(true, Ordering::SeqCst);
    state.hang_channels.lock().remove("stalled");
    tokio::time::timeout(Duration::from_secs(5), stalled_producer)
        .await
        .expect("stalled producer must unblock once stream 0 recovers")
        .unwrap();
    assert!(
        stream
            .flush_async_with_timeout(Duration::from_secs(5))
            .await
    );
    drop(stream);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_class1_outage_spills_to_avro_after_retries_and_resumes_live_streaming() {
    let (base_url, state, server) = start_mock_server().await;
    // Fail the first 3 stream opens outright (server outage before any chunk is accepted).
    {
        let mut errs = state.open_errors.lock();
        for _ in 0..3 {
            errs.push_back(Status::unavailable("backend down"));
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let listener = RecordingListener::new();
    let stream = build_v2_stream_with(
        &base_url,
        fast_retry_opts().with_max_chunk_retries(2),
        Arc::clone(&listener),
        Some(&dir.path().join("fallback.avro")),
    );

    // Batch 1 arrives during the outage: after max_chunk_retries (2) + initial attempt (3 failures)
    // it must spill to the Avro fallback at runtime without closing the stream.
    let ch = ChannelDescriptor::with_tags("outage_ch", [("env", "test")]);
    {
        let mut w = stream.double_writer(ch.clone());
        for i in 0..4u64 {
            w.push(Duration::from_secs(BASE_SECS + i), i as f64);
        }
    }
    assert!(
        stream
            .flush_async_with_timeout(Duration::from_secs(5))
            .await,
        "flush must complete once Class-1 outage retries spill to Avro"
    );

    let m1 = stream.v2_metrics().unwrap();
    assert_eq!(m1.points_spilled_to_fallback, 4);
    assert_eq!(m1.points_acked, 0);
    assert_eq!(m1.in_flight_bytes, 0);

    // Batch 2 arrives after the server recovers: the stream must resume live gRPC delivery.
    {
        let mut w = stream.double_writer(ch);
        for i in 10..13u64 {
            w.push(Duration::from_secs(BASE_SECS + i), i as f64);
        }
    }
    assert!(
        stream
            .flush_async_with_timeout(Duration::from_secs(5))
            .await
    );

    let m2 = stream.v2_metrics().unwrap();
    assert_eq!(m2.points_spilled_to_fallback, 4);
    assert_eq!(m2.points_acked, 3);
    assert_eq!(m2.points_rejected, 0);
    drop(stream);

    let records = read_fallback_records(dir.path());
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].channel, "outage_ch");
    assert_eq!(records[0].doubles(), vec![0.0, 1.0, 2.0, 3.0]);
    assert_eq!(
        state.recorded_doubles_for("outage_ch"),
        vec![10.0, 11.0, 12.0]
    );
    assert!(listener
        .errors()
        .iter()
        .any(|e| e.kind == V2StreamErrorKind::StreamEnded && e.spilled_to_fallback));
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_stalled_stream_spills_oldest_under_backpressure_to_unblock_single_thread_parser() {
    let (base_url, state, server) = start_mock_server().await;
    state.hang_channels.lock().insert("parser_ch".to_string());
    let dir = tempfile::tempdir().unwrap();
    let listener = RecordingListener::new();
    let stream = Arc::new(build_v2_stream_with(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_max_chunk_bytes(256)
            .with_global_byte_budget(1024)
            .with_max_in_flight_per_stream(1)
            .with_max_ready_chunks_per_stream(2)
            .with_liveness_timeout(Duration::from_millis(400))
            .with_initial_reconnect_backoff(Duration::from_millis(200))
            .with_max_reconnect_backoff(Duration::from_millis(200))
            .with_close_timeout(Duration::from_millis(200)),
        Arc::clone(&listener),
        Some(&dir.path().join("fallback.avro")),
    ));

    // A single-threaded parser pushes ~6 KiB (6x the 1 KiB budget) while the server hangs.
    // Stall-pressure spilling must unblock enqueue() without hanging.
    let s = Arc::clone(&stream);
    let parser = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let ch = ChannelDescriptor::new("parser_ch");
            for batch in 0..12u64 {
                let mut w = s.double_writer(ch.clone());
                for j in 0..20u64 {
                    w.push(
                        Duration::from_secs(BASE_SECS + batch * 100 + j),
                        (batch * 100 + j) as f64,
                    );
                }
            }
        }),
    )
    .await;
    assert!(
        parser.is_ok(),
        "single-threaded parser must not freeze when fallback is configured"
    );

    let m = stream.v2_metrics().unwrap();
    assert!(
        m.points_spilled_to_fallback > 0,
        "expected backpressure spill to Avro, metrics={m:?}"
    );
    drop(stream);

    let records = read_fallback_records(dir.path());
    let total_spilled: usize = records.iter().map(|r| r.doubles().len()).sum();
    assert_eq!(
        total_spilled, 240,
        "all 240 points must be preserved in Avro fallback"
    );
    assert!(listener
        .errors()
        .iter()
        .any(|e| e.kind == V2StreamErrorKind::BackpressureSpill && e.spilled_to_fallback));
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_healthy_backpressure_with_fallback_does_not_spill() {
    let (base_url, state, server) = start_mock_server().await;
    let dir = tempfile::tempdir().unwrap();
    let listener = RecordingListener::new();
    let stream = Arc::new(build_v2_stream_with(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_max_chunk_bytes(256)
            .with_global_byte_budget(1024)
            .with_max_in_flight_per_stream(2),
        Arc::clone(&listener),
        Some(&dir.path().join("fallback.avro")),
    ));

    // Push ~5 KiB (5x the 1 KiB budget) into a healthy stream with a fallback file configured.
    let s = Arc::clone(&stream);
    tokio::task::spawn_blocking(move || {
        let ch = ChannelDescriptor::new("healthy_ch");
        for batch in 0..10u64 {
            let mut w = s.double_writer(ch.clone());
            for j in 0..20u64 {
                w.push(Duration::from_secs(BASE_SECS + batch * 100 + j), j as f64);
            }
        }
    })
    .await
    .unwrap();
    stream.flush_async().await;

    let m = stream.v2_metrics().unwrap();
    assert_eq!(m.points_acked, 200);
    assert_eq!(m.points_spilled_to_fallback, 0);
    assert_eq!(m.points_rejected, 0);
    drop(stream);

    assert_eq!(state.recorded_doubles_for("healthy_ch").len(), 200);
    assert!(
        std::fs::read_dir(dir.path()).unwrap().next().is_none(),
        "healthy backpressure must never create an Avro fallback file"
    );
    assert!(listener.errors().is_empty());
    server.abort();
}

fn doubles(start: u64, count: u64) -> Vec<DoublePoint> {
    (start..start + count)
        .map(|i| DoublePoint {
            timestamp: Some(Duration::from_secs(BASE_SECS + i).into_timestamp()),
            value: i as f64,
        })
        .collect()
}

/// Budget-limited options whose stalled streams reconnect quickly once unblocked.
fn small_budget_opts(pool_size: usize) -> V2StreamOpts {
    fast_retry_opts()
        .with_pool_size(pool_size)
        .with_max_chunk_bytes(1024)
        .with_global_byte_budget(1024 * pool_size)
        .with_liveness_timeout(Duration::from_millis(200))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_try_enqueue_hands_points_back_without_blocking_when_budget_is_full() {
    let (base_url, state, server) = start_mock_server().await;
    state.hang_channels.lock().insert("stalled".to_string());
    let listener = RecordingListener::new();
    let stream = build_v2_stream(&base_url, small_budget_opts(1), Arc::clone(&listener));
    let stalled = ChannelDescriptor::new("stalled");

    assert!(stream.has_capacity(1));
    // An oversized batch is admitted whole into an empty budget and holds it while unacked.
    stream
        .try_enqueue(&stalled, doubles(0, 200))
        .expect("an empty budget admits an oversized batch");
    assert!(!stream.has_capacity(1));

    let started = Instant::now();
    let refused = stream
        .try_enqueue(&stalled, doubles(200, 3))
        .expect_err("a full budget must refuse");
    assert_eq!(points_len(&refused), 3, "refused points are handed back");
    let mut entries = vec![(stalled.clone(), doubles(203, 2).into_points())];
    let untouched = entries.clone();
    assert!(!stream.try_enqueue_many(&mut entries));
    assert_eq!(entries, untouched);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "refusals must not block"
    );

    // Invalid points are reported and dropped as `enqueue` does, so callers never retry them.
    assert!(stream
        .try_enqueue(&ChannelDescriptor::new(""), doubles(0, 4))
        .is_ok());

    state.hang_channels.lock().clear();
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut pending = refused;
    while let Err(points) = stream.try_enqueue(&stalled, pending) {
        assert!(Instant::now() < deadline, "budget was never released");
        pending = points;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    while !stream.try_enqueue_many(&mut entries) {
        assert!(Instant::now() < deadline, "budget was never released");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    stream.flush_async().await;

    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 205);
    assert_eq!(metrics.points_client_rejected, 4);
    assert_eq!(metrics.in_flight_bytes, 0);
    let bandwidth = stream.bandwidth_snapshot();
    assert_eq!(bandwidth.points_acked, 205);
    assert_eq!(bandwidth.points_failed, 4);
    drop(stream);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_try_enqueue_many_rolls_back_every_stream_when_one_is_full() {
    let (base_url, state, server) = start_mock_server().await;
    state.hang_channels.lock().insert("stalled".to_string());
    let listener = RecordingListener::new();
    let stream = build_v2_stream(
        &base_url,
        small_budget_opts(2).with_max_schemas_per_stream(1),
        Arc::clone(&listener),
    );
    let stalled = ChannelDescriptor::new("stalled");
    let healthy = ChannelDescriptor::new("healthy");

    // One schema per stream, so the two land on different streams.
    stream.try_enqueue(&stalled, doubles(0, 200)).unwrap();
    stream.try_enqueue(&healthy, doubles(0, 1)).unwrap();
    wait_until("the healthy point to be acked", || {
        stream.v2_metrics().unwrap().points_acked == 1
            && state.chunks_received.load(Ordering::SeqCst) >= 2
    })
    .await;
    let in_flight_bytes = stream.v2_metrics().unwrap().in_flight_bytes;
    assert!(stream.has_capacity(0));
    assert!(
        !stream.has_capacity(1),
        "has_capacity requires room on every stream"
    );

    let mut entries = Vec::with_capacity(8);
    entries.push((healthy.clone(), doubles(1, 5).into_points()));
    entries.push((stalled.clone(), doubles(200, 5).into_points()));
    let untouched = entries.clone();
    assert!(!stream.try_enqueue_many(&mut entries));
    assert_eq!(entries, untouched, "a refused batch is left untouched");
    assert_eq!(
        stream.v2_metrics().unwrap().in_flight_bytes,
        in_flight_bytes,
        "the healthy stream's reservation must be released"
    );

    state.hang_channels.lock().clear();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !stream.try_enqueue_many(&mut entries) {
        assert!(Instant::now() < deadline, "budget was never released");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(entries.is_empty());
    assert_eq!(
        entries.capacity(),
        8,
        "the caller's allocation is kept for reuse"
    );
    stream.flush_async().await;

    let metrics = stream.v2_metrics().unwrap();
    assert_eq!(metrics.points_acked, 211);
    assert_eq!(
        state.recorded_doubles_for("healthy"),
        vec![0.0, 1.0, 2.0, 3.0, 4.0, 5.0],
        "the rolled-back entry is delivered exactly once"
    );
    assert!(listener.errors().is_empty());
    drop(stream);
    server.abort();
}

/// Streams 2,000 constant points with `compression` and returns the metrics and bandwidth views.
async fn stream_constant_points(
    compression: V2Compression,
) -> (V2StreamMetricsSnapshot, StreamBandwidthSnapshot) {
    let (base_url, _state, server) = start_mock_server().await;
    let stream = build_v2_stream(
        &base_url,
        V2StreamOpts::default()
            .with_pool_size(1)
            .with_compression(compression),
        RecordingListener::new(),
    );
    let points: Vec<DoublePoint> = (0..2_000)
        .map(|i| DoublePoint {
            timestamp: Some(Duration::from_millis(1_700_000_000_000 + i).into_timestamp()),
            value: 1.0,
        })
        .collect();
    stream.enqueue(&ChannelDescriptor::new("constant"), points);
    stream.flush_async().await;
    let snapshots = (stream.v2_metrics().unwrap(), stream.bandwidth_snapshot());
    drop(stream);
    server.abort();
    snapshots
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_wire_bytes_count_compressed_request_bodies() {
    let (plain, plain_bandwidth) = stream_constant_points(V2Compression::None).await;
    let (zstd, zstd_bandwidth) = stream_constant_points(V2Compression::Zstd).await;

    for metrics in [&plain, &zstd] {
        assert_eq!(metrics.points_acked, 2_000);
        assert!(metrics.bytes_sent > 0 && metrics.wire_bytes_sent > 0);
    }
    // Uncompressed, every chunk reaches the wire with its gRPC prefix, plus the declarations.
    assert!(plain.wire_bytes_sent >= plain.bytes_sent + 5 * plain.chunks_sent);
    assert!(
        zstd.wire_bytes_sent < plain.wire_bytes_sent,
        "zstd {} must beat uncompressed {}",
        zstd.wire_bytes_sent,
        plain.wire_bytes_sent
    );

    for (metrics, bandwidth) in [(&plain, &plain_bandwidth), (&zstd, &zstd_bandwidth)] {
        assert_eq!(bandwidth.transport, StreamTransport::V2Grpc);
        assert_eq!(bandwidth.points_sent, metrics.points_sent);
        assert_eq!(bandwidth.points_acked, metrics.points_acked);
        assert_eq!(bandwidth.points_failed, metrics.points_rejected);
        assert_eq!(bandwidth.uncompressed_bytes_sent, metrics.bytes_sent);
        assert_eq!(bandwidth.wire_bytes_sent, metrics.wire_bytes_sent);
        assert_eq!(bandwidth.requests_or_chunks_sent, metrics.chunks_sent);
    }
    assert!(zstd_bandwidth.compression_ratio().unwrap() > 1.0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_streams_through_a_custom_tls_config() {
    let (base_url, state, server) = start_mock_server().await;
    let mut tls_config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(rustls::RootCertStore::empty())
    .with_no_client_auth();
    // A preset ALPN list must not trip hyper-rustls, which insists on setting it itself.
    tls_config.alpn_protocols = vec![b"http/1.1".to_vec()];

    let stream = NominalDatasetStreamBuilder::new()
        .stream_to_core(
            test_token(),
            test_dataset_rid(),
            tokio::runtime::Handle::current(),
        )
        .with_options(
            NominalStreamOpts::default()
                .with_base_api_url(&base_url)
                .with_max_request_delay(Duration::from_millis(20))
                .with_transport(StreamTransport::V2Grpc)
                .with_v2_opts(V2StreamOpts::default().with_pool_size(1)),
        )
        .with_tls_config(tls_config)
        .try_build()
        .expect("a custom TLS config builds");
    stream.enqueue(&ChannelDescriptor::new("tls"), doubles(0, 3));
    stream.flush_async().await;
    assert_eq!(stream.v2_metrics().unwrap().points_acked, 3);
    drop(stream);
    assert_eq!(state.recorded_doubles_for("tls"), vec![0.0, 1.0, 2.0]);
    server.abort();
}

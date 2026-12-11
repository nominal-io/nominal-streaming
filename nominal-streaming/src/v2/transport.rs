//! gRPC transport for the channel-writer v2 `WriteStream` API.
//!
//! Channel-writer serves its native gRPC ingress at
//! `/nominal.channel_writer.v2.NominalChannelWriterService/*` on the origin root of the API host,
//! so the tonic [`Endpoint`] connects to the origin derived from the Conjure base URL rather than
//! to its `/api` path.

use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use conjure_object::BearerToken;
use futures::Stream;
use http::uri::Parts;
use http::uri::PathAndQuery;
use http::uri::Scheme;
use http::Uri;
use http_body::Frame;
use http_body::SizeHint;
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::connect::HttpConnector;
use nominal_api::tonic::nominal::channel_writer::v2::DeclareSchemas;
use nominal_api::tonic::nominal::channel_writer::v2::Schema;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamResponse;
use prost::bytes::BufMut;
use prost::bytes::Bytes;
use prost::encoding::encode_key;
use prost::encoding::encode_varint;
use prost::encoding::encoded_len_varint;
use prost::encoding::key_len;
use prost::encoding::WireType;
use prost::Message;
use rustls_platform_verifier::BuilderVerifierExt;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::body::Body;
use tonic::client::Grpc;
use tonic::codec::Codec;
use tonic::codec::CompressionEncoding;
use tonic::codec::DecodeBuf;
use tonic::codec::Decoder;
use tonic::codec::EncodeBuf;
use tonic::codec::Encoder;
use tonic::codec::Streaming;
use tonic::codegen::Service;
use tonic::metadata::Ascii;
use tonic::metadata::MetadataValue;
use tonic::service::interceptor::InterceptedService;
use tonic::service::Interceptor;
use tonic::transport::Channel;
use tonic::transport::Endpoint;
use tonic::GrpcMethod;
use tonic::Status;
use url::Url;

use super::config::V2Compression;
use crate::ai_agent::ai_agent_header_value;
use crate::ai_agent::AI_AGENT_HEADER;
use crate::client::ProductAgent;

const HTTP2_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(30);
const HTTP2_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// Derives the gRPC origin (`scheme://host[:port]`) from a Conjure base API URL.
///
/// Conjure base URLs usually end in `/api` (for example `https://api.gov.nominal.io/api`), while
/// channel-writer's gRPC service is routed from the origin root. Any path on the base URL,
/// including the conventional `/api` suffix, is therefore dropped.
pub(crate) fn grpc_origin_from_api_url(base_api_url: &str) -> Result<Uri, String> {
    let url = Url::parse(base_api_url)
        .map_err(|e| format!("invalid base API URL {base_api_url:?}: {e}"))?;

    let scheme = url.scheme();
    if scheme != "https" && scheme != "http" {
        return Err(format!(
            "base API URL {base_api_url:?} must use the http or https scheme, got {scheme:?}"
        ));
    }

    // `host_str` returns IPv6 hosts already wrapped in brackets.
    let host = match url.host_str() {
        Some(host) if !host.is_empty() => host,
        _ => return Err(format!("base API URL {base_api_url:?} has no host")),
    };

    // `port` is `None` when the URL uses the scheme's default port.
    let origin = match url.port() {
        Some(port) => format!("{scheme}://{host}:{port}"),
        None => format!("{scheme}://{host}"),
    };

    origin
        .parse::<Uri>()
        .map_err(|e| format!("invalid gRPC origin {origin:?} derived from {base_api_url:?}: {e}"))
}

/// Connector wrapper that always dials `origin` regardless of the `http://` placeholder URI tonic
/// passes to its internal connector layer.
///
/// Passing an `http://` endpoint URI to tonic while setting `.origin(origin)` for HTTP/2 `:scheme`
/// and `:authority` ensures tonic's internal `Connector` never rejects `https://` with
/// `HttpsUriWithoutTlsSupport` even if a downstream crate enables one of tonic's `tls-*` features
/// via Cargo feature unification; `hyper-rustls` always owns TLS with `rustls-platform-verifier`.
#[derive(Clone)]
struct OriginConnector<C> {
    inner: C,
    origin: Uri,
}

impl<C> Service<Uri> for OriginConnector<C>
where
    C: Service<Uri>,
{
    type Response = C::Response;
    type Error = C::Error;
    type Future = C::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, _uri: Uri) -> Self::Future {
        self.inner.call(self.origin.clone())
    }
}

fn http_connect_uri(origin: &Uri) -> Result<Uri, String> {
    let mut parts = Parts::default();
    parts.scheme = Some(Scheme::HTTP);
    parts.authority = origin.authority().cloned();
    parts.path_and_query = origin.path_and_query().cloned();
    Uri::from_parts(parts).map_err(|e| format!("failed to build connect URI for {origin}: {e}"))
}

/// Builds a lazily connecting HTTP/2 tonic [`Channel`] to `origin`.
///
/// HTTPS origins use rustls with `tls_config`, or the platform certificate verifier when it is
/// `None`, and `h2` ALPN; HTTP origins use cleartext HTTP/2 with prior knowledge (for local
/// development and tests).
pub(crate) fn build_tonic_channel(
    origin: Uri,
    connect_timeout: Duration,
    tls_config: Option<rustls::ClientConfig>,
) -> Result<Channel, String> {
    let mut tls_config = match tls_config {
        Some(tls_config) => tls_config,
        None => rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("failed to configure TLS protocol versions: {e}"))?
        .with_platform_verifier()
        .map_err(|e| format!("failed to configure platform TLS verifier: {e}"))?
        .with_no_client_auth(),
    };
    // hyper-rustls panics on a preset ALPN list and sets it to `h2` in `enable_http2`.
    tls_config.alpn_protocols.clear();

    let mut http_connector = HttpConnector::new();
    http_connector.set_nodelay(true);
    http_connector.enforce_http(false);

    let https = HttpsConnectorBuilder::new()
        .with_tls_config(tls_config)
        .https_or_http()
        .enable_http2()
        .wrap_connector(http_connector);

    let connect_uri = http_connect_uri(&origin)?;
    let connector = OriginConnector {
        inner: https,
        origin: origin.clone(),
    };

    Ok(Endpoint::from(connect_uri)
        .origin(origin)
        .connect_timeout(connect_timeout)
        .tcp_nodelay(true)
        .http2_adaptive_window(true)
        .http2_keep_alive_interval(HTTP2_KEEP_ALIVE_INTERVAL)
        .keep_alive_timeout(HTTP2_KEEP_ALIVE_TIMEOUT)
        .connect_with_connector_lazy(connector))
}

/// A [`Channel`] that counts the request body bytes it hands to HTTP/2.
///
/// tonic encodes and compresses each gRPC message into the request body before the channel
/// sees it, so the counted bytes are exactly the HTTP/2 DATA payload: the 5-byte gRPC message
/// prefix plus the (compressed) message, for every message including replays.
#[derive(Clone, Debug)]
pub(crate) struct WireCountingChannel {
    inner: Channel,
    wire_bytes: Arc<AtomicU64>,
}

impl WireCountingChannel {
    pub(crate) fn new(inner: Channel, wire_bytes: Arc<AtomicU64>) -> Self {
        Self { inner, wire_bytes }
    }
}

impl Service<http::Request<Body>> for WireCountingChannel {
    type Response = <Channel as Service<http::Request<Body>>>::Response;
    type Error = <Channel as Service<http::Request<Body>>>::Error;
    type Future = <Channel as Service<http::Request<Body>>>::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let wire_bytes = Arc::clone(&self.wire_bytes);
        self.inner
            .call(request.map(|inner| Body::new(CountingBody { inner, wire_bytes })))
    }
}

/// A request body that adds the length of every data frame it yields to `wire_bytes`.
struct CountingBody {
    inner: Body,
    wire_bytes: Arc<AtomicU64>,
}

impl http_body::Body for CountingBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let polled = Pin::new(&mut self.inner).poll_frame(cx);
        if let Poll::Ready(Some(Ok(frame))) = &polled {
            if let Some(data) = frame.data_ref() {
                self.wire_bytes
                    .fetch_add(data.len() as u64, Ordering::Relaxed);
            }
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

const WRITE_STREAM_SERVICE: &str = "nominal.channel_writer.v2.NominalChannelWriterService";
const WRITE_STREAM_METHOD: &str = "WriteStream";
const WRITE_STREAM_PATH: &str =
    "/nominal.channel_writer.v2.NominalChannelWriterService/WriteStream";

const SEQUENCE_NUMBER_TAG: u32 = 1;
const DECLARE_SCHEMAS_TAG: u32 = 2;
const CHUNK_TAG: u32 = 3;

/// The payload of a `WriteStreamRequest`, already prost-encoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OutboundBody {
    /// An encoded `DeclareSchemas`.
    DeclareSchemas(Bytes),
    /// An encoded `WriteChunk`.
    Chunk(Bytes),
}

impl OutboundBody {
    /// Encodes `schemas` as a `DeclareSchemas` body.
    pub(crate) fn declare_schemas(schemas: Vec<Schema>) -> Self {
        Self::DeclareSchemas(Bytes::from(DeclareSchemas { schemas }.encode_to_vec()))
    }
}

/// A `WriteStreamRequest` whose payload was encoded ahead of time.
///
/// The codec writes the protobuf envelope around the pre-encoded payload, so a chunk is encoded
/// once however often it is replayed and sending it only clones a reference-counted [`Bytes`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutboundMessage {
    pub sequence_number: u64,
    pub body: OutboundBody,
}

impl OutboundMessage {
    fn body_parts(&self) -> (u32, &Bytes) {
        match &self.body {
            OutboundBody::DeclareSchemas(bytes) => (DECLARE_SCHEMAS_TAG, bytes),
            OutboundBody::Chunk(bytes) => (CHUNK_TAG, bytes),
        }
    }

    /// Length of the equivalent encoded `WriteStreamRequest`.
    pub(crate) fn encoded_len(&self) -> usize {
        let (tag, bytes) = self.body_parts();
        let sequence_number = if self.sequence_number == 0 {
            0
        } else {
            key_len(SEQUENCE_NUMBER_TAG) + encoded_len_varint(self.sequence_number)
        };
        sequence_number + key_len(tag) + encoded_len_varint(bytes.len() as u64) + bytes.len()
    }

    /// Writes the bytes of the equivalent `WriteStreamRequest`, exactly as prost would.
    pub(crate) fn encode(&self, buf: &mut impl BufMut) {
        let (tag, bytes) = self.body_parts();
        if self.sequence_number != 0 {
            encode_key(SEQUENCE_NUMBER_TAG, WireType::Varint, buf);
            encode_varint(self.sequence_number, buf);
        }
        encode_key(tag, WireType::LengthDelimited, buf);
        encode_varint(bytes.len() as u64, buf);
        buf.put_slice(bytes);
    }
}

/// What the request stream hands to [`WriteStreamCodec`].
#[derive(Debug)]
pub(crate) enum Outbound {
    Message(OutboundMessage),
    /// The client abandoned the call. Encoding it fails on purpose: a failed request body is
    /// what makes hyper reset the HTTP/2 stream instead of ending it normally.
    Abort,
}

/// Writes requests as the bytes they already are; decodes responses with prost.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct WriteStreamCodec;

impl Codec for WriteStreamCodec {
    type Encode = Outbound;
    type Decode = WriteStreamResponse;
    type Encoder = RequestEncoder;
    type Decoder = ResponseDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        RequestEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        ResponseDecoder
    }
}

#[derive(Debug)]
pub(crate) struct RequestEncoder;

impl Encoder for RequestEncoder {
    type Item = Outbound;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
        match item {
            Outbound::Message(message) => {
                // One exact reservation for a chunk instead of repeated growth.
                dst.reserve(message.encoded_len());
                message.encode(dst);
                Ok(())
            }
            Outbound::Abort => Err(Status::cancelled("the call was abandoned by the client")),
        }
    }
}

#[derive(Debug)]
pub(crate) struct ResponseDecoder;

impl Decoder for ResponseDecoder {
    type Item = WriteStreamResponse;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        WriteStreamResponse::decode(src)
            .map(Some)
            .map_err(|e| Status::internal(format!("malformed WriteStreamResponse: {e}")))
    }
}

/// Adds the per-call metadata.
///
/// tonic strips `user-agent` (a reserved gRPC header) from metadata set on the request itself
/// but keeps headers added by an interceptor; the channel then appends `tonic/<version>`.
#[derive(Clone, Debug)]
struct CallMetadata {
    authorization: MetadataValue<Ascii>,
    user_agent: MetadataValue<Ascii>,
    ai_agent: MetadataValue<Ascii>,
}

impl Interceptor for CallMetadata {
    fn call(&mut self, mut request: tonic::Request<()>) -> Result<tonic::Request<()>, Status> {
        let metadata = request.metadata_mut();
        metadata.insert("authorization", self.authorization.clone());
        metadata.insert("user-agent", self.user_agent.clone());
        metadata.insert(AI_AGENT_HEADER, self.ai_agent.clone());
        Ok(request)
    }
}

/// Opens channel-writer v2 `WriteStream` RPCs over a shared HTTP/2 [`Channel`].
///
/// Cheap to clone: the channel is a shared handle and the metadata values are small.
#[derive(Clone, Debug)]
pub(crate) struct GrpcWriteStreamClient {
    grpc: Grpc<InterceptedService<WireCountingChannel, CallMetadata>>,
}

impl GrpcWriteStreamClient {
    pub(crate) fn new(
        channel: Channel,
        token: &BearerToken,
        agent: &ProductAgent,
        compression: V2Compression,
        wire_bytes: Arc<AtomicU64>,
    ) -> Result<Self, String> {
        let mut authorization = MetadataValue::try_from(format!("Bearer {}", token.as_str()))
            .map_err(|_| "bearer token is not a valid gRPC metadata value".to_string())?;
        authorization.set_sensitive(true);

        let user_agent = MetadataValue::try_from(user_agent_value(agent))
            .map_err(|e| format!("invalid user agent metadata value: {e}"))?;

        let ai_agent_header = ai_agent_header_value();
        let ai_agent = ai_agent_header
            .to_str()
            .map_err(|e| format!("invalid {AI_AGENT_HEADER} header value: {e}"))
            .and_then(|value| {
                MetadataValue::try_from(value)
                    .map_err(|e| format!("invalid {AI_AGENT_HEADER} metadata value: {e}"))
            })?;

        let metadata = CallMetadata {
            authorization,
            user_agent,
            ai_agent,
        };
        let channel = WireCountingChannel::new(channel, wire_bytes);
        let grpc = Grpc::new(InterceptedService::new(channel, metadata));
        let grpc = match compression {
            V2Compression::None => grpc,
            V2Compression::Gzip => grpc.send_compressed(CompressionEncoding::Gzip),
            V2Compression::Zstd => grpc.send_compressed(CompressionEncoding::Zstd),
        };
        Ok(Self { grpc })
    }

    /// Opens a bidirectional `WriteStream` RPC that sends every message received on
    /// `outbound_rx`. Must be called within a Tokio runtime.
    ///
    /// The call is opened by a spawned task, so messages reach the wire before the server sends
    /// response headers (channel-writer defers them until it answers the first request).
    /// Dropping every sender for `outbound_rx` half-closes the request stream; dropping the
    /// returned [`WriteStreamCall`] before the call ended resets it.
    pub(crate) fn open_stream(
        &self,
        outbound_rx: mpsc::Receiver<OutboundMessage>,
    ) -> WriteStreamCall {
        let (abandon, abandoned) = oneshot::channel();
        let mut request = tonic::Request::new(Requests {
            messages: outbound_rx,
            abandoned,
            done: false,
        });
        request
            .extensions_mut()
            .insert(GrpcMethod::new(WRITE_STREAM_SERVICE, WRITE_STREAM_METHOD));

        let mut grpc = self.grpc.clone();
        let opening = tokio::spawn(async move {
            grpc.ready()
                .await
                .map_err(|e| Status::unavailable(format!("the gRPC channel is closed: {e}")))?;
            let path = PathAndQuery::from_static(WRITE_STREAM_PATH);
            let response = grpc.streaming(request, path, WriteStreamCodec).await?;
            let limits = ServerLimits::from_headers(response.metadata());
            Ok((limits, response.into_inner()))
        });

        WriteStreamCall {
            state: CallState::Opening(opening),
            abandon: Some(abandon),
            limits: None,
        }
    }
}

/// The request side of one call: the caller's messages, until the call is abandoned.
struct Requests {
    messages: mpsc::Receiver<OutboundMessage>,
    /// Resolves (with an error) once the [`WriteStreamCall`] is dropped or has ended.
    abandoned: oneshot::Receiver<Infallible>,
    done: bool,
}

impl Stream for Requests {
    type Item = Outbound;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        // Checked before the queue: an abandoned call must not send what is still queued.
        if Pin::new(&mut self.abandoned).poll(cx).is_ready() {
            self.done = true;
            return Poll::Ready(Some(Outbound::Abort));
        }
        match self.messages.poll_recv(cx) {
            Poll::Ready(Some(message)) => Poll::Ready(Some(Outbound::Message(message))),
            Poll::Ready(None) => {
                self.done = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

type OpeningCall = JoinHandle<Result<(ServerLimits, Streaming<WriteStreamResponse>), Status>>;

/// Response header with the largest request message channel-writer accepts.
const MAX_MESSAGE_BYTES_HEADER: &str = "x-nominal-max-message-bytes";
/// Response header with the schema byte budget of one stream.
const MAX_SCHEMA_BYTES_HEADER: &str = "x-nominal-max-schema-bytes";

/// Limits channel-writer advertises in the response headers of an accepted stream.
///
/// Servers that predate the enriched error contract send neither header.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ServerLimits {
    pub max_message_bytes: Option<usize>,
    pub max_schema_bytes: Option<usize>,
}

impl ServerLimits {
    fn from_headers(headers: &tonic::metadata::MetadataMap) -> Self {
        let read = |name: &str| {
            headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.trim().parse::<usize>().ok())
                .filter(|&bytes| bytes > 0)
        };
        Self {
            max_message_bytes: read(MAX_MESSAGE_BYTES_HEADER),
            max_schema_bytes: read(MAX_SCHEMA_BYTES_HEADER),
        }
    }

    /// Whether the server follows the enriched error contract.
    pub(crate) fn is_advertised(&self) -> bool {
        self.max_message_bytes.is_some() || self.max_schema_bytes.is_some()
    }
}

enum CallState {
    /// Connecting and waiting for the response headers.
    Opening(OpeningCall),
    Open(Box<Streaming<WriteStreamResponse>>),
    Done,
}

/// The response side of one `WriteStream` call.
///
/// Dropping it before the call ended aborts the call: the request stream yields
/// [`Outbound::Abort`], which makes hyper reset the HTTP/2 stream.
pub(crate) struct WriteStreamCall {
    state: CallState,
    /// Dropping it tells [`Requests`] to abort the call.
    abandon: Option<oneshot::Sender<Infallible>>,
    /// Set once the response headers arrived.
    limits: Option<ServerLimits>,
}

impl WriteStreamCall {
    /// Returns the next response, `Ok(None)` once the server ended the call cleanly, or the
    /// terminal status. Cancel safe.
    pub(crate) async fn next(&mut self) -> Result<Option<WriteStreamResponse>, Box<Status>> {
        loop {
            match &mut self.state {
                CallState::Opening(opening) => match opening.await {
                    Ok(Ok((limits, streaming))) => {
                        self.limits = Some(limits);
                        self.state = CallState::Open(Box::new(streaming));
                    }
                    Ok(Err(status)) => return self.finish(Err(Box::new(status))),
                    Err(e) => {
                        let status = Status::unavailable(format!("the call was not opened: {e}"));
                        return self.finish(Err(Box::new(status)));
                    }
                },
                CallState::Open(streaming) => {
                    return match streaming.message().await {
                        Ok(Some(response)) => Ok(Some(response)),
                        Ok(None) => self.finish(Ok(None)),
                        Err(status) => self.finish(Err(Box::new(status))),
                    };
                }
                CallState::Done => return Ok(None),
            }
        }
    }

    /// The limits from the response headers, once they arrived.
    pub(crate) fn server_limits(&self) -> Option<ServerLimits> {
        self.limits
    }

    /// A call that is over must stop sending, whoever ended it.
    fn finish(
        &mut self,
        last: Result<Option<WriteStreamResponse>, Box<Status>>,
    ) -> Result<Option<WriteStreamResponse>, Box<Status>> {
        self.state = CallState::Done;
        self.abandon = None;
        last
    }
}

impl Drop for WriteStreamCall {
    fn drop(&mut self) {
        if let CallState::Opening(opening) = &self.state {
            opening.abort();
        }
    }
}

/// Formats the `User-Agent` value the same way as the Conjure clients in [`crate::client`]:
/// `<agent> nominal-streaming/<version>`, or just `nominal-streaming/<version>` by default.
fn user_agent_value(agent: &ProductAgent) -> String {
    let streaming = ProductAgent::default();
    if *agent == streaming {
        streaming.to_string()
    } else {
        format!("{agent} {streaming}")
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn reads_advertised_limits_and_ignores_garbage() {
        let mut headers = tonic::metadata::MetadataMap::new();
        headers.insert(MAX_MESSAGE_BYTES_HEADER, "52428800".parse().unwrap());
        headers.insert(MAX_SCHEMA_BYTES_HEADER, "lots".parse().unwrap());
        let limits = ServerLimits::from_headers(&headers);
        assert_eq!(limits.max_message_bytes, Some(52_428_800));
        assert_eq!(limits.max_schema_bytes, None);
        assert!(limits.is_advertised());
        assert!(!ServerLimits::from_headers(&tonic::metadata::MetadataMap::new()).is_advertised());
    }

    use nominal_api::tonic::nominal::channel_writer::v2::write_stream_request::Request;
    use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;
    use nominal_api::tonic::nominal::channel_writer::v2::WriteChunk;
    use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamRequest;

    use super::*;

    fn sample_schema(schema_id: u32) -> Schema {
        Schema {
            schema_id,
            dataset_rid: "ri.catalog.main.dataset.test".to_string(),
            session_name: None,
            channel: format!("ch{schema_id}"),
            tags: [("k".to_string(), "v".to_string())].into_iter().collect(),
            r#type: ChannelType::Double as i32,
            unit: None,
        }
    }

    fn assert_matches_prost(message: &OutboundMessage, expected: &WriteStreamRequest) {
        let mut encoded = Vec::new();
        message.encode(&mut encoded);
        assert_eq!(encoded.len(), message.encoded_len());
        assert_eq!(encoded, expected.encode_to_vec());
        assert_eq!(
            &WriteStreamRequest::decode(encoded.as_slice()).unwrap(),
            expected
        );
    }

    #[test]
    fn outbound_chunk_encodes_like_prost() {
        let chunk = WriteChunk::default();
        let bytes = Bytes::from(chunk.encode_to_vec());
        for sequence_number in [0, 1, 127, 128, 300, u64::MAX] {
            let message = OutboundMessage {
                sequence_number,
                body: OutboundBody::Chunk(bytes.clone()),
            };
            let expected = WriteStreamRequest {
                sequence_number,
                request: Some(Request::Chunk(chunk.clone())),
            };
            assert_matches_prost(&message, &expected);
        }
    }

    #[test]
    fn outbound_declaration_encodes_like_prost() {
        let schemas: Vec<Schema> = (1..=3).map(sample_schema).collect();
        let message = OutboundMessage {
            sequence_number: 42,
            body: OutboundBody::declare_schemas(schemas.clone()),
        };
        let expected = WriteStreamRequest {
            sequence_number: 42,
            request: Some(Request::DeclareSchemas(DeclareSchemas { schemas })),
        };
        assert_matches_prost(&message, &expected);
    }

    fn origin(url: &str) -> Uri {
        grpc_origin_from_api_url(url).unwrap()
    }

    #[test]
    fn strips_api_suffix_from_production_url() {
        assert_eq!(
            origin("https://api.gov.nominal.io/api"),
            Uri::from_static("https://api.gov.nominal.io")
        );
    }

    #[test]
    fn strips_api_suffix_with_trailing_slash() {
        assert_eq!(
            origin("https://api-staging.gov.nominal.io/api/"),
            Uri::from_static("https://api-staging.gov.nominal.io")
        );
    }

    #[test]
    fn keeps_explicit_port_on_localhost() {
        assert_eq!(
            origin("http://127.0.0.1:50051/api/"),
            Uri::from_static("http://127.0.0.1:50051")
        );
        assert_eq!(
            origin("http://localhost:8080/api"),
            Uri::from_static("http://localhost:8080")
        );
    }

    #[test]
    fn keeps_bracketed_ipv6_host() {
        let uri = origin("http://[::1]:50051/api");
        assert_eq!(uri, Uri::from_static("http://[::1]:50051"));
        assert_eq!(uri.port_u16(), Some(50051));
    }

    #[test]
    fn accepts_url_without_api_path() {
        assert_eq!(
            origin("http://127.0.0.1:50051"),
            Uri::from_static("http://127.0.0.1:50051")
        );
        assert_eq!(
            origin("https://api.gov.nominal.io/"),
            Uri::from_static("https://api.gov.nominal.io")
        );
    }

    #[test]
    fn drops_default_port() {
        assert_eq!(
            origin("https://api.gov.nominal.io:443/api"),
            Uri::from_static("https://api.gov.nominal.io")
        );
    }

    #[test]
    fn rejects_invalid_urls_and_schemes() {
        assert!(grpc_origin_from_api_url("not a url").is_err());
        assert!(grpc_origin_from_api_url("").is_err());
        assert!(grpc_origin_from_api_url("ftp://api.gov.nominal.io/api").is_err());
        assert!(grpc_origin_from_api_url("file:///tmp/api").is_err());
        assert!(grpc_origin_from_api_url("unix:/var/run/nominal.sock").is_err());
    }

    #[tokio::test]
    async fn custom_tls_config_with_preset_alpn_builds_a_channel() {
        let mut tls_config = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth();
        tls_config.alpn_protocols = vec![b"http/1.1".to_vec()];
        build_tonic_channel(
            origin("https://api.gov.nominal.io/api"),
            Duration::from_secs(1),
            Some(tls_config),
        )
        .expect("a custom TLS config builds a lazy channel");
    }

    #[test]
    fn user_agent_matches_conjure_format() {
        let default = ProductAgent::default();
        assert_eq!(user_agent_value(&default), default.to_string());

        let custom = ProductAgent::new("nominal-matlab", "0.3.0").unwrap();
        assert_eq!(
            user_agent_value(&custom),
            format!("nominal-matlab/0.3.0 {default}")
        );
    }
}

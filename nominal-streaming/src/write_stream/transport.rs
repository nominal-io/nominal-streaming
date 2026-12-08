//! The tonic transport for `WriteStream`.
//!
//! A [`TonicConnector`] owns one tonic `Channel`, so every stream of a pool is multiplexed on one
//! HTTP/2 connection. The channel connects on first use and again after the connection is lost.
//!
//! A status the server sent has no `source()`. A status made here from a transport failure has
//! one. Its code is `UNAVAILABLE` when the connection can't be made or the keepalive times out,
//! and whatever tonic derives otherwise, which for a connection lost under an open call is
//! usually `UNKNOWN`.
//!
//! It differs from the generated client in three ways:
//!
//! - **Encoding.** Messages arrive encoded ([`OutboundMessage`]), so the codec writes their bytes
//!   instead of encoding a `WriteStreamRequest`.
//! - **TLS.** tonic's TLS support only offers native or webpki roots. `https` URLs are dialled by
//!   hyper-rustls with the platform verifier and the ring provider, exactly as the v1 HTTP client
//!   does, so both paths trust the same certificates.
//! - **Cancelling.** hyper keeps sending a request body after its response is dropped, so
//!   dropping the responses of a bidirectional call does not cancel it. The request stream
//!   watches for that and fails the body, which makes hyper send `RST_STREAM`. hyper only polls
//!   the body while the stream has send capacity, so a call blocked on flow control is reset
//!   when the server reads again, and stays open until then.

mod codec;
#[cfg(test)]
pub(crate) mod test_server;
#[cfg(test)]
mod tests;

use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::ready;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use conjure_object::BearerToken;
use conjure_runtime_rustls_platform_verifier::crypto::ring_crypto_provider;
use conjure_runtime_rustls_platform_verifier::crypto::rustls::ClientConfig;
use futures::Stream;
use hyper_rustls::ConfigBuilderExt;
use hyper_rustls::HttpsConnector;
use hyper_rustls::HttpsConnectorBuilder;
use hyper_rustls::MaybeHttpsStream;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioIo;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamResponse;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::client::Grpc;
use tonic::codec::CompressionEncoding;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::codegen::Service;
use tonic::metadata::AsciiMetadataValue;
use tonic::transport::Channel;
use tonic::transport::Endpoint;
use tonic::transport::Uri;
use tonic::GrpcMethod;
use tonic::Status;
use tonic::Streaming;

use self::codec::Outbound;
use self::codec::WriteStreamCodec;
use crate::client::ProductAgent;
use crate::stream::StreamBuildError;
use crate::write_stream::OutboundMessage;
use crate::write_stream::ResponseStream;
use crate::write_stream::StreamConnector;
use crate::write_stream::WriteStreamCompression;
use crate::write_stream::WriteStreamOpts;

const SERVICE: &str = "nominal.channel_writer.v2.NominalChannelWriterService";
const METHOD: &str = "WriteStream";
const WRITE_STREAM_PATH: &str =
    "/nominal.channel_writer.v2.NominalChannelWriterService/WriteStream";

/// Idle time before the kernel probes the connection.
///
/// HTTP/2 PINGs stop while no call is open, so this is what keeps NAT and load-balancer state
/// alive between calls. 60 s is well below the idle timeouts of such devices, which are minutes.
const TCP_KEEPALIVE: Duration = Duration::from_secs(60);

/// When hyper checks that the peer is still there.
///
/// hyper sends an HTTP/2 PING once nothing has been read from the connection for `interval`,
/// and closes the connection when the answer takes longer than `timeout`. Every open call then
/// fails with `UNAVAILABLE`. A connection with acknowledgements flowing never pings.
#[derive(Debug, Clone, Copy)]
struct KeepAlive {
    interval: Duration,
    timeout: Duration,
}

impl Default for KeepAlive {
    /// 30 s of silence, then 20 s for the answer.
    ///
    /// - A dead path (NAT rebinding, a dropped VPN) is noticed within 50 s. Without PINGs the
    ///   sessions would keep opening streams on a connection that TCP gives up on only after
    ///   many minutes.
    /// - An idle connection carries a PING every 30 s, far inside the 350 to 360 s idle timeouts
    ///   of load balancers and of the ingress. Whether a PING also resets the ingress's idle
    ///   timer for an idle *stream* is not verified. A stream the ingress closes is reopened by
    ///   its session either way.
    /// - 20 s (gRPC's default) rides out the stalls of cellular and satellite links.
    /// - grpc-java servers by default accept one PING per 5 minutes between their own sends and
    ///   answer the third early one with `GOAWAY`. Through the ingress PINGs end at nginx, which
    ///   has no such rule. Connected straight to such a server, an idle connection is closed
    ///   after about 2 minutes and its sessions reconnect.
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(30),
            timeout: Duration::from_secs(20),
        }
    }
}

/// Opens `WriteStream` calls over one shared tonic `Channel`.
pub(crate) struct TonicConnector {
    handle: tokio::runtime::Handle,
    grpc: Grpc<Channel>,
    authorization: AsciiMetadataValue,
    origin: Uri,
}

impl fmt::Debug for TonicConnector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TonicConnector")
            .field("origin", &self.origin)
            .finish_non_exhaustive()
    }
}

impl TonicConnector {
    /// Prepares the channel without connecting.
    ///
    /// `base_api_url` is the same URL the v1 path uses (for example
    /// `https://api.gov.nominal.io/api`). The gRPC route is at the host root, so the `/api` path
    /// is dropped. `http://` URLs connect in plaintext, for local servers and tests.
    ///
    /// It may be called from outside a tokio runtime; `handle` is the runtime the channel's
    /// background work runs on.
    pub fn new(
        handle: &tokio::runtime::Handle,
        base_api_url: &str,
        token: &BearerToken,
        user_agent: &ProductAgent,
        opts: &WriteStreamOpts,
    ) -> Result<Self, StreamBuildError> {
        Self::build(
            handle,
            base_api_url,
            token,
            user_agent,
            opts,
            KeepAlive::default(),
            platform_tls_config,
        )
    }

    /// [`Self::new`] with the parts tests replace. `tls_config` is only called for `https`.
    fn build(
        handle: &tokio::runtime::Handle,
        base_api_url: &str,
        token: &BearerToken,
        user_agent: &ProductAgent,
        opts: &WriteStreamOpts,
        keep_alive: KeepAlive,
        tls_config: impl FnOnce() -> Result<ClientConfig, StreamBuildError>,
    ) -> Result<Self, StreamBuildError> {
        let origin = grpc_origin(base_api_url)?;
        let dialer = Dialer::new(origin.clone(), opts.connect_timeout, tls_config)?;

        let authorization = AsciiMetadataValue::try_from(format!("Bearer {}", token.as_str()))
            .map(|mut value| {
                value.set_sensitive(true);
                value
            })
            .map_err(|e| StreamBuildError::Client(format!("invalid bearer token: {e}")))?;
        let user_agent = crate::client::user_agent(user_agent).to_string();

        // The HTTP/2 windows an endpoint can set are receive windows. They bound what the server
        // may send, and responses are a few dozen bytes each, so hyper's defaults (2 MiB per
        // stream, 5 MiB per connection) stay. How fast requests leave is bounded by the server's
        // windows, which a client can't change.
        //
        // There is no request timeout: a call lives until the server ends it. The connect timeout
        // is the dialer's, because the endpoint's would turn into `UNKNOWN`, not `UNAVAILABLE`.
        let endpoint = Endpoint::from(tonic_endpoint_uri(&origin)?)
            .origin(origin.clone())
            .user_agent(user_agent)
            .map_err(|e| StreamBuildError::Client(format!("invalid user agent: {e}")))?
            .http2_keep_alive_interval(keep_alive.interval)
            .keep_alive_timeout(keep_alive.timeout)
            // gRPC servers treat PINGs on a connection without calls as abuse.
            .keep_alive_while_idle(false);

        let channel = {
            // Creating the channel spawns its worker, and the caller may not be on a runtime.
            let _runtime = handle.enter();
            endpoint.connect_with_connector_lazy(dialer)
        };

        let grpc = match opts.compression {
            WriteStreamCompression::None => Grpc::new(channel),
            WriteStreamCompression::Gzip => {
                Grpc::new(channel).send_compressed(CompressionEncoding::Gzip)
            }
            WriteStreamCompression::Zstd => {
                Grpc::new(channel).send_compressed(CompressionEncoding::Zstd)
            }
        };

        Ok(Self {
            handle: handle.clone(),
            grpc,
            authorization,
            origin,
        })
    }
}

impl StreamConnector for TonicConnector {
    fn open(&self, requests: mpsc::Receiver<OutboundMessage>) -> ResponseStream {
        Box::pin(self.start_call(requests))
    }
}

impl TonicConnector {
    fn start_call(&self, requests: mpsc::Receiver<OutboundMessage>) -> Responses {
        let (abandon, abandoned) = oneshot::channel();
        let mut request = tonic::Request::new(Requests {
            messages: requests,
            abandoned,
            done: false,
        });
        request
            .metadata_mut()
            .insert("authorization", self.authorization.clone());
        request
            .extensions_mut()
            .insert(GrpcMethod::new(SERVICE, METHOD));

        // The call is opened by a task, not by the first poll of the returned stream, so the
        // caller's messages reach the wire whether or not it is reading responses yet. The
        // server sends its response headers only with its first response.
        let mut grpc = self.grpc.clone();
        let opening = self.handle.spawn(async move {
            grpc.ready()
                .await
                .map_err(|e| Status::unavailable(format!("the channel is closed: {e}")))?;
            let path = PathAndQuery::from_static(WRITE_STREAM_PATH);
            let response = grpc.streaming(request, path, WriteStreamCodec).await?;
            Ok(response.into_inner())
        });

        Responses {
            state: ResponsesState::Opening(opening),
            abandon: Some(abandon),
        }
    }
}

/// The origin of the gRPC route: the scheme, host and port of the base API URL.
///
/// The ingress serves gRPC at the host root, not under the `/api` path of the v1 routes.
fn grpc_origin(base_api_url: &str) -> Result<Uri, StreamBuildError> {
    let url = url::Url::parse(base_api_url).map_err(|source| StreamBuildError::InvalidUrl {
        url: base_api_url.to_string(),
        source,
    })?;
    let unusable = |why: &str| {
        StreamBuildError::Client(format!(
            "can't derive the gRPC endpoint from base API url {base_api_url:?}: {why}"
        ))
    };
    if !matches!(url.scheme(), "http" | "https") {
        return Err(unusable("the scheme must be http or https"));
    }
    let host = url.host_str().ok_or_else(|| unusable("it has no host"))?;
    let origin = match url.port() {
        Some(port) => format!("{}://{host}:{port}", url.scheme()),
        None => format!("{}://{host}", url.scheme()),
    };
    origin.parse().map_err(|e| unusable(&format!("{e}")))
}

/// The URI tonic's endpoint is built from: the origin with the `http` scheme.
///
/// tonic only uses it to decide whether to wrap the connection in its own TLS, and it refuses an
/// `https` endpoint when another crate in the build turns on one of its TLS features without
/// configuring it here. The dialer has already done TLS by then, so tonic must not look for it.
/// Requests still carry the real scheme, from the endpoint's origin.
fn tonic_endpoint_uri(origin: &Uri) -> Result<Uri, StreamBuildError> {
    let authority = origin.authority().map(|a| a.as_str()).unwrap_or_default();
    format!("http://{authority}")
        .parse()
        .map_err(|e| StreamBuildError::Client(format!("invalid gRPC endpoint {origin}: {e}")))
}

/// The TLS configuration of the v1 HTTP client: the ring provider and the platform's
/// certificate verifier, so both transports accept the same servers on a user's machine.
///
/// The provider is passed explicitly. Nothing here installs a process-wide default.
fn platform_tls_config() -> Result<ClientConfig, StreamBuildError> {
    let tls_error = |e| StreamBuildError::Client(format!("failed to configure TLS: {e}"));
    Ok(
        ClientConfig::builder_with_provider(ring_crypto_provider().clone())
            .with_safe_default_protocol_versions()
            .map_err(tls_error)?
            .try_with_platform_verifier()
            .map_err(tls_error)?
            .with_no_client_auth(),
    )
}

type Io = MaybeHttpsStream<TokioIo<TcpStream>>;
type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Connects to the API host: TCP, then TLS for `https`.
///
/// tonic wraps every error from here in its `ConnectError`, which becomes `UNAVAILABLE`.
struct Dialer {
    connect: Connect,
    target: Uri,
    timeout: Duration,
}

enum Connect {
    Plain(HttpConnector),
    Tls(HttpsConnector<HttpConnector>),
}

impl Dialer {
    fn new(
        target: Uri,
        timeout: Duration,
        tls_config: impl FnOnce() -> Result<ClientConfig, StreamBuildError>,
    ) -> Result<Self, StreamBuildError> {
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        http.set_nodelay(true);
        http.set_keepalive(Some(TCP_KEEPALIVE));
        // Shared between the addresses of the host, so a dead first address leaves time for the
        // next. `timeout` below bounds the whole attempt.
        http.set_connect_timeout(Some(timeout));

        let connect = if target.scheme_str() == Some("https") {
            Connect::Tls(
                HttpsConnectorBuilder::new()
                    .with_tls_config(tls_config()?)
                    .https_only()
                    .enable_http2()
                    .wrap_connector(http),
            )
        } else {
            Connect::Plain(http)
        };
        Ok(Self {
            connect,
            target,
            timeout,
        })
    }
}

impl Service<Uri> for Dialer {
    type Response = Io;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Io, BoxError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match &mut self.connect {
            Connect::Plain(http) => http.poll_ready(cx).map_err(Into::into),
            Connect::Tls(https) => https.poll_ready(cx),
        }
    }

    /// Ignores tonic's URI (see [`tonic_endpoint_uri`]) and dials the target.
    fn call(&mut self, _endpoint: Uri) -> Self::Future {
        let target = self.target.clone();
        let dial: Self::Future = match &mut self.connect {
            Connect::Plain(http) => {
                let connecting = http.call(target.clone());
                Box::pin(async move { Ok(MaybeHttpsStream::Http(connecting.await?)) })
            }
            Connect::Tls(https) => {
                let connecting = https.call(target.clone());
                Box::pin(async move {
                    let io = connecting.await?;
                    require_http2(&io)?;
                    Ok(io)
                })
            }
        };
        let timeout = self.timeout;
        Box::pin(async move {
            match tokio::time::timeout(timeout, dial).await {
                Ok(connected) => connected,
                Err(_) => Err(format!("connecting to {target} timed out after {timeout:?}").into()),
            }
        })
    }
}

/// Fails a TLS connection on which the server did not agree to HTTP/2.
///
/// Without this, a host that only speaks HTTP/1.1 answers the HTTP/2 preface with an error page
/// and the call fails with a framing error that says nothing about the cause.
fn require_http2(io: &Io) -> Result<(), BoxError> {
    let MaybeHttpsStream::Https(tls) = io else {
        return Ok(());
    };
    let (_, session) = tls.inner().get_ref();
    if session.alpn_protocol() == Some(b"h2".as_slice()) {
        Ok(())
    } else {
        Err("the server did not negotiate HTTP/2 (ALPN h2), so gRPC is not available there".into())
    }
}

/// The request side of one call: the caller's messages, until the call is abandoned.
struct Requests {
    messages: mpsc::Receiver<OutboundMessage>,
    /// Resolves when the response stream is dropped or has ended.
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
        match ready!(self.messages.poll_recv(cx)) {
            Some(message) => Poll::Ready(Some(Outbound::Message(message))),
            None => {
                self.done = true;
                Poll::Ready(None)
            }
        }
    }
}

/// The response side of one call. See [`ResponseStream`] for what it yields.
struct Responses {
    state: ResponsesState,
    /// Dropping it tells [`Requests`] to abort the call.
    abandon: Option<oneshot::Sender<Infallible>>,
}

// `Open` is the state for nearly all of a call's life, and the whole stream is boxed once, so
// boxing the large variant would only add an allocation.
#[expect(clippy::large_enum_variant)]
enum ResponsesState {
    /// Connecting and waiting for the response headers.
    Opening(JoinHandle<Result<Streaming<WriteStreamResponse>, Status>>),
    Open(Streaming<WriteStreamResponse>),
    Done,
}

impl Responses {
    /// Ends the stream with `last`. A call that is over must stop sending, whoever ended it.
    fn finish(
        &mut self,
        last: Option<Result<WriteStreamResponse, Status>>,
    ) -> Poll<Option<Result<WriteStreamResponse, Status>>> {
        self.state = ResponsesState::Done;
        self.abandon = None;
        Poll::Ready(last)
    }
}

impl Stream for Responses {
    type Item = Result<WriteStreamResponse, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match &mut self.state {
                ResponsesState::Opening(opening) => match ready!(Pin::new(opening).poll(cx)) {
                    Ok(Ok(streaming)) => self.state = ResponsesState::Open(streaming),
                    Ok(Err(status)) => return self.finish(Some(Err(status))),
                    Err(e) => {
                        let status = Status::unavailable(format!("the call was not opened: {e}"));
                        return self.finish(Some(Err(status)));
                    }
                },
                ResponsesState::Open(streaming) => {
                    return match ready!(Pin::new(streaming).poll_next(cx)) {
                        Some(Ok(response)) => Poll::Ready(Some(Ok(response))),
                        last => self.finish(last),
                    };
                }
                ResponsesState::Done => return Poll::Ready(None),
            }
        }
    }
}

impl Drop for Responses {
    fn drop(&mut self) {
        if let ResponsesState::Opening(opening) = &self.state {
            opening.abort();
        }
    }
}

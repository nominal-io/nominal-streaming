//! gRPC transport for the channel-writer v2 `WriteStream` API.
//!
//! Channel-writer serves its native gRPC ingress at
//! `/nominal.channel_writer.v2.NominalChannelWriterService/*` on the origin root of the API host,
//! so the tonic [`Endpoint`] connects to the origin derived from the Conjure base URL rather than
//! to its `/api` path.

use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use conjure_object::BearerToken;
use http::uri::Parts;
use http::uri::Scheme;
use http::Uri;
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::connect::HttpConnector;
use nominal_api::tonic::nominal::channel_writer::v2::nominal_channel_writer_service_client::NominalChannelWriterServiceClient;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamRequest;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamResponse;
use rustls_platform_verifier::BuilderVerifierExt;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codec::CompressionEncoding;
use tonic::codec::Streaming;
use tonic::codegen::Service;
use tonic::metadata::Ascii;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::transport::Endpoint;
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
/// HTTPS origins use rustls with the platform certificate verifier and `h2` ALPN; HTTP origins
/// use cleartext HTTP/2 with prior knowledge (for local development and tests).
pub(crate) fn build_tonic_channel(
    origin: Uri,
    connect_timeout: Duration,
) -> Result<Channel, String> {
    // hyper-rustls requires an empty ALPN list here and sets it to `h2` in `enable_http2`.
    let tls_config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| format!("failed to configure TLS protocol versions: {e}"))?
    .with_platform_verifier()
    .map_err(|e| format!("failed to configure platform TLS verifier: {e}"))?
    .with_no_client_auth();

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

/// Opens channel-writer v2 `WriteStream` RPCs over a shared HTTP/2 [`Channel`].
///
/// Cheap to clone: the channel is a shared handle and the metadata values are small.
#[derive(Clone, Debug)]
pub(crate) struct GrpcWriteStreamClient {
    channel: Channel,
    auth_header: MetadataValue<Ascii>,
    user_agent: MetadataValue<Ascii>,
    ai_agent: MetadataValue<Ascii>,
    compression: V2Compression,
}

impl GrpcWriteStreamClient {
    pub(crate) fn new(
        channel: Channel,
        token: &BearerToken,
        agent: &ProductAgent,
        compression: V2Compression,
    ) -> Result<Self, String> {
        let mut auth_header = MetadataValue::try_from(format!("Bearer {}", token.as_str()))
            .map_err(|_| "bearer token is not a valid gRPC metadata value".to_string())?;
        auth_header.set_sensitive(true);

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

        Ok(Self {
            channel,
            auth_header,
            user_agent,
            ai_agent,
            compression,
        })
    }

    /// Opens a bidirectional `WriteStream` RPC that sends every request received on `outbound_rx`.
    ///
    /// Dropping every sender for `outbound_rx` half-closes the request stream. The returned future
    /// resolves once the server sends response headers, which channel-writer may defer until it
    /// answers the first request, so callers should be able to send requests while it is pending.
    pub(crate) async fn open_stream(
        &self,
        outbound_rx: mpsc::Receiver<WriteStreamRequest>,
    ) -> Result<Streaming<WriteStreamResponse>, Box<tonic::Status>> {
        // tonic strips `user-agent` (a reserved gRPC header) from metadata set on the request
        // itself, but keeps headers added by an interceptor; the channel then appends
        // `tonic/<version>` to the value.
        let auth_header = self.auth_header.clone();
        let user_agent = self.user_agent.clone();
        let ai_agent = self.ai_agent.clone();
        #[allow(clippy::result_large_err)]
        let add_metadata = move |mut request: tonic::Request<()>| {
            let metadata = request.metadata_mut();
            metadata.insert("authorization", auth_header.clone());
            metadata.insert("user-agent", user_agent.clone());
            metadata.insert(AI_AGENT_HEADER, ai_agent.clone());
            Ok::<_, tonic::Status>(request)
        };

        let mut client =
            NominalChannelWriterServiceClient::with_interceptor(self.channel.clone(), add_metadata);
        match self.compression {
            V2Compression::None => {}
            V2Compression::Gzip => {
                client = client.send_compressed(CompressionEncoding::Gzip);
            }
            V2Compression::Zstd => {
                client = client.send_compressed(CompressionEncoding::Zstd);
            }
        }

        client
            .write_stream(tonic::Request::new(ReceiverStream::new(outbound_rx)))
            .await
            .map(tonic::Response::into_inner)
            .map_err(Box::new)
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
    use super::*;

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

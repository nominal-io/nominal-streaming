use std::future::Future;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use conjure_object::BearerToken;
use futures::StreamExt;
use nominal_api::tonic::google::protobuf::Timestamp;
use nominal_api::tonic::nominal::channel_writer::v2::channel_data;
use nominal_api::tonic::nominal::channel_writer::v2::values;
use nominal_api::tonic::nominal::channel_writer::v2::write_stream_request;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelData;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;
use nominal_api::tonic::nominal::channel_writer::v2::DeclareSchemas;
use nominal_api::tonic::nominal::channel_writer::v2::Doubles;
use nominal_api::tonic::nominal::channel_writer::v2::PointData;
use nominal_api::tonic::nominal::channel_writer::v2::Schema;
use nominal_api::tonic::nominal::channel_writer::v2::Values;
use nominal_api::tonic::nominal::channel_writer::v2::WriteChunk;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamRequest;
use nominal_api::tonic::nominal::domains::v1::axis_values;
use nominal_api::tonic::nominal::domains::v1::AxisValues;
use nominal_api::tonic::nominal::domains::v1::TimeAxisValues;
use prost::Message;
use rstest::rstest;
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tonic::codec::Codec;
use tonic::codec::EncodeBody;
use tonic::codegen::Body;
use tonic::Code;

use super::codec::Outbound;
use super::codec::WriteStreamCodec;
use super::test_server::accepted;
use super::test_server::rejected;
use super::test_server::ClosedPort;
use super::test_server::TestServer;
use super::*;
use crate::client::PRODUCTION_API_URL;
use crate::write_stream::OutboundBody;

const PATIENCE: Duration = Duration::from_secs(10);
const TOKEN: &str = "test-token";

/// Fails the test instead of hanging it.
async fn within<T>(what: &str, future: impl Future<Output = T>) -> T {
    tokio::time::timeout(PATIENCE, future)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
}

fn token() -> BearerToken {
    BearerToken::new(TOKEN).unwrap()
}

fn connector_with(url: &str, opts: &WriteStreamOpts) -> TonicConnector {
    TonicConnector::new(
        &Handle::current(),
        url,
        &token(),
        &ProductAgent::default(),
        opts,
    )
    .unwrap()
}

fn connector(url: &str) -> TonicConnector {
    connector_with(url, &WriteStreamOpts::default())
}

/// A declaration, as the session sends it and as the server should decode it.
fn declaration(sequence_number: u64, schema_ids: &[u32]) -> (OutboundMessage, WriteStreamRequest) {
    let declare = DeclareSchemas {
        schemas: schema_ids
            .iter()
            .map(|&schema_id| Schema {
                schema_id,
                dataset_rid: "ri.catalog.main.dataset.1".to_string(),
                channel: format!("channel-{schema_id}"),
                tags: [("site".to_string(), "test".to_string())].into(),
                r#type: ChannelType::Double as i32,
                ..Default::default()
            })
            .collect(),
    };
    let message = OutboundMessage {
        sequence_number,
        body: OutboundBody::DeclareSchemas(Bytes::from(declare.encode_to_vec())),
    };
    let request = WriteStreamRequest {
        sequence_number,
        request: Some(write_stream_request::Request::DeclareSchemas(declare)),
    };
    (message, request)
}

/// A chunk of `points` doubles for one schema.
fn chunk(
    sequence_number: u64,
    schema_id: u32,
    points: usize,
) -> (OutboundMessage, WriteStreamRequest) {
    let timestamps = (0..points)
        .map(|i| Timestamp {
            seconds: 1_800_000_000 + i as i64,
            nanos: 123_456_789,
        })
        .collect();
    let chunk = WriteChunk {
        channels: vec![ChannelData {
            schema_id,
            data: Some(channel_data::Data::Points(PointData {
                axes: Some(AxisValues {
                    domain: Some(axis_values::Domain::Time(TimeAxisValues { timestamps })),
                }),
                values: Some(Values {
                    values: Some(values::Values::Doubles(Doubles {
                        values: (0..points).map(|i| i as f64 * 0.5).collect(),
                    })),
                }),
            })),
        }],
    };
    let message = OutboundMessage {
        sequence_number,
        body: OutboundBody::Chunk(Bytes::from(chunk.encode_to_vec())),
    };
    let request = WriteStreamRequest {
        sequence_number,
        request: Some(write_stream_request::Request::Chunk(chunk)),
    };
    (message, request)
}

/// A peer that takes connections and then says nothing, like a path that started dropping
/// packets. Returns its address.
async fn silent_peer() -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok(connection) = listener.accept().await {
            held.push(connection);
        }
    });
    addr
}

/// The next item of a response stream.
async fn next(responses: &mut ResponseStream) -> Option<Result<WriteStreamResponse, Status>> {
    within("a response", responses.next()).await
}

/// Asserts the stream ends with exactly one error and returns it.
async fn only_error(responses: &mut ResponseStream) -> Status {
    let status = next(responses)
        .await
        .expect("the stream ended without an error")
        .expect_err("expected the stream to fail");
    assert!(
        next(responses).await.is_none(),
        "nothing may follow the error"
    );
    status
}

// ---------------------------------------------------------------------------------------------
// The endpoint
// ---------------------------------------------------------------------------------------------

#[rstest]
#[case(PRODUCTION_API_URL, "https://api.gov.nominal.io")]
#[case("https://api.gov.nominal.io/api/", "https://api.gov.nominal.io")]
#[case("https://api.gov.nominal.io", "https://api.gov.nominal.io")]
#[case(
    "https://api.gov.nominal.io:8443/api",
    "https://api.gov.nominal.io:8443"
)]
#[case("https://api.gov.nominal.io:443/api", "https://api.gov.nominal.io")]
#[case("HTTPS://API.Example.com/api", "https://api.example.com")]
#[case(
    "https://user:secret@api.example.com/api?q=1#top",
    "https://api.example.com"
)]
#[case("http://localhost:8080/api", "http://localhost:8080")]
#[case("http://127.0.0.1:50051", "http://127.0.0.1:50051")]
#[case("http://[::1]:50051/api", "http://[::1]:50051")]
fn grpc_origin_is_the_host_root(#[case] base_api_url: &str, #[case] expected: &str) {
    let origin = grpc_origin(base_api_url).unwrap();
    assert_eq!(origin, expected.parse::<Uri>().unwrap());
    assert_eq!(origin.path(), "/", "the /api path must be gone");
}

#[rstest]
#[case("")]
#[case("api.gov.nominal.io/api")]
#[case("not a url")]
#[case("https://")]
fn unparseable_base_url_is_an_invalid_url(#[case] base_api_url: &str) {
    match grpc_origin(base_api_url) {
        Err(StreamBuildError::InvalidUrl { url, .. }) => assert_eq!(url, base_api_url),
        other => panic!("expected InvalidUrl, got {other:?}"),
    }
}

#[rstest]
#[case("ftp://api.gov.nominal.io/api")]
#[case("localhost:8080")]
#[case("unix:/tmp/socket")]
fn base_url_without_http_scheme_is_rejected(#[case] base_api_url: &str) {
    match grpc_origin(base_api_url) {
        Err(StreamBuildError::Client(message)) => {
            assert!(message.contains(base_api_url), "{message}");
            assert!(message.contains("http or https"), "{message}");
        }
        other => panic!("expected Client, got {other:?}"),
    }
}

#[tokio::test]
async fn new_rejects_a_bad_url_without_connecting() {
    let result = TonicConnector::new(
        &Handle::current(),
        "api.gov.nominal.io",
        &token(),
        &ProductAgent::default(),
        &WriteStreamOpts::default(),
    );
    assert!(matches!(result, Err(StreamBuildError::InvalidUrl { .. })));
}

#[test]
fn tonic_never_sees_an_https_endpoint() {
    let origin = grpc_origin("https://api.gov.nominal.io:8443/api").unwrap();
    assert_eq!(
        tonic_endpoint_uri(&origin).unwrap(),
        "http://api.gov.nominal.io:8443"
    );
}

#[test]
fn https_dials_tls_and_http_does_not() {
    let timeout = Duration::from_secs(1);
    let https = grpc_origin(PRODUCTION_API_URL).unwrap();
    let dialer = Dialer::new(https, timeout, platform_tls_config).unwrap();
    assert!(matches!(dialer.connect, Connect::Tls(_)));

    let http = grpc_origin("http://localhost:8080").unwrap();
    let dialer = Dialer::new(http, timeout, || panic!("http needs no TLS configuration")).unwrap();
    assert!(matches!(dialer.connect, Connect::Plain(_)));
}

#[test]
fn platform_tls_config_leaves_alpn_to_the_connector() {
    // hyper-rustls sets `h2` itself and refuses a configuration that already names protocols.
    assert!(platform_tls_config().unwrap().alpn_protocols.is_empty());
}

/// The runtime here is never driven, so nothing connects, and this thread is not inside it.
#[test]
fn production_url_builds_without_connecting() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let connector = TonicConnector::new(
        runtime.handle(),
        PRODUCTION_API_URL,
        &token(),
        &ProductAgent::default(),
        &WriteStreamOpts::default(),
    )
    .unwrap();
    assert_eq!(connector.origin, "https://api.gov.nominal.io");
    assert_eq!(
        format!("{connector:?}"),
        "TonicConnector { origin: https://api.gov.nominal.io/, .. }"
    );
}

// ---------------------------------------------------------------------------------------------
// The codec
// ---------------------------------------------------------------------------------------------

/// The gRPC frames tonic builds from a request stream: per message a 5-byte prefix (compression
/// flag, big-endian length) and the payload.
async fn request_body(items: Vec<Outbound>) -> Result<Vec<u8>, Status> {
    let source = futures::stream::iter(items.into_iter().map(Ok));
    let body = EncodeBody::new_client(WriteStreamCodec.encoder(), source, None, None);
    let mut body = std::pin::pin!(body);
    let mut bytes = Vec::new();
    while let Some(frame) = std::future::poll_fn(|cx| body.as_mut().poll_frame(cx)).await {
        bytes.extend_from_slice(&frame?.into_data().expect("requests have no trailers"));
    }
    Ok(bytes)
}

#[tokio::test]
async fn request_payload_is_the_message_bytes_as_they_are() {
    let (declare, _) = declaration(1, &[1, 2]);
    let (points, request) = chunk(2, 1, 5_000);
    let body = request_body(vec![
        Outbound::Message(declare.clone()),
        Outbound::Message(points.clone()),
    ])
    .await
    .unwrap();

    let mut expected = Vec::new();
    for message in [&declare, &points] {
        expected.push(0);
        expected.extend_from_slice(&(message.encoded_len() as u32).to_be_bytes());
        message.encode(&mut expected);
    }
    assert_eq!(body, expected);

    let payload = &body[body.len() - points.encoded_len()..];
    assert_eq!(WriteStreamRequest::decode(payload).unwrap(), request);
}

/// A failed body is what makes hyper reset the stream.
#[tokio::test]
async fn abort_fails_the_request_body() {
    let (message, _) = chunk(1, 1, 10);
    let result = request_body(vec![Outbound::Message(message), Outbound::Abort]).await;
    assert!(result.is_err());
}

// ---------------------------------------------------------------------------------------------
// Calls against a local server
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn messages_arrive_in_order_and_responses_flow_back() {
    let mut server = TestServer::start();
    let connector = connector(&server.url());
    let (tx, rx) = mpsc::channel(8);
    let mut responses = connector.open(rx);

    let sent = [
        declaration(1, &[1, 2]),
        chunk(2, 1, 1000),
        chunk(3, 2, 1),
        // Sequence number 0 is left off the wire, like any proto3 default.
        chunk(0, 1, 50_000),
    ];
    for (message, _) in &sent {
        tx.send(message.clone()).await.unwrap();
    }

    let mut call = server.next_call().await;
    for (_, expected) in &sent {
        let received = within("a request", call.next_request()).await.unwrap();
        assert_eq!(received.as_ref(), Some(expected));
    }

    assert!(call.accept([1]).await);
    assert!(call.accept([2, 3]).await);
    assert!(
        call.reject(0, Code::InvalidArgument, "SCHEMA_NOT_DECLARED")
            .await
    );
    assert_eq!(next(&mut responses).await.unwrap().unwrap(), accepted([1]));
    assert_eq!(
        next(&mut responses).await.unwrap().unwrap(),
        accepted([2, 3])
    );
    assert_eq!(
        next(&mut responses).await.unwrap().unwrap(),
        rejected(0, Code::InvalidArgument, "SCHEMA_NOT_DECLARED")
    );
}

#[tokio::test]
async fn call_carries_the_path_token_and_user_agent() {
    let mut server = TestServer::start();
    let agent = ProductAgent::new("nominal-matlab", "0.3.0").unwrap();
    let connector = TonicConnector::new(
        &Handle::current(),
        // The v1 path lives under /api. The gRPC route does not.
        &format!("{}/api", server.url()),
        &token(),
        &agent,
        &WriteStreamOpts::default(),
    )
    .unwrap();
    let (_tx, rx) = mpsc::channel(1);
    let _responses = connector.open(rx);

    let call = server.next_call().await;
    assert_eq!(
        call.uri.path(),
        "/nominal.channel_writer.v2.NominalChannelWriterService/WriteStream"
    );
    assert_eq!(call.uri.scheme_str(), Some("http"));
    assert_eq!(
        call.uri.authority().unwrap().as_str(),
        server.addr().to_string()
    );
    assert_eq!(
        call.metadata.get("authorization").unwrap(),
        "Bearer test-token"
    );
    let user_agent = call.metadata.get("user-agent").unwrap().to_str().unwrap();
    let ours = format!(
        "nominal-matlab/0.3.0 nominal-streaming/{} tonic/",
        env!("CARGO_PKG_VERSION")
    );
    assert!(user_agent.starts_with(&ours), "{user_agent}");
    assert_eq!(
        call.metadata.get("content-type").unwrap(),
        "application/grpc"
    );
    assert_eq!(call.metadata.get("te").unwrap(), "trailers");
    assert!(call.metadata.get("grpc-encoding").is_none());
    assert!(call.metadata.get("grpc-timeout").is_none());
}

/// channel-writer sends its response headers with its first response, which it sends only after
/// reading the first request. A client that waited for headers before sending would deadlock.
#[tokio::test]
async fn requests_flow_before_the_response_headers() {
    let mut server = TestServer::start();
    let connector = connector(&server.url());
    let (tx, rx) = mpsc::channel(8);
    let mut responses = connector.start_call(rx);

    let (first, expected) = declaration(1, &[1]);
    tx.send(first).await.unwrap();

    // The server gets the message although the client has not polled the responses once.
    let mut call = server.next_call().await;
    let received = within("the first request", call.next_request()).await;
    assert_eq!(received.unwrap(), Some(expected));

    // The server has sent nothing. Give headers time to arrive if it had: there are none, so
    // the client is still opening the call.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(futures::poll!(responses.next()).is_pending());
    assert!(matches!(responses.state, ResponsesState::Opening(_)));

    assert!(call.accept([1]).await);
    let response = within("a response", responses.next()).await;
    assert_eq!(response.unwrap().unwrap(), accepted([1]));
    assert!(matches!(responses.state, ResponsesState::Open(_)));
}

#[rstest]
#[case(Code::ResourceExhausted, "stream lifetime exceeded")]
#[case(Code::InvalidArgument, "channels[0].values: at most 50000 values")]
#[case(Code::Unavailable, "server is draining")]
#[tokio::test]
async fn status_after_responses_is_the_one_final_error(#[case] code: Code, #[case] message: &str) {
    let mut server = TestServer::start();
    let connector = connector(&server.url());
    let (tx, rx) = mpsc::channel(8);
    let mut responses = connector.open(rx);
    tx.send(chunk(1, 1, 10).0).await.unwrap();

    let mut call = server.next_call().await;
    within("a request", call.next_request()).await.unwrap();
    assert!(call.accept([1]).await);
    call.fail(Status::new(code, message)).await;

    assert_eq!(next(&mut responses).await.unwrap().unwrap(), accepted([1]));
    let status = only_error(&mut responses).await;
    assert_eq!(status.code(), code);
    assert_eq!(status.message(), message);
}

#[rstest]
#[case(Code::Unauthenticated, "invalid token")]
#[case(Code::Unavailable, "server is draining")]
#[tokio::test]
async fn status_before_any_response_is_the_one_final_error(
    #[case] code: Code,
    #[case] message: &str,
) {
    let mut server = TestServer::start();
    let connector = connector(&server.url());
    let (tx, rx) = mpsc::channel(8);
    let mut responses = connector.open(rx);

    // Rejected when the stream opens, before the server reads anything.
    server
        .next_call()
        .await
        .fail(Status::new(code, message))
        .await;

    let status = only_error(&mut responses).await;
    assert_eq!(status.code(), code);
    assert_eq!(status.message(), message);
    // The call is over, so the request side shuts as well.
    within("the request side to close", tx.closed()).await;
}

#[tokio::test]
async fn dropping_the_sender_half_closes_and_a_clean_close_ends_with_none() {
    let mut server = TestServer::start();
    let connector = connector(&server.url());
    let (tx, rx) = mpsc::channel(8);
    let mut responses = connector.open(rx);
    tx.send(chunk(1, 1, 10).0).await.unwrap();
    drop(tx);

    let mut call = server.next_call().await;
    assert!(within("a request", call.next_request())
        .await
        .unwrap()
        .is_some());
    let end = within("the half-close", call.next_request()).await;
    assert_eq!(
        end.unwrap(),
        None,
        "the server must see a clean end of requests"
    );

    // Half-closed is not cancelled: the server can still answer.
    assert!(call.accept([1]).await);
    call.finish();
    assert_eq!(next(&mut responses).await.unwrap().unwrap(), accepted([1]));
    assert!(next(&mut responses).await.is_none());
    assert!(next(&mut responses).await.is_none());
}

#[tokio::test]
async fn dropping_the_responses_resets_the_stream() {
    let mut server = TestServer::start();
    let connector = connector(&server.url());
    let (tx, rx) = mpsc::channel(8);
    let mut responses = connector.open(rx);
    tx.send(chunk(1, 1, 10).0).await.unwrap();

    let mut call = server.next_call().await;
    within("a request", call.next_request()).await.unwrap();
    assert!(call.accept([1]).await);
    assert_eq!(next(&mut responses).await.unwrap().unwrap(), accepted([1]));

    // The sender stays open: the server must see a reset, not the end of the requests.
    drop(responses);
    within("the reset to reach the server", call.client_gone()).await;
    let end = within("the request stream to fail", call.next_request()).await;
    assert!(end.is_err(), "expected a reset, got {end:?}");
    // The caller learns that the call is gone from its sender.
    within("the request side to close", tx.closed()).await;
}

#[tokio::test]
async fn dropping_the_responses_before_the_first_response_resets_the_stream() {
    let mut server = TestServer::start();
    let connector = connector(&server.url());
    let (tx, rx) = mpsc::channel(8);
    let responses = connector.open(rx);
    tx.send(chunk(1, 1, 10).0).await.unwrap();

    // The server has the call but has not answered, so the client is still waiting for headers.
    let mut call = server.next_call().await;
    within("a request", call.next_request()).await.unwrap();

    drop(responses);
    within("the reset to reach the server", call.client_gone()).await;
    within("the request side to close", tx.closed()).await;
}

/// hyper polls a request body only while the stream has send capacity, so a call the server has
/// stopped reading is reset when the server reads again, not when the responses are dropped.
#[tokio::test]
async fn a_call_blocked_on_flow_control_is_reset_once_the_server_reads() {
    const MESSAGES: u64 = 32;
    let mut server = TestServer::start();
    let connector = connector(&server.url());
    let (tx, rx) = mpsc::channel(MESSAGES as usize);
    let responses = connector.open(rx);
    // 16 MiB against a server that reads nothing: far more than its windows let through.
    for sequence_number in 1..=MESSAGES {
        tx.send(chunk(sequence_number, 1, 23_000).0).await.unwrap();
    }
    let mut call = server.next_call().await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    drop(responses);
    let mut received = 0;
    let end = loop {
        match within("the server to drain the call", call.next_request()).await {
            Ok(Some(_)) => received += 1,
            end => break end,
        }
    };
    assert!(end.is_err(), "expected a reset, got {end:?}");
    assert!(received < MESSAGES, "the abandoned call was sent in full");
    within("the reset to reach the server", call.client_gone()).await;
}

/// Port 1 is below the ports an OS hands out, so no server of another test can be there, and
/// connections to it are refused on every platform.
const REFUSING_URL: &str = "http://127.0.0.1:1";

#[tokio::test]
async fn refused_connection_is_unavailable() {
    let connector = connector(REFUSING_URL);
    let (tx, rx) = mpsc::channel(1);

    let status = only_error(&mut connector.open(rx)).await;
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    within("the request side to close", tx.closed()).await;
}

/// Whether the host refuses the connection or ignores it (see [`ClosedPort`]), the call fails
/// once the connect timeout has passed at the latest.
#[tokio::test]
async fn nothing_listening_is_unavailable_within_the_connect_timeout() {
    let port = ClosedPort::reserve();
    let opts = WriteStreamOpts::default().with_connect_timeout(Duration::from_millis(500));
    let connector = connector_with(&port.url(), &opts);
    let (_tx, rx) = mpsc::channel(1);
    let started = Instant::now();

    let status = only_error(&mut connector.open(rx)).await;
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn channel_connects_again_after_a_failed_attempt() {
    let port = ClosedPort::reserve();
    let opts = WriteStreamOpts::default().with_connect_timeout(Duration::from_millis(500));
    let connector = connector_with(&port.url(), &opts);
    let (_tx, rx) = mpsc::channel(1);
    let status = only_error(&mut connector.open(rx)).await;
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");

    let mut server = TestServer::start_on(port);
    server.handle_calls(|call| call.accept_all());
    let (tx, rx) = mpsc::channel(1);
    let mut responses = connector.open(rx);
    tx.send(chunk(1, 1, 10).0).await.unwrap();
    assert_eq!(next(&mut responses).await.unwrap().unwrap(), accepted([1]));
}

/// A server that sent a status ended the call itself. Here the connection goes away under it.
#[tokio::test]
async fn losing_the_server_mid_stream_is_one_transport_error() {
    let mut server = TestServer::start();
    let connector = connector(&server.url());
    let (tx, rx) = mpsc::channel(8);
    let mut responses = connector.open(rx);
    tx.send(chunk(1, 1, 10).0).await.unwrap();

    let mut call = server.next_call().await;
    within("a request", call.next_request()).await.unwrap();
    assert!(call.accept([1]).await);
    assert_eq!(next(&mut responses).await.unwrap().unwrap(), accepted([1]));

    server.kill();
    let status = only_error(&mut responses).await;
    assert_ne!(status.code(), Code::Ok);
    // This is what tells a transport failure from a status the server sent.
    assert!(std::error::Error::source(&status).is_some(), "{status:?}");
    within("the request side to close", tx.closed()).await;
}

#[tokio::test]
async fn calls_reconnect_after_the_connection_is_lost() {
    let mut server = TestServer::start();
    let connector = connector(&server.url());
    let (tx, rx) = mpsc::channel(8);
    let mut responses = connector.open(rx);
    tx.send(chunk(1, 1, 10).0).await.unwrap();
    let mut call = server.next_call().await;
    assert!(call.accept([1]).await);
    assert_eq!(next(&mut responses).await.unwrap().unwrap(), accepted([1]));

    let mut server = server.restart();
    only_error(&mut responses).await;

    server.handle_calls(|call| call.accept_all());
    let (tx, rx) = mpsc::channel(8);
    let mut responses = connector.open(rx);
    tx.send(chunk(1, 1, 10).0).await.unwrap();
    assert_eq!(next(&mut responses).await.unwrap().unwrap(), accepted([1]));
    assert_eq!(server.connections(), 1);
}

#[tokio::test]
async fn gzip_round_trips() {
    let mut server = TestServer::start();
    let opts = WriteStreamOpts::default().with_compression(WriteStreamCompression::Gzip);
    let connector = connector_with(&server.url(), &opts);
    let (tx, rx) = mpsc::channel(8);
    let mut responses = connector.open(rx);

    let sent = [declaration(1, &[1]), chunk(2, 1, 20_000)];
    for (message, _) in &sent {
        tx.send(message.clone()).await.unwrap();
    }

    let mut call = server.next_call().await;
    assert_eq!(call.metadata.get("grpc-encoding").unwrap(), "gzip");
    for (_, expected) in &sent {
        let received = within("a request", call.next_request()).await.unwrap();
        assert_eq!(received.as_ref(), Some(expected));
    }
    assert!(call.accept([1, 2]).await);
    assert_eq!(
        next(&mut responses).await.unwrap().unwrap(),
        accepted([1, 2])
    );
}

#[tokio::test]
async fn concurrent_calls_share_one_connection() {
    const CALLS: u64 = 6;
    const MESSAGES: u64 = 20;
    let mut server = TestServer::start();
    let connector = std::sync::Arc::new(connector(&server.url()));

    let clients = (0..CALLS).map(|_| {
        let connector = connector.clone();
        async move {
            let (tx, rx) = mpsc::channel(4);
            let mut responses = connector.open(rx);
            let send = async {
                for sequence_number in 1..=MESSAGES {
                    tx.send(chunk(sequence_number, 1, 2_000).0).await.unwrap();
                }
                drop(tx);
            };
            let receive = async {
                let mut acknowledged = Vec::new();
                while let Some(response) = next(&mut responses).await {
                    acknowledged.push(response.unwrap());
                }
                acknowledged
            };
            futures::join!(send, receive).1
        }
    });
    let clients = tokio::spawn(futures::future::join_all(clients));

    // All calls are open at once before any of them is answered.
    let mut calls = Vec::new();
    for _ in 0..CALLS {
        calls.push(server.next_call().await);
    }
    let peers: Vec<_> = calls.iter().map(|call| call.remote_addr.unwrap()).collect();
    assert!(peers.iter().all(|peer| *peer == peers[0]), "{peers:?}");
    for call in calls {
        tokio::spawn(call.accept_all());
    }

    for acknowledged in within("the calls to finish", clients).await.unwrap() {
        let expected: Vec<_> = (1..=MESSAGES).map(|n| accepted([n])).collect();
        assert_eq!(acknowledged, expected);
    }
    assert_eq!(server.connections(), 1);
}

#[test]
fn new_and_open_work_from_a_thread_outside_the_runtime() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let mut server = TestServer::start();
    server.handle_calls(|call| call.accept_all());
    let url = server.url();
    let handle = runtime.handle().clone();

    // This thread has no runtime context, like a Python thread calling into the bindings.
    assert!(Handle::try_current().is_err());
    let connector = TonicConnector::new(
        &handle,
        &url,
        &token(),
        &ProductAgent::default(),
        &WriteStreamOpts::default(),
    )
    .unwrap();
    let (tx, rx) = mpsc::channel(1);
    let mut responses = connector.open(rx);

    tx.blocking_send(chunk(1, 1, 10).0).unwrap();
    let response = runtime.block_on(next(&mut responses));
    assert_eq!(response.unwrap().unwrap(), accepted([1]));
}

/// Only the keepalive can tell that the peer is gone when the connection stays open.
#[tokio::test]
async fn silent_peer_is_noticed_by_the_keepalive() {
    let url = format!("http://{}", silent_peer().await);
    let keep_alive = KeepAlive {
        interval: Duration::from_millis(200),
        timeout: Duration::from_millis(200),
    };
    let connector = TonicConnector::build(
        &Handle::current(),
        &url,
        &token(),
        &ProductAgent::default(),
        &WriteStreamOpts::default(),
        keep_alive,
        platform_tls_config,
    )
    .unwrap();
    let (tx, rx) = mpsc::channel(1);
    let mut responses = connector.open(rx);
    tx.send(chunk(1, 1, 10).0).await.unwrap();

    let status = only_error(&mut responses).await;
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
}

// ---------------------------------------------------------------------------------------------
// TLS
// ---------------------------------------------------------------------------------------------

/// The connect timeout covers the TLS handshake, not only the TCP connection.
#[tokio::test]
async fn stalled_tls_handshake_times_out_as_unavailable() {
    let url = format!("https://{}", silent_peer().await);
    let opts = WriteStreamOpts::default().with_connect_timeout(Duration::from_millis(500));
    let connector = connector_with(&url, &opts);
    let (_tx, rx) = mpsc::channel(1);
    let started = Instant::now();

    let status = only_error(&mut connector.open(rx)).await;
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    assert!(status.message().contains("timed out"), "{status:?}");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
}

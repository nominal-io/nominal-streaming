//! A scriptable `WriteStream` server on loopback, for tests.
//!
//! nominal-api ships no server code, so [`WriteStreamService`] is the service tonic-build would
//! generate, written by hand. Like channel-writer (grpc-java) it sends its response headers only
//! with the first response of a call, and it accepts gzip.
//!
//! [`TestServer`] serves it on `127.0.0.1`, on a runtime of its own, so killing the server drops
//! its connections the way a dying process would. Script it from the test body:
//!
//! ```ignore
//! let mut server = TestServer::start();
//! let connector = TonicConnector::new(&handle, &server.url(), &token, &agent, &opts)?;
//! let responses = connector.open(requests);
//!
//! let mut call = server.next_call().await; // one per WriteStream call, in arrival order
//! assert_eq!(call.uri.path(), "/nominal.channel_writer.v2.NominalChannelWriterService/WriteStream");
//! assert_eq!(call.metadata.get("authorization").unwrap(), "Bearer token");
//! let request = call.next_request().await?.unwrap(); // Ok(None): the client half-closed
//! call.accept([request.sequence_number]).await; // or `reject`, or `send`
//! call.fail(Status::resource_exhausted("stream lifetime exceeded")).await; // or `finish`
//! ```
//!
//! or answer every call from a handler, which runs once per call on the server's runtime:
//!
//! ```ignore
//! server.handle_calls(|call| call.accept_all());
//! ```
//!
//! [`TestServer::connections`] counts accepted connections. [`TestServer::kill`] stops the
//! server abruptly and [`TestServer::restart`] also brings it back on the same port. A
//! [`ClosedPort`] is a port without a server until [`TestServer::start_on`] starts one there.
//! [`service`] gives the bare service, to serve over another transport.

use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use futures::stream;
use futures::StreamExt;
use nominal_api::tonic::google::rpc;
use nominal_api::tonic::nominal::channel_writer::v2::write_stream_response;
use nominal_api::tonic::nominal::channel_writer::v2::Accepted;
use nominal_api::tonic::nominal::channel_writer::v2::Rejected;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamRequest;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamResponse;
use tokio::net::TcpListener;
use tokio::net::TcpSocket;
use tokio::sync::mpsc;
use tonic::codec::CompressionEncoding;
use tonic::codec::ProstCodec;
use tonic::codegen::http;
use tonic::codegen::BoxFuture;
use tonic::codegen::BoxStream;
use tonic::codegen::Service;
use tonic::metadata::MetadataMap;
use tonic::server::NamedService;
use tonic::server::StreamingService;
use tonic::transport::server::TcpIncoming;
use tonic::transport::Server;
use tonic::transport::Uri;
use tonic::Request;
use tonic::Response;
use tonic::Status;
use tonic::Streaming;

use super::SERVICE;
use super::WRITE_STREAM_PATH;
use crate::write_stream::MAX_MESSAGE_BYTES;

/// How long [`TestServer::next_call`] waits before it fails the test.
const PATIENCE: Duration = Duration::from_secs(10);

/// One `WriteStream` call, as the server sees it.
///
/// Dropping it ends the call with `OK`.
pub(crate) struct Call {
    /// The request URI: the scheme and authority the client addressed, and the method's path.
    pub uri: Uri,
    /// The request headers.
    pub metadata: MetadataMap,
    /// The client's address. Calls on one connection share it.
    pub remote_addr: Option<SocketAddr>,
    requests: Streaming<WriteStreamRequest>,
    responses: mpsc::Sender<Result<WriteStreamResponse, Status>>,
}

impl Call {
    /// The next request. `Ok(None)` means the client half-closed, and `Err` that it reset the
    /// stream or the connection broke.
    pub async fn next_request(&mut self) -> Result<Option<WriteStreamRequest>, Status> {
        self.requests.message().await
    }

    /// Sends a response. The first one also sends the response headers. Returns false if the
    /// client is gone.
    pub async fn send(&mut self, response: WriteStreamResponse) -> bool {
        self.responses.send(Ok(response)).await.is_ok()
    }

    /// Sends `Accepted` for these sequence numbers.
    pub async fn accept(&mut self, sequence_numbers: impl IntoIterator<Item = u64>) -> bool {
        self.send(accepted(sequence_numbers)).await
    }

    /// Sends `Rejected` for one message. The call stays open.
    pub async fn reject(&mut self, sequence_number: u64, code: tonic::Code, message: &str) -> bool {
        self.send(rejected(sequence_number, code, message)).await
    }

    /// Ends the call with a status, as trailers.
    pub async fn fail(self, status: Status) {
        let _ = self.responses.send(Err(status)).await;
    }

    /// Ends the call with `OK`.
    pub fn finish(self) {}

    /// Resolves once the client has reset the stream or the connection is gone. A half-close
    /// does not resolve it.
    pub async fn client_gone(&mut self) {
        self.responses.closed().await
    }

    /// Accepts every request until the client half-closes, then ends the call with `OK`.
    pub async fn accept_all(mut self) {
        while let Ok(Some(request)) = self.next_request().await {
            if !self.accept([request.sequence_number]).await {
                return;
            }
        }
    }
}

pub(crate) fn accepted(sequence_numbers: impl IntoIterator<Item = u64>) -> WriteStreamResponse {
    WriteStreamResponse {
        response: Some(write_stream_response::Response::Accepted(Accepted {
            sequence_numbers: sequence_numbers.into_iter().collect(),
        })),
    }
}

pub(crate) fn rejected(
    sequence_number: u64,
    code: tonic::Code,
    message: &str,
) -> WriteStreamResponse {
    WriteStreamResponse {
        response: Some(write_stream_response::Response::Rejected(Rejected {
            sequence_number,
            status: Some(rpc::Status {
                code: code as i32,
                message: message.to_string(),
                details: Vec::new(),
            }),
        })),
    }
}

/// The `WriteStream` service and the calls it receives.
pub(crate) fn service() -> (WriteStreamService, mpsc::UnboundedReceiver<Call>) {
    let (calls, incoming_calls) = mpsc::unbounded_channel();
    (WriteStreamService { calls }, incoming_calls)
}

/// What tonic-build would generate for `NominalChannelWriterService`, with only `WriteStream`.
#[derive(Clone)]
pub(crate) struct WriteStreamService {
    calls: mpsc::UnboundedSender<Call>,
}

impl NamedService for WriteStreamService {
    const NAME: &'static str = SERVICE;
}

impl Service<http::Request<tonic::body::Body>> for WriteStreamService {
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        let uri = request.uri().clone();
        if uri.path() != WRITE_STREAM_PATH {
            let unimplemented = Status::unimplemented(format!("no method at {}", uri.path()));
            return Box::pin(async move { Ok(unimplemented.into_http()) });
        }
        let method = WriteStream {
            calls: self.calls.clone(),
            uri,
        };
        Box::pin(async move {
            let codec = ProstCodec::<WriteStreamResponse, WriteStreamRequest>::default();
            let mut grpc = tonic::server::Grpc::new(codec)
                .accept_compressed(CompressionEncoding::Gzip)
                .max_decoding_message_size(MAX_MESSAGE_BYTES);
            Ok(grpc.streaming(method, request).await)
        })
    }
}

struct WriteStream {
    calls: mpsc::UnboundedSender<Call>,
    uri: Uri,
}

impl StreamingService<WriteStreamRequest> for WriteStream {
    type Response = WriteStreamResponse;
    type ResponseStream = BoxStream<WriteStreamResponse>;
    type Future = BoxFuture<Response<Self::ResponseStream>, Status>;

    fn call(&mut self, request: Request<Streaming<WriteStreamRequest>>) -> Self::Future {
        let remote_addr = request.remote_addr();
        let (metadata, _, requests) = request.into_parts();
        let (responses, mut outbound) = mpsc::channel(64);
        let delivered = self.calls.send(Call {
            uri: self.uri.clone(),
            metadata,
            remote_addr,
            requests,
            responses,
        });
        Box::pin(async move {
            if delivered.is_err() {
                return Err(Status::unavailable("the test server has stopped"));
            }
            // tonic sends the response headers when this future resolves. grpc-java sends them
            // with its first response, so wait for one: a client that needs headers before it
            // sends its first message would hang here, as it would against the real server.
            let responses: Self::ResponseStream = match outbound.recv().await {
                None => Box::pin(stream::empty()),
                Some(Err(status)) => return Err(status),
                Some(Ok(first)) => {
                    let rest = stream::poll_fn(move |cx| outbound.poll_recv(cx));
                    Box::pin(stream::iter([Ok(first)]).chain(rest))
                }
            };
            Ok(Response::new(responses))
        })
    }
}

/// A port on `127.0.0.1` where nothing listens, like a host whose server is down. Linux refuses
/// connections to it and macOS ignores them, so there they time out. Nothing else can take the
/// port meanwhile, and [`TestServer::start_on`] brings a server up on it.
pub(crate) struct ClosedPort {
    /// Bound, but not listening.
    socket: TcpSocket,
    addr: SocketAddr,
}

impl ClosedPort {
    pub fn reserve() -> Self {
        let socket = TcpSocket::new_v4().expect("failed to create a socket");
        socket
            .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .expect("failed to bind a free port");
        let addr = socket.local_addr().expect("a bound socket has an address");
        Self { socket, addr }
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// The base API URL to give the connector.
    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }
}

/// A `WriteStream` server on `127.0.0.1`. Dropping it kills it.
pub(crate) struct TestServer {
    addr: SocketAddr,
    /// A second handle to the listening socket. It keeps the port over a [`Self::restart`].
    listener: std::net::TcpListener,
    calls: Option<mpsc::UnboundedReceiver<Call>>,
    connections: Arc<AtomicUsize>,
    runtime: Option<tokio::runtime::Runtime>,
}

impl TestServer {
    /// Starts a plaintext server on a free port.
    pub fn start() -> Self {
        Self::serve(listen_on_a_free_port)
    }

    /// Starts a plaintext server on a port where nothing listened until now.
    pub fn start_on(port: ClosedPort) -> Self {
        Self::serve(move || port.socket.listen(1024))
    }

    /// Kills the server and starts a new one on the same port, like a process that crashed and
    /// came back. A connection made in between waits for the new server.
    pub fn restart(mut self) -> Self {
        self.shut_down();
        let listener = self.listener.try_clone();
        Self::serve(move || TcpListener::from_std(listener?))
    }

    /// `listen` runs on the server's runtime, which is where a listener must be made.
    fn serve(listen: impl FnOnce() -> io::Result<TcpListener>) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("write-stream-test-server")
            .enable_all()
            .build()
            .expect("failed to start the test server's runtime");
        let (incoming, listener) = {
            let _runtime = runtime.enter();
            let listener = listen()
                .and_then(TcpListener::into_std)
                .expect("failed to listen");
            let spare = listener.try_clone().expect("failed to clone the listener");
            let listener = TcpListener::from_std(listener).expect("failed to listen");
            (TcpIncoming::from(listener).with_nodelay(Some(true)), spare)
        };
        let addr = listener.local_addr().expect("a listener has an address");

        let connections = Arc::new(AtomicUsize::new(0));
        let accepted = connections.clone();
        let incoming = incoming.inspect(move |connection| {
            if connection.is_ok() {
                accepted.fetch_add(1, Ordering::SeqCst);
            }
        });

        let (service, calls) = service();
        let server = Server::builder().add_service(service);
        runtime.spawn(async move {
            let served = server.serve_with_incoming(incoming).await;
            served.expect("the test server failed");
        });

        Self {
            addr,
            listener,
            calls: Some(calls),
            connections,
            runtime: Some(runtime),
        }
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// The base API URL to give the connector.
    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Connections accepted so far.
    pub fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }

    /// The next `WriteStream` call to arrive. Panics if none does within 10 seconds.
    pub async fn next_call(&mut self) -> Call {
        let calls = self
            .calls
            .as_mut()
            .expect("handle_calls took over the calls of this server");
        tokio::time::timeout(PATIENCE, calls.recv())
            .await
            .expect("no WriteStream call reached the test server")
            .expect("the test server has stopped")
    }

    /// Runs `handler` for every call from now on, each in its own task on the server's runtime.
    pub fn handle_calls<H, F>(&mut self, handler: H)
    where
        H: Fn(Call) -> F + Send + 'static,
        F: Future<Output = ()> + Send + 'static,
    {
        let mut calls = self
            .calls
            .take()
            .expect("handle_calls was already called on this server");
        let runtime = self.runtime.as_ref().expect("the server is running");
        runtime.spawn(async move {
            while let Some(call) = calls.recv().await {
                tokio::spawn(handler(call));
            }
        });
    }

    /// Stops the server for good. Its connections are dropped without a `GOAWAY` before this
    /// returns, and its port is released.
    pub fn kill(mut self) {
        self.shut_down();
    }

    /// Stops the runtime and waits until its tasks, and with them every connection, are gone.
    fn shut_down(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            // A runtime can't be dropped on a thread that is inside another one, where tests are.
            std::thread::spawn(move || drop(runtime))
                .join()
                .expect("the test server's runtime failed to stop");
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            // Nothing is waiting for it, so don't block the end of a test.
            runtime.shutdown_background();
        }
    }
}

fn listen_on_a_free_port() -> io::Result<TcpListener> {
    let listener = std::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    listener.set_nonblocking(true)?;
    TcpListener::from_std(listener)
}

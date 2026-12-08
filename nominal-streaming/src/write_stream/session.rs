//! The owner task of one `WriteStream` call.
//!
//! One task per stream of the pool owns everything about that stream: the chunks it has received
//! and not resolved, the messages in flight on the current call, the schemas declared on it, the
//! sequence counter and the reconnect backoff. Nothing is shared, so nothing needs a lock. The
//! only things it shares with the rest of the pool are its input channel and [`Accounting`].
//!
//! # Resolving chunks
//!
//! A chunk arrives as a [`QueuedChunk`], which reports itself as dropped if nobody takes it. The
//! task takes it out and wraps it in an [`Unresolved`] in the same breath, and keeps it in one
//! queue, `pending`, in the order received. A chunk leaves that queue through exactly one of
//! [`Unresolved::accepted`] and [`Unresolved::dropped`], which consume it. Dropping an
//! [`Unresolved`] any other way resolves it as dropped. So a chunk can be neither resolved
//! twice nor forgotten.
//!
//! That also covers a session that stops early, because its task is aborted, its runtime shuts
//! down or it panics: the chunks it holds resolve themselves as they are dropped, and
//! [`Session`]'s own `Drop` closes the input and empties it. Dropping the stream waits for every
//! point to be resolved, so without this it would wait forever.
//!
//! # One call
//!
//! The server reads one message at a time and answers it before it reads the next, so answers
//! arrive in the order the messages were sent. `in_flight` is that order: an answer always
//! belongs to its head. Chunks are sent in the order received and never overtake one another,
//! so the chunks in flight are always the first `sent` entries of `pending`.
//!
//! A chunk is sent only once every schema it uses has been *accepted* on the current call.
//! Schemas are declared for all the chunks held, up to 100 per message, ahead of the chunks
//! that need them.
//!
//! # When a call ends
//!
//! Nothing is ever sent twice on a live call, and there is no timer per message. When a call
//! ends, or its oldest unanswered message has waited longer than the liveness timeout, the call
//! is dropped and everything unanswered is sent again on a new one: the schemas are declared
//! again first, then the chunks in their original order, with new sequence numbers.
//!
//! The one exception is a call that ended *because of* a message: one that failed validation
//! (`INVALID_ARGUMENT`) or was over the size limit. That message is the head of `in_flight`, and
//! it is dropped instead of replayed, because the server would end every later call the same
//! way.
//!
//! The new call is opened at once if the server accepted a chunk on the old one, and the old
//! one did not end on a message or on the token. In every other case it waits for the backoff,
//! which doubles until the server accepts a chunk again. Declarations do not count: every call
//! starts with one, so a server that takes the declaration and then fails the chunk, every
//! time, would be called in a tight loop.
//!
//! # A refused token
//!
//! `UNAUTHENTICATED` and `PERMISSION_DENIED` say something about the call, not about a message,
//! also when they arrive in a `Rejected`: the server authorizes every write with the token the
//! call was opened with, so every later message would be refused the same way. The call is
//! given up, nothing is dropped, and everything is replayed on the next one.
//!
//! # Rejected declarations
//!
//! The server applies a declaration whole or not at all. When it rejects a declaration of
//! several schemas, those schemas are declared again one per message, so that only the chunks
//! using the schema that is actually refused are dropped. A schema refused on its own takes
//! with it every chunk held at that moment that uses it.
//!
//! What happens next depends on why it was refused ([`is_transient`]). After a failure that may
//! pass, a later chunk gets a fresh attempt. Anything else is the server's verdict on the
//! schema, and it is recorded with [`SchemaEntry::refuse`]: the schema is never declared again,
//! chunks that still arrive with it are dropped on arrival, and the chunk builder stops packing
//! its points next to those of healthy channels.

use std::collections::HashSet;
use std::collections::VecDeque;
use std::future;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use nominal_api::tonic::google::rpc::Status as RpcStatus;
use nominal_api::tonic::nominal::channel_writer::v2::write_stream_response::Response;
use nominal_api::tonic::nominal::channel_writer::v2::DeclareSchemas;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamResponse;
use prost::Message;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::time::Instant;
use tonic::Code;
use tonic::Status;
use tracing::debug;
use tracing::error;
use tracing::warn;

use crate::write_stream::Accounting;
use crate::write_stream::BuiltChunk;
use crate::write_stream::OutboundBody;
use crate::write_stream::OutboundMessage;
use crate::write_stream::QueuedChunk;
use crate::write_stream::ResponseStream;
use crate::write_stream::SchemaEntry;
use crate::write_stream::SchemaId;
use crate::write_stream::StreamConnector;
use crate::write_stream::WriteStreamError;
use crate::write_stream::WriteStreamOpts;
use crate::write_stream::MAX_SCHEMAS_PER_DECLARE;

/// Capacity of the queue between a session and the transport, in messages.
///
/// The in-flight window is what bounds pipelining. This queue only hands messages over, so it
/// is as short as it goes: a message then counts as sent, for the ack latency and the liveness
/// deadline, when the transport is about to write it and not while it waits behind others.
const OUTBOUND_QUEUE_MESSAGES: usize = 1;

/// Runs stream `stream_index` of a pool.
///
/// It receives chunks pinned to this stream, declares their schemas, sends them within the
/// in-flight window, and resolves each one through `accounting` exactly once. When a call ends
/// it opens a new one and replays what was not answered.
///
/// The future completes once `chunks` is closed and every chunk it received is resolved. If it
/// is dropped before that (its task is aborted, its runtime shuts down, or it panics), every
/// chunk it holds is resolved as dropped and `chunks` is closed and emptied, so nothing waits
/// for them forever.
pub(crate) async fn run_session(
    stream_index: usize,
    opts: WriteStreamOpts,
    connector: Arc<dyn StreamConnector>,
    accounting: Arc<Accounting>,
    chunks: mpsc::Receiver<QueuedChunk>,
) {
    Session::new(stream_index, &opts, connector, accounting, chunks)
        .run()
        .await;
}

/// Why a chunk is dropped when its session goes away before the server answered it.
fn task_stopped() -> WriteStreamError {
    WriteStreamError::StreamEnded(
        "the stream task stopped before the chunk was acknowledged".to_string(),
    )
}

/// A chunk the session has received and not resolved yet.
///
/// It must reach `Accounting` exactly once: twice corrupts the unflushed-point count and the
/// byte budget, never leaves the stream waiting forever when it is dropped. The two ways out
/// consume the value, and `Drop` covers every path that takes neither.
#[must_use = "a chunk must be resolved as accepted or dropped"]
struct Unresolved {
    /// Position in the order this session received its chunks. Ties a message in flight to its
    /// entry in `pending` so that an answer can never resolve another chunk.
    id: u64,
    chunk: BuiltChunk,
    accounting: Arc<Accounting>,
    /// Whether it has been sent on any call, which tells a first send from a replay.
    sent_before: bool,
    resolved: bool,
}

impl Unresolved {
    fn new(id: u64, chunk: BuiltChunk, accounting: Arc<Accounting>) -> Self {
        Self {
            id,
            chunk,
            accounting,
            sent_before: false,
            resolved: false,
        }
    }

    fn uses(&self, schema: SchemaId) -> bool {
        self.chunk.channels.iter().any(|c| c.schema.id == schema)
    }

    /// Why the chunk can never be sent, if the server has refused one of its schemas for good.
    fn refusal(&self) -> Option<&str> {
        self.chunk
            .channels
            .iter()
            .find_map(|channel| channel.schema.refusal())
    }

    /// The server accepted the chunk, `latency` after it was last sent.
    fn accepted(mut self, latency: Duration) {
        self.resolved = true;
        self.accounting.chunk_accepted(&self.chunk, latency);
    }

    /// The chunk will not reach Core.
    fn dropped(mut self, error: &WriteStreamError) {
        self.resolved = true;
        self.accounting.chunk_dropped(&self.chunk, error);
    }
}

impl Drop for Unresolved {
    fn drop(&mut self) {
        if !self.resolved {
            // The session is going away with this chunk unanswered: its task was aborted, its
            // runtime shut down, or it panicked. Nothing else knows about the chunk, so
            // releasing it here is the only way the stream's shutdown does not wait for it
            // forever.
            self.accounting.chunk_dropped(&self.chunk, &task_stopped());
        }
    }
}

/// A message sent on the current call and not answered yet.
struct InFlight {
    sequence_number: u64,
    sent_at: Instant,
    kind: InFlightKind,
}

enum InFlightKind {
    /// The chunk with this [`Unresolved::id`].
    Chunk {
        id: u64,
    },
    Declaration {
        schemas: Vec<Arc<SchemaEntry>>,
    },
}

/// The messages in flight on one call, oldest first. It keeps the in-flight gauge in step, also
/// when the call is dropped with messages unanswered.
struct InFlightQueue {
    messages: VecDeque<InFlight>,
    accounting: Arc<Accounting>,
}

impl InFlightQueue {
    fn push(&mut self, message: InFlight) {
        self.messages.push_back(message);
        self.accounting.metrics.in_flight_changed(1);
    }

    fn pop(&mut self) -> Option<InFlight> {
        let message = self.messages.pop_front()?;
        self.accounting.metrics.in_flight_changed(-1);
        Some(message)
    }

    fn front(&self) -> Option<&InFlight> {
        self.messages.front()
    }

    fn len(&self) -> usize {
        self.messages.len()
    }

    fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }
}

impl Drop for InFlightQueue {
    fn drop(&mut self) {
        self.accounting
            .metrics
            .in_flight_changed(-(self.messages.len() as i64));
    }
}

/// One `WriteStream` call and what is known about it.
///
/// Dropping it cancels the call: the transport resets the stream once the response stream is
/// gone, whether or not the request sender went first. There is no half-close. Whatever is
/// unanswered at that point is replayed on the next call, so nothing is lost by it.
struct Call {
    requests: mpsc::Sender<OutboundMessage>,
    responses: ResponseStream,
    next_sequence_number: u64,
    /// Schemas the server has accepted on this call.
    declared: HashSet<SchemaId>,
    /// Schemas in a declaration that is in flight.
    declaring: HashSet<SchemaId>,
    in_flight: InFlightQueue,
    /// How many chunks at the front of `pending` are in flight on this call.
    sent: usize,
    /// Whether the server has answered anything. A call that never did has failed, however it
    /// ended.
    got_response: bool,
    /// Whether the server accepted a chunk on this call. Until it does, the call has not shown
    /// that it can move data, and a reconnect after it waits for the backoff.
    accepted_chunk: bool,
    last_response_at: Option<Instant>,
    /// Whether the transport was found to have stopped taking requests. The call is over. If
    /// messages are unanswered, the status that says what to do with them is on its way
    /// through `responses`.
    requests_closed: bool,
}

/// What to send next on the current call.
enum Planned {
    /// The first chunk of `pending` that is not in flight.
    Chunk,
    Declare(Vec<Arc<SchemaEntry>>),
}

enum Answer {
    Accepted,
    Rejected(Status),
}

/// Why a call is being given up.
enum CallEnd {
    /// The response stream ended: with a status, or cleanly with `None`. Also a `Rejected` whose
    /// status is about the token, which ends the call as that status would have.
    Finished(Option<Status>),
    LivenessTimeout,
    /// The server answered something other than the oldest unanswered message.
    ProtocolViolation(String),
    /// The transport takes no more requests, and nothing is unanswered.
    RequestsClosed,
}

/// How a call ended, as far as recovery goes. See [`classify_end`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndKind {
    /// The call ended on its oldest unanswered message, which the server will never accept.
    PoisonHead,
    /// The call reached its maximum lifetime. Routine: every ten minutes at most.
    LifetimeExpired,
    /// The server is draining, or the connection was lost.
    Unavailable,
    /// The server closed the call cleanly.
    Closed,
    /// The server refused the token.
    Auth,
    /// Anything else.
    Abnormal,
}

/// Sorts the end of a call's response stream. `None` is a clean close.
fn classify_end(status: Option<&Status>) -> EndKind {
    let Some(status) = status else {
        return EndKind::Closed;
    };
    match status.code() {
        Code::InvalidArgument => EndKind::PoisonHead,
        // Lifetime expiry and an oversized message share a code. Only the text tells them apart.
        Code::ResourceExhausted if says_message_too_large(status.message()) => EndKind::PoisonHead,
        Code::ResourceExhausted => EndKind::LifetimeExpired,
        Code::Unavailable => EndKind::Unavailable,
        code if is_auth(code) => EndKind::Auth,
        _ => EndKind::Abnormal,
    }
}

/// Whether a `RESOURCE_EXHAUSTED` description says a message was over the size limit.
///
/// Only the gRPC runtimes' own wording counts. grpc-java, which the server runs on, says "gRPC
/// message exceeds maximum size 52428800: 60000000", with "Compressed" or "Decompressed" in
/// front when it finds out while reading the body. grpc-go says "received message larger than
/// max (60000000 vs. 52428800)".
///
/// Anything looser costs data: the same code is used for lifetime expiry and for load shedding,
/// whose texts are free to mention sizes, maximums and messages, and a call that ends that way
/// with a healthy chunk at its head must replay it, not drop it. The price is an oversized
/// message announced in other words: it is replayed, with the backoff between attempts, and
/// its stream delivers nothing until the wording is added here.
fn says_message_too_large(description: &str) -> bool {
    let description = description.to_ascii_lowercase();
    description.contains("message exceeds maximum size")
        || description.contains("received message larger than max")
}

/// Whether a status says the server refused the token: it is unknown or expired, or it does
/// not grant the write.
fn is_auth(code: Code) -> bool {
    matches!(code, Code::Unauthenticated | Code::PermissionDenied)
}

/// Whether a `Rejected` says the server could not do what it was asked just now, as opposed to
/// refusing it for what it is. Asking again later may work for the first and never for the
/// second.
fn is_transient(code: Code) -> bool {
    matches!(
        code,
        Code::Unavailable
            | Code::Internal
            | Code::Unknown
            | Code::DeadlineExceeded
            | Code::ResourceExhausted
            | Code::Aborted
            | Code::Cancelled
    )
}

/// Whether the end of a call is ordinary enough to stay out of the listeners' way.
///
/// Lifetime expiry, drain and a clean close are how healthy calls end. The same end on a call
/// the server never answered is not: lifetime expiry in particular is only ever signalled right
/// after a response, so without one the code means something else, such as load shedding.
fn is_routine_end(kind: EndKind, got_response: bool) -> bool {
    got_response
        && matches!(
            kind,
            EndKind::LifetimeExpired | EndKind::Unavailable | EndKind::Closed
        )
}

/// The name of a gRPC status code as the gRPC specification writes it.
fn code_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "OK",
        Code::Cancelled => "CANCELLED",
        Code::Unknown => "UNKNOWN",
        Code::InvalidArgument => "INVALID_ARGUMENT",
        Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        Code::NotFound => "NOT_FOUND",
        Code::AlreadyExists => "ALREADY_EXISTS",
        Code::PermissionDenied => "PERMISSION_DENIED",
        Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        Code::FailedPrecondition => "FAILED_PRECONDITION",
        Code::Aborted => "ABORTED",
        Code::OutOfRange => "OUT_OF_RANGE",
        Code::Unimplemented => "UNIMPLEMENTED",
        Code::Internal => "INTERNAL",
        Code::Unavailable => "UNAVAILABLE",
        Code::DataLoss => "DATA_LOSS",
        Code::Unauthenticated => "UNAUTHENTICATED",
    }
}

/// A status as the text carried by [`WriteStreamError`]: `CODE: message`.
fn status_text(code: Code, message: &str) -> String {
    format!("{}: {message}", code_name(code))
}

/// The status of a `Rejected`. One that carries none says nothing about why, like `UNKNOWN`.
fn rejection_status(status: Option<RpcStatus>) -> Status {
    match status {
        Some(status) => Status::new(Code::from(status.code), status.message),
        None => Status::unknown("the server gave no status"),
    }
}

/// The delay before the next reconnect: doubling from `initial` up to `max`, and back to
/// `initial` once the server accepts a chunk.
#[derive(Debug)]
struct Backoff {
    initial: Duration,
    max: Duration,
    next: Duration,
}

impl Backoff {
    fn new(initial: Duration, max: Duration) -> Self {
        let initial = initial.min(max);
        Self {
            initial,
            max,
            next: initial,
        }
    }

    fn reset(&mut self) {
        self.next = self.initial;
    }

    /// The delay to wait now. The one after it is twice as long.
    fn next_delay(&mut self) -> Duration {
        let delay = self.next;
        self.next = delay.saturating_mul(2).min(self.max);
        delay
    }
}

struct Session {
    stream_index: usize,
    /// Most messages sent and unanswered on a call. Also the most chunks held at once.
    window: usize,
    liveness_timeout: Duration,
    connector: Arc<dyn StreamConnector>,
    accounting: Arc<Accounting>,
    chunks: mpsc::Receiver<QueuedChunk>,
    input_closed: bool,
    /// Every chunk received and not resolved, in the order received. The first `call.sent` of
    /// them are in flight on the current call.
    pending: VecDeque<Unresolved>,
    next_chunk_id: u64,
    /// Schemas that were in a rejected declaration of several, and are now declared one per
    /// message to find the one the server refuses. It outlives the call: a declaration that
    /// fails validation ends the call it was sent on.
    isolate: HashSet<SchemaId>,
    call: Option<Call>,
    calls_opened: u64,
    /// Grows with every call that ends without the server having accepted a chunk on it.
    backoff: Backoff,
    /// The earliest the next call may be opened. `None` is at once.
    retry_at: Option<Instant>,
}

/// The guard for a session that stops before it is done.
///
/// On the way out of [`Session::run`] there is nothing left to do here: the input is closed
/// and empty, and nothing is held. On every other way out (the future is dropped, or a panic
/// unwinds through it) the input is closed and emptied here. The chunks the session holds
/// resolve themselves when `pending` is dropped right after, each through [`Unresolved`]'s own
/// `Drop`, and the call's [`InFlightQueue`] returns the in-flight gauge.
impl Drop for Session {
    fn drop(&mut self) {
        // From here on a sender gets its chunk back.
        self.chunks.close();
        // Each chunk still queued reports itself as it is dropped. A sender that found room
        // before the close may yet put a chunk in, and whether `try_recv` says so differs
        // between tokio versions, so the first error of any kind ends this. Such a chunk
        // reports itself when the pool lets go of the queue.
        while let Ok(queued) = self.chunks.try_recv() {
            drop(queued);
        }
    }
}

impl Session {
    fn new(
        stream_index: usize,
        opts: &WriteStreamOpts,
        connector: Arc<dyn StreamConnector>,
        accounting: Arc<Accounting>,
        chunks: mpsc::Receiver<QueuedChunk>,
    ) -> Self {
        Self {
            stream_index,
            // `WriteStreamOpts::validate` refuses zero, which would never send anything.
            window: opts.max_in_flight_messages.max(1),
            liveness_timeout: opts.liveness_timeout,
            connector,
            accounting,
            chunks,
            input_closed: false,
            pending: VecDeque::new(),
            next_chunk_id: 0,
            isolate: HashSet::new(),
            call: None,
            calls_opened: 0,
            backoff: Backoff::new(opts.reconnect_backoff_initial, opts.reconnect_backoff_max),
            retry_at: None,
        }
    }

    async fn run(mut self) {
        loop {
            self.retire_spent_call();
            if self.input_closed && self.pending.is_empty() {
                break;
            }
            self.open_call_if_due();

            let mut planned = self.plan();
            let liveness_deadline = self.liveness_deadline();
            let reconnect_at = self.reconnect_at();
            // Holding at most a window of chunks is what makes a slow server back up into the
            // input channel, and from there into the byte budget and `push()`.
            let take_chunk = !self.input_closed && self.pending.len() < self.window;
            let (responses, requests) = match self.call.as_mut() {
                Some(call) => (Some(&mut call.responses), Some(&call.requests)),
                None => (None, None),
            };

            // Every branch is polled on every pass, so waiting for room to send never stops
            // the responses from being read. Sending with a plain `send().await` would: when
            // HTTP/2 flow control is full the server may be waiting for us to read.
            //
            // The order is fixed. Answers come first because they free the window and the byte
            // budget, and because the status that ends a call must be seen before the closed
            // request queue it leaves behind.
            tokio::select! {
                biased;
                response = next_response(responses) => self.on_response(response),
                open = has_capacity(requests), if planned.is_some() => {
                    if !open {
                        self.on_requests_closed();
                    } else if let Some(planned) = planned.take() {
                        self.send(planned);
                    }
                }
                queued = self.chunks.recv(), if take_chunk => match queued {
                    Some(queued) => self.receive(queued),
                    None => self.input_closed = true,
                },
                () = sleep_until(liveness_deadline) => self.end_call(CallEnd::LivenessTimeout),
                // Nothing to do but go around and open the call.
                () = sleep_until(reconnect_at) => {}
            }
        }
        // Everything is answered, so the call has nothing left to say. Dropping it resets it.
        self.call = None;
        debug!(stream = self.stream_index, "write stream session finished");
    }

    /// Takes a chunk from the input. From here on this session owes its resolution.
    fn receive(&mut self, queued: QueuedChunk) {
        let id = self.next_chunk_id;
        self.next_chunk_id += 1;
        let entry = Unresolved::new(id, queued.into_chunk(), Arc::clone(&self.accounting));
        // The builder stops packing a refused schema's points once it sees the refusal, but
        // chunks built before that are still on their way here.
        if let Some(reason) = entry.refusal() {
            let error = WriteStreamError::DeclarationRejected(reason.to_string());
            entry.dropped(&error);
            return;
        }
        self.pending.push_back(entry);
    }

    /// Gives up a call that can do nothing more: its transport takes no more requests, and no
    /// message is unanswered.
    ///
    /// The response stream of such a call may never end, so waiting for its status could take
    /// until the liveness timeout and would then report a failure that never happened. With
    /// messages unanswered it is different: the status says whether the head is to be dropped
    /// or replayed, so the call is kept until that arrives or the liveness deadline passes.
    fn retire_spent_call(&mut self) {
        let spent = self
            .call
            .as_ref()
            .is_some_and(|call| call.requests_closed && call.in_flight.is_empty());
        if spent {
            self.end_call(CallEnd::RequestsClosed);
        }
    }

    /// Opens a call if there is something to send, none is open, and the backoff has passed.
    ///
    /// A call is only ever opened for data: an open call counts as an in-flight request on the
    /// server for as long as it lives, even when idle.
    fn open_call_if_due(&mut self) {
        if self.call.is_some()
            || self.pending.is_empty()
            || self.retry_at.is_some_and(|at| Instant::now() < at)
        {
            return;
        }
        let (requests, receiver) = mpsc::channel(OUTBOUND_QUEUE_MESSAGES);
        // This returns at once and connects in the background. The server sends its response
        // headers with its first response, so there is nothing to wait for before sending.
        let responses = self.connector.open(receiver);
        if self.calls_opened > 0 {
            self.accounting.metrics.reconnected();
        }
        self.calls_opened += 1;
        debug!(
            stream = self.stream_index,
            call = self.calls_opened,
            unanswered_chunks = self.pending.len(),
            "opening a write stream"
        );
        self.call = Some(Call {
            requests,
            responses,
            next_sequence_number: 1,
            declared: HashSet::new(),
            declaring: HashSet::new(),
            in_flight: InFlightQueue {
                messages: VecDeque::new(),
                accounting: Arc::clone(&self.accounting),
            },
            sent: 0,
            got_response: false,
            accepted_chunk: false,
            last_response_at: None,
            requests_closed: false,
        });
    }

    /// When to open the next call, if one is wanted and the backoff has not passed yet.
    fn reconnect_at(&self) -> Option<Instant> {
        if self.call.is_some() || self.pending.is_empty() {
            return None;
        }
        self.retry_at
    }

    /// When the current call is to be treated as dead.
    ///
    /// There is one deadline per call, not one per message: the oldest unanswered message has
    /// until the liveness timeout after it was sent or after the last answer, whichever is
    /// later. An answer shows the server is working through the queue, so it restarts the clock
    /// for the message behind it. A call with nothing unanswered has no deadline.
    fn liveness_deadline(&self) -> Option<Instant> {
        let call = self.call.as_ref()?;
        let head = call.in_flight.front()?;
        let waiting_since = call
            .last_response_at
            .map_or(head.sent_at, |at| at.max(head.sent_at));
        waiting_since.checked_add(self.liveness_timeout)
    }

    /// Chooses the next message for the current call, if one can be sent now.
    fn plan(&self) -> Option<Planned> {
        let call = self.call.as_ref()?;
        if call.requests_closed || call.in_flight.len() >= self.window {
            return None;
        }
        // Chunks go out in the order received. Only the first unsent one is a candidate: a
        // later chunk never overtakes one that waits for a declaration, or a channel's points
        // could arrive out of order.
        let next = self.pending.get(call.sent)?;
        if next
            .chunk
            .channels
            .iter()
            .all(|channel| call.declared.contains(&channel.schema.id))
        {
            return Some(Planned::Chunk);
        }

        // Declare for every chunk held, not just the next: their declarations are then
        // answered while earlier chunks are still in flight. After a reconnect this is what
        // declares everything the replay needs up front.
        let mut batch: Vec<Arc<SchemaEntry>> = Vec::new();
        let mut in_batch: HashSet<SchemaId> = HashSet::new();
        'chunks: for entry in self.pending.iter().skip(call.sent) {
            for channel in &entry.chunk.channels {
                let id = channel.schema.id;
                if call.declared.contains(&id)
                    || call.declaring.contains(&id)
                    || in_batch.contains(&id)
                {
                    continue;
                }
                if self.isolate.contains(&id) {
                    if batch.is_empty() {
                        return Some(Planned::Declare(vec![Arc::clone(&channel.schema)]));
                    }
                    // It goes alone in a later message.
                    continue;
                }
                in_batch.insert(id);
                batch.push(Arc::clone(&channel.schema));
                if batch.len() == MAX_SCHEMAS_PER_DECLARE {
                    break 'chunks;
                }
            }
        }
        (!batch.is_empty()).then_some(Planned::Declare(batch))
    }

    /// Hands a planned message to the transport and records it as in flight.
    fn send(&mut self, planned: Planned) {
        let Some(call) = self.call.as_mut() else {
            return;
        };
        let now = Instant::now();
        let sequence_number = call.next_sequence_number;
        let (body, kind) = match planned {
            Planned::Chunk => {
                let Some(entry) = self.pending.get(call.sent) else {
                    return;
                };
                (
                    // A reference-count bump: the chunk was encoded once, by the builder.
                    OutboundBody::Chunk(entry.chunk.encoded.clone()),
                    InFlightKind::Chunk { id: entry.id },
                )
            }
            Planned::Declare(schemas) => {
                let declaration = DeclareSchemas {
                    schemas: schemas.iter().map(|schema| schema.proto.clone()).collect(),
                };
                (
                    OutboundBody::DeclareSchemas(Bytes::from(declaration.encode_to_vec())),
                    InFlightKind::Declaration { schemas },
                )
            }
        };
        match call.requests.try_send(OutboundMessage {
            sequence_number,
            body,
        }) {
            Ok(()) => {}
            // Only this task sends, so the room it has just seen is still there. Should that
            // ever not hold, nothing has been recorded and the next pass plans again.
            Err(TrySendError::Full(_)) => return,
            Err(TrySendError::Closed(_)) => {
                call.requests_closed = true;
                return;
            }
        }

        call.next_sequence_number += 1;
        match &kind {
            InFlightKind::Chunk { .. } => {
                if let Some(entry) = self.pending.get_mut(call.sent) {
                    if entry.sent_before {
                        self.accounting.metrics.chunk_replayed();
                    } else {
                        self.accounting
                            .metrics
                            .chunk_sent(entry.chunk.points, entry.chunk.budget_bytes());
                        entry.sent_before = true;
                    }
                }
                call.sent += 1;
            }
            InFlightKind::Declaration { schemas } => {
                call.declaring
                    .extend(schemas.iter().map(|schema| schema.id));
            }
        }
        call.in_flight.push(InFlight {
            sequence_number,
            sent_at: now,
            kind,
        });
    }

    /// The transport has dropped its end of the request queue, so the call is over. With
    /// messages unanswered its status is still to come through the response stream, and with
    /// it the reason, so the call is not given up here: an `INVALID_ARGUMENT` must still be
    /// seen, or its message would be replayed. See [`Self::retire_spent_call`] for the rest.
    fn on_requests_closed(&mut self) {
        if let Some(call) = self.call.as_mut() {
            call.requests_closed = true;
        }
    }

    fn on_response(&mut self, response: Option<Result<WriteStreamResponse, Status>>) {
        match response {
            Some(Ok(response)) => match response.response {
                Some(Response::Accepted(accepted)) => {
                    if accepted.sequence_numbers.is_empty() {
                        debug!(
                            stream = self.stream_index,
                            "ignoring an Accepted that answers nothing"
                        );
                    }
                    // The server may answer several messages at once.
                    for sequence_number in accepted.sequence_numbers {
                        self.on_answer(sequence_number, Answer::Accepted);
                    }
                }
                Some(Response::Rejected(rejected)) => self.on_answer(
                    rejected.sequence_number,
                    Answer::Rejected(rejection_status(rejected.status)),
                ),
                // A kind of response this client does not know. If it was the answer to a
                // message, the liveness deadline recovers it.
                None => warn!(
                    stream = self.stream_index,
                    "ignoring a response that is neither Accepted nor Rejected"
                ),
            },
            Some(Err(status)) => self.end_call(CallEnd::Finished(Some(status))),
            None => self.end_call(CallEnd::Finished(None)),
        }
    }

    /// Handles the server's answer to one message.
    fn on_answer(&mut self, sequence_number: u64, answer: Answer) {
        // An earlier number in the same response may have ended the call.
        let Some(call) = self.call.as_mut() else {
            return;
        };
        let expected = call.in_flight.front().map(|head| head.sequence_number);
        if expected != Some(sequence_number) {
            self.end_call(CallEnd::ProtocolViolation(match expected {
                Some(expected) => format!(
                    "the server answered message {sequence_number}, but the oldest unanswered \
                     message is {expected}"
                ),
                None => format!(
                    "the server answered message {sequence_number}, but nothing is unanswered"
                ),
            }));
            return;
        }
        call.got_response = true;
        if let Answer::Rejected(status) = &answer {
            if is_auth(status.code()) {
                // The server refuses the token, not this message, and it will refuse every
                // message behind it the same way. Taking each of those as a verdict on its
                // chunk would throw data away as fast as it is pushed. So the message stays
                // where it is, and the call ends as if this status had ended it.
                self.end_call(CallEnd::Finished(Some(status.clone())));
                return;
            }
        }
        let Some(head) = call.in_flight.pop() else {
            return;
        };
        let now = Instant::now();
        call.last_response_at = Some(now);

        match head.kind {
            InFlightKind::Chunk { id } => {
                // Chunks are sent in order and answered in order, so the chunk answered is the
                // oldest one held.
                let entry = match self.pending.pop_front() {
                    Some(entry) if entry.id == id => entry,
                    other => {
                        if let Some(entry) = other {
                            self.pending.push_front(entry);
                        }
                        error!(
                            stream = self.stream_index,
                            "the oldest chunk held is not the one the server answered"
                        );
                        debug_assert!(false, "in-flight chunks and pending chunks disagree");
                        self.end_call(CallEnd::ProtocolViolation(
                            "the session lost track of its chunks".to_string(),
                        ));
                        return;
                    }
                };
                call.sent -= 1;
                match answer {
                    Answer::Accepted => {
                        call.accepted_chunk = true;
                        // The server takes data, so whatever made earlier calls fail is over.
                        self.backoff.reset();
                        entry.accepted(now.duration_since(head.sent_at));
                    }
                    Answer::Rejected(status) => {
                        let status = status_text(status.code(), status.message());
                        debug!(
                            stream = self.stream_index,
                            sequence_number,
                            %status,
                            "the server rejected a chunk"
                        );
                        entry.dropped(&WriteStreamError::Rejected(status));
                    }
                }
            }
            InFlightKind::Declaration { schemas } => {
                for schema in &schemas {
                    call.declaring.remove(&schema.id);
                }
                match answer {
                    Answer::Accepted => {
                        for schema in &schemas {
                            call.declared.insert(schema.id);
                            self.isolate.remove(&schema.id);
                        }
                    }
                    Answer::Rejected(status) => {
                        let for_good = !is_transient(status.code());
                        let status = status_text(status.code(), status.message());
                        self.declaration_failed(schemas, status, for_good);
                    }
                }
            }
        }
    }

    /// The server refused a declaration, with a `Rejected` or by ending the call on it.
    /// `for_good` says whether it would refuse it again, whenever it is asked.
    ///
    /// The server applies a declaration whole or not at all, so nothing in it is declared.
    /// Several schemas are declared again one per message, so that a single bad one costs only
    /// the chunks that use it and not the chunks of up to 99 others.
    ///
    /// One schema refused alone takes with it the chunks held that use it. Refused for good, it
    /// is also marked, so that it is never declared again: left unmarked, every later chunk
    /// with the channel in it would be dropped whole, and with it the points of every healthy
    /// channel packed next to it.
    fn declaration_failed(
        &mut self,
        schemas: Vec<Arc<SchemaEntry>>,
        status: String,
        for_good: bool,
    ) {
        let [schema] = schemas.as_slice() else {
            warn!(
                stream = self.stream_index,
                schemas = schemas.len(),
                %status,
                "the server refused a schema declaration; declaring its schemas one at a time"
            );
            self.isolate.extend(schemas.iter().map(|schema| schema.id));
            return;
        };
        self.isolate.remove(&schema.id);
        if for_good {
            schema.refuse(&status);
            warn!(
                stream = self.stream_index,
                channel = %schema.key.descriptor.name,
                %status,
                "the server refused a schema for good; its points are dropped from now on"
            );
        } else {
            debug!(
                stream = self.stream_index,
                channel = %schema.key.descriptor.name,
                %status,
                "the server could not take a schema; the chunks that wait for it are dropped"
            );
        }
        let error = WriteStreamError::DeclarationRejected(status);
        // Chunks in flight on this call had all their schemas accepted on it, so none of them
        // uses this one. With no call, nothing is in flight.
        let mut index = self.call.as_ref().map_or(0, |call| call.sent);
        while index < self.pending.len() {
            if !self.pending[index].uses(schema.id) {
                index += 1;
            } else if let Some(entry) = self.pending.remove(index) {
                entry.dropped(&error);
            }
        }
    }

    /// Gives up the current call and decides what happens to what it left unanswered.
    fn end_call(&mut self, end: CallEnd) {
        let Some(mut call) = self.call.take() else {
            return;
        };
        let head = call.in_flight.pop();
        let unanswered = call.in_flight.len() + usize::from(head.is_some());
        let got_response = call.got_response;
        // A call the server accepted a chunk on worked, and what ended it says nothing about
        // the next one. A call it accepted none on may fail the same way again, so the next
        // one waits. Accepted declarations and rejected chunks do not count: a server that
        // takes the declaration and then fails or refuses every chunk would be called in a
        // tight loop.
        let mut wait = !call.accepted_chunk;
        // This cancels the call. Whatever it still answers has nowhere to arrive, so a late
        // answer can't resolve a chunk that is about to be replayed.
        drop(call);

        let report = match end {
            CallEnd::LivenessTimeout => {
                Some(WriteStreamError::LivenessTimeout(self.liveness_timeout))
            }
            CallEnd::ProtocolViolation(what) => Some(WriteStreamError::StreamEnded(format!(
                "protocol violation: {what}"
            ))),
            CallEnd::RequestsClosed => {
                debug!(
                    stream = self.stream_index,
                    "the transport takes no more requests on an idle write stream; replacing it"
                );
                None
            }
            CallEnd::Finished(status) => {
                let kind = classify_end(status.as_ref());
                let text = match &status {
                    Some(status) => status_text(status.code(), status.message()),
                    None => "the server closed the stream".to_string(),
                };
                match kind {
                    EndKind::PoisonHead => {
                        // The server reads one message at a time: everything before the head
                        // was answered and nothing after it was read. So the head is what the
                        // call ended on, and replaying it would end the next call too.
                        let invalid = status
                            .as_ref()
                            .is_some_and(|status| status.code() == Code::InvalidArgument);
                        self.drop_poison(head.map(|head| head.kind), &text, invalid);
                        // One call per bad message is the price of dropping only that message.
                        // With many of them in a row it must not also be a call per instant.
                        wait = true;
                        Some(WriteStreamError::StreamEnded(text))
                    }
                    EndKind::Auth => {
                        // The token is fixed, so the next attempt is no likelier to work.
                        wait = true;
                        Some(WriteStreamError::Auth(text))
                    }
                    kind if is_routine_end(kind, got_response) => {
                        debug!(
                            stream = self.stream_index,
                            unanswered,
                            end = %text,
                            "the write stream ended; what it left unanswered is replayed"
                        );
                        None
                    }
                    _ => Some(WriteStreamError::StreamEnded(text)),
                }
            }
        };

        let delay = if wait {
            self.backoff.next_delay()
        } else {
            Duration::ZERO
        };
        self.retry_at = Instant::now().checked_add(delay);

        if let Some(error) = report {
            debug!(
                stream = self.stream_index,
                unanswered,
                retry_in = ?delay,
                %error,
                "the write stream failed"
            );
            self.accounting.stream_error(self.stream_index, &error);
        }
    }

    /// Drops what the message at the head of a call that ended on it can't deliver. `invalid`
    /// says the call ended with `INVALID_ARGUMENT`, and not on the message's size.
    fn drop_poison(&mut self, head: Option<InFlightKind>, status: &str, invalid: bool) {
        match head {
            Some(InFlightKind::Chunk { id }) => match self.pending.pop_front() {
                Some(entry) if entry.id == id => {
                    entry.dropped(&WriteStreamError::PoisonMessage(status.to_string()));
                }
                other => {
                    if let Some(entry) = other {
                        self.pending.push_front(entry);
                    }
                    error!(
                        stream = self.stream_index,
                        "the oldest chunk held is not the one the call ended on"
                    );
                    debug_assert!(false, "in-flight chunks and pending chunks disagree");
                }
            },
            // A schema that fails validation always will. One schema is far too small to be
            // over the size limit, so a call that ended that way says nothing lasting about it.
            Some(InFlightKind::Declaration { schemas }) => {
                self.declaration_failed(schemas, status.to_string(), invalid);
            }
            // Nothing was unanswered, so no message is to blame.
            None => {}
        }
    }
}

async fn next_response(
    responses: Option<&mut ResponseStream>,
) -> Option<Result<WriteStreamResponse, Status>> {
    match responses {
        Some(responses) => responses.next().await,
        None => future::pending().await,
    }
}

/// Waits until the request queue has room for a message. `false` if the transport has dropped
/// its end.
///
/// The permit is given back at once. That is safe because the session is the only sender, and
/// it keeps the queue's borrow out of the `select!` arm that goes on to change the session.
async fn has_capacity(requests: Option<&mpsc::Sender<OutboundMessage>>) -> bool {
    match requests {
        Some(requests) => requests.reserve().await.is_ok(),
        None => future::pending().await,
    }
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;
    use nominal_api::tonic::nominal::channel_writer::v2::Rejected;
    use tokio::runtime::Handle;
    use tokio::task::JoinHandle;

    use super::*;
    use crate::listener::NominalStreamListener;
    use crate::types::ChannelDescriptor;
    use crate::write_stream::testing::chunk_timestamps;
    use crate::write_stream::testing::double_chunk;
    use crate::write_stream::testing::lifetime_expired;
    use crate::write_stream::testing::message_too_large;
    use crate::write_stream::testing::schema_entry;
    use crate::write_stream::testing::shutting_down;
    use crate::write_stream::testing::CallEnd as ServerCallEnd;
    use crate::write_stream::testing::Chaos;
    use crate::write_stream::testing::DroppedPoints;
    use crate::write_stream::testing::End;
    use crate::write_stream::testing::FakeChannelWriter;
    use crate::write_stream::testing::ManualCall;
    use crate::write_stream::testing::ManualConnector;
    use crate::write_stream::testing::Outcome;
    use crate::write_stream::testing::ReceivedRequest;
    use crate::write_stream::testing::RecordingListener;
    use crate::write_stream::testing::TestRng;
    use crate::write_stream::WriteStreamMetricsSnapshot;

    /// Longer than anything a test waits for. The clock is paused, so a session that is stuck
    /// for good fails its test at once instead of hanging it.
    const FOREVER: Duration = Duration::from_secs(7 * 24 * 60 * 60);

    /// One session under test, fed the way the pool feeds it.
    struct Harness {
        accounting: Arc<Accounting>,
        unflushed: Arc<AtomicUsize>,
        listener: Arc<RecordingListener>,
        input: Option<mpsc::Sender<QueuedChunk>>,
        session: JoinHandle<()>,
        chunks: u64,
        points: u64,
        in_flight_at_start: u64,
    }

    /// What a session left behind once every chunk was resolved.
    struct Finished {
        metrics: WriteStreamMetricsSnapshot,
        dropped: Vec<DroppedPoints>,
        stream_errors: Vec<WriteStreamError>,
    }

    impl Harness {
        fn start(connector: Arc<dyn StreamConnector>, opts: WriteStreamOpts) -> Self {
            Self::start_on(&Handle::current(), connector, opts, 4)
        }

        /// `input_capacity` is the size of the session's input channel. The pool's is 4.
        fn start_on(
            runtime: &Handle,
            connector: Arc<dyn StreamConnector>,
            opts: WriteStreamOpts,
            input_capacity: usize,
        ) -> Self {
            let unflushed = Arc::new(AtomicUsize::new(0));
            let listener = Arc::new(RecordingListener::default());
            let listeners: Vec<Arc<dyn NominalStreamListener>> = vec![listener.clone()];
            // A budget that never fills: `acquire` blocks the thread, which a test on one
            // thread can't afford.
            let accounting = Arc::new(Accounting::new(
                usize::MAX,
                Arc::clone(&unflushed),
                listeners,
            ));
            // Messages of the pool's other streams, as far as this session can tell. It must
            // leave the gauge where it found it.
            accounting.metrics.in_flight_changed(7);
            let (input, chunks) = mpsc::channel(input_capacity);
            let session = runtime.spawn(run_session(
                0,
                opts,
                connector,
                Arc::clone(&accounting),
                chunks,
            ));
            Self {
                accounting,
                unflushed,
                listener,
                input: Some(input),
                session,
                chunks: 0,
                points: 0,
                in_flight_at_start: 7,
            }
        }

        /// What the pool does before it hands a chunk over: its points count as unflushed, its
        /// bytes are taken from the budget, and it is wrapped for the queue.
        fn account(&mut self, chunk: BuiltChunk) -> QueuedChunk {
            self.unflushed.fetch_add(chunk.points, Ordering::Release);
            self.accounting.budget.acquire(chunk.budget_bytes());
            self.chunks += 1;
            self.points += chunk.points as u64;
            QueuedChunk::new(chunk, Arc::clone(&self.accounting))
        }

        fn input(&self) -> &mpsc::Sender<QueuedChunk> {
            self.input.as_ref().expect("the input is closed")
        }

        async fn send(&mut self, chunk: BuiltChunk) {
            let queued = self.account(chunk);
            let sent = tokio::time::timeout(FOREVER, self.input().send(queued)).await;
            sent.expect("the session stopped taking chunks")
                .expect("the session is gone");
        }

        /// Sends from outside a runtime, as the pool's batch threads do.
        fn send_blocking(&mut self, chunk: BuiltChunk) {
            let queued = self.account(chunk);
            self.input()
                .blocking_send(queued)
                .expect("the session is gone");
        }

        /// Sends if the input channel has room. Returns whether it did.
        fn try_send(&mut self, chunk: BuiltChunk) -> bool {
            let Ok(permit) = self.input().clone().try_reserve_owned() else {
                return false;
            };
            permit.send(self.account(chunk));
            true
        }

        fn in_flight(&self) -> u64 {
            self.accounting.snapshot().in_flight_messages - self.in_flight_at_start
        }

        /// Closes the input, waits for the session to return, and checks every chunk was
        /// resolved exactly once.
        async fn finish(mut self) -> Finished {
            self.input = None;
            tokio::time::timeout(FOREVER, &mut self.session)
                .await
                .expect("the session did not return")
                .expect("the session panicked");
            self.resolved()
        }

        /// Aborts the session's task and waits until it is gone.
        async fn abort(&mut self) {
            self.session.abort();
            let stopped = (&mut self.session).await;
            assert!(stopped.unwrap_err().is_cancelled());
        }

        /// Checks that every chunk handed in was resolved exactly once.
        ///
        /// A chunk resolved twice would take the unflushed count below zero (it wraps) and trip
        /// the budget's own assertion. A chunk never resolved would leave both above zero.
        fn resolved(&self) -> Finished {
            let metrics = self.accounting.snapshot();
            let dropped = self.listener.dropped();
            assert_eq!(
                self.unflushed.load(Ordering::Acquire),
                0,
                "unflushed points"
            );
            assert_eq!(self.accounting.budget.in_use(), 0, "byte budget in use");
            assert_eq!(
                metrics.in_flight_messages, self.in_flight_at_start,
                "in-flight gauge"
            );
            assert_eq!(
                metrics.messages_acked + metrics.rejected_messages,
                self.chunks,
                "chunks resolved"
            );
            assert_eq!(
                metrics.points_acked + metrics.dropped_points,
                self.points,
                "points resolved"
            );
            assert_eq!(
                dropped.len() as u64,
                metrics.rejected_messages,
                "one event per dropped chunk"
            );
            Finished {
                metrics,
                dropped,
                stream_errors: self
                    .listener
                    .stream_errors()
                    .into_iter()
                    .map(|(stream_index, error)| {
                        assert_eq!(stream_index, 0);
                        error
                    })
                    .collect(),
            }
        }
    }

    fn connector(server: &FakeChannelWriter) -> Arc<dyn StreamConnector> {
        Arc::new(server.clone())
    }

    fn doubles(id: SchemaId, name: &str) -> Arc<SchemaEntry> {
        schema_entry(id, name, ChannelType::Double)
    }

    fn channel(name: &str) -> ChannelDescriptor {
        ChannelDescriptor::new(name)
    }

    /// `count` chunks for one channel with `points` points each. Timestamps count up from 1.
    fn series(schema: &Arc<SchemaEntry>, count: usize, points: usize) -> Vec<BuiltChunk> {
        (0..count)
            .map(|chunk| {
                let timestamps: Vec<i64> = (0..points)
                    .map(|point| (chunk * points + point + 1) as i64)
                    .collect();
                double_chunk(&[(schema, &timestamps)])
            })
            .collect()
    }

    /// One chunk with a point for each of 250 channels, which takes three declarations.
    fn chunk_of_250_channels() -> BuiltChunk {
        let schemas: Vec<_> = (1..=250)
            .map(|id| doubles(id, &format!("channel-{id}")))
            .collect();
        let columns: Vec<(&Arc<SchemaEntry>, &[i64])> =
            schemas.iter().map(|schema| (schema, &[1i64][..])).collect();
        double_chunk(&columns)
    }

    /// Lets every task run until all of them wait for something.
    async fn idle() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    fn assert_elapsed(since: Instant, expected: Duration) {
        let elapsed = since.elapsed();
        assert!(
            elapsed >= expected && elapsed < expected + Duration::from_millis(5),
            "expected {expected:?} to pass, but {elapsed:?} did"
        );
    }

    fn no_violations() -> Vec<String> {
        Vec::new()
    }

    async fn next_call(calls: &mut mpsc::UnboundedReceiver<ManualCall>) -> ManualCall {
        tokio::time::timeout(FOREVER, calls.recv())
            .await
            .expect("the session did not open a call")
            .expect("the connector is gone")
    }

    /// Reads the next request of a hand-driven call and returns its sequence number.
    async fn read(call: &mut ManualCall) -> u64 {
        tokio::time::timeout(FOREVER, call.next())
            .await
            .expect("the session did not send a request")
            .expect("the session dropped the call")
            .sequence_number
    }

    // -- The ordinary path -------------------------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn declares_schemas_then_delivers_every_chunk() {
        let server = FakeChannelWriter::new();
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let (a, b) = (doubles(1, "a"), doubles(2, "b"));

        harness
            .send(double_chunk(&[(&a, &[1, 2]), (&b, &[1])]))
            .await;
        harness.send(double_chunk(&[(&a, &[3])])).await;
        harness.send(double_chunk(&[(&b, &[2, 3])])).await;
        let finished = harness.finish().await;

        assert_eq!(server.timestamps(&channel("a")), vec![1, 2, 3]);
        assert_eq!(server.timestamps(&channel("b")), vec![1, 2, 3]);
        let calls = server.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].sequence_numbers(), vec![1, 2, 3, 4]);
        assert_eq!(
            calls[0].messages[0].request,
            ReceivedRequest::DeclareSchemas(vec![1, 2])
        );
        assert!(calls[0].messages[1..]
            .iter()
            .all(|message| message.is_chunk()));
        assert!(calls[0]
            .messages
            .iter()
            .all(|message| message.outcome == Outcome::Accepted));
        assert_eq!(server.declare_before_use_violations(), no_violations());

        let metrics = finished.metrics;
        assert_eq!((metrics.messages_sent, metrics.points_sent), (3, 6));
        assert_eq!((metrics.messages_acked, metrics.points_acked), (3, 6));
        assert_eq!(metrics.bytes_acked, metrics.bytes_sent);
        assert_eq!(metrics.reconnects, 0);
        assert_eq!(metrics.replayed_messages, 0);
        assert!(finished.dropped.is_empty());
        assert!(finished.stream_errors.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn opens_no_call_until_there_is_a_chunk() {
        let server = FakeChannelWriter::new();
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());

        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert_eq!(server.calls_opened(), 0);

        harness
            .send(double_chunk(&[(&doubles(1, "a"), &[1])]))
            .await;
        idle().await;
        assert_eq!(server.calls_opened(), 1);
        assert_eq!(server.timestamps(&channel("a")), vec![1]);
        harness.finish().await;
    }

    #[tokio::test(start_paused = true)]
    async fn stays_closed_after_a_call_ends_with_nothing_unanswered() {
        let server = FakeChannelWriter::new();
        // The declaration and the chunk are answered, then the call expires.
        server.end_calls_after(1, 2, End::Status(lifetime_expired()));
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let a = doubles(1, "a");

        harness.send(double_chunk(&[(&a, &[1])])).await;
        idle().await;
        assert_eq!(
            server.calls()[0].end,
            Some(ServerCallEnd::Status(Code::ResourceExhausted))
        );
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert_eq!(server.calls_opened(), 1);

        harness.send(double_chunk(&[(&a, &[2])])).await;
        let finished = harness.finish().await;
        assert_eq!(server.calls_opened(), 2);
        assert_eq!(server.timestamps(&channel("a")), vec![1, 2]);
        assert_eq!(finished.metrics.reconnects, 1);
        assert!(finished.stream_errors.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn returns_at_once_when_the_input_closes_with_nothing_pending() {
        let server = FakeChannelWriter::new();
        let started = Instant::now();

        // Never given a chunk.
        let harness = Harness::start(connector(&server), WriteStreamOpts::default());
        harness.finish().await;
        assert_eq!(server.calls_opened(), 0);

        // With a call open and idle.
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        harness
            .send(double_chunk(&[(&doubles(1, "a"), &[1])]))
            .await;
        idle().await;
        assert_eq!(server.calls()[0].end, None);
        harness.finish().await;
        idle().await;
        assert!(server.calls()[0].end.is_some());
        assert_elapsed(started, Duration::from_millis(2));
    }

    #[tokio::test(start_paused = true)]
    async fn measures_ack_latency_from_the_send() {
        let server = FakeChannelWriter::new();
        server.set_response_delay(Duration::from_millis(50));
        let opts = WriteStreamOpts::default().with_max_in_flight_messages(1);
        let mut harness = Harness::start(connector(&server), opts);
        for chunk in series(&doubles(1, "a"), 3, 1) {
            harness.send(chunk).await;
        }
        let finished = harness.finish().await;

        // 50 ms falls in the histogram bucket [49.152 ms, 51.2 ms).
        let bucket = Some(Duration::from_micros(51_200));
        assert_eq!(finished.metrics.ack_latency_p50, bucket);
        assert_eq!(finished.metrics.ack_latency_p99, bucket);
    }

    // -- The window --------------------------------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn keeps_at_most_a_window_of_messages_unanswered() {
        for window in [1, 2, 3, 5] {
            let server = FakeChannelWriter::new();
            server.set_response_delay(Duration::from_millis(10));
            let opts = WriteStreamOpts::default().with_max_in_flight_messages(window);
            let mut harness = Harness::start(connector(&server), opts);
            for chunk in series(&doubles(1, "a"), 20, 3) {
                harness.send(chunk).await;
            }
            harness.finish().await;

            // Never more, and the window is used in full.
            assert_eq!(server.max_outstanding(), window);
            assert_eq!(
                server.timestamps(&channel("a")),
                (1..=60).collect::<Vec<i64>>()
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn tracks_messages_in_flight_in_the_gauge() {
        let server = FakeChannelWriter::new();
        server.set_response_delay(Duration::from_millis(10));
        let opts = WriteStreamOpts::default().with_max_in_flight_messages(3);
        let mut harness = Harness::start(connector(&server), opts);
        let chunks = series(&doubles(1, "a"), 6, 1);

        harness.send(chunks[0].clone()).await;
        idle().await;
        // The declaration.
        assert_eq!(harness.in_flight(), 1);
        for chunk in &chunks[1..] {
            harness.send(chunk.clone()).await;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert_eq!(harness.in_flight(), 3);
        // `finish` checks that the gauge is back where it started.
        harness.finish().await;
    }

    #[tokio::test(start_paused = true)]
    async fn slow_server_backs_up_into_the_input_channel() {
        let server = FakeChannelWriter::new();
        // The first call never answers anything.
        server.stall_calls(1, 0);
        let opts = WriteStreamOpts::default()
            .with_max_in_flight_messages(2)
            .with_liveness_timeout(Duration::from_secs(3600));
        let mut harness = Harness::start_on(&Handle::current(), connector(&server), opts, 3);

        let mut taken = 0;
        for chunk in series(&doubles(1, "a"), 10, 1) {
            idle().await;
            if !harness.try_send(chunk) {
                break;
            }
            taken += 1;
        }
        // The session holds a window of two, and three more fit in its input channel.
        assert_eq!(taken, 5);
        assert_eq!(server.max_outstanding(), 1);

        // Once the stalled call is given up, everything is delivered.
        let finished = harness.finish().await;
        assert_eq!(server.timestamps(&channel("a")), vec![1, 2, 3, 4, 5]);
        assert_eq!(
            finished.stream_errors,
            vec![WriteStreamError::LivenessTimeout(Duration::from_secs(3600))]
        );
    }

    // -- Declarations ------------------------------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn declares_at_most_100_schemas_per_message_before_first_use() {
        let server = FakeChannelWriter::new();
        server.set_response_delay(Duration::from_millis(5));
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());

        harness.send(chunk_of_250_channels()).await;
        harness.finish().await;

        let calls = server.calls();
        let declared: Vec<usize> = calls[0]
            .declarations()
            .iter()
            .map(|message| match &message.request {
                ReceivedRequest::DeclareSchemas(ids) => ids.len(),
                _ => 0,
            })
            .collect();
        assert_eq!(declared, vec![100, 100, 50]);
        // The three declarations are in flight together, and the chunk waits for all of them.
        assert_eq!(server.max_outstanding(), 3);
        assert!(calls[0].messages[3].is_chunk());
        assert_eq!(server.declare_before_use_violations(), no_violations());
        assert_eq!(server.points_written(), 250);
    }

    #[tokio::test(start_paused = true)]
    async fn declarations_count_against_the_window() {
        for window in [1, 2] {
            let server = FakeChannelWriter::new();
            server.set_response_delay(Duration::from_millis(5));
            let opts = WriteStreamOpts::default().with_max_in_flight_messages(window);
            let mut harness = Harness::start(connector(&server), opts);

            harness.send(chunk_of_250_channels()).await;
            harness.finish().await;

            // Three declarations are wanted at once, and only a window of them goes out.
            assert_eq!(server.max_outstanding(), window);
            assert_eq!(server.points_written(), 250);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn declares_a_new_schema_when_it_first_appears() {
        let server = FakeChannelWriter::new();
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let (a, b) = (doubles(1, "a"), doubles(2, "b"));

        harness.send(double_chunk(&[(&a, &[1])])).await;
        idle().await;
        harness.send(double_chunk(&[(&a, &[2]), (&b, &[1])])).await;
        harness.finish().await;

        let requests: Vec<_> = server.calls()[0]
            .messages
            .iter()
            .map(|message| message.request.clone())
            .collect();
        assert_eq!(
            requests,
            vec![
                ReceivedRequest::DeclareSchemas(vec![1]),
                ReceivedRequest::Chunk {
                    schema_ids: vec![1],
                    points: 1
                },
                // Only the new one: a schema is never declared twice on a call.
                ReceivedRequest::DeclareSchemas(vec![2]),
                ReceivedRequest::Chunk {
                    schema_ids: vec![1, 2],
                    points: 2
                },
            ]
        );
        assert_eq!(server.declare_before_use_violations(), no_violations());
    }

    #[tokio::test(start_paused = true)]
    async fn a_chunk_never_overtakes_one_that_waits_for_a_declaration() {
        let server = FakeChannelWriter::new();
        server.set_response_delay(Duration::from_millis(10));
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let (a, b) = (doubles(1, "a"), doubles(2, "b"));

        // The third chunk's schema is accepted before the second chunk's. It still goes last.
        harness.send(double_chunk(&[(&a, &[1])])).await;
        harness.send(double_chunk(&[(&b, &[2])])).await;
        harness.send(double_chunk(&[(&a, &[3])])).await;
        harness.finish().await;

        let calls = server.calls();
        let chunks: Vec<_> = calls[0]
            .chunks()
            .iter()
            .map(|message| message.request.clone())
            .collect();
        let chunk_of = |schema: SchemaId| ReceivedRequest::Chunk {
            schema_ids: vec![schema],
            points: 1,
        };
        assert_eq!(chunks, vec![chunk_of(1), chunk_of(2), chunk_of(1)]);
        assert_eq!(server.declare_before_use_violations(), no_violations());
    }

    #[tokio::test(start_paused = true)]
    async fn rejected_declaration_drops_only_the_chunks_that_need_the_refused_schema() {
        let server = FakeChannelWriter::new();
        server.set_response_delay(Duration::from_millis(10));
        let refused = Status::failed_precondition("the channel exists with another type");
        server.reject_declarations_when(refused, |declaration| {
            declaration
                .schemas
                .iter()
                .any(|schema| schema.schema_id == 2)
        });
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let (a, b, c) = (doubles(1, "a"), doubles(2, "b"), doubles(3, "c"));

        harness.send(double_chunk(&[(&a, &[1])])).await;
        // Needs the refused schema and a good one, which are declared together.
        harness
            .send(double_chunk(&[(&b, &[1, 2]), (&c, &[1])]))
            .await;
        harness.send(double_chunk(&[(&c, &[2])])).await;
        harness.send(double_chunk(&[(&a, &[2])])).await;
        let finished = harness.finish().await;

        let reason = "FAILED_PRECONDITION: the channel exists with another type";
        assert_eq!(
            finished.dropped,
            vec![DroppedPoints {
                error: WriteStreamError::DeclarationRejected(reason.to_string()),
                channels: vec![(channel("b"), 2), (channel("c"), 1)],
            }]
        );
        assert_eq!(server.timestamps(&channel("a")), vec![1, 2]);
        assert_eq!(server.timestamps(&channel("b")), Vec::<i64>::new());
        assert_eq!(server.timestamps(&channel("c")), vec![2]);

        // The declaration of both is refused, then each is declared alone.
        let calls = server.calls();
        let declarations: Vec<_> = calls[0]
            .declarations()
            .iter()
            .map(|message| (message.request.clone(), message.outcome))
            .collect();
        let declare = |ids: &[SchemaId]| ReceivedRequest::DeclareSchemas(ids.to_vec());
        let rejected = Outcome::Rejected(Code::FailedPrecondition);
        assert_eq!(
            declarations,
            vec![
                (declare(&[1]), Outcome::Accepted),
                (declare(&[2, 3]), rejected),
                (declare(&[2]), rejected),
                (declare(&[3]), Outcome::Accepted),
            ]
        );
        // Only the schema that was refused on its own is marked. The one that was refused in
        // its company is not.
        assert_eq!(b.refusal(), Some(reason));
        assert_eq!(c.refusal(), None);
        // A rejection does not end the call, and is not a stream error.
        assert_eq!(calls.len(), 1);
        assert!(finished.stream_errors.is_empty());
        assert_eq!(server.declare_before_use_violations(), no_violations());
    }

    /// One channel the server will never take, pushed next to nine healthy ones. The refusal is
    /// remembered, so the healthy channels get through as soon as the builder stops packing the
    /// refused one beside them.
    #[tokio::test(start_paused = true)]
    async fn a_schema_refused_for_good_is_never_declared_again() {
        let server = FakeChannelWriter::new();
        let refused = Status::failed_precondition("the channel exists with another type");
        server.reject_declarations_when(refused, |declaration| {
            declaration
                .schemas
                .iter()
                .any(|schema| schema.channel == "bad")
        });
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let bad = doubles(1, "bad");
        let good: Vec<_> = (0..9)
            .map(|index| doubles(index + 2, &format!("good-{index}")))
            .collect();
        let flush = |timestamp: i64, with_bad: bool| {
            let timestamps = [timestamp];
            let mut columns: Vec<(&Arc<SchemaEntry>, &[i64])> = Vec::new();
            if with_bad {
                columns.push((&bad, &timestamps));
            }
            columns.extend(good.iter().map(|schema| (schema, &timestamps[..])));
            double_chunk(&columns)
        };
        let reason = "FAILED_PRECONDITION: the channel exists with another type";

        harness.send(double_chunk(&[(&bad, &[1])])).await;
        idle().await;
        assert_eq!(bad.refusal(), Some(reason));

        // Chunks built before the builder saw the refusal still hold the refused channel. They
        // can't be sent, and the server is not asked about the schema again.
        harness.send(flush(2, true)).await;
        harness.send(flush(3, true)).await;
        // From then on the builder leaves the channel out.
        for timestamp in 4..=20 {
            harness.send(flush(timestamp, false)).await;
        }
        let finished = harness.finish().await;

        for healthy in &good {
            assert_eq!(
                server.timestamps(&healthy.key.descriptor),
                (4..=20).collect::<Vec<i64>>()
            );
        }
        assert_eq!(server.timestamps(&channel("bad")), Vec::<i64>::new());
        assert_eq!(finished.metrics.points_acked, 9 * 17);
        assert_eq!(finished.dropped.len(), 3);
        for dropped in &finished.dropped {
            assert_eq!(
                dropped.error,
                WriteStreamError::DeclarationRejected(reason.to_string())
            );
        }

        let calls = server.calls();
        let declarations_of_the_refused_schema = calls
            .iter()
            .flat_map(|call| call.declarations())
            .filter(|message| {
                matches!(&message.request, ReceivedRequest::DeclareSchemas(ids) if ids.contains(&1))
            })
            .count();
        assert_eq!(declarations_of_the_refused_schema, 1);
        assert_eq!(calls.len(), 1);
        assert!(finished.stream_errors.is_empty());
        assert_eq!(server.declare_before_use_violations(), no_violations());
    }

    #[tokio::test(start_paused = true)]
    async fn a_schema_the_server_could_not_take_is_declared_again_for_a_later_chunk() {
        let server = FakeChannelWriter::new();
        server.reject_declarations_when(Status::internal("try later"), |_| true);
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let a = doubles(1, "a");

        harness.send(double_chunk(&[(&a, &[1])])).await;
        idle().await;
        harness.send(double_chunk(&[(&a, &[2])])).await;
        idle().await;
        server.clear_faults();
        harness.send(double_chunk(&[(&a, &[3])])).await;
        let finished = harness.finish().await;

        let rejected = WriteStreamError::DeclarationRejected("INTERNAL: try later".to_string());
        assert_eq!(
            finished
                .dropped
                .iter()
                .map(|dropped| &dropped.error)
                .collect::<Vec<_>>(),
            vec![&rejected, &rejected]
        );
        // `INTERNAL` says the server failed, not that the schema is wrong.
        assert_eq!(a.refusal(), None);
        assert_eq!(server.timestamps(&channel("a")), vec![3]);
        assert_eq!(server.calls()[0].declarations().len(), 3);
        assert_eq!(server.calls_opened(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_declaration_that_fails_validation_costs_only_its_own_chunks() {
        let server = FakeChannelWriter::new();
        server.fail_validation_of_declarations_when(|declaration| {
            declaration
                .schemas
                .iter()
                .any(|schema| schema.schema_id == 2)
        });
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let (a, b, c) = (doubles(1, "a"), doubles(2, "b"), doubles(3, "c"));

        harness.send(double_chunk(&[(&a, &[1])])).await;
        idle().await;
        let started = Instant::now();
        // Its declaration of two schemas ends the call. On the next call they go one by one,
        // and the bad one ends that call too.
        harness.send(double_chunk(&[(&b, &[1]), (&c, &[1])])).await;
        harness.send(double_chunk(&[(&c, &[2])])).await;
        harness.send(double_chunk(&[(&a, &[2])])).await;
        let finished = harness.finish().await;

        let status = "INVALID_ARGUMENT: injected validation failure";
        assert_eq!(
            finished.dropped,
            vec![DroppedPoints {
                error: WriteStreamError::DeclarationRejected(status.to_string()),
                channels: vec![(channel("b"), 1), (channel("c"), 1)],
            }]
        );
        assert_eq!(server.timestamps(&channel("a")), vec![1, 2]);
        assert_eq!(server.timestamps(&channel("c")), vec![2]);
        assert_eq!(server.calls_opened(), 3);
        assert_eq!(
            finished.stream_errors,
            vec![
                WriteStreamError::StreamEnded(status.to_string()),
                WriteStreamError::StreamEnded(status.to_string())
            ]
        );
        // A schema that fails validation always will, so the server is not asked again.
        assert_eq!(b.refusal(), Some(status));
        assert_eq!(c.refusal(), None);
        // Each call that ended on a message is followed by the backoff: 100 ms after the
        // first, which had delivered a chunk, and 200 ms after the second, which had not.
        assert_elapsed(started, Duration::from_millis(300));
        assert_eq!(server.declare_before_use_violations(), no_violations());
    }

    // -- A refused token ---------------------------------------------------------------------

    /// What a token that expires mid-stream looks like: the call stays up, and the server
    /// answers every chunk on it with `Rejected`. None of that is about the chunks.
    #[tokio::test(start_paused = true)]
    async fn chunks_rejected_for_the_token_are_kept_and_replayed() {
        let server = FakeChannelWriter::new();
        server.reject_chunks_when(Status::unauthenticated("the token has expired"), |_| true);
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let started = Instant::now();
        for chunk in series(&doubles(1, "a"), 3, 2) {
            harness.send(chunk).await;
        }

        tokio::time::sleep(Duration::from_secs(1)).await;
        // Calls at 0, 100, 300 and 700 ms. Each had its declaration accepted and its first
        // chunk refused, and was given up for that.
        let error = WriteStreamError::Auth("UNAUTHENTICATED: the token has expired".to_string());
        assert_eq!(server.calls_opened(), 4);
        assert_eq!(
            harness.listener.stream_errors(),
            vec![(0, error.clone()); 4]
        );
        assert!(harness.listener.dropped().is_empty());
        assert_eq!(harness.accounting.snapshot().rejected_messages, 0);
        assert_eq!(harness.in_flight(), 0);

        // The token works again.
        server.clear_faults();
        let finished = harness.finish().await;
        assert_eq!(
            server.timestamps(&channel("a")),
            (1..=6).collect::<Vec<i64>>()
        );
        assert_eq!(server.duplicate_points(), 0);
        assert!(finished.dropped.is_empty());
        assert_eq!(finished.metrics.messages_acked, 3);
        assert_eq!(finished.stream_errors, vec![error; 4]);
        // The fifth call came 800 ms after the fourth: the backoff kept growing.
        assert_elapsed(started, Duration::from_millis(1500));
    }

    #[tokio::test(start_paused = true)]
    async fn a_declaration_rejected_for_the_token_refuses_no_schema() {
        let server = FakeChannelWriter::new();
        server.reject_declarations_when(Status::permission_denied("no access"), |_| true);
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let a = doubles(1, "a");
        let started = Instant::now();
        harness.send(double_chunk(&[(&a, &[1, 2])])).await;

        tokio::time::sleep(Duration::from_millis(500)).await;
        let error = WriteStreamError::Auth("PERMISSION_DENIED: no access".to_string());
        assert_eq!(
            harness.listener.stream_errors(),
            vec![(0, error.clone()); 3]
        );
        assert!(harness.listener.dropped().is_empty());
        assert_eq!(a.refusal(), None);

        server.clear_faults();
        let finished = harness.finish().await;
        assert_eq!(server.timestamps(&channel("a")), vec![1, 2]);
        assert!(finished.dropped.is_empty());
        assert_eq!(finished.stream_errors, vec![error; 3]);
        assert_eq!(a.refusal(), None);
        assert_elapsed(started, Duration::from_millis(700));
    }

    // -- Answers -----------------------------------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn rejected_chunk_is_dropped_and_the_stream_goes_on() {
        let server = FakeChannelWriter::new();
        server.reject_chunks_when(Status::invalid_argument("bad chunk"), |chunk| {
            chunk_timestamps(chunk).contains(&20)
        });
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let (a, b) = (doubles(1, "a"), doubles(2, "b"));

        harness
            .send(double_chunk(&[(&a, &[1, 2]), (&b, &[10])]))
            .await;
        harness
            .send(double_chunk(&[(&a, &[3, 4]), (&b, &[20])]))
            .await;
        harness
            .send(double_chunk(&[(&a, &[5, 6]), (&b, &[30])]))
            .await;
        let finished = harness.finish().await;

        assert_eq!(
            finished.dropped,
            vec![DroppedPoints {
                error: WriteStreamError::Rejected("INVALID_ARGUMENT: bad chunk".to_string()),
                channels: vec![(channel("a"), 2), (channel("b"), 1)],
            }]
        );
        assert_eq!(server.timestamps(&channel("a")), vec![1, 2, 5, 6]);
        assert_eq!(server.timestamps(&channel("b")), vec![10, 30]);
        assert_eq!(finished.metrics.rejected_messages, 1);
        assert_eq!(finished.metrics.dropped_points, 3);
        assert_eq!(finished.metrics.points_acked, 6);
        // The call lives on, and nothing is replayed.
        assert_eq!(server.calls_opened(), 1);
        assert_eq!(finished.metrics.replayed_messages, 0);
        assert!(finished.stream_errors.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn one_accepted_can_answer_several_messages() {
        let (connector, mut calls) = ManualConnector::new();
        let mut harness = Harness::start(connector, WriteStreamOpts::default());
        for chunk in series(&doubles(1, "a"), 3, 2) {
            harness.send(chunk).await;
        }

        let mut call = next_call(&mut calls).await;
        assert_eq!(read(&mut call).await, 1);
        call.accept(&[1]);
        for sequence_number in 2..=4 {
            assert_eq!(read(&mut call).await, sequence_number);
        }
        call.accept(&[2, 3, 4]);

        let finished = harness.finish().await;
        assert_eq!(finished.metrics.messages_acked, 3);
        assert!(finished.stream_errors.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_out_of_order_ends_the_call_and_replays() {
        let (connector, mut calls) = ManualConnector::new();
        let mut harness = Harness::start(connector, WriteStreamOpts::default());
        for chunk in series(&doubles(1, "a"), 3, 1) {
            harness.send(chunk).await;
        }

        let mut first = next_call(&mut calls).await;
        assert_eq!(read(&mut first).await, 1);
        first.accept(&[1]);
        for sequence_number in 2..=4 {
            assert_eq!(read(&mut first).await, sequence_number);
        }
        // The first chunk is answered, and then the third before the second.
        first.accept(&[2, 4]);

        let mut second = next_call(&mut calls).await;
        // The first call was cancelled.
        assert!(first.responses.is_closed());
        assert_eq!(read(&mut second).await, 1);
        second.accept(&[1]);
        assert_eq!(read(&mut second).await, 2);
        assert_eq!(read(&mut second).await, 3);
        second.accept(&[2]);
        second.accept(&[3]);

        let finished = harness.finish().await;
        assert_eq!(
            finished.stream_errors,
            vec![WriteStreamError::StreamEnded(
                "protocol violation: the server answered message 4, but the oldest unanswered \
                 message is 3"
                    .to_string()
            )]
        );
        assert_eq!(finished.metrics.messages_acked, 3);
        assert_eq!(finished.metrics.replayed_messages, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn ignores_responses_that_answer_nothing() {
        let (connector, mut calls) = ManualConnector::new();
        let mut harness = Harness::start(connector, WriteStreamOpts::default());
        harness
            .send(double_chunk(&[(&doubles(1, "a"), &[1])]))
            .await;

        let mut call = next_call(&mut calls).await;
        assert_eq!(read(&mut call).await, 1);
        call.accept(&[]);
        call.responses
            .send(Ok(WriteStreamResponse { response: None }))
            .unwrap();
        call.accept(&[1]);
        assert_eq!(read(&mut call).await, 2);
        call.accept(&[2]);

        let finished = harness.finish().await;
        assert_eq!(finished.metrics.messages_acked, 1);
        assert!(finished.stream_errors.is_empty());
    }

    // -- Sending while the transport is full -------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn reads_answers_while_the_transport_takes_no_requests() {
        let (connector, mut calls) = ManualConnector::new();
        let mut harness = Harness::start(connector, WriteStreamOpts::default());
        for chunk in series(&doubles(1, "a"), 3, 1) {
            harness.send(chunk).await;
        }

        let mut first = next_call(&mut calls).await;
        assert_eq!(read(&mut first).await, 1);
        first.accept(&[1]);
        idle().await;
        // Nothing reads the requests now, as when HTTP/2 flow control is full: the first chunk
        // sits in the queue and the session waits for room to send the second. A session that
        // waited with a plain `send().await` would never see what comes next.
        assert_eq!(first.requests.len(), 1);
        assert_eq!(harness.in_flight(), 1);
        first.fail(shutting_down());

        let mut second = next_call(&mut calls).await;
        assert_eq!(read(&mut second).await, 1);
        second.accept(&[1]);
        for sequence_number in 2..=4 {
            assert_eq!(read(&mut second).await, sequence_number);
            second.accept(&[sequence_number]);
        }
        let finished = harness.finish().await;
        assert_eq!(finished.metrics.messages_acked, 3);
    }

    #[tokio::test(start_paused = true)]
    async fn a_window_of_messages_passes_a_server_that_takes_one_at_a_time() {
        let server = FakeChannelWriter::new();
        // Each request stays in the session's queue until the server is ready for it.
        server.set_read_ahead(0);
        server.set_response_delay(Duration::from_millis(10));
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        for chunk in series(&doubles(1, "a"), 20, 1) {
            harness.send(chunk).await;
        }
        harness.finish().await;

        assert_eq!(
            server.timestamps(&channel("a")),
            (1..=20).collect::<Vec<i64>>()
        );
        // One with the server and one in the queue.
        assert_eq!(server.max_outstanding(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn replaces_a_call_that_takes_no_more_requests_and_has_nothing_unanswered() {
        let (connector, mut calls) = ManualConnector::new();
        let mut harness = Harness::start(connector, WriteStreamOpts::default());
        harness
            .send(double_chunk(&[(&doubles(1, "a"), &[1])]))
            .await;
        let started = Instant::now();

        let mut first = next_call(&mut calls).await;
        assert_eq!(read(&mut first).await, 1);
        first.accept(&[1]);
        // The transport stops taking requests before the chunk is sent, and the response
        // stream stays open and silent.
        let ManualCall {
            requests,
            responses: _still_open,
        } = first;
        drop(requests);

        let mut second = next_call(&mut calls).await;
        assert_eq!(read(&mut second).await, 1);
        second.accept(&[1]);
        assert_eq!(read(&mut second).await, 2);
        second.accept(&[2]);
        let finished = harness.finish().await;

        // Nothing was lost and nothing timed out, so there is nothing to report. The first
        // call had delivered no chunk, so the second waited for the backoff, and for no more
        // than that.
        assert!(finished.stream_errors.is_empty());
        assert_elapsed(started, Duration::from_millis(100));
        assert_eq!(finished.metrics.replayed_messages, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_call_whose_transport_went_away_is_replaced_without_an_error() {
        let (connector, mut calls) = ManualConnector::new();
        let mut harness = Harness::start(connector, WriteStreamOpts::default());
        let a = doubles(1, "a");
        harness.send(double_chunk(&[(&a, &[1])])).await;

        let mut first = next_call(&mut calls).await;
        assert_eq!(read(&mut first).await, 1);
        first.accept(&[1]);
        assert_eq!(read(&mut first).await, 2);
        first.accept(&[2]);
        idle().await;
        assert_eq!(harness.accounting.snapshot().messages_acked, 1);

        // The call is lost while nothing is going on, and its response stream never says so.
        let ManualCall {
            requests,
            responses: _still_open,
        } = first;
        drop(requests);
        tokio::time::sleep(Duration::from_secs(3600)).await;

        let resumed = Instant::now();
        harness.send(double_chunk(&[(&a, &[2])])).await;
        let mut second = next_call(&mut calls).await;
        assert_eq!(read(&mut second).await, 1);
        second.accept(&[1]);
        assert_eq!(read(&mut second).await, 2);
        second.accept(&[2]);
        let finished = harness.finish().await;

        // No liveness timeout: no message ever waited for an answer. The lost call had
        // delivered a chunk, so its replacement is opened at once.
        assert!(finished.stream_errors.is_empty());
        assert_elapsed(resumed, Duration::ZERO);
        assert_eq!(finished.metrics.messages_acked, 2);
        assert_eq!(finished.metrics.reconnects, 1);
    }

    /// Leaves a hand-driven call with its first chunk sent and unread, a second chunk waiting
    /// to be sent, and the transport no longer taking requests.
    async fn closed_to_requests_with_a_chunk_unanswered(
        harness: &mut Harness,
        calls: &mut mpsc::UnboundedReceiver<ManualCall>,
    ) -> mpsc::UnboundedSender<Result<WriteStreamResponse, Status>> {
        for chunk in series(&doubles(1, "a"), 2, 1) {
            harness.send(chunk).await;
        }
        let mut call = next_call(calls).await;
        assert_eq!(read(&mut call).await, 1);
        call.accept(&[1]);
        idle().await;
        // The first chunk is in the request queue, and the second waits for room in it.
        assert_eq!(call.requests.len(), 1);
        assert_eq!(harness.in_flight(), 1);
        let ManualCall {
            requests,
            responses,
        } = call;
        drop(requests);
        idle().await;
        responses
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_that_takes_no_more_requests_is_kept_for_the_status_of_its_unanswered_message() {
        let (connector, mut calls) = ManualConnector::new();
        let mut harness = Harness::start(connector, WriteStreamOpts::default());
        let responses = closed_to_requests_with_a_chunk_unanswered(&mut harness, &mut calls).await;

        // The status comes after the transport has let go of the requests. It still decides
        // what happens to the unanswered chunk: this one is not to be sent again.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(harness.in_flight(), 1);
        responses
            .send(Err(Status::invalid_argument("chunk.channels: too many")))
            .unwrap();

        let mut second = next_call(&mut calls).await;
        assert_eq!(read(&mut second).await, 1);
        second.accept(&[1]);
        assert_eq!(read(&mut second).await, 2);
        second.accept(&[2]);
        let finished = harness.finish().await;

        let status = "INVALID_ARGUMENT: chunk.channels: too many";
        assert_eq!(
            finished.dropped,
            vec![DroppedPoints {
                error: WriteStreamError::PoisonMessage(status.to_string()),
                channels: vec![(channel("a"), 1)],
            }]
        );
        assert_eq!(finished.metrics.messages_acked, 1);
        assert_eq!(finished.metrics.replayed_messages, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_that_takes_no_more_requests_and_never_ends_runs_into_the_liveness_timeout() {
        let (connector, mut calls) = ManualConnector::new();
        let mut harness = Harness::start(connector, WriteStreamOpts::default());
        let started = Instant::now();
        let _still_open =
            closed_to_requests_with_a_chunk_unanswered(&mut harness, &mut calls).await;

        let mut second = next_call(&mut calls).await;
        assert_eq!(read(&mut second).await, 1);
        second.accept(&[1]);
        for sequence_number in 2..=3 {
            assert_eq!(read(&mut second).await, sequence_number);
            second.accept(&[sequence_number]);
        }
        let finished = harness.finish().await;

        // This time a message did wait for an answer that never came.
        let liveness = WriteStreamOpts::default().liveness_timeout;
        assert_eq!(
            finished.stream_errors,
            vec![WriteStreamError::LivenessTimeout(liveness)]
        );
        // The chunk was sent right at the start. The call that timed out had delivered nothing,
        // so the next one waited for the backoff.
        assert_elapsed(started, liveness + Duration::from_millis(100));
        assert_eq!(finished.metrics.messages_acked, 2);
        assert_eq!(finished.metrics.replayed_messages, 1);
    }

    // -- When a call ends --------------------------------------------------------------------

    #[test]
    fn classifies_how_a_call_ended() {
        let cases = [
            (None, EndKind::Closed),
            (
                Some(Status::invalid_argument("chunk.channels: too many")),
                EndKind::PoisonHead,
            ),
            (Some(lifetime_expired()), EndKind::LifetimeExpired),
            (
                Some(Status::resource_exhausted("too many requests")),
                EndKind::LifetimeExpired,
            ),
            (
                Some(Status::resource_exhausted("")),
                EndKind::LifetimeExpired,
            ),
            (Some(shutting_down()), EndKind::Unavailable),
            (Some(Status::unauthenticated("expired")), EndKind::Auth),
            (Some(Status::permission_denied("no")), EndKind::Auth),
            (Some(Status::internal("oops")), EndKind::Abnormal),
            (Some(Status::unknown("transport error")), EndKind::Abnormal),
            (Some(Status::cancelled("")), EndKind::Abnormal),
            (Some(Status::deadline_exceeded("")), EndKind::Abnormal),
            // tonic reports a message over its own limit with this code. The server never does.
            (
                Some(Status::out_of_range("message length too large")),
                EndKind::Abnormal,
            ),
        ];
        for (status, expected) in cases {
            assert_eq!(classify_end(status.as_ref()), expected, "{status:?}");
        }
    }

    #[test]
    fn only_a_grpc_runtimes_own_words_mean_an_oversized_message() {
        // What grpc-java says, by where it notices, and what grpc-go says.
        let oversized = [
            "gRPC message exceeds maximum size 52428800: 60000000",
            "Compressed gRPC message exceeds maximum size 52428800: 52428801 bytes read",
            "Decompressed gRPC message exceeds maximum size 52428800",
            "grpc: received message larger than max (60000000 vs. 52428800)",
        ];
        for text in oversized {
            let status = Status::resource_exhausted(text);
            assert_eq!(classify_end(Some(&status)), EndKind::PoisonHead, "{text}");
        }
        assert_eq!(
            classify_end(Some(&message_too_large())),
            EndKind::PoisonHead
        );

        // Lifetime expiry and load shedding in words that are near those. Each of these ends a
        // call whose head is a healthy chunk, which has to be replayed.
        let not_oversized = [
            "Stream exceeds maximum lifetime of PT10M",
            "Too many requests: inbound message queue size limit reached",
            "request rate too large for this tenant",
            "Request MESSAGE SIZE over limit",
            "payload too large",
        ];
        for text in not_oversized {
            let status = Status::resource_exhausted(text);
            assert_eq!(
                classify_end(Some(&status)),
                EndKind::LifetimeExpired,
                "{text}"
            );
        }

        // The words only count with the code the runtimes use for them.
        let status = Status::internal("gRPC message exceeds maximum size 52428800: 60000000");
        assert_eq!(classify_end(Some(&status)), EndKind::Abnormal);
    }

    #[test]
    fn only_failures_that_may_pass_are_transient() {
        let transient = [
            Code::Unavailable,
            Code::Internal,
            Code::Unknown,
            Code::DeadlineExceeded,
            Code::ResourceExhausted,
            Code::Aborted,
            Code::Cancelled,
        ];
        let for_good = [
            Code::InvalidArgument,
            Code::NotFound,
            Code::AlreadyExists,
            Code::FailedPrecondition,
            Code::OutOfRange,
            Code::Unimplemented,
            Code::DataLoss,
        ];
        let auth = [Code::Unauthenticated, Code::PermissionDenied];
        for code in transient {
            assert!(is_transient(code) && !is_auth(code), "{code:?}");
        }
        for code in for_good {
            assert!(!is_transient(code) && !is_auth(code), "{code:?}");
        }
        for code in auth {
            assert!(is_auth(code) && !is_transient(code), "{code:?}");
        }
    }

    #[test]
    fn only_healthy_calls_end_quietly() {
        for kind in [
            EndKind::LifetimeExpired,
            EndKind::Unavailable,
            EndKind::Closed,
        ] {
            assert!(is_routine_end(kind, true));
            assert!(!is_routine_end(kind, false));
        }
        for kind in [EndKind::PoisonHead, EndKind::Auth, EndKind::Abnormal] {
            assert!(!is_routine_end(kind, true));
            assert!(!is_routine_end(kind, false));
        }
    }

    #[test]
    fn writes_statuses_as_code_and_message() {
        assert_eq!(
            status_text(Code::ResourceExhausted, "too big"),
            "RESOURCE_EXHAUSTED: too big"
        );
        let rejected = rejection_status(Some(RpcStatus {
            code: Code::InvalidArgument as i32,
            message: "The schema ID is not declared on this stream.".to_string(),
            details: Vec::new(),
        }));
        assert_eq!(
            status_text(rejected.code(), rejected.message()),
            "INVALID_ARGUMENT: The schema ID is not declared on this stream."
        );
        let no_status = rejection_status(None);
        assert_eq!(
            status_text(no_status.code(), no_status.message()),
            "UNKNOWN: the server gave no status"
        );
        // A code this client does not know is no verdict either.
        let unheard_of = rejection_status(Some(RpcStatus {
            code: 99,
            message: String::new(),
            details: Vec::new(),
        }));
        assert_eq!(unheard_of.code(), Code::Unknown);
    }

    #[test]
    fn backoff_doubles_up_to_the_maximum_and_resets() {
        let mut backoff = Backoff::new(Duration::from_millis(100), Duration::from_millis(500));
        let delays: Vec<u64> = (0..5)
            .map(|_| backoff.next_delay().as_millis() as u64)
            .collect();
        assert_eq!(delays, vec![100, 200, 400, 500, 500]);
        backoff.reset();
        assert_eq!(backoff.next_delay(), Duration::from_millis(100));

        // An initial delay above the maximum is capped too.
        let mut backoff = Backoff::new(Duration::from_secs(5), Duration::from_secs(1));
        assert_eq!(backoff.next_delay(), Duration::from_secs(1));
    }

    /// A call that ends the ordinary way while messages are unanswered: they are replayed on a
    /// new call, nothing is lost or written twice, and no listener hears of it.
    async fn replays_quietly_after(end: End, expected_end: ServerCallEnd) {
        let server = FakeChannelWriter::new();
        server.set_response_delay(Duration::from_millis(10));
        // The declaration and two chunks are answered. Three more chunks are in flight.
        server.end_calls_after(1, 3, end);
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        for chunk in series(&doubles(1, "a"), 6, 2) {
            harness.send(chunk).await;
        }
        let finished = harness.finish().await;

        let calls = server.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].end, Some(expected_end));
        assert_eq!(calls[0].sequence_numbers(), vec![1, 2, 3]);
        // The new call starts over: sequence numbers from 1, and the schema declared again.
        assert_eq!(calls[1].sequence_numbers(), vec![1, 2, 3, 4, 5]);
        assert_eq!(
            calls[1].messages[0].request,
            ReceivedRequest::DeclareSchemas(vec![1])
        );
        assert_eq!(server.declare_before_use_violations(), no_violations());
        assert_eq!(
            server.timestamps(&channel("a")),
            (1..=12).collect::<Vec<i64>>()
        );

        assert_eq!(finished.metrics.reconnects, 1);
        assert_eq!(finished.metrics.replayed_messages, 3);
        // A replay is not a second send.
        assert_eq!(finished.metrics.messages_sent, 6);
        assert_eq!(finished.metrics.messages_acked, 6);
        assert!(finished.stream_errors.is_empty());
        assert!(finished.dropped.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn lifetime_expiry_replays_on_a_new_call() {
        replays_quietly_after(
            End::Status(lifetime_expired()),
            ServerCallEnd::Status(Code::ResourceExhausted),
        )
        .await;
    }

    /// `RESOURCE_EXHAUSTED` in words that mention sizes, maximums and messages without being a
    /// gRPC runtime's for an oversized message: the chunk the call ended on is healthy, and is
    /// replayed like the rest.
    #[tokio::test(start_paused = true)]
    async fn resource_exhausted_in_other_words_drops_nothing() {
        for text in [
            "Stream exceeds maximum lifetime of PT10M",
            "Too many requests: inbound message queue size limit reached",
            "request rate too large for this tenant",
        ] {
            replays_quietly_after(
                End::Status(Status::resource_exhausted(text)),
                ServerCallEnd::Status(Code::ResourceExhausted),
            )
            .await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn server_drain_replays_on_a_new_call() {
        replays_quietly_after(
            End::Status(shutting_down()),
            ServerCallEnd::Status(Code::Unavailable),
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn clean_close_replays_on_a_new_call() {
        replays_quietly_after(End::Clean, ServerCallEnd::Closed).await;
    }

    #[tokio::test(start_paused = true)]
    async fn abnormal_end_is_reported_and_replayed() {
        let server = FakeChannelWriter::new();
        server.set_response_delay(Duration::from_millis(10));
        server.end_calls_after(1, 3, End::Status(Status::internal("RST_STREAM")));
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        for chunk in series(&doubles(1, "a"), 6, 2) {
            harness.send(chunk).await;
        }
        let finished = harness.finish().await;

        assert_eq!(
            finished.stream_errors,
            vec![WriteStreamError::StreamEnded(
                "INTERNAL: RST_STREAM".to_string()
            )]
        );
        assert_eq!(
            server.timestamps(&channel("a")),
            (1..=12).collect::<Vec<i64>>()
        );
        assert!(finished.dropped.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn lost_ack_writes_twice_on_the_server_and_resolves_once() {
        let server = FakeChannelWriter::new();
        server.lose_acks(1);
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        for chunk in series(&doubles(1, "a"), 3, 2) {
            harness.send(chunk).await;
        }
        let finished = harness.finish().await;

        // The first chunk was written, its call died before the answer, and it was written
        // again by the replay.
        assert_eq!(
            server.timestamps(&channel("a")),
            vec![1, 2, 1, 2, 3, 4, 5, 6]
        );
        assert_eq!(server.duplicate_points(), 2);
        assert!(server.channels_out_of_order().is_empty());
        assert_eq!(server.calls()[0].messages[1].outcome, Outcome::AckLost);
        // `finish` has checked that each chunk was resolved once.
        assert_eq!(finished.metrics.messages_acked, 3);
        assert_eq!(finished.metrics.replayed_messages, 1);
        assert!(finished.dropped.is_empty());
    }

    /// A call that ends on its oldest unanswered chunk: that chunk is dropped and never sent
    /// again, and the chunks behind it are replayed.
    async fn drops_only_the_head_after(poison: impl Fn(&FakeChannelWriter), status: &str) {
        let server = FakeChannelWriter::new();
        server.set_response_delay(Duration::from_millis(10));
        poison(&server);
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let started = Instant::now();
        // The third chunk, with timestamps 5 and 6, is the one the server can't take.
        for chunk in series(&doubles(1, "a"), 5, 2) {
            harness.send(chunk).await;
        }
        let finished = harness.finish().await;

        // 30 ms for the three answers of the first call, which ended on the fourth message it
        // read. Then the backoff, although that call delivered two chunks: it starts over at
        // each accepted chunk, so this is the shortest wait. Then 30 ms on the second call.
        assert_elapsed(started, Duration::from_millis(160));
        assert_eq!(
            finished.dropped,
            vec![DroppedPoints {
                error: WriteStreamError::PoisonMessage(status.to_string()),
                channels: vec![(channel("a"), 2)],
            }]
        );
        assert_eq!(
            finished.stream_errors,
            vec![WriteStreamError::StreamEnded(status.to_string())]
        );
        assert_eq!(
            server.timestamps(&channel("a")),
            vec![1, 2, 3, 4, 7, 8, 9, 10]
        );
        let calls = server.calls();
        assert_eq!(calls.len(), 2);
        // It was the last message the first call read, and the second call never saw it.
        assert!(matches!(
            calls[0].messages.last().unwrap().outcome,
            Outcome::EndedCall(_)
        ));
        assert!(calls[1]
            .messages
            .iter()
            .all(|message| message.outcome == Outcome::Accepted));
        assert_eq!(calls[1].chunks().len(), 2);
        assert_eq!(finished.metrics.replayed_messages, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn invalid_argument_drops_only_the_head_and_replays_the_rest() {
        drops_only_the_head_after(
            |server| {
                server.fail_validation_of_chunks_when(|chunk| chunk_timestamps(chunk).contains(&5))
            },
            "INVALID_ARGUMENT: injected validation failure",
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn oversized_message_drops_only_the_head_and_replays_the_rest() {
        drops_only_the_head_after(
            |server| {
                server.treat_chunks_as_oversized_when(|chunk| chunk_timestamps(chunk).contains(&5))
            },
            "RESOURCE_EXHAUSTED: gRPC message exceeds maximum size 52428800: 60000000",
        )
        .await;
    }

    // -- Reconnecting ------------------------------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn failed_opens_back_off_and_are_reported() {
        let server = FakeChannelWriter::new();
        server.fail_opens(3, Status::unavailable("no route to host"));
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let started = Instant::now();
        harness
            .send(double_chunk(&[(&doubles(1, "a"), &[1, 2])]))
            .await;
        let finished = harness.finish().await;

        // 100 ms, 200 ms and 400 ms.
        assert_elapsed(started, Duration::from_millis(700));
        assert_eq!(server.calls_opened(), 4);
        assert_eq!(server.timestamps(&channel("a")), vec![1, 2]);
        let error = WriteStreamError::StreamEnded("UNAVAILABLE: no route to host".to_string());
        assert_eq!(finished.stream_errors, vec![error; 3]);
        assert_eq!(finished.metrics.stream_errors, 3);
        assert_eq!(finished.metrics.reconnects, 3);
        // Nothing reached a call that failed to open, so nothing was replayed. The chunk waits
        // for its declaration, which is all those calls were sent.
        assert_eq!(finished.metrics.replayed_messages, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn backoff_stops_growing_at_the_maximum() {
        let server = FakeChannelWriter::new();
        server.fail_opens(8, Status::unavailable("no route to host"));
        let opts = WriteStreamOpts::default()
            .with_reconnect_backoff(Duration::from_millis(100), Duration::from_secs(1));
        let mut harness = Harness::start(connector(&server), opts);
        let started = Instant::now();
        harness
            .send(double_chunk(&[(&doubles(1, "a"), &[1])]))
            .await;
        harness.finish().await;

        // 100 + 200 + 400 + 800, then four times the maximum.
        assert_elapsed(started, Duration::from_millis(5500));
    }

    #[tokio::test(start_paused = true)]
    async fn backoff_starts_over_after_a_call_that_worked() {
        let server = FakeChannelWriter::new();
        // Two attempts fail. The third opens, delivers the first chunk, and ends.
        server.fail_opens(2, Status::unavailable("no route to host"));
        server.end_calls_after(1, 2, End::Status(shutting_down()));
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let a = doubles(1, "a");

        harness.send(double_chunk(&[(&a, &[1])])).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(server.timestamps(&channel("a")), vec![1]);
        assert_eq!(server.calls_opened(), 3);

        // The next two attempts fail as well.
        server.fail_opens(2, Status::unavailable("no route to host"));
        let resumed = Instant::now();
        harness.send(double_chunk(&[(&a, &[2])])).await;
        harness.finish().await;

        // An attempt at once, then 100 ms and 200 ms again, not 400 ms and 800 ms.
        assert_elapsed(resumed, Duration::from_millis(300));
        assert_eq!(server.calls_opened(), 6);
        assert_eq!(server.timestamps(&channel("a")), vec![1, 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_that_answered_but_delivered_nothing_is_retried_after_the_backoff() {
        let server = FakeChannelWriter::new();
        // Every call takes the declaration and dies on the chunk, after writing it.
        server.lose_acks(3);
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let started = Instant::now();
        harness
            .send(double_chunk(&[(&doubles(1, "a"), &[1])]))
            .await;
        let finished = harness.finish().await;

        // Not three reconnects in a tight loop.
        assert_elapsed(started, Duration::from_millis(700));
        assert_eq!(server.timestamps(&channel("a")), vec![1, 1, 1, 1]);
        // The server answered on each of those calls, so their ends are not reported.
        assert!(finished.stream_errors.is_empty());
        assert_eq!(finished.metrics.replayed_messages, 3);
    }

    /// Every chunk ends its call. Dropping a chunk is not progress: if it reset the backoff, 50
    /// calls would be opened without a pause between them.
    #[tokio::test(start_paused = true)]
    async fn a_run_of_poison_chunks_is_dropped_at_the_pace_of_the_backoff() {
        const CHUNKS: usize = 50;
        let (initial, max) = (Duration::from_millis(100), Duration::from_secs(1));
        let server = FakeChannelWriter::new();
        server.fail_validation_of_chunks_when(|_| true);
        let opts = WriteStreamOpts::default().with_reconnect_backoff(initial, max);
        // Room for every chunk, so that the session is not paced by the test.
        let mut harness = Harness::start_on(&Handle::current(), connector(&server), opts, CHUNKS);
        let started = Instant::now();
        for chunk in series(&doubles(1, "a"), CHUNKS, 1) {
            harness.send(chunk).await;
        }

        // Calls at 0, 100, 300 and 700 ms, and the next one at 1.5 s.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(server.calls_opened(), 4);

        let finished = harness.finish().await;
        // Each chunk costs a call, and every call but the first waits for the backoff, which
        // no call resets because none delivers anything.
        let mut backoff = Backoff::new(initial, max);
        let waited: Duration = (1..CHUNKS).map(|_| backoff.next_delay()).sum();
        assert_eq!(waited, Duration::from_millis(46_500));
        assert_elapsed(started, waited);
        assert_eq!(server.calls_opened(), CHUNKS);
        assert_eq!(finished.metrics.reconnects, CHUNKS as u64 - 1);

        let status = "INVALID_ARGUMENT: injected validation failure";
        assert_eq!(
            finished.dropped,
            vec![
                DroppedPoints {
                    error: WriteStreamError::PoisonMessage(status.to_string()),
                    channels: vec![(channel("a"), 1)],
                };
                CHUNKS
            ]
        );
        assert_eq!(
            finished.stream_errors,
            vec![WriteStreamError::StreamEnded(status.to_string()); CHUNKS]
        );
        assert!(server.timestamps(&channel("a")).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_on_which_every_chunk_was_refused_is_followed_by_the_backoff() {
        let server = FakeChannelWriter::new();
        server.reject_chunks_when(Status::invalid_argument("bad points"), |_| true);
        // Each call answers its declaration and one chunk, and then the server drains.
        server.end_calls_after(3, 2, End::Status(shutting_down()));
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let started = Instant::now();
        for chunk in series(&doubles(1, "a"), 3, 1) {
            harness.send(chunk).await;
        }
        let finished = harness.finish().await;

        // A refusal is an answer, but not a sign that the next call will get anywhere: 100 ms
        // before the second call and 200 ms before the third.
        assert_elapsed(started, Duration::from_millis(300));
        assert_eq!(server.calls_opened(), 3);
        assert_eq!(
            finished.dropped,
            vec![
                DroppedPoints {
                    error: WriteStreamError::Rejected("INVALID_ARGUMENT: bad points".to_string()),
                    channels: vec![(channel("a"), 1)],
                };
                3
            ]
        );
        // The server answered on each call and ended it the ordinary way.
        assert!(finished.stream_errors.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn routine_codes_on_a_call_that_never_answered_are_reported() {
        for (status, text) in [
            (
                shutting_down(),
                "UNAVAILABLE: The server is shutting down; open a new stream",
            ),
            (
                Status::resource_exhausted("too many streams"),
                "RESOURCE_EXHAUSTED: too many streams",
            ),
        ] {
            let server = FakeChannelWriter::new();
            server.fail_opens(1, status);
            let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
            harness
                .send(double_chunk(&[(&doubles(1, "a"), &[1])]))
                .await;
            let finished = harness.finish().await;
            assert_eq!(
                finished.stream_errors,
                vec![WriteStreamError::StreamEnded(text.to_string())]
            );
            assert!(finished.dropped.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn auth_failure_is_reported_every_time_and_retried() {
        let server = FakeChannelWriter::new();
        server.fail_opens(2, Status::unauthenticated("token expired"));
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let started = Instant::now();
        harness
            .send(double_chunk(&[(&doubles(1, "a"), &[1])]))
            .await;
        let finished = harness.finish().await;

        let error = WriteStreamError::Auth("UNAUTHENTICATED: token expired".to_string());
        assert_eq!(finished.stream_errors, vec![error; 2]);
        assert_elapsed(started, Duration::from_millis(300));
        assert_eq!(server.timestamps(&channel("a")), vec![1]);
        assert!(finished.dropped.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn auth_failure_mid_stream_waits_for_the_backoff() {
        let server = FakeChannelWriter::new();
        server.set_response_delay(Duration::from_millis(10));
        server.end_calls_after(1, 2, End::Status(Status::permission_denied("revoked")));
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let started = Instant::now();
        for chunk in series(&doubles(1, "a"), 3, 1) {
            harness.send(chunk).await;
        }
        let finished = harness.finish().await;

        assert_eq!(
            finished.stream_errors,
            vec![WriteStreamError::Auth(
                "PERMISSION_DENIED: revoked".to_string()
            )]
        );
        // 20 ms on the first call, the backoff although that call delivered a chunk, and
        // 30 ms on the second.
        assert_elapsed(started, Duration::from_millis(150));
        assert_eq!(server.timestamps(&channel("a")), vec![1, 2, 3]);
    }

    #[tokio::test(start_paused = true)]
    async fn liveness_timeout_cancels_the_call_and_replays() {
        let server = FakeChannelWriter::new();
        // The declaration and the first chunk are answered. The second chunk is written, and
        // then the server goes silent.
        server.stall_calls(1, 2);
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let started = Instant::now();
        for chunk in series(&doubles(1, "a"), 4, 1) {
            harness.send(chunk).await;
        }
        let finished = harness.finish().await;

        let liveness = WriteStreamOpts::default().liveness_timeout;
        assert_eq!(
            finished.stream_errors,
            vec![WriteStreamError::LivenessTimeout(liveness)]
        );
        // The call had delivered a chunk, so the new one is opened at once.
        assert_elapsed(started, liveness);
        let calls = server.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].end, Some(ServerCallEnd::Cancelled));
        // The chunk the silent server had written is written again. Its late answer, had there
        // been one, would have had nowhere to arrive.
        assert_eq!(server.timestamps(&channel("a")), vec![1, 2, 2, 3, 4]);
        assert_eq!(finished.metrics.messages_acked, 4);
        assert_eq!(finished.metrics.replayed_messages, 3);
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_restarts_the_liveness_clock() {
        let server = FakeChannelWriter::new();
        // Slower than the timeout over the whole window, but never for one message.
        server.set_response_delay(Duration::from_secs(20));
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        for chunk in series(&doubles(1, "a"), 6, 1) {
            harness.send(chunk).await;
        }
        let finished = harness.finish().await;

        assert!(finished.stream_errors.is_empty());
        assert_eq!(server.calls_opened(), 1);
        assert_eq!(server.duplicate_points(), 0);
    }

    // -- Shutdown ----------------------------------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn input_closed_during_an_outage_still_delivers_before_returning() {
        let server = FakeChannelWriter::new();
        server.fail_opens(3, Status::unavailable("no route to host"));
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let started = Instant::now();
        for chunk in series(&doubles(1, "a"), 6, 1) {
            harness.send(chunk).await;
        }
        // The input closes while the session is between attempts, with more chunks queued
        // than it holds.
        let finished = harness.finish().await;

        assert_elapsed(started, Duration::from_millis(700));
        assert_eq!(server.timestamps(&channel("a")), vec![1, 2, 3, 4, 5, 6]);
        assert_eq!(finished.metrics.messages_acked, 6);
    }

    #[tokio::test(start_paused = true)]
    async fn input_closed_with_a_call_in_flight_waits_for_its_answers() {
        let server = FakeChannelWriter::new();
        server.set_response_delay(Duration::from_secs(1));
        server.end_calls_after(1, 2, End::Status(lifetime_expired()));
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        for chunk in series(&doubles(1, "a"), 3, 1) {
            harness.send(chunk).await;
        }
        let finished = harness.finish().await;

        assert_eq!(server.timestamps(&channel("a")), vec![1, 2, 3]);
        assert_eq!(server.calls_opened(), 2);
        assert_eq!(finished.metrics.messages_acked, 3);
    }

    // -- A session that stops early ----------------------------------------------------------

    /// Checks that every chunk dropped was dropped because the session stopped: `held` of them
    /// by the session, which had taken them, and `queued` by its input queue, where they still
    /// were.
    fn assert_dropped_because_the_task_stopped(
        dropped: &[DroppedPoints],
        held: usize,
        queued: usize,
    ) {
        let dropped_with = |reason: &str| {
            let error = WriteStreamError::StreamEnded(reason.to_string());
            dropped.iter().filter(|event| event.error == error).count()
        };
        assert_eq!(
            dropped_with("the stream task stopped before the chunk was acknowledged"),
            held,
            "chunks the session held"
        );
        assert_eq!(
            dropped_with("the stream's task stopped before it took the chunk"),
            queued,
            "chunks in the session's queue"
        );
        assert_eq!(dropped.len(), held + queued);
    }

    #[tokio::test(start_paused = true)]
    async fn aborting_the_task_resolves_chunks_in_flight_held_and_queued() {
        let server = FakeChannelWriter::new();
        // The declaration and the first chunk are answered, then nothing more.
        server.stall_calls(1, 2);
        let opts = WriteStreamOpts::default().with_max_in_flight_messages(3);
        let mut harness = Harness::start(connector(&server), opts);
        let (a, b) = (doubles(1, "a"), doubles(2, "b"));

        for chunk in series(&a, 3, 1) {
            harness.send(chunk).await;
        }
        for chunk in series(&b, 5, 1) {
            harness.send(chunk).await;
        }
        idle().await;
        // Two chunks and the declaration of `b` are unanswered on the call. The session also
        // holds the first chunk of `b`, which waits for that declaration, and four more
        // chunks sit in its input channel.
        assert_eq!(harness.in_flight(), 3);
        assert_eq!(harness.input().capacity(), 0);
        assert_eq!(harness.accounting.snapshot().messages_acked, 1);

        harness.abort().await;
        let finished = harness.resolved();
        // The chunk the server accepted is not resolved a second time.
        assert_eq!(finished.metrics.messages_acked, 1);
        assert_dropped_because_the_task_stopped(&finished.dropped, 3, 4);
        assert_eq!(finished.metrics.dropped_points, 7);
        // What a sender tries next comes straight back to it.
        assert!(harness.input().is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn aborting_the_task_resolves_chunks_waiting_for_replay() {
        let server = FakeChannelWriter::new();
        server.set_response_delay(Duration::from_millis(10));
        // The first call delivers one chunk and ends with three unanswered.
        server.end_calls_after(1, 2, End::Status(shutting_down()));
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let chunks = series(&doubles(1, "a"), 9, 1);

        harness.send(chunks[0].clone()).await;
        idle().await;
        // No call opens from here on.
        server.fail_opens(usize::MAX, Status::unavailable("no route to host"));
        for chunk in &chunks[1..] {
            harness.send(chunk.clone()).await;
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
        // Between attempts: nothing is in flight. The session holds the three chunks the first
        // call left unanswered and one it has not sent yet, and four sit in its input channel.
        let metrics = harness.accounting.snapshot();
        assert_eq!(harness.in_flight(), 0);
        assert_eq!(harness.input().capacity(), 0);
        assert_eq!(server.timestamps(&channel("a")), vec![1]);
        assert_eq!((metrics.messages_sent, metrics.messages_acked), (4, 1));
        assert_eq!(metrics.replayed_messages, 0);

        harness.abort().await;
        let finished = harness.resolved();
        assert_eq!(finished.metrics.messages_acked, 1);
        assert_dropped_because_the_task_stopped(&finished.dropped, 4, 4);
    }

    #[tokio::test(start_paused = true)]
    async fn finishing_normally_leaves_the_guard_nothing_to_do() {
        let server = FakeChannelWriter::new();
        let connector = connector(&server);
        let mut harness = Harness::start(Arc::clone(&connector), WriteStreamOpts::default());
        for chunk in series(&doubles(1, "a"), 10, 1) {
            harness.send(chunk).await;
        }
        let finished = harness.finish().await;

        assert_eq!(finished.metrics.messages_acked, 10);
        assert!(finished.dropped.is_empty());
        assert_eq!(finished.metrics.dropped_points, 0);
        // The session has let go of the connector, and with it the connection.
        assert_eq!(Arc::strong_count(&connector), 1);
    }

    struct PanickingConnector;

    impl StreamConnector for PanickingConnector {
        fn open(&self, _requests: mpsc::Receiver<OutboundMessage>) -> ResponseStream {
            panic!("the connector panicked, as this test wants");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_panic_in_the_task_resolves_every_chunk() {
        let mut harness = Harness::start(Arc::new(PanickingConnector), WriteStreamOpts::default());
        for chunk in series(&doubles(1, "a"), 3, 2) {
            harness.send(chunk).await;
        }

        let stopped = (&mut harness.session).await;
        assert!(stopped.unwrap_err().is_panic());
        let finished = harness.resolved();
        // It had taken the first chunk when it went to open a call.
        assert_dropped_because_the_task_stopped(&finished.dropped, 1, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_chunk_put_in_the_queue_after_the_session_stopped_resolves_itself() {
        let server = FakeChannelWriter::new();
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        // A sender that found room in the input channel before the session stopped, and puts
        // its chunk in afterwards. The session can't wait for it: nothing says it will come.
        let slot = harness.input().clone().reserve_owned().await.unwrap();
        harness.abort().await;
        assert!(harness.input().is_closed());

        let queued = harness.account(double_chunk(&[(&doubles(1, "a"), &[1, 2])]));
        drop(slot.send(queued));
        // Nobody reads the queue any more, and the chunk is in it.
        assert_eq!(harness.unflushed.load(Ordering::Acquire), 2);

        // The queue goes away with its last sender, and the chunk reports itself then.
        harness.input = None;
        let finished = harness.resolved();
        assert_dropped_because_the_task_stopped(&finished.dropped, 0, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn teardown_does_not_wait_for_a_slot_that_is_never_filled() {
        let server = FakeChannelWriter::new();
        let mut harness = Harness::start(connector(&server), WriteStreamOpts::default());
        let slot = harness.input().clone().reserve_owned().await.unwrap();

        harness.abort().await;
        drop(slot);
        harness.resolved();
    }

    fn wait_until(what: &str, condition: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !condition() {
            assert!(std::time::Instant::now() < deadline, "timed out: {what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Starts a session on `runtime` and leaves it with chunks unanswered on a call that has
    /// gone silent, held, and queued in its input channel. One chunk was accepted.
    fn stalled_mid_stream(runtime: &tokio::runtime::Runtime) -> Harness {
        let server = FakeChannelWriter::new();
        server.stall_calls(1, 2);
        let opts = WriteStreamOpts::default().with_max_in_flight_messages(2);
        let mut harness = Harness::start_on(runtime.handle(), connector(&server), opts, 4);
        for chunk in series(&doubles(1, "a"), 7, 2) {
            harness.send_blocking(chunk);
        }
        // The first chunk is accepted, the session holds the next two, and four are queued.
        wait_until("the server goes silent", || {
            server.calls().first().is_some_and(|call| {
                call.messages
                    .iter()
                    .any(|message| message.outcome == Outcome::Stalled)
            })
        });
        wait_until("the first chunk is acknowledged", || {
            harness.accounting.snapshot().messages_acked == 1
        });
        harness
    }

    #[test]
    fn dropping_the_runtime_resolves_every_chunk() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let harness = stalled_mid_stream(&runtime);

        // Returns once the workers have stopped, and with them every task.
        drop(runtime);
        let finished = harness.resolved();
        assert_eq!(finished.metrics.messages_acked, 1);
        assert_dropped_because_the_task_stopped(&finished.dropped, 2, 4);
    }

    #[test]
    fn shutting_the_runtime_down_in_the_background_resolves_every_chunk() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let harness = stalled_mid_stream(&runtime);

        // Does not wait for the tasks to go.
        runtime.shutdown_background();
        wait_until("every chunk is resolved", || {
            harness.unflushed.load(Ordering::Acquire) == 0
                && harness.accounting.snapshot().in_flight_messages == harness.in_flight_at_start
        });
        let finished = harness.resolved();
        assert_eq!(finished.metrics.messages_acked, 1);
        assert_dropped_because_the_task_stopped(&finished.dropped, 2, 4);
    }

    #[test]
    fn a_session_that_never_ran_resolves_the_chunks_queued_for_it() {
        // A current-thread runtime only runs tasks inside `block_on`, which is never called.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let server = FakeChannelWriter::new();
        let mut harness = Harness::start_on(
            runtime.handle(),
            connector(&server),
            WriteStreamOpts::default(),
            4,
        );
        for chunk in series(&doubles(1, "a"), 4, 2) {
            harness.send_blocking(chunk);
        }

        drop(runtime);
        let finished = harness.resolved();
        assert_dropped_because_the_task_stopped(&finished.dropped, 0, 4);
        assert_eq!(server.calls_opened(), 0);
    }

    // -- A server that breaks the protocol ----------------------------------------------------

    /// Names the seed of a randomized run that failed, so that it can be run again alone.
    struct NameSeedOnPanic(u64);

    impl Drop for NameSeedOnPanic {
        fn drop(&mut self) {
            if std::thread::panicking() {
                eprintln!("the failing seed is {}", self.0);
            }
        }
    }

    /// Plays the server's end of a [`ManualConnector`] the way no real server would: it answers
    /// out of order, twice, or not at all, refuses with any code or none, ends calls with any
    /// status, and stops reading without ending them. From call `hostile_calls + 1` on it
    /// accepts everything. Returns how many calls the session opened.
    async fn hostile_server(
        mut calls: mpsc::UnboundedReceiver<ManualCall>,
        seed: u64,
        hostile_calls: usize,
    ) -> usize {
        const REFUSALS: [Option<Code>; 8] = [
            Some(Code::Internal),
            Some(Code::Unavailable),
            Some(Code::FailedPrecondition),
            Some(Code::InvalidArgument),
            Some(Code::NotFound),
            Some(Code::Unauthenticated),
            Some(Code::PermissionDenied),
            None,
        ];
        let mut rng = TestRng::new(seed);
        let mut opened = 0;
        // The response sides of calls that stopped reading and never ended.
        let mut never_ended = Vec::new();
        while let Some(mut call) = calls.recv().await {
            opened += 1;
            let mut unanswered: VecDeque<u64> = VecDeque::new();
            loop {
                let request = tokio::select! {
                    request = call.requests.recv() => request,
                    () = call.responses.closed() => None,
                };
                let Some(request) = request else {
                    break;
                };
                let sequence_number = request.sequence_number;
                unanswered.push_back(sequence_number);
                if opened > hostile_calls {
                    call.accept(&[sequence_number]);
                    continue;
                }
                match rng.below(40) {
                    // Holds the answer back.
                    0..=3 => {}
                    // Answers a message that was never sent, then nothing, then with nothing.
                    4 => call.accept(&[sequence_number + 7]),
                    5 => call.accept(&[]),
                    6 => {
                        let _ = call
                            .responses
                            .send(Ok(WriteStreamResponse { response: None }));
                    }
                    // Answers the oldest message twice.
                    7 => {
                        let head = unanswered.pop_front().unwrap();
                        call.accept(&[head, head]);
                    }
                    // Refuses the oldest message, for the token, for good, for now, or without
                    // saying why.
                    8..=11 => {
                        let head = unanswered.pop_front().unwrap();
                        let status =
                            REFUSALS[rng.below(REFUSALS.len() as u64) as usize].map(|code| {
                                RpcStatus {
                                    code: code as i32,
                                    message: "no".to_string(),
                                    details: Vec::new(),
                                }
                            });
                        let rejected = Rejected {
                            sequence_number: head,
                            status,
                        };
                        let _ = call.responses.send(Ok(WriteStreamResponse {
                            response: Some(Response::Rejected(rejected)),
                        }));
                    }
                    12 => {
                        call.fail(Status::invalid_argument("bad"));
                        break;
                    }
                    13 => {
                        call.fail(message_too_large());
                        break;
                    }
                    14 => {
                        call.fail(match rng.below(5) {
                            0 => lifetime_expired(),
                            1 => shutting_down(),
                            2 => Status::unauthenticated("who"),
                            3 => Status::permission_denied("not you"),
                            _ => Status::internal("oops"),
                        });
                        break;
                    }
                    // A clean close.
                    15 => break,
                    // Stops reading, and the status never comes.
                    16 => {
                        never_ended.push(call.responses.clone());
                        break;
                    }
                    // Answers the oldest message and ends the call on the next.
                    17 => {
                        let head = unanswered.pop_front().unwrap();
                        call.accept(&[head]);
                        call.fail(Status::invalid_argument("bad"));
                        break;
                    }
                    // Mostly it answers everything so far, so that the session gets somewhere.
                    _ => {
                        let all: Vec<u64> = unanswered.drain(..).collect();
                        call.accept(&all);
                    }
                }
            }
        }
        opened
    }

    /// A chunk with one point for each of one to three channels.
    fn chunk_of_some(
        rng: &mut TestRng,
        schemas: &[Arc<SchemaEntry>],
        timestamp: i64,
    ) -> BuiltChunk {
        let mut picked: Vec<usize> = Vec::new();
        for _ in 0..1 + rng.below(3) {
            let candidate = rng.below(schemas.len() as u64) as usize;
            if !picked.contains(&candidate) {
                picked.push(candidate);
            }
        }
        let timestamps = [timestamp];
        let columns: Vec<(&Arc<SchemaEntry>, &[i64])> = picked
            .iter()
            .map(|&channel| (&schemas[channel], &timestamps[..]))
            .collect();
        double_chunk(&columns)
    }

    /// Whatever the server does, the session keeps taking chunks, returns once the server
    /// behaves, resolves every chunk exactly once, and never opens calls in a tight loop.
    #[tokio::test(start_paused = true)]
    async fn outlasts_a_server_that_breaks_the_protocol() {
        const CHUNKS: usize = 200;
        let mut refused_schemas = 0;
        let mut errors: HashMap<&'static str, usize> = HashMap::new();
        for seed in 1..=150u64 {
            let _seed = NameSeedOnPanic(seed);
            let mut rng = TestRng::new(seed ^ 0xABCD);
            let (connector, calls) = ManualConnector::new();
            let server = tokio::spawn(hostile_server(calls, seed, 40));
            let window = 1 + rng.below(5) as usize;
            let opts = WriteStreamOpts::default().with_max_in_flight_messages(window);
            let backoff = opts.reconnect_backoff_initial;
            let mut harness = Harness::start(connector, opts);
            let schemas: Vec<_> = (0..8)
                .map(|index| doubles(index as SchemaId + 1, &format!("channel-{index}")))
                .collect();
            let started = Instant::now();
            for index in 0..CHUNKS {
                // `send` fails the test if the session stops taking chunks.
                harness
                    .send(chunk_of_some(&mut rng, &schemas, index as i64 + 1))
                    .await;
                if rng.chance(0.1) {
                    tokio::time::sleep(Duration::from_millis(rng.below(40_000))).await;
                }
            }
            // `finish` fails the test if the session does not return, and checks that every
            // chunk was resolved exactly once.
            let finished = harness.finish().await;
            let elapsed = started.elapsed();
            let opened = tokio::time::timeout(FOREVER, server)
                .await
                .expect("the session kept its connector")
                .unwrap();

            // A call is opened at once only after one that delivered a chunk. Every other one
            // waits for the backoff, which is never shorter than its initial delay.
            let waits = (elapsed.as_nanos() / backoff.as_nanos()) as u64;
            assert!(
                opened as u64 <= 1 + finished.metrics.messages_acked + waits,
                "{opened} calls in {elapsed:?} with {} chunks delivered",
                finished.metrics.messages_acked
            );

            for dropped in &finished.dropped {
                let kind = match &dropped.error {
                    WriteStreamError::Rejected(_) => "rejected",
                    WriteStreamError::DeclarationRejected(_) => "declaration rejected",
                    WriteStreamError::PoisonMessage(_) => "poison",
                    other => panic!("a chunk was dropped for no reason the server gave: {other}"),
                };
                *errors.entry(kind).or_default() += 1;
            }
            for error in &finished.stream_errors {
                let kind = match error {
                    WriteStreamError::Auth(_) => "auth",
                    WriteStreamError::LivenessTimeout(_) => "liveness",
                    WriteStreamError::StreamEnded(_) => "ended",
                    other => panic!("not an error of a stream: {other}"),
                };
                *errors.entry(kind).or_default() += 1;
            }
            refused_schemas += schemas
                .iter()
                .filter(|schema| schema.refusal().is_some())
                .count();
        }

        // The runs met every way a chunk is dropped and every way a stream fails.
        for kind in [
            "rejected",
            "declaration rejected",
            "poison",
            "auth",
            "liveness",
            "ended",
        ] {
            assert!(errors.contains_key(kind), "never happened: {kind}");
        }
        assert!(refused_schemas > 0);
    }

    /// The session's task is aborted at a random moment under such a server: every chunk is
    /// still resolved exactly once.
    #[tokio::test(start_paused = true)]
    async fn aborting_under_a_server_that_breaks_the_protocol_resolves_every_chunk() {
        for seed in 1..=300u64 {
            let _seed = NameSeedOnPanic(seed);
            let mut rng = TestRng::new(seed ^ 0x5EED);
            let (connector, calls) = ManualConnector::new();
            let server = tokio::spawn(hostile_server(calls, seed, usize::MAX));
            let window = 1 + rng.below(5) as usize;
            let opts = WriteStreamOpts::default().with_max_in_flight_messages(window);
            let mut harness = Harness::start(connector, opts);
            let schemas: Vec<_> = (0..8)
                .map(|index| doubles(index as SchemaId + 1, &format!("channel-{index}")))
                .collect();
            for index in 0..1 + rng.below(80) {
                // A full queue takes no chunk, and that is fine here.
                harness.try_send(chunk_of_some(&mut rng, &schemas, index as i64 + 1));
                match rng.below(4) {
                    0 => tokio::task::yield_now().await,
                    1 => tokio::time::sleep(Duration::from_millis(rng.below(50))).await,
                    2 => tokio::time::sleep(Duration::from_millis(rng.below(35_000))).await,
                    _ => {}
                }
            }
            harness.abort().await;
            harness.resolved();
            tokio::time::timeout(FOREVER, server)
                .await
                .expect("the aborted session kept its connector")
                .unwrap();
        }
    }

    // -- Soak --------------------------------------------------------------------------------

    /// What one chunk of the soak holds, to check it against what the server and the listener
    /// saw.
    struct SoakChunk {
        /// As a `PointsDropped` event lists it. The first channel's point count is different
        /// for every chunk, which is what tells the chunks apart.
        channels: Vec<(ChannelDescriptor, usize)>,
        timestamps: Vec<(ChannelDescriptor, Vec<i64>)>,
    }

    /// How often each kind of fault hit a soak, to show that the soak met them all.
    #[derive(Debug, Default)]
    struct SoakFaults {
        failed_opens: usize,
        calls_ended_after_an_answer: usize,
        lost_acks: usize,
        stalls: usize,
        rejected_chunks: usize,
        rejected_declarations: usize,
        chunks_that_ended_a_call: usize,
        declarations_that_ended_a_call: usize,
        dropped_as_rejected: usize,
        dropped_for_a_declaration: usize,
        dropped_as_poison: usize,
        schemas_refused_for_good: usize,
    }

    impl SoakFaults {
        fn count(&mut self, server: &FakeChannelWriter, dropped: &[DroppedPoints]) {
            for call in server.calls() {
                let answered_last = call.messages.last().is_some_and(|message| {
                    matches!(message.outcome, Outcome::Accepted | Outcome::Rejected(_))
                });
                match call.end {
                    Some(ServerCallEnd::FailedToOpen(_)) => self.failed_opens += 1,
                    Some(ServerCallEnd::Status(_)) if answered_last => {
                        self.calls_ended_after_an_answer += 1;
                    }
                    _ => {}
                }
                for message in &call.messages {
                    let counter = match (message.outcome, message.is_chunk()) {
                        (Outcome::Accepted, _) => continue,
                        (Outcome::AckLost, _) => &mut self.lost_acks,
                        (Outcome::Stalled, _) => &mut self.stalls,
                        (Outcome::Rejected(_), true) => &mut self.rejected_chunks,
                        (Outcome::Rejected(_), false) => &mut self.rejected_declarations,
                        (Outcome::EndedCall(_), true) => &mut self.chunks_that_ended_a_call,
                        (Outcome::EndedCall(_), false) => &mut self.declarations_that_ended_a_call,
                    };
                    *counter += 1;
                }
            }
            for event in dropped {
                match &event.error {
                    WriteStreamError::Rejected(_) => self.dropped_as_rejected += 1,
                    WriteStreamError::DeclarationRejected(_) => self.dropped_for_a_declaration += 1,
                    WriteStreamError::PoisonMessage(_) => self.dropped_as_poison += 1,
                    other => panic!("a chunk was dropped for no reason the server gave: {other}"),
                }
            }
        }

        fn assert_all_happened(&self) {
            let counts = [
                self.failed_opens,
                self.calls_ended_after_an_answer,
                self.lost_acks,
                self.stalls,
                self.rejected_chunks,
                self.rejected_declarations,
                self.chunks_that_ended_a_call,
                self.declarations_that_ended_a_call,
                self.dropped_as_rejected,
                self.dropped_for_a_declaration,
                self.dropped_as_poison,
                self.schemas_refused_for_good,
            ];
            assert!(
                counts.iter().all(|count| *count > 0),
                "a kind of fault never happened: {self:?}"
            );
        }
    }

    /// Several hundred chunks through a server that fails at random in every way it can.
    /// Whatever happens, every chunk is resolved exactly once, and every chunk that was not
    /// reported as dropped reached the server, in order.
    async fn soak(seed: u64, faults: &mut SoakFaults) {
        const CHUNKS: usize = 300;
        const CHANNELS: usize = 24;

        let mut rng = TestRng::new(seed);
        let server = FakeChannelWriter::new();
        server.set_chaos(Chaos {
            seed,
            fail_open: 0.2,
            end_after_response: 0.04,
            lose_ack: 0.03,
            stall: 0.01,
            reject_chunk: 0.03,
            reject_declaration: 0.05,
            poison: 0.02,
            max_response_delay: Duration::from_millis(20),
        });
        if seed % 2 == 1 {
            // Half the runs with requests backing up in the session's own queue.
            server.set_read_ahead(rng.below(2) as usize);
        }
        let window = 1 + rng.below(5) as usize;
        let opts = WriteStreamOpts::default().with_max_in_flight_messages(window);
        let mut harness = Harness::start(connector(&server), opts);

        let schemas: Vec<_> = (0..CHANNELS)
            .map(|index| doubles(index as SchemaId + 1, &format!("channel-{index}")))
            .collect();
        let mut next_timestamp = [1i64; CHANNELS];
        let mut sent = Vec::with_capacity(CHUNKS);
        for index in 0..CHUNKS {
            // One to four different channels.
            let mut picked: Vec<usize> = Vec::new();
            for _ in 0..1 + rng.below(4) {
                let candidate = rng.below(CHANNELS as u64) as usize;
                if !picked.contains(&candidate) {
                    picked.push(candidate);
                }
            }
            let columns: Vec<(usize, Vec<i64>)> = picked
                .iter()
                .enumerate()
                .map(|(position, &channel)| {
                    let points = if position == 0 {
                        index + 1
                    } else {
                        1 + rng.below(3) as usize
                    };
                    let start = next_timestamp[channel];
                    next_timestamp[channel] += points as i64;
                    (channel, (start..start + points as i64).collect())
                })
                .collect();
            let borrowed: Vec<(&Arc<SchemaEntry>, &[i64])> = columns
                .iter()
                .map(|(channel, timestamps)| (&schemas[*channel], timestamps.as_slice()))
                .collect();
            let chunk = double_chunk(&borrowed);
            sent.push(SoakChunk {
                channels: chunk.channel_points(),
                timestamps: columns
                    .iter()
                    .map(|(channel, timestamps)| {
                        (schemas[*channel].key.descriptor.clone(), timestamps.clone())
                    })
                    .collect(),
            });
            harness.send(chunk).await;
            if rng.chance(0.05) {
                // A quiet spell, so that calls also end while idle.
                tokio::time::sleep(Duration::from_millis(rng.below(5_000))).await;
            }
        }
        // Exactly once: `finish` checks the counts of chunks, points and bytes.
        let finished = harness.finish().await;

        // At least once: a chunk either reached the server whole, or was reported as dropped,
        // and never reported twice.
        let written: HashMap<_, std::collections::HashSet<i64>> = server
            .written()
            .into_iter()
            .map(|(channel, timestamps)| (channel, timestamps.into_iter().collect()))
            .collect();
        let mut delivered = 0;
        for chunk in &sent {
            let reports = finished
                .dropped
                .iter()
                .filter(|dropped| dropped.channels == chunk.channels)
                .count();
            assert!(
                reports <= 1,
                "seed {seed}: a chunk was reported dropped twice"
            );
            if reports == 1 {
                continue;
            }
            delivered += 1;
            for (channel, timestamps) in &chunk.timestamps {
                let arrived = written.get(channel);
                assert!(
                    timestamps
                        .iter()
                        .all(|timestamp| arrived.is_some_and(|set| set.contains(timestamp))),
                    "seed {seed}: points of {channel:?} are neither on the server nor reported"
                );
            }
        }
        assert_eq!(delivered, finished.metrics.messages_acked, "seed {seed}");
        assert!(delivered > 0, "seed {seed}: nothing got through");

        // A schema is refused for good by a declaration of it alone that ended a call with
        // `INVALID_ARGUMENT`, and by nothing else here: the random rejections carry `INTERNAL`,
        // which may pass. The server never sees a refused schema declared again.
        let mut refused = std::collections::HashSet::new();
        for call in server.calls() {
            for message in &call.messages {
                let ReceivedRequest::DeclareSchemas(ids) = &message.request else {
                    continue;
                };
                for id in ids {
                    assert!(
                        !refused.contains(id),
                        "seed {seed}: schema {id} was declared again after it was refused"
                    );
                }
                if let ([id], Outcome::EndedCall(Code::InvalidArgument)) =
                    (ids.as_slice(), message.outcome)
                {
                    refused.insert(*id);
                }
            }
        }
        let marked: std::collections::HashSet<SchemaId> = schemas
            .iter()
            .filter(|schema| schema.refusal().is_some())
            .map(|schema| schema.id)
            .collect();
        assert_eq!(marked, refused, "seed {seed}");
        faults.schemas_refused_for_good += refused.len();

        assert_eq!(server.channels_out_of_order(), vec![], "seed {seed}");
        assert_eq!(
            server.declare_before_use_violations(),
            no_violations(),
            "seed {seed}"
        );
        assert!(server.max_outstanding() <= window, "seed {seed}");
        for call in server.calls() {
            // Every call numbers its messages from 1.
            let expected: Vec<u64> = (1..=call.messages.len() as u64).collect();
            assert_eq!(call.sequence_numbers(), expected, "seed {seed}");
        }
        assert!(finished.metrics.reconnects > 0, "seed {seed}");
        assert!(finished.metrics.replayed_messages > 0, "seed {seed}");
        faults.count(&server, &finished.dropped);
    }

    #[tokio::test(start_paused = true)]
    async fn soak_under_random_faults() {
        let mut faults = SoakFaults::default();
        for seed in 1..=12 {
            soak(seed, &mut faults).await;
        }
        faults.assert_all_happened();
    }
}

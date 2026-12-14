//! Single-owner task that drives one channel-writer v2 `WriteStream` (RFC §6.1, §6.4).
//!
//! Each stream in the pool is owned by exactly one tokio task running [`run_stream_owner`]. The
//! task owns all per-stream state (ready chunks, the unacknowledged FIFO, declared and isolated
//! schemas, flush waiters, retry counters and reconnect backoff), so no locks are needed here.
//! Producers only interact with it through the shared [`StreamBuffer`] and the
//! [`StreamControl`] channel.
//!
//! The event loop never awaits a gRPC send directly: it reserves a slot on the bounded outbound
//! channel only while a message may be sent, and always keeps receiving responses as a branch of
//! the same `select!`, so acknowledgments can always be read even when HTTP/2 flow control blocks
//! outbound data (RFC §6.4 R2).
//!
//! Failures fall into three classes:
//!
//! 1. **Retried until `close_timeout`:** connection loss or EOF, lifetime `RESOURCE_EXHAUSTED`,
//!    drain `UNAVAILABLE`, liveness timeout, and protocol violations (an out-of-order ack). The
//!    call is closed and every unacknowledged chunk is replayed on a new call.
//! 2. **Retried up to `max_chunk_retries`:** per-message rejections with a transient status and
//!    authentication failures. Once retries are exhausted the affected chunks are resolved.
//! 3. **Not retried:** `UNIMPLEMENTED` / `NOT_FOUND` calls, the head message of a call that ended
//!    with `INVALID_ARGUMENT` or an oversized `RESOURCE_EXHAUSTED`, and permanent per-message
//!    rejections.
//!
//! A chunk that is *resolved* without an acknowledgment is written to the file fallback when one
//! is configured (on a blocking thread), or counted as lost; either way the listener is told.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use nominal_api::tonic::nominal::channel_writer::v2::write_stream_response::Response;
use nominal_api::tonic::nominal::channel_writer::v2::Rejected;
use nominal_api::tonic::nominal::channel_writer::v2::WriteChunk;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamResponse;
use prost::bytes::Bytes;
use prost::Message;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::SendError;
use tokio::sync::mpsc::OwnedPermit;
use tokio::time::Instant;
use tokio::time::MissedTickBehavior;
use tonic::Code;
use tonic::Status;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::trace;
use tracing::warn;

use super::budget::ByteBudget;
use super::chunk_builder::build_chunks;
use super::chunk_builder::carve_chunk;
use super::chunk_builder::chunk_of_columns;
use super::chunk_builder::halve_chunk;
use super::chunk_builder::Carve;
use super::chunk_builder::ColumnarPoints;
use super::chunk_builder::PreparedChunk;
use super::chunk_builder::StreamBuffer;
use super::config::V2StreamOpts;
use super::config::MAX_SCHEMAS_PER_DECLARATION;
use super::error::notify_listener;
use super::error::ChannelPointCount;
use super::error::V2StreamError;
use super::error::V2StreamErrorKind;
use super::fallback::column_to_points;
use super::fallback::spill_chunk_to_avro;
use super::metrics::PointLoss;
use super::metrics::V2StreamMetrics;
use super::schema::PoolSchemaRegistry;
use super::status_details::ErrorDetails;
use super::status_details::Reason;
use super::status_details::ViolationTarget;
use super::status_details::MAX_SCHEMA_BYTES_METADATA_KEY;
use super::status_details::NEW_CHANNEL_CREATION_LIMIT;
use super::status_details::SCHEMA_BYTES_METADATA_KEY;
use super::transport::GrpcWriteStreamClient;
use super::transport::OutboundBody;
use super::transport::OutboundMessage;
use super::transport::WriteStreamCall;
use super::DoneOnDrop;
use crate::consumer::AvroFileConsumer;
use crate::listener::NominalStreamListener;

/// How long shutdown waits for channel-writer to finish the RPC after the client half-closes.
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
/// Lower bound for the periodic buffer drain, since a zero-period interval panics.
const MIN_DRAIN_INTERVAL: Duration = Duration::from_millis(1);

/// Commands sent to a stream owner task.
pub(crate) enum StreamControl {
    /// Drop the ticket once every point buffered before this command has been acknowledged,
    /// spilled, rejected or dropped.
    Flush(DoneOnDrop),
    /// Send everything still buffered, then close the stream and exit. Whatever is still
    /// outstanding after `close_timeout` is spilled to the file fallback or dropped.
    Shutdown,
}

/// Everything a stream owner task needs; moved into [`run_stream_owner`].
/// Where another stream of the pool takes points.
pub(crate) struct StreamPeer {
    pub buffer: Arc<StreamBuffer>,
    pub budget: Arc<ByteBudget>,
}

pub(crate) struct StreamOwnerContext {
    pub stream_index: usize,
    pub client: GrpcWriteStreamClient,
    pub registry: Arc<PoolSchemaRegistry>,
    pub buffer: Arc<StreamBuffer>,
    pub budget: Arc<ByteBudget>,
    /// Every stream's buffer and budget, by stream index, for columns whose schema moved.
    pub peers: Arc<[StreamPeer]>,
    pub metrics: Arc<V2StreamMetrics>,
    pub listener: Arc<dyn NominalStreamListener>,
    pub fallback: Option<AvroFileConsumer>,
    pub opts: V2StreamOpts,
    pub max_request_delay: Duration,
    pub control_rx: mpsc::UnboundedReceiver<StreamControl>,
}

/// Returns whether `status` is gRPC's oversized-message `RESOURCE_EXHAUSTED`.
///
/// Channel-writer also uses `RESOURCE_EXHAUSTED` for a clean stream lifetime expiry ("The stream
/// reached its maximum lifetime; open a new stream"), which must not drop any message, so this
/// matches only grpc-java's "gRPC message exceeds maximum size" and grpc-core's "Received message
/// larger than max" wording.
pub(crate) fn says_message_too_large(status: &Status) -> bool {
    if status.code() != Code::ResourceExhausted {
        return false;
    }
    let message = status.message().to_ascii_lowercase();
    message.contains("message exceeds maximum size")
        || message.contains("received message larger than max")
}

/// Per-message rejection codes worth retrying (class 2).
fn is_transient_rejection(code: Code) -> bool {
    matches!(
        code,
        Code::ResourceExhausted
            | Code::Unavailable
            | Code::Internal
            | Code::Aborted
            | Code::DeadlineExceeded
            | Code::Unknown
    )
}

fn is_auth_code(code: Code) -> bool {
    matches!(code, Code::Unauthenticated | Code::PermissionDenied)
}

/// Runs the owner task for one pooled stream until it is shut down and fully drained.
pub(crate) async fn run_stream_owner(ctx: StreamOwnerContext) {
    StreamOwner::new(ctx).run().await;
}

/// Small deterministic xorshift64 generator for backoff jitter.
#[derive(Debug, Clone)]
struct XorShift64(u64);

impl XorShift64 {
    fn seeded(stream_index: usize) -> Self {
        // SplitMix-style scramble so neighbouring stream indexes diverge immediately.
        let mut seed = (stream_index as u64)
            .wrapping_add(1)
            .wrapping_mul(0x9e37_79b9_7f4a_7c15);
        seed ^= seed >> 31;
        Self(if seed == 0 {
            0x2545_f491_4f6c_dd1d
        } else {
            seed
        })
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    /// Uniform in `[0, 1)`.
    fn next_unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1_u64 << 53) as f64
    }

    /// Scales `delay` by a uniform factor in `[0.5, 1.0]`.
    fn jitter(&mut self, delay: Duration) -> Duration {
        delay.mul_f64(0.5 + 0.5 * self.next_unit())
    }
}

/// `initial * 2^(attempt - 1)`, capped at `max`.
fn exponential_delay(initial: Duration, max: Duration, attempt: usize) -> Duration {
    let exponent = attempt.saturating_sub(1).min(31) as u32;
    initial.saturating_mul(1_u32 << exponent).min(max)
}

/// An unacknowledged message on the active stream.
struct InFlightEntry {
    seq: u64,
    sent_at: Instant,
    kind: InFlightKind,
}

enum InFlightKind {
    DeclareSchemas { schema_ids: Vec<u32> },
    Chunk { chunk_id: u64, chunk: PreparedChunk },
}

/// State of the currently open gRPC stream. Dropping it aborts the RPC.
struct ActiveStream {
    outbound_tx: mpsc::Sender<OutboundMessage>,
    call: WriteStreamCall,
    declared_schemas: HashSet<u32>,
    /// True while a `DeclareSchemas` request is unacknowledged; no message is sent until it is
    /// answered, so chunks never reference a schema the server has not accepted.
    pending_declaration: bool,
    unacked: VecDeque<InFlightEntry>,
    /// Last time progress was observed (stream open, transition from idle to in-flight, or any
    /// server response). Used for the liveness timeout so pipelined streams (`W > 1`) stay healthy
    /// while acks keep arriving.
    last_progress_at: Instant,
    next_seq: u64,
    /// True once the server accepted a chunk (not just a declaration) on this call.
    accepted_chunk: bool,
    /// Set when the outbound channel's receiver is gone; the response half reports why.
    outbound_closed: bool,
}

impl ActiveStream {
    fn new(outbound_tx: mpsc::Sender<OutboundMessage>, call: WriteStreamCall) -> Self {
        Self {
            outbound_tx,
            call,
            declared_schemas: HashSet::new(),
            pending_declaration: false,
            unacked: VecDeque::new(),
            last_progress_at: Instant::now(),
            next_seq: 1,
            accepted_chunk: false,
            outbound_closed: false,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum ReconnectPolicy {
    /// Clean end of a call: reconnect at once if it accepted a chunk, otherwise back off.
    ImmediateIfAccepted,
    /// Transport, auth or protocol failure: always back off.
    Backoff,
}

/// How a failed schema declaration is retried.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeclarationFailure {
    Transient,
    Auth,
    Permanent,
}

impl DeclarationFailure {
    fn of(code: Option<Code>) -> Self {
        match code {
            Some(code) if is_auth_code(code) => Self::Auth,
            Some(code) if is_transient_rejection(code) || code == Code::Cancelled => {
                Self::Transient
            }
            _ => Self::Permanent,
        }
    }
}

/// Why a chunk is resolved without an acknowledgment.
#[derive(Debug, Clone)]
struct Outcome {
    kind: V2StreamErrorKind,
    loss: PointLoss,
    message: String,
    status_code: Option<i32>,
}

impl Outcome {
    fn new(
        kind: V2StreamErrorKind,
        loss: PointLoss,
        message: impl Into<String>,
        status_code: Option<i32>,
    ) -> Self {
        Self {
            kind,
            loss,
            message: message.into(),
            status_code,
        }
    }
}

/// A chunk waiting to be spilled to the file fallback or counted as lost.
struct PendingResolution {
    chunk_id: u64,
    chunk: PreparedChunk,
    outcome: Outcome,
}

enum LoopEvent {
    CloseDeadline,
    Response(Result<Option<WriteStreamResponse>, Box<Status>>),
    Control(Option<StreamControl>),
    LivenessExpired,
    StallSpillDue,
    SendSlot(Result<OwnedPermit<OutboundMessage>, SendError<()>>),
    DrainBuffer,
    ReconnectDue,
    SendHoldExpired,
    ParkedChunkDue,
}

struct StreamOwner {
    ctx: StreamOwnerContext,
    /// Chunks waiting to be sent, in `chunk_id` order. Replayed and retried chunks return to the
    /// front.
    ready_chunks: VecDeque<(u64, PreparedChunk)>,
    next_chunk_id: u64,
    /// Chunks to spill or drop before the next loop iteration.
    pending: Vec<PendingResolution>,
    /// Flush requests with the highest `chunk_id` they wait for, in ascending order.
    flush_waiters: VecDeque<(u64, DoneOnDrop)>,
    shutting_down: bool,
    /// When shutdown gives up and spills everything still outstanding.
    close_deadline: Option<Instant>,
    /// Set once the close deadline passed; the task then exits without draining the call.
    aborted: bool,
    control_open: bool,
    active: Option<ActiveStream>,
    next_backoff: Duration,
    reconnect_at: Option<Instant>,
    /// No message is sent before this instant (backoff after a retryable rejection).
    send_hold_until: Option<Instant>,
    /// Columns the server throttled, split off their chunk and held until the server's delay
    /// passes while the rest of the stream keeps sending.
    parked_chunks: Vec<(Instant, u64, PreparedChunk)>,
    /// `max_chunk_bytes`, lowered to what channel-writer accepts.
    max_chunk_bytes: usize,
    streams_opened: u64,
    rng: XorShift64,
    /// Schemas that are declared one per `DeclareSchemas` after a batch they were in failed.
    isolate_schemas: HashSet<u32>,
    /// Schemas of this stream that the server refused permanently. Only this task declares the
    /// schemas pinned to its stream, so this mirrors the registry's refusals without locking.
    refused_schemas: HashSet<u32>,
    /// Transient or auth failures of a single-schema declaration, per schema.
    declaration_retries: HashMap<u32, usize>,
    /// Auth failures since a chunk was last accepted.
    auth_failures: usize,
    /// Consecutive transport/open failures before any chunk was sent on the call (used to bound
    /// outage stalls when a file fallback is configured).
    connect_failures: usize,
}

impl StreamOwner {
    fn new(ctx: StreamOwnerContext) -> Self {
        let next_backoff = ctx.opts.initial_reconnect_backoff;
        let max_chunk_bytes = ctx.opts.max_chunk_bytes;
        let rng = XorShift64::seeded(ctx.stream_index);
        Self {
            ctx,
            ready_chunks: VecDeque::new(),
            next_chunk_id: 1,
            pending: Vec::new(),
            flush_waiters: VecDeque::new(),
            shutting_down: false,
            close_deadline: None,
            aborted: false,
            control_open: true,
            active: None,
            next_backoff,
            reconnect_at: None,
            send_hold_until: None,
            parked_chunks: Vec::new(),
            max_chunk_bytes,
            streams_opened: 0,
            rng,
            isolate_schemas: HashSet::new(),
            refused_schemas: HashSet::new(),
            declaration_retries: HashMap::new(),
            auth_failures: 0,
            connect_failures: 0,
        }
    }

    async fn run(mut self) {
        let mut drain_tick =
            tokio::time::interval(self.ctx.max_request_delay.max(MIN_DRAIN_INTERVAL));
        drain_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        debug!(
            stream_index = self.ctx.stream_index,
            "v2 stream owner started"
        );

        loop {
            if self.shutting_down && !self.ctx.buffer.is_empty() {
                self.drain_buffer();
            }
            self.spill_pressure_if_stalled();
            self.resolve_pending().await;
            if self.aborted || self.is_finished() {
                break;
            }
            self.release_due_parked_chunks();
            self.maybe_connect();
            if self
                .send_hold_until
                .is_some_and(|hold| hold <= Instant::now())
            {
                self.send_hold_until = None;
            }

            let send_tx = if self.can_send() {
                self.active.as_ref().map(|a| a.outbound_tx.clone())
            } else {
                None
            };
            let liveness_timeout = self.ctx.opts.liveness_timeout;
            let liveness_deadline = self.active.as_ref().and_then(|a| {
                (!a.unacked.is_empty()).then_some(a.last_progress_at + liveness_timeout)
            });
            let stall_deadline = self.stall_spill_deadline();
            let has_ready = !self.ready_chunks.is_empty();
            let reconnect_deadline = if self.active.is_none() && has_ready {
                self.reconnect_at
            } else {
                None
            };
            let hold_deadline = if self.active.is_some() && has_ready {
                self.send_hold_until
            } else {
                None
            };
            let parked_deadline = self.parked_chunks.iter().map(|(until, ..)| *until).min();
            let close_deadline = self.close_deadline;
            let control_open = self.control_open;

            let event = tokio::select! {
                biased;
                () = sleep_until_opt(close_deadline) => LoopEvent::CloseDeadline,
                response = next_response(self.active.as_mut().map(|a| &mut a.call)) => {
                    LoopEvent::Response(response)
                }
                control = self.ctx.control_rx.recv(), if control_open => {
                    LoopEvent::Control(control)
                }
                () = sleep_until_opt(liveness_deadline) => LoopEvent::LivenessExpired,
                () = sleep_until_opt(stall_deadline) => LoopEvent::StallSpillDue,
                slot = reserve_slot(send_tx) => LoopEvent::SendSlot(slot),
                () = self.ctx.buffer.notified() => LoopEvent::DrainBuffer,
                _ = drain_tick.tick() => LoopEvent::DrainBuffer,
                () = sleep_until_opt(reconnect_deadline) => LoopEvent::ReconnectDue,
                () = sleep_until_opt(hold_deadline) => LoopEvent::SendHoldExpired,
                () = sleep_until_opt(parked_deadline) => LoopEvent::ParkedChunkDue,
            };

            match event {
                LoopEvent::CloseDeadline => self.abort_and_spill(),
                LoopEvent::Response(Ok(Some(response))) => self.handle_response(response),
                LoopEvent::Response(Ok(None)) => self.handle_end_of_stream(),
                LoopEvent::Response(Err(status)) => self.handle_stream_error(*status),
                LoopEvent::Control(Some(StreamControl::Flush(ticket))) => self.handle_flush(ticket),
                LoopEvent::Control(Some(StreamControl::Shutdown)) => self.begin_shutdown(),
                LoopEvent::Control(None) => {
                    // Every handle is gone, so nobody can ask for a shutdown any more.
                    self.control_open = false;
                    self.begin_shutdown();
                }
                LoopEvent::LivenessExpired => self.handle_liveness_expired(),
                LoopEvent::SendSlot(Ok(permit)) => self.send_next(permit),
                LoopEvent::SendSlot(Err(_)) => self.handle_outbound_closed(),
                LoopEvent::DrainBuffer => self.maybe_drain_buffer(),
                // The next iteration checks stall spill, reconnects, or sends.
                LoopEvent::StallSpillDue
                | LoopEvent::ReconnectDue
                | LoopEvent::SendHoldExpired
                | LoopEvent::ParkedChunkDue => {}
            }
        }

        self.resolve_pending().await;
        self.finish().await;
    }

    fn is_finished(&self) -> bool {
        let nothing_unacked = match &self.active {
            Some(active) => active.unacked.is_empty(),
            None => true,
        };
        self.shutting_down
            && self.ctx.buffer.is_empty()
            && self.ready_chunks.is_empty()
            && self.parked_chunks.is_empty()
            && self.pending.is_empty()
            && nothing_unacked
    }

    fn can_send(&self) -> bool {
        let Some(active) = &self.active else {
            return false;
        };
        !self.ready_chunks.is_empty()
            && self.send_hold_until.is_none()
            && !active.pending_declaration
            && !active.outbound_closed
            && active.unacked.len() < self.ctx.opts.max_in_flight_per_stream
    }

    /// Opens a stream when there is work to send and any reconnect backoff has elapsed.
    fn maybe_connect(&mut self) {
        if self.active.is_some() || self.ready_chunks.is_empty() {
            return;
        }
        if let Some(reconnect_at) = self.reconnect_at {
            if reconnect_at > Instant::now() {
                return;
            }
        }

        let capacity = self.ctx.opts.max_in_flight_per_stream.max(2) + 2;
        let (outbound_tx, outbound_rx) = mpsc::channel(capacity);
        let call = self.ctx.client.open_stream(outbound_rx);

        if self.streams_opened > 0 {
            self.ctx.metrics.record_reconnect();
        }
        self.streams_opened += 1;
        self.reconnect_at = None;
        debug!(
            stream_index = self.ctx.stream_index,
            attempt = self.streams_opened,
            ready_chunks = self.ready_chunks.len(),
            budget_used_bytes = self.ctx.budget.used_bytes(),
            "opening v2 WriteStream"
        );
        self.active = Some(ActiveStream::new(outbound_tx, call));
    }

    /// Sends the next message with a reserved outbound slot: a schema declaration if the front
    /// chunk uses undeclared schemas, otherwise the front chunk itself.
    fn send_next(&mut self, permit: OwnedPermit<OutboundMessage>) {
        self.hand_over_moved_columns();
        let Some(active) = self.active.as_ref() else {
            return;
        };
        let Some((_, front)) = self.ready_chunks.front() else {
            return;
        };

        let undeclared: Vec<u32> = front
            .schema_ids
            .iter()
            .copied()
            .filter(|schema_id| !active.declared_schemas.contains(schema_id))
            .collect();

        if !undeclared.is_empty() {
            self.send_declaration(permit, &undeclared);
            return;
        }

        let Some(active) = self.active.as_mut() else {
            return;
        };
        let Some((chunk_id, chunk)) = self.ready_chunks.pop_front() else {
            return;
        };
        let seq = active.next_seq;
        active.next_seq += 1;
        // The chunk stays in the unacknowledged FIFO for replay; the request shares its bytes.
        permit.send(OutboundMessage {
            sequence_number: seq,
            body: OutboundBody::Chunk(chunk.encoded_chunk.clone()),
        });
        trace!(
            stream_index = self.ctx.stream_index,
            seq,
            chunk_id,
            points = chunk.point_count,
            bytes = chunk.encoded_bytes,
            retry = chunk.retry_count,
            "sent v2 chunk"
        );
        self.ctx
            .metrics
            .record_chunk_sent(chunk.point_count, chunk.encoded_bytes);
        self.ctx.metrics.inc_in_flight_chunks();
        let now = Instant::now();
        if active.unacked.is_empty() {
            active.last_progress_at = now;
        }
        active.unacked.push_back(InFlightEntry {
            seq,
            sent_at: now,
            kind: InFlightKind::Chunk { chunk_id, chunk },
        });
    }

    /// Declares the front chunk's undeclared schemas: isolated schemas one at a time, the rest in
    /// batches of up to [`MAX_SCHEMAS_PER_DECLARATION`].
    fn send_declaration(&mut self, permit: OwnedPermit<OutboundMessage>, undeclared: &[u32]) {
        if let Some(&refused) = undeclared
            .iter()
            .find(|id| self.refused_schemas.contains(id))
        {
            // Points buffered before the refusal; never declare the schema again.
            drop(permit);
            let reason = self
                .ctx
                .registry
                .is_refused(refused)
                .unwrap_or_else(|| "schema declaration refused".to_string());
            self.resolve_ready_chunks_requiring(
                &[refused],
                Outcome::new(
                    V2StreamErrorKind::DeclarationRejected,
                    PointLoss::ServerRejected,
                    format!("schema declaration refused: {reason}"),
                    None,
                ),
            );
            return;
        }

        let batch: Vec<u32> = if self.isolate_schemas.contains(&undeclared[0]) {
            vec![undeclared[0]]
        } else {
            undeclared
                .iter()
                .copied()
                .filter(|id| !self.isolate_schemas.contains(id))
                .take(MAX_SCHEMAS_PER_DECLARATION)
                .collect()
        };

        let mut schemas = Vec::with_capacity(batch.len());
        let mut missing = Vec::new();
        for &schema_id in &batch {
            match self.ctx.registry.get_proto(schema_id) {
                Some(schema) => schemas.push(schema),
                None => missing.push(schema_id),
            }
        }
        if !missing.is_empty() {
            // Every chunk's schemas are registered before it is buffered, so this is a bug;
            // resolve the affected chunks rather than retrying the declaration forever.
            error!(
                stream_index = self.ctx.stream_index,
                ?missing,
                "v2 schema ids missing from the registry; resolving chunks that use them"
            );
            drop(permit);
            self.resolve_ready_chunks_requiring(
                &missing,
                Outcome::new(
                    V2StreamErrorKind::ClientValidation,
                    PointLoss::ClientRejected,
                    "schema missing from the client schema registry",
                    None,
                ),
            );
            return;
        }

        let Some(active) = self.active.as_mut() else {
            return;
        };
        let seq = active.next_seq;
        active.next_seq += 1;
        permit.send(OutboundMessage {
            sequence_number: seq,
            body: OutboundBody::declare_schemas(schemas),
        });
        trace!(
            stream_index = self.ctx.stream_index,
            seq,
            schemas = batch.len(),
            "sent v2 schema declaration"
        );
        let now = Instant::now();
        if active.unacked.is_empty() {
            active.last_progress_at = now;
        }
        active.pending_declaration = true;
        active.unacked.push_back(InFlightEntry {
            seq,
            sent_at: now,
            kind: InFlightKind::DeclareSchemas { schema_ids: batch },
        });
    }

    fn handle_response(&mut self, response: WriteStreamResponse) {
        match response.response {
            Some(Response::Accepted(accepted)) => self.handle_accepted(accepted.sequence_numbers),
            Some(Response::Rejected(rejected)) => self.handle_rejected(rejected),
            None => warn!(
                stream_index = self.ctx.stream_index,
                "ignoring empty v2 WriteStream response"
            ),
        }
    }

    /// The server answered something other than the head of the FIFO: close the call and replay.
    fn handle_protocol_violation(&mut self, seq: u64, expected: Option<u64>, what: &str) {
        error!(
            stream_index = self.ctx.stream_index,
            seq,
            ?expected,
            "v2 WriteStream {what} an unexpected sequence number; reconnecting"
        );
        self.teardown(ReconnectPolicy::Backoff);
        self.complete_ready_flushes();
    }

    fn handle_accepted(&mut self, sequence_numbers: Vec<u64>) {
        for seq in sequence_numbers {
            let Some(active) = self.active.as_mut() else {
                return;
            };
            let head_seq = active.unacked.front().map(|entry| entry.seq);
            if head_seq != Some(seq) {
                self.handle_protocol_violation(seq, head_seq, "accepted");
                return;
            }
            let Some(entry) = active.unacked.pop_front() else {
                return;
            };
            active.last_progress_at = Instant::now();

            match entry.kind {
                InFlightKind::DeclareSchemas { schema_ids } => {
                    active.pending_declaration = false;
                    self.ctx.metrics.record_schemas_declared(schema_ids.len());
                    for schema_id in &schema_ids {
                        self.isolate_schemas.remove(schema_id);
                        self.declaration_retries.remove(schema_id);
                    }
                    active.declared_schemas.extend(schema_ids);
                }
                InFlightKind::Chunk { chunk, .. } => {
                    active.accepted_chunk = true;
                    // Only an accepted chunk proves the session healthy.
                    self.next_backoff = self.ctx.opts.initial_reconnect_backoff;
                    self.auth_failures = 0;
                    self.connect_failures = 0;
                    self.ctx.metrics.dec_in_flight_chunks();
                    self.ctx.metrics.record_chunk_acked(
                        chunk.point_count,
                        chunk.encoded_bytes,
                        entry.sent_at.elapsed(),
                    );
                    // Dropping the chunk releases its share of the byte budget.
                    drop(chunk);
                }
            }
        }
        self.complete_ready_flushes();
    }

    fn handle_rejected(&mut self, rejected: Rejected) {
        let seq = rejected.sequence_number;
        let details = rejected
            .status
            .as_ref()
            .map(ErrorDetails::from_rpc_status)
            .unwrap_or_default();
        let (status_code, message) = match rejected.status {
            Some(status) => (Some(status.code), status.message),
            None => (None, String::from("rejected without a status")),
        };
        let code = status_code.map(Code::from);

        let Some(active) = self.active.as_mut() else {
            return;
        };
        let head_seq = active.unacked.front().map(|entry| entry.seq);
        if head_seq != Some(seq) {
            self.handle_protocol_violation(seq, head_seq, "rejected");
            return;
        }
        active.last_progress_at = Instant::now();
        let head_is_chunk = matches!(
            active.unacked.front().map(|entry| &entry.kind),
            Some(InFlightKind::Chunk { .. })
        );

        if details.reason == Some(Reason::DatasetAccessDenied) {
            self.give_up_on_dataset_access(&message, status_code.unwrap_or_default());
            self.complete_ready_flushes();
            return;
        }

        // Auth rejections of a chunk are session failures, not data errors: leave the entry at
        // the head of `unacked` so the teardown replays it and every later chunk in order.
        if head_is_chunk && code.is_some_and(is_auth_code) {
            error!(
                stream_index = self.ctx.stream_index,
                seq,
                ?code,
                status_message = %message,
                "channel-writer rejected a v2 chunk with an auth error; reconnecting to replay"
            );
            self.handle_auth_failure(message, status_code);
            self.complete_ready_flushes();
            return;
        }

        let Some(entry) = active.unacked.pop_front() else {
            return;
        };
        match entry.kind {
            InFlightKind::DeclareSchemas { schema_ids } => {
                active.pending_declaration = false;
                if details.reason == Some(Reason::SchemaIdInUse) {
                    let in_use: Vec<u32> = details
                        .violations
                        .iter()
                        .filter_map(|target| match target {
                            ViolationTarget::DeclaredSchema(index) => schema_ids.get(*index),
                            ViolationTarget::ChunkChannel(_)
                            | ViolationTarget::ChunkPoint { .. } => None,
                        })
                        .copied()
                        .collect();
                    if !in_use.is_empty() {
                        // Ids are unique across the pool and only this call declares them, so
                        // an id in use was declared here before: declare only the others.
                        warn!(
                            stream_index = self.ctx.stream_index,
                            seq,
                            in_use = in_use.len(),
                            schemas = schema_ids.len(),
                            "channel-writer already holds some v2 schemas of a declaration; \
                             declaring the rest"
                        );
                        active.declared_schemas.extend(in_use);
                        self.complete_ready_flushes();
                        return;
                    }
                }
                if details.reason == Some(Reason::SchemaLimitExceeded) {
                    self.move_schemas_off_this_stream(&schema_ids, &details);
                    self.complete_ready_flushes();
                    return;
                }
                warn!(
                    stream_index = self.ctx.stream_index,
                    seq,
                    ?code,
                    status_message = %message,
                    schemas = schema_ids.len(),
                    "channel-writer rejected a v2 schema declaration"
                );
                self.handle_declaration_failure(
                    &schema_ids,
                    DeclarationFailure::of(code),
                    &message,
                    status_code,
                );
            }
            InFlightKind::Chunk {
                chunk_id,
                mut chunk,
            } => {
                self.ctx.metrics.dec_in_flight_chunks();
                let transient = code.is_some_and(is_transient_rejection);
                if transient && details.reason == Some(Reason::Throttled) {
                    let carve = Carve {
                        columns: details.chunk_channels(),
                        ..Carve::default()
                    };
                    match carve_chunk(chunk, &carve, &self.ctx.registry) {
                        Ok((sent, held)) => {
                            self.park_throttled_columns(
                                chunk_id,
                                sent,
                                held,
                                &details,
                                status_code,
                            );
                            self.complete_ready_flushes();
                            return;
                        }
                        Err(whole) => chunk = whole,
                    }
                }
                if code == Some(Code::InvalidArgument) && !details.violations.is_empty() {
                    match self.salvage_invalid_chunk(
                        chunk_id,
                        chunk,
                        &details,
                        &message,
                        status_code,
                    ) {
                        Some(unsalvaged) => chunk = unsalvaged,
                        None => {
                            self.complete_ready_flushes();
                            return;
                        }
                    }
                }
                if transient && chunk.retry_count < self.ctx.opts.max_chunk_retries {
                    chunk.retry_count += 1;
                    let delay = match details.retry_delay {
                        Some(server_delay) => self.after_server_delay(server_delay),
                        None => self.rng.jitter(exponential_delay(
                            self.ctx.opts.initial_reconnect_backoff,
                            self.ctx.opts.max_reconnect_backoff,
                            chunk.retry_count,
                        )),
                    };
                    warn!(
                        stream_index = self.ctx.stream_index,
                        seq,
                        chunk_id,
                        retry = chunk.retry_count,
                        ?code,
                        limit = details.limit(),
                        status_message = %message,
                        ?delay,
                        "channel-writer rejected a v2 chunk with a transient status; retrying"
                    );
                    self.ready_chunks.push_front((chunk_id, chunk));
                    self.send_hold_until = Some(Instant::now() + delay);
                } else {
                    let message = if transient {
                        format!(
                            "chunk rejected after {} retries: {message}",
                            chunk.retry_count
                        )
                    } else {
                        format!("chunk rejected: {message}")
                    };
                    error!(
                        stream_index = self.ctx.stream_index,
                        seq,
                        chunk_id,
                        points = chunk.point_count,
                        ?code,
                        status_message = %message,
                        "channel-writer rejected a v2 chunk; giving up on it"
                    );
                    self.queue_resolution(
                        chunk_id,
                        chunk,
                        Outcome::new(
                            V2StreamErrorKind::ServerRejected,
                            PointLoss::ServerRejected,
                            message,
                            status_code,
                        ),
                    );
                }
            }
        }
        self.complete_ready_flushes();
    }

    /// Handles a failed `DeclareSchemas` that is no longer in the FIFO.
    ///
    /// A failed batch only isolates its schemas, so the next attempts declare them one at a time
    /// and find the culprit without losing anything. A single schema is retried with backoff for
    /// transient and auth failures (never refused), and refused for good otherwise.
    fn handle_declaration_failure(
        &mut self,
        schema_ids: &[u32],
        failure: DeclarationFailure,
        message: &str,
        status_code: Option<i32>,
    ) {
        if schema_ids.len() > 1 {
            info!(
                stream_index = self.ctx.stream_index,
                schemas = schema_ids.len(),
                ?failure,
                "isolating v2 schemas of a failed declaration to declare them one at a time"
            );
            self.isolate_schemas.extend(schema_ids.iter().copied());
            return;
        }
        let Some(&schema_id) = schema_ids.first() else {
            return;
        };

        if failure != DeclarationFailure::Permanent {
            if failure == DeclarationFailure::Auth {
                self.report(
                    V2StreamErrorKind::Auth,
                    format!("schema declaration failed: {message}"),
                    status_code,
                    Vec::new(),
                    false,
                );
            }
            let attempts = self.declaration_retries.entry(schema_id).or_insert(0);
            *attempts += 1;
            let attempts = *attempts;
            if attempts <= self.ctx.opts.max_chunk_retries {
                let delay = self.rng.jitter(exponential_delay(
                    self.ctx.opts.initial_reconnect_backoff,
                    self.ctx.opts.max_reconnect_backoff,
                    attempts,
                ));
                self.send_hold_until = Some(Instant::now() + delay);
                return;
            }
            // Retries exhausted: give up on the chunks waiting for it, but do not refuse the
            // schema, so later points try again.
            self.declaration_retries.remove(&schema_id);
            let kind = if failure == DeclarationFailure::Auth {
                V2StreamErrorKind::Auth
            } else {
                V2StreamErrorKind::DeclarationRejected
            };
            self.resolve_ready_chunks_requiring(
                &[schema_id],
                Outcome::new(
                    kind,
                    PointLoss::ServerRejected,
                    format!("schema declaration failed after {attempts} attempts: {message}"),
                    status_code,
                ),
            );
            return;
        }

        self.refuse_schema_for_good(
            schema_id,
            message,
            format!("schema declaration refused: {message}"),
            status_code,
        );
    }

    /// Stops sending `schema_id` for good and resolves the queued chunks that use it.
    fn refuse_schema_for_good(
        &mut self,
        schema_id: u32,
        message: &str,
        outcome_message: String,
        status_code: Option<i32>,
    ) {
        error!(
            stream_index = self.ctx.stream_index,
            schema_id,
            status_message = %message,
            "channel-writer refused a v2 schema; it will not be declared again"
        );
        // Never re-declare a refused schema: that would loop forever (RFC §6.4 case 5).
        self.ctx.registry.refuse_schema(schema_id, message);
        self.refused_schemas.insert(schema_id);
        self.isolate_schemas.remove(&schema_id);
        self.declaration_retries.remove(&schema_id);
        self.resolve_ready_chunks_requiring(
            &[schema_id],
            Outcome::new(
                V2StreamErrorKind::DeclarationRejected,
                PointLoss::ServerRejected,
                outcome_message,
                status_code,
            ),
        );
    }

    /// Takes the columns and points channel-writer named out of an invalid chunk and resends
    /// the rest. Columns it rejected for an undeclared schema stay in the chunk and are declared
    /// again; any other named column refuses its schema for good, since its later points would
    /// fail the same way. Gives the chunk back when there is nothing to salvage.
    fn salvage_invalid_chunk(
        &mut self,
        chunk_id: u64,
        mut chunk: PreparedChunk,
        details: &ErrorDetails,
        message: &str,
        status_code: Option<i32>,
    ) -> Option<PreparedChunk> {
        let undeclared: Vec<u32> = details
            .undeclared_channels
            .iter()
            .filter_map(|index| chunk.schema_ids.get(*index).copied())
            .collect();
        if !undeclared.is_empty() {
            if chunk.retry_count >= self.ctx.opts.max_chunk_retries {
                return Some(chunk);
            }
            chunk.retry_count += 1;
            if let Some(active) = self.active.as_mut() {
                for schema_id in &undeclared {
                    active.declared_schemas.remove(schema_id);
                }
            }
        }
        let carve = Carve {
            columns: &details.chunk_channels() - &details.undeclared_channels,
            points: details.chunk_points(),
        };
        let refused: Vec<u32> = carve
            .columns
            .iter()
            .filter_map(|index| chunk.schema_ids.get(*index).copied())
            .collect();
        let (kept, taken) = match carve_chunk(chunk, &carve, &self.ctx.registry) {
            Ok((kept, taken)) => (kept, Some(taken)),
            Err(whole) if undeclared.is_empty() => return Some(whole),
            Err(whole) => (Some(whole), None),
        };
        warn!(
            stream_index = self.ctx.stream_index,
            chunk_id,
            refused_columns = refused.len(),
            invalid_points = carve.points.values().map(BTreeSet::len).sum::<usize>(),
            redeclared_columns = undeclared.len(),
            status_message = %message,
            "channel-writer rejected parts of a v2 chunk; resending the rest"
        );
        if let Some(taken) = taken {
            self.queue_resolution(
                chunk_id,
                taken,
                Outcome::new(
                    V2StreamErrorKind::ServerRejected,
                    PointLoss::ServerRejected,
                    format!("chunk columns or points rejected: {message}"),
                    status_code,
                ),
            );
        }
        for schema_id in refused {
            self.refuse_schema_for_good(
                schema_id,
                message,
                format!("channel refused: {message}"),
                status_code,
            );
        }
        if let Some(kept) = kept {
            self.ready_chunks.push_front((chunk_id, kept));
        }
        None
    }

    /// Counts an auth failure (class 2), replaying while retries remain and resolving every
    /// outstanding chunk once they are exhausted.
    fn handle_auth_failure(&mut self, message: String, status_code: Option<i32>) {
        self.auth_failures += 1;
        self.report(
            V2StreamErrorKind::Auth,
            message.clone(),
            status_code,
            Vec::new(),
            false,
        );
        if self.auth_failures > self.ctx.opts.max_chunk_retries {
            error!(
                stream_index = self.ctx.stream_index,
                failures = self.auth_failures,
                "v2 auth failures exhausted max_chunk_retries; giving up on outstanding chunks"
            );
            self.auth_failures = 0;
            let outcome = Outcome::new(
                V2StreamErrorKind::Auth,
                PointLoss::ServerRejected,
                format!("authentication kept failing: {message}"),
                status_code,
            );
            for (chunk_id, chunk) in self.take_all_outstanding() {
                self.queue_resolution(chunk_id, chunk, outcome.clone());
            }
        }
        self.teardown(ReconnectPolicy::Backoff);
    }

    /// Resolves every unacknowledged and ready chunk with `outcome`.
    fn give_up_on_outstanding(&mut self, outcome: Outcome) {
        for (chunk_id, chunk) in self.take_all_outstanding() {
            self.queue_resolution(chunk_id, chunk, outcome.clone());
        }
    }

    /// The server says this token cannot write to the dataset, or the dataset does not exist.
    /// Retrying cannot succeed, so every outstanding chunk is resolved at once.
    fn give_up_on_dataset_access(&mut self, message: &str, status_code: i32) {
        error!(
            stream_index = self.ctx.stream_index,
            status_message = message,
            "channel-writer denied access to the dataset; giving up on outstanding chunks"
        );
        self.give_up_on_outstanding(Outcome::new(
            V2StreamErrorKind::Auth,
            PointLoss::ServerRejected,
            format!("no write access to the dataset: {message}"),
            Some(status_code),
        ));
        self.teardown(ReconnectPolicy::Backoff);
    }

    /// A server-requested delay plus up to a quarter more, so streams told to wait the same time
    /// do not all come back at once.
    fn after_server_delay(&mut self, delay: Duration) -> Duration {
        delay + self.rng.jitter(delay / 4)
    }

    fn handle_end_of_stream(&mut self) {
        let unacked = self.active.as_ref().map_or(0, |a| a.unacked.len());
        info!(
            stream_index = self.ctx.stream_index,
            unacked, "channel-writer ended the v2 WriteStream; reconnecting"
        );
        self.teardown_with_class1_failure(
            ReconnectPolicy::ImmediateIfAccepted,
            Some(Outcome::new(
                V2StreamErrorKind::StreamEnded,
                PointLoss::ServerRejected,
                "v2 WriteStream closed without accepting chunks after exhausting retries",
                None,
            )),
        );
        self.complete_ready_flushes();
    }

    /// Applies RFC §6.4 Client Rule 2 and the retry classes to a terminal call status.
    fn handle_stream_error(&mut self, status: Status) {
        let code = status.code();
        let details = ErrorDetails::from_grpc_status(&status);
        let too_large = says_message_too_large(&status);
        if code == Code::InvalidArgument {
            self.drop_invalid_parts_of_head(&status, &details);
        } else if too_large {
            self.split_oversized_head(&status);
        } else if details.reason == Some(Reason::DatasetAccessDenied) {
            self.give_up_on_dataset_access(status.message(), code as i32);
        } else if is_auth_code(code) {
            error!(
                stream_index = self.ctx.stream_index,
                ?code,
                reason = ?details.reason,
                status_message = status.message(),
                "v2 WriteStream auth failure; reconnecting with backoff"
            );
            self.handle_auth_failure(status.message().to_string(), Some(code as i32));
        } else if matches!(code, Code::Unimplemented | Code::NotFound) {
            error!(
                stream_index = self.ctx.stream_index,
                ?code,
                status_message = status.message(),
                "channel-writer cannot serve v2 WriteStream; giving up on outstanding chunks"
            );
            self.give_up_on_outstanding(Outcome::new(
                V2StreamErrorKind::StreamEnded,
                PointLoss::ServerRejected,
                format!(
                    "v2 WriteStream unavailable ({code:?}): {}",
                    status.message()
                ),
                Some(code as i32),
            ));
            self.teardown(ReconnectPolicy::Backoff);
        } else if details.reason == Some(Reason::StreamLifetimeExpired) {
            info!(
                stream_index = self.ctx.stream_index,
                "v2 WriteStream reached its maximum lifetime; reconnecting now"
            );
            self.teardown(ReconnectPolicy::ImmediateIfAccepted);
            self.reconnect_at = None;
        } else if details.reason == Some(Reason::Throttled) {
            warn!(
                stream_index = self.ctx.stream_index,
                limit = details.limit(),
                retry_delay = ?details.retry_delay,
                status_message = status.message(),
                "channel-writer throttled the v2 WriteStream; reconnecting after the retry delay"
            );
            self.teardown_with_class1_failure(
                ReconnectPolicy::Backoff,
                Some(Outcome::new(
                    V2StreamErrorKind::StreamEnded,
                    PointLoss::ServerRejected,
                    format!(
                        "v2 WriteStream throttled after exhausting retries: {}",
                        status.message()
                    ),
                    Some(code as i32),
                )),
            );
            if let Some(delay) = details.retry_delay {
                self.reconnect_at = Some(Instant::now() + self.after_server_delay(delay));
            }
        } else if matches!(code, Code::ResourceExhausted | Code::Unavailable) {
            // Lifetime expiry or server drain (or outage if no chunk was accepted).
            info!(
                stream_index = self.ctx.stream_index,
                ?code,
                status_message = status.message(),
                "v2 WriteStream closed by channel-writer; reconnecting"
            );
            self.teardown_with_class1_failure(
                ReconnectPolicy::ImmediateIfAccepted,
                Some(Outcome::new(
                    V2StreamErrorKind::StreamEnded,
                    PointLoss::ServerRejected,
                    format!(
                        "v2 WriteStream failed ({code:?}) after exhausting retries: {}",
                        status.message()
                    ),
                    Some(code as i32),
                )),
            );
        } else {
            warn!(
                stream_index = self.ctx.stream_index,
                ?code,
                status_message = status.message(),
                "v2 WriteStream failed; reconnecting with backoff"
            );
            self.teardown_with_class1_failure(
                ReconnectPolicy::Backoff,
                Some(Outcome::new(
                    V2StreamErrorKind::StreamEnded,
                    PointLoss::ServerRejected,
                    format!(
                        "v2 WriteStream transport failed ({code:?}) after exhausting retries: {}",
                        status.message()
                    ),
                    Some(code as i32),
                )),
            );
        }
        self.complete_ready_flushes();
    }

    /// Takes the head unacknowledged message, which the server blamed for ending the stream. A
    /// chunk is never replayed; a declaration is isolated or refused. The rest of the FIFO is
    /// replayed by the following teardown.
    fn drop_unacked_head(&mut self, status: &Status, kind: V2StreamErrorKind) {
        let Some(active) = self.active.as_mut() else {
            return;
        };
        let Some(entry) = active.unacked.pop_front() else {
            warn!(
                stream_index = self.ctx.stream_index,
                code = ?status.code(),
                status_message = status.message(),
                "v2 WriteStream terminated with no unacknowledged message to drop"
            );
            return;
        };
        let status_code = Some(status.code() as i32);
        let message = format!(
            "stream terminated with {:?}: {}",
            status.code(),
            status.message()
        );

        match entry.kind {
            InFlightKind::Chunk { chunk_id, chunk } => {
                self.ctx.metrics.dec_in_flight_chunks();
                error!(
                    stream_index = self.ctx.stream_index,
                    seq = entry.seq,
                    chunk_id,
                    points = chunk.point_count,
                    ?kind,
                    code = ?status.code(),
                    status_message = status.message(),
                    metadata = ?status.metadata(),
                    "giving up on the head v2 chunk and replaying the rest"
                );
                self.queue_resolution(
                    chunk_id,
                    chunk,
                    Outcome::new(kind, PointLoss::HeadDropped, message, status_code),
                );
            }
            InFlightKind::DeclareSchemas { schema_ids } => {
                active.pending_declaration = false;
                error!(
                    stream_index = self.ctx.stream_index,
                    seq = entry.seq,
                    schemas = schema_ids.len(),
                    ?kind,
                    code = ?status.code(),
                    status_message = status.message(),
                    metadata = ?status.metadata(),
                    "v2 schema declaration ended the stream"
                );
                self.handle_declaration_failure(
                    &schema_ids,
                    DeclarationFailure::Permanent,
                    &message,
                    status_code,
                );
            }
        }
    }

    fn handle_liveness_expired(&mut self) {
        let head = self
            .active
            .as_ref()
            .and_then(|a| a.unacked.front())
            .map(|head| (head.seq, head.sent_at.elapsed()));
        warn!(
            stream_index = self.ctx.stream_index,
            ?head,
            timeout = ?self.ctx.opts.liveness_timeout,
            "no v2 acknowledgment within the liveness timeout; cancelling the stream"
        );
        self.teardown_with_class1_failure(
            ReconnectPolicy::Backoff,
            Some(Outcome::new(
                V2StreamErrorKind::StreamEnded,
                PointLoss::ServerRejected,
                format!(
                    "no v2 acknowledgment within liveness timeout ({:?}) after exhausting retries",
                    self.ctx.opts.liveness_timeout
                ),
                None,
            )),
        );
        self.complete_ready_flushes();
    }

    /// How long an active stream with unacknowledged messages may go without progress while a
    /// producer is blocked on this stream's byte budget before spilling the oldest queued chunk to
    /// the file fallback.
    fn stall_spill_threshold(&self) -> Duration {
        (self.ctx.opts.liveness_timeout / 4)
            .min(Duration::from_secs(2))
            .max(Duration::from_millis(50))
    }

    fn is_stalled_for_spill(&self) -> bool {
        if self.reconnect_at.is_some() || self.send_hold_until.is_some() {
            return true;
        }
        if let Some(active) = &self.active {
            if !active.unacked.is_empty()
                && active.last_progress_at.elapsed() >= self.stall_spill_threshold()
            {
                return true;
            }
        }
        false
    }

    fn stall_spill_deadline(&self) -> Option<Instant> {
        if self.ctx.fallback.is_none()
            || self.shutting_down
            || !self.ctx.budget.has_pressure()
            || self.reconnect_at.is_some()
            || self.send_hold_until.is_some()
        {
            return None;
        }
        if self.ready_chunks.is_empty() && self.ctx.buffer.is_empty() {
            return None;
        }
        let active = self.active.as_ref()?;
        if active.unacked.is_empty() {
            return None;
        }
        Some(active.last_progress_at + self.stall_spill_threshold())
    }

    /// When a file fallback is configured and a producer is blocked waiting for (or was turned
    /// away by a non-blocking enqueue from) this stream's byte budget while the stream is stalled
    /// (backing off, throttled, or silent past the stall threshold), spills the oldest queued
    /// chunk to disk so upstream producers keep moving.
    fn spill_pressure_if_stalled(&mut self) {
        if self.ctx.fallback.is_none()
            || self.shutting_down
            || !self.ctx.budget.has_pressure()
            || !self.is_stalled_for_spill()
        {
            return;
        }
        if self.ready_chunks.is_empty() && !self.ctx.buffer.is_empty() {
            self.drain_buffer();
        }
        let Some((chunk_id, chunk)) = self.ready_chunks.pop_front() else {
            return;
        };
        warn!(
            stream_index = self.ctx.stream_index,
            chunk_id,
            points = chunk.point_count,
            bytes = chunk.encoded_bytes,
            "v2 stream stalled while per-stream byte budget was full; spilling oldest queued chunk to file fallback"
        );
        self.queue_resolution(
            chunk_id,
            chunk,
            Outcome::new(
                V2StreamErrorKind::BackpressureSpill,
                PointLoss::ServerRejected,
                "v2 stream stalled while per-stream byte budget was full; spilled oldest queued chunk to file fallback",
                None,
            ),
        );
        self.complete_ready_flushes();
    }

    fn handle_outbound_closed(&mut self) {
        if let Some(active) = self.active.as_mut() {
            debug!(
                stream_index = self.ctx.stream_index,
                "v2 WriteStream request stream closed; waiting for the final status"
            );
            active.outbound_closed = true;
        }
    }

    /// The next reconnect delay: the capped exponential backoff with `[0.5x, 1.0x]` jitter.
    fn next_reconnect_delay(&mut self) -> Duration {
        let base = self.next_backoff;
        self.next_backoff = base
            .saturating_mul(2)
            .min(self.ctx.opts.max_reconnect_backoff);
        self.rng.jitter(base)
    }

    /// Closes the active stream, returns every unacknowledged chunk to the front of
    /// `ready_chunks` in its original order, and schedules the reconnect.
    fn teardown(&mut self, policy: ReconnectPolicy) {
        self.teardown_with_class1_failure(policy, None);
    }

    /// Like [`Self::teardown`], additionally bounding Class-1 (transport/liveness/outage) retries
    /// by `max_chunk_retries` when a file fallback is configured so chunks spill to disk instead
    /// of stalling producers indefinitely during an outage. Clean rotations (`ImmediateIfAccepted`
    /// after accepting a chunk) are never counted as failures.
    fn teardown_with_class1_failure(
        &mut self,
        policy: ReconnectPolicy,
        class1_failure: Option<Outcome>,
    ) {
        let Some(active) = self.active.take() else {
            return;
        };
        let accepted_chunk = active.accepted_chunk;
        let is_clean_rotation =
            matches!(policy, ReconnectPolicy::ImmediateIfAccepted) && accepted_chunk;
        let bound_retries =
            self.ctx.fallback.is_some() && !is_clean_rotation && class1_failure.is_some();

        let mut replayed = 0_usize;
        let mut spilled = 0_usize;
        let mut unacked_chunks = 0_usize;
        let mut replay_queue: Vec<(u64, PreparedChunk)> = Vec::new();
        // Unacknowledged declarations are dropped: the next stream declares schemas again.
        for entry in active.unacked {
            if let InFlightKind::Chunk {
                chunk_id,
                mut chunk,
            } = entry.kind
            {
                unacked_chunks += 1;
                self.ctx.metrics.dec_in_flight_chunks();
                if bound_retries {
                    chunk.retry_count += 1;
                    if chunk.retry_count > self.ctx.opts.max_chunk_retries {
                        if let Some(outcome) = class1_failure.as_ref() {
                            self.queue_resolution(chunk_id, chunk, outcome.clone());
                            spilled += 1;
                            continue;
                        }
                    }
                }
                self.ctx.metrics.record_replayed_chunk();
                replay_queue.push((chunk_id, chunk));
                replayed += 1;
            }
        }
        for (chunk_id, chunk) in replay_queue.into_iter().rev() {
            self.ready_chunks.push_front((chunk_id, chunk));
        }

        // If the call failed before any chunk could be sent (e.g., server unreachable or
        // declaration never answered), bound consecutive connect failures when a fallback exists.
        if bound_retries && unacked_chunks == 0 && !self.ready_chunks.is_empty() {
            self.connect_failures += 1;
            if self.connect_failures > self.ctx.opts.max_chunk_retries {
                self.connect_failures = self.ctx.opts.max_chunk_retries;
                if let Some(outcome) = class1_failure.as_ref() {
                    let ready = std::mem::take(&mut self.ready_chunks);
                    for (chunk_id, chunk) in ready {
                        self.queue_resolution(chunk_id, chunk, outcome.clone());
                        spilled += 1;
                    }
                }
            }
        }

        // The outbound sender and the call were moved out of `active` above or are dropped here,
        // which aborts the RPC.

        let delay = if is_clean_rotation {
            None
        } else {
            Some(self.next_reconnect_delay())
        };
        self.reconnect_at = delay.map(|delay| Instant::now() + delay);
        debug!(
            stream_index = self.ctx.stream_index,
            ?policy,
            accepted_chunk,
            replayed,
            spilled,
            reconnect_delay = ?delay,
            budget_used_bytes = self.ctx.budget.used_bytes(),
            "closed v2 WriteStream"
        );
    }

    /// Removes every unacknowledged and ready chunk, oldest first.
    fn take_all_outstanding(&mut self) -> Vec<(u64, PreparedChunk)> {
        let mut outstanding = Vec::new();
        if let Some(active) = self.active.as_mut() {
            active.pending_declaration = false;
            for entry in active.unacked.drain(..) {
                if let InFlightKind::Chunk { chunk_id, chunk } = entry.kind {
                    self.ctx.metrics.dec_in_flight_chunks();
                    outstanding.push((chunk_id, chunk));
                }
            }
        }
        outstanding.extend(self.ready_chunks.drain(..));
        let mut parked = std::mem::take(&mut self.parked_chunks);
        parked.sort_by_key(|(_, chunk_id, _)| *chunk_id);
        outstanding.extend(
            parked
                .into_iter()
                .map(|(_, chunk_id, chunk)| (chunk_id, chunk)),
        );
        outstanding
    }

    /// Takes the columns of `schema_ids` out of every queued chunk and resolves them; the rest
    /// of each chunk stays queued.
    fn resolve_ready_chunks_requiring(&mut self, schema_ids: &[u32], outcome: Outcome) {
        let ready = std::mem::take(&mut self.ready_chunks);
        for (chunk_id, chunk) in ready {
            if let Some(kept) = self.take_columns_of(chunk_id, chunk, schema_ids, &outcome) {
                self.ready_chunks.push_back((chunk_id, kept));
            }
        }
        let parked = std::mem::take(&mut self.parked_chunks);
        for (until, chunk_id, chunk) in parked {
            if let Some(kept) = self.take_columns_of(chunk_id, chunk, schema_ids, &outcome) {
                self.parked_chunks.push((until, chunk_id, kept));
            }
        }
    }

    /// Resolves the columns of `schema_ids` in `chunk` and returns what is left of it.
    fn take_columns_of(
        &mut self,
        chunk_id: u64,
        chunk: PreparedChunk,
        schema_ids: &[u32],
        outcome: &Outcome,
    ) -> Option<PreparedChunk> {
        let columns: BTreeSet<usize> = chunk
            .schema_ids
            .iter()
            .enumerate()
            .filter(|(_, id)| schema_ids.contains(id))
            .map(|(index, _)| index)
            .collect();
        if columns.is_empty() {
            return Some(chunk);
        }
        let carve = Carve {
            columns,
            ..Carve::default()
        };
        match carve_chunk(chunk, &carve, &self.ctx.registry) {
            Ok((kept, taken)) => {
                self.queue_resolution(chunk_id, taken, outcome.clone());
                kept
            }
            Err(whole) => {
                self.queue_resolution(chunk_id, whole, outcome.clone());
                None
            }
        }
    }

    /// Answers `SCHEMA_LIMIT_EXCEEDED`: lowers the schema budget to the server's and moves the
    /// schemas that do not fit to other streams. The declaration is then sent again without them.
    fn move_schemas_off_this_stream(&mut self, rejected: &[u32], details: &ErrorDetails) {
        let metadata_bytes = |key: &str| {
            details
                .metadata
                .get(key)
                .and_then(|value| value.parse::<usize>().ok())
        };
        let max_schema_bytes = metadata_bytes(MAX_SCHEMA_BYTES_METADATA_KEY);
        let server_schema_bytes = metadata_bytes(SCHEMA_BYTES_METADATA_KEY).unwrap_or(0);
        if let Some(max_schema_bytes) = max_schema_bytes {
            self.ctx.registry.lower_schema_byte_budget(max_schema_bytes);
        }
        let room = max_schema_bytes.map_or(0, |max| max.saturating_sub(server_schema_bytes));
        let declared = self
            .active
            .as_ref()
            .map(|active| active.declared_schemas.clone())
            .unwrap_or_default();
        let moved = self.ctx.registry.move_schemas_off_full_stream(
            self.ctx.stream_index,
            room,
            &declared,
            rejected,
        );
        warn!(
            stream_index = self.ctx.stream_index,
            ?max_schema_bytes,
            server_schema_bytes,
            moved = moved.len(),
            "channel-writer's schema byte budget for this v2 stream is full; moving schemas to \
             other streams"
        );
        self.after_schemas_moved(moved);
    }

    /// Stops declaring `moved` here. Moved schemas that found no stream are refused; the others'
    /// queued points go to their new stream as the chunks holding them reach the front.
    fn after_schemas_moved(&mut self, moved: Vec<u32>) {
        for schema_id in moved {
            self.isolate_schemas.remove(&schema_id);
            self.declaration_retries.remove(&schema_id);
            if let Some(reason) = self.ctx.registry.is_refused(schema_id) {
                self.refused_schemas.insert(schema_id);
                self.resolve_ready_chunks_requiring(
                    &[schema_id],
                    Outcome::new(
                        V2StreamErrorKind::SchemaBudgetExceeded,
                        PointLoss::ClientRejected,
                        reason,
                        None,
                    ),
                );
            }
        }
    }

    /// Moves the columns of the front chunk whose schema is now pinned to another stream into
    /// that stream's buffer.
    fn hand_over_moved_columns(&mut self) {
        let Some((_, front)) = self.ready_chunks.front() else {
            return;
        };
        let moved: BTreeSet<usize> = front
            .schema_ids
            .iter()
            .enumerate()
            .filter(|(_, id)| {
                self.ctx
                    .registry
                    .stream_of(**id)
                    .is_some_and(|stream| stream != self.ctx.stream_index)
            })
            .map(|(index, _)| index)
            .collect();
        if moved.is_empty() {
            return;
        }
        let Some((chunk_id, chunk)) = self.ready_chunks.pop_front() else {
            return;
        };
        let carve = Carve {
            columns: moved,
            ..Carve::default()
        };
        let (kept, taken) = match carve_chunk(chunk, &carve, &self.ctx.registry) {
            Ok(parts) => parts,
            Err(whole) => {
                self.ready_chunks.push_front((chunk_id, whole));
                return;
            }
        };
        if let Some(kept) = kept {
            self.ready_chunks.push_front((chunk_id, kept));
        }

        let retry_count = taken.retry_count;
        let columns = WriteChunk::decode(taken.encoded_chunk.as_ref())
            .map(|chunk| chunk.channels)
            .unwrap_or_default();
        let mut stranded = Vec::new();
        let mut handed_over = 0_usize;
        for column in columns {
            let schema_id = column.schema_id;
            let target = self.ctx.registry.stream_of(schema_id);
            let Some(peer) = target.and_then(|stream| self.ctx.peers.get(stream)) else {
                stranded.push(column);
                continue;
            };
            let bytes = column.encoded_len();
            match column_to_points(column.clone()) {
                Ok(points) => {
                    let Some(mut permit) = peer.budget.try_acquire(0) else {
                        stranded.push(column);
                        continue;
                    };
                    permit.adjust(bytes);
                    peer.buffer
                        .push(schema_id, points, permit, usize::MAX, self.max_chunk_bytes);
                    peer.buffer.wake();
                    handed_over += 1;
                }
                Err(_) => stranded.push(column),
            }
        }
        debug!(
            stream_index = self.ctx.stream_index,
            chunk_id,
            handed_over,
            stranded = stranded.len(),
            "handed v2 columns to the stream their schema moved to"
        );
        if !stranded.is_empty() {
            let stranded =
                chunk_of_columns(stranded, taken.permit, retry_count, &self.ctx.registry);
            self.queue_resolution(
                chunk_id,
                stranded,
                Outcome::new(
                    V2StreamErrorKind::SchemaBudgetExceeded,
                    PointLoss::ServerRejected,
                    "could not move points to the stream their schema moved to",
                    None,
                ),
            );
        }
        self.complete_ready_flushes();
    }

    /// Answers a message too large for the server: splits the head chunk in two and resends both
    /// halves, and sends smaller chunks from now on. A single point too large is dropped.
    /// Answers a request that failed validation and ended the stream. When every violation
    /// names a column or point of the head chunk, only those are dropped and the rest of the
    /// chunk is replayed first; otherwise the whole head message is dropped.
    fn drop_invalid_parts_of_head(&mut self, status: &Status, details: &ErrorDetails) {
        let names_only_chunk_parts = details.unattributed_violations == 0
            && !details.violations.is_empty()
            && details
                .violations
                .iter()
                .all(|target| !matches!(target, ViolationTarget::DeclaredSchema(_)));
        let head = self.active.as_mut().and_then(|active| {
            match active.unacked.front().map(|entry| &entry.kind) {
                Some(InFlightKind::Chunk { .. }) if names_only_chunk_parts => {
                    active.unacked.pop_front()
                }
                _ => None,
            }
        });
        let Some(InFlightEntry {
            kind: InFlightKind::Chunk { chunk_id, chunk },
            seq,
            sent_at,
        }) = head
        else {
            self.drop_unacked_head(status, V2StreamErrorKind::StreamValidationHeadDropped);
            self.teardown(ReconnectPolicy::ImmediateIfAccepted);
            return;
        };
        let carve = Carve {
            columns: details.chunk_channels(),
            points: details.chunk_points(),
        };
        match carve_chunk(chunk, &carve, &self.ctx.registry) {
            Ok((kept, invalid)) => {
                self.ctx.metrics.dec_in_flight_chunks();
                warn!(
                    stream_index = self.ctx.stream_index,
                    seq,
                    chunk_id,
                    invalid_columns = carve.columns.len(),
                    invalid_points = carve.points.values().map(BTreeSet::len).sum::<usize>(),
                    status_message = status.message(),
                    "a v2 chunk failed validation; dropping the invalid parts and replaying the rest"
                );
                self.queue_resolution(
                    chunk_id,
                    invalid,
                    Outcome::new(
                        V2StreamErrorKind::StreamValidationHeadDropped,
                        PointLoss::HeadDropped,
                        format!(
                            "chunk columns or points failed validation: {}",
                            status.message()
                        ),
                        Some(status.code() as i32),
                    ),
                );
                self.teardown(ReconnectPolicy::ImmediateIfAccepted);
                if let Some(kept) = kept {
                    self.ready_chunks.push_front((chunk_id, kept));
                }
            }
            Err(whole) => {
                if let Some(active) = self.active.as_mut() {
                    active.unacked.push_front(InFlightEntry {
                        kind: InFlightKind::Chunk {
                            chunk_id,
                            chunk: whole,
                        },
                        seq,
                        sent_at,
                    });
                }
                self.drop_unacked_head(status, V2StreamErrorKind::StreamValidationHeadDropped);
                self.teardown(ReconnectPolicy::ImmediateIfAccepted);
            }
        }
    }

    fn split_oversized_head(&mut self, status: &Status) {
        let head = self.active.as_mut().and_then(|active| {
            match active.unacked.front().map(|entry| &entry.kind) {
                Some(InFlightKind::Chunk { .. }) => active.unacked.pop_front(),
                _ => None,
            }
        });
        let Some(InFlightEntry {
            kind: InFlightKind::Chunk { chunk_id, chunk },
            seq,
            sent_at,
        }) = head
        else {
            self.drop_unacked_head(status, V2StreamErrorKind::OversizedMessageHeadDropped);
            self.teardown(ReconnectPolicy::ImmediateIfAccepted);
            return;
        };
        let oversized_bytes = chunk.encoded_bytes;
        match halve_chunk(chunk, &self.ctx.registry) {
            Ok((first, second)) => {
                self.ctx.metrics.dec_in_flight_chunks();
                self.max_chunk_bytes = self.max_chunk_bytes.min((oversized_bytes / 2).max(1));
                warn!(
                    stream_index = self.ctx.stream_index,
                    seq,
                    chunk_id,
                    oversized_bytes,
                    max_chunk_bytes = self.max_chunk_bytes,
                    status_message = status.message(),
                    "channel-writer refused a v2 chunk as too large; resending it in two halves"
                );
                self.teardown(ReconnectPolicy::ImmediateIfAccepted);
                self.ready_chunks.push_front((chunk_id, second));
                self.ready_chunks.push_front((chunk_id, first));
            }
            Err(single_point) => {
                if let Some(active) = self.active.as_mut() {
                    active.unacked.push_front(InFlightEntry {
                        kind: InFlightKind::Chunk {
                            chunk_id,
                            chunk: single_point,
                        },
                        seq,
                        sent_at,
                    });
                }
                self.drop_unacked_head(status, V2StreamErrorKind::OversizedMessageHeadDropped);
                self.teardown(ReconnectPolicy::ImmediateIfAccepted);
            }
        }
    }

    /// Sends the columns the server did not throttle at once and holds the throttled ones for
    /// the server's delay, or gives up on them once they ran out of retries.
    ///
    /// Without a delay, the held columns alone create more channels than the server's limit,
    /// so they are held as two halves that the server can admit one after the other.
    fn park_throttled_columns(
        &mut self,
        chunk_id: u64,
        sent: Option<PreparedChunk>,
        mut held: PreparedChunk,
        details: &ErrorDetails,
        status_code: Option<i32>,
    ) {
        if let Some(sent) = sent {
            self.ready_chunks.push_front((chunk_id, sent));
        }
        if held.retry_count >= self.ctx.opts.max_chunk_retries {
            error!(
                stream_index = self.ctx.stream_index,
                chunk_id,
                columns = held.schema_ids.len(),
                points = held.point_count,
                limit = details.limit(),
                "channel-writer kept throttling v2 columns; giving up on them"
            );
            let message = format!("columns throttled after {} retries", held.retry_count);
            self.queue_resolution(
                chunk_id,
                held,
                Outcome::new(
                    V2StreamErrorKind::ServerRejected,
                    PointLoss::ServerRejected,
                    message,
                    status_code,
                ),
            );
            return;
        }
        held.retry_count += 1;
        let delay = match details.retry_delay {
            Some(server_delay) => self.after_server_delay(server_delay),
            None => self.rng.jitter(exponential_delay(
                self.ctx.opts.initial_reconnect_backoff,
                self.ctx.opts.max_reconnect_backoff,
                held.retry_count,
            )),
        };
        warn!(
            stream_index = self.ctx.stream_index,
            chunk_id,
            retry = held.retry_count,
            columns = held.schema_ids.len(),
            points = held.point_count,
            limit = details.limit(),
            ?delay,
            "channel-writer throttled some v2 columns; sending the rest now and holding those"
        );
        let until = Instant::now() + delay;
        let exceeds_the_limit_alone =
            details.retry_delay.is_none() && details.limit() == Some(NEW_CHANNEL_CREATION_LIMIT);
        if exceeds_the_limit_alone && held.schema_ids.len() > 1 {
            match halve_chunk(held, &self.ctx.registry) {
                Ok((first, second)) => {
                    self.parked_chunks.push((until, chunk_id, first));
                    self.parked_chunks.push((until, chunk_id, second));
                }
                Err(whole) => self.parked_chunks.push((until, chunk_id, whole)),
            }
            return;
        }
        self.parked_chunks.push((until, chunk_id, held));
    }

    /// Returns parked chunks whose delay has passed to the front of `ready_chunks`.
    fn release_due_parked_chunks(&mut self) {
        if self.parked_chunks.is_empty() {
            return;
        }
        let now = Instant::now();
        let (mut due, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.parked_chunks)
            .into_iter()
            .partition(|(until, ..)| *until <= now);
        self.parked_chunks = waiting;
        due.sort_by_key(|(_, chunk_id, _)| *chunk_id);
        for (_, chunk_id, chunk) in due.into_iter().rev() {
            self.ready_chunks.push_front((chunk_id, chunk));
        }
    }

    fn queue_resolution(&mut self, chunk_id: u64, chunk: PreparedChunk, outcome: Outcome) {
        self.pending.push(PendingResolution {
            chunk_id,
            chunk,
            outcome,
        });
    }

    /// Spills every pending chunk to the file fallback on a blocking thread (or counts it as
    /// lost), reports it, and releases its budget.
    async fn resolve_pending(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let pending = std::mem::take(&mut self.pending);

        let spilled: Option<Vec<Result<(), String>>> = match &self.ctx.fallback {
            None => None,
            Some(consumer) => {
                let consumer = consumer.clone();
                let registry = Arc::clone(&self.ctx.registry);
                let encoded: Vec<Bytes> = pending
                    .iter()
                    .map(|p| p.chunk.encoded_chunk.clone())
                    .collect();
                let count = encoded.len();
                let spill = tokio::task::spawn_blocking(move || {
                    encoded
                        .iter()
                        .map(|chunk| {
                            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                spill_chunk_to_avro(&consumer, &registry, chunk)
                            }))
                            .unwrap_or_else(|_| {
                                Err("file fallback panicked while writing chunk".to_string())
                            })
                        })
                        .collect::<Vec<_>>()
                });
                Some(match spill.await {
                    Ok(results) => results,
                    Err(e) => vec![Err(format!("the file fallback task failed: {e}")); count],
                })
            }
        };

        for (index, resolution) in pending.into_iter().enumerate() {
            let PendingResolution {
                chunk_id,
                mut chunk,
                outcome,
            } = resolution;
            match outcome.loss {
                PointLoss::ServerRejected => self.ctx.metrics.record_chunk_rejected(),
                PointLoss::ClientRejected | PointLoss::HeadDropped | PointLoss::DroppedOnClose => {
                    self.ctx.metrics.record_chunk_dropped()
                }
            }
            let points = chunk.point_count;
            let affected = std::mem::take(&mut chunk.affected_channels);
            match spilled.as_ref().and_then(|results| results.get(index)) {
                Some(Ok(())) => {
                    self.ctx.metrics.record_points_spilled(points);
                    debug!(
                        stream_index = self.ctx.stream_index,
                        chunk_id,
                        points,
                        kind = ?outcome.kind,
                        "spilled v2 chunk to the file fallback"
                    );
                    self.report(
                        outcome.kind,
                        outcome.message,
                        outcome.status_code,
                        affected,
                        true,
                    );
                }
                Some(Err(fallback_error)) => {
                    self.ctx.metrics.record_points_lost(outcome.loss, points);
                    error!(
                        stream_index = self.ctx.stream_index,
                        chunk_id,
                        points,
                        %fallback_error,
                        "failed to spill v2 chunk to the file fallback; points lost"
                    );
                    self.report(
                        V2StreamErrorKind::FallbackFailed,
                        format!("{:?}: {}; {fallback_error}", outcome.kind, outcome.message),
                        outcome.status_code,
                        affected,
                        false,
                    );
                }
                None => {
                    self.ctx.metrics.record_points_lost(outcome.loss, points);
                    self.report(
                        outcome.kind,
                        outcome.message,
                        outcome.status_code,
                        affected,
                        false,
                    );
                }
            }
            // Dropping the chunk releases its share of the byte budget.
            drop(chunk);
        }
        self.complete_ready_flushes();
    }

    fn report(
        &self,
        kind: V2StreamErrorKind,
        message: impl Into<String>,
        status_code: Option<i32>,
        affected_channels: Vec<ChannelPointCount>,
        spilled_to_fallback: bool,
    ) {
        let error = V2StreamError::new(kind, message, status_code, affected_channels)
            .with_spilled_to_fallback(spilled_to_fallback);
        notify_listener(&*self.ctx.listener, &error);
    }

    fn handle_flush(&mut self, ticket: DoneOnDrop) {
        self.drain_buffer();
        let watermark = self.next_chunk_id - 1;
        self.flush_waiters.push_back((watermark, ticket));
        self.complete_ready_flushes();
    }

    fn begin_shutdown(&mut self) {
        if !self.shutting_down {
            debug!(
                stream_index = self.ctx.stream_index,
                close_timeout = ?self.ctx.opts.close_timeout,
                "v2 stream owner shutting down"
            );
            self.close_deadline = Some(Instant::now() + self.ctx.opts.close_timeout);
        }
        self.shutting_down = true;
        self.drain_buffer();
    }

    /// The close deadline passed: resolve everything still unacknowledged, ready, or buffered as
    /// [`V2StreamErrorKind::CloseTimeout`] and stop without waiting for the server.
    fn abort_and_spill(&mut self) {
        let mut outstanding = self.take_all_outstanding();
        if let Some((columns, permit)) = self.ctx.buffer.take() {
            for chunk in build_chunks(columns, permit, &self.ctx.registry, self.max_chunk_bytes) {
                outstanding.push((self.next_chunk_id, chunk));
                self.next_chunk_id += 1;
            }
        }
        warn!(
            stream_index = self.ctx.stream_index,
            chunks = outstanding.len(),
            points = outstanding.iter().map(|(_, c)| c.point_count).sum::<usize>(),
            close_timeout = ?self.ctx.opts.close_timeout,
            fallback = self.ctx.fallback.is_some(),
            "v2 stream did not drain within close_timeout; giving up on outstanding points"
        );
        let outcome = Outcome::new(
            V2StreamErrorKind::CloseTimeout,
            PointLoss::DroppedOnClose,
            format!(
                "v2 stream did not drain within the close timeout of {:?}",
                self.ctx.opts.close_timeout
            ),
            None,
        );
        for (chunk_id, chunk) in outstanding {
            self.queue_resolution(chunk_id, chunk, outcome.clone());
        }
        // Dropping the call resets the RPC instead of waiting for the server.
        self.active = None;
        self.aborted = true;
    }

    /// Drains the buffer unless enough chunks are already waiting; while a stream is backing
    /// off, points keep coalescing into full-size chunks in its buffer instead.
    fn maybe_drain_buffer(&mut self) {
        if self.shutting_down || self.ready_chunks.len() < self.ctx.opts.max_ready_chunks_per_stream
        {
            self.drain_buffer();
        }
    }

    /// Moves everything buffered so far into `ready_chunks` as protocol-valid chunks. Columns of
    /// schemas refused since they were buffered are resolved instead.
    fn drain_buffer(&mut self) {
        let Some((mut columns, mut permit)) = self.ctx.buffer.take() else {
            return;
        };

        if !self.refused_schemas.is_empty() {
            let refused: BTreeMap<u32, ColumnarPoints> = self
                .refused_schemas
                .iter()
                .filter_map(|id| columns.remove(id).map(|column| (*id, column)))
                .collect();
            if !refused.is_empty() {
                // `build_chunks` resizes the permit to the chunks' exact size.
                let refused_permit = permit.split_off(0);
                for chunk in build_chunks(
                    refused,
                    refused_permit,
                    &self.ctx.registry,
                    self.max_chunk_bytes,
                ) {
                    let chunk_id = self.next_chunk_id;
                    self.next_chunk_id += 1;
                    self.queue_resolution(
                        chunk_id,
                        chunk,
                        Outcome::new(
                            V2StreamErrorKind::DeclarationRejected,
                            PointLoss::ServerRejected,
                            "schema declaration was refused by the server",
                            None,
                        ),
                    );
                }
            }
        }

        let chunks = build_chunks(columns, permit, &self.ctx.registry, self.max_chunk_bytes);
        for chunk in chunks {
            let chunk_id = self.next_chunk_id;
            self.next_chunk_id += 1;
            self.ready_chunks.push_back((chunk_id, chunk));
        }
    }

    /// Resolves every flush waiter whose chunks are no longer outstanding.
    fn complete_ready_flushes(&mut self) {
        let unacked_ids = self
            .active
            .iter()
            .flat_map(|active| active.unacked.iter())
            .filter_map(|entry| match &entry.kind {
                InFlightKind::Chunk { chunk_id, .. } => Some(*chunk_id),
                InFlightKind::DeclareSchemas { .. } => None,
            });
        let ready_ids = self.ready_chunks.iter().map(|(chunk_id, _)| *chunk_id);
        let parked_ids = self.parked_chunks.iter().map(|(_, chunk_id, _)| *chunk_id);
        let pending_ids = self.pending.iter().map(|p| p.chunk_id);
        let oldest_outstanding = unacked_ids
            .chain(ready_ids)
            .chain(parked_ids)
            .chain(pending_ids)
            .min()
            .unwrap_or(u64::MAX);
        // Dropping a ticket completes that stream's share of the flush.
        drop(take_completed_waiters(
            &mut self.flush_waiters,
            oldest_outstanding,
        ));
    }

    async fn finish(&mut self) {
        if let Some(active) = self.active.take() {
            let ActiveStream {
                outbound_tx,
                mut call,
                ..
            } = active;
            // Dropping the only sender half-closes the request stream, so channel-writer can end
            // the RPC with OK.
            drop(outbound_tx);
            let drained = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, async {
                while let Ok(Some(_)) = call.next().await {}
            })
            .await;
            if drained.is_err() {
                debug!(
                    stream_index = self.ctx.stream_index,
                    "timed out waiting for channel-writer to close the v2 WriteStream"
                );
            }
        }
        self.flush_waiters.clear();
        debug!(
            stream_index = self.ctx.stream_index,
            aborted = self.aborted,
            "v2 stream owner stopped"
        );
    }
}

/// Pops the waiters whose watermark is below `oldest_outstanding`, the smallest `chunk_id` still
/// unacknowledged, waiting to be sent, or waiting to be resolved (`u64::MAX` when none is).
fn take_completed_waiters<T>(waiters: &mut VecDeque<(u64, T)>, oldest_outstanding: u64) -> Vec<T> {
    let mut completed = Vec::new();
    while let Some((watermark, _)) = waiters.front() {
        if *watermark >= oldest_outstanding {
            break;
        }
        if let Some((_, waiter)) = waiters.pop_front() {
            completed.push(waiter);
        }
    }
    completed
}

async fn next_response(
    call: Option<&mut WriteStreamCall>,
) -> Result<Option<WriteStreamResponse>, Box<Status>> {
    match call {
        Some(call) => call.next().await,
        None => pending().await,
    }
}

async fn reserve_slot(
    tx: Option<mpsc::Sender<OutboundMessage>>,
) -> Result<OwnedPermit<OutboundMessage>, SendError<()>> {
    match tx {
        Some(tx) => tx.reserve_owned().await,
        None => pending().await,
    }
}

async fn sleep_until_opt(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_too_large_matches_grpc_wording() {
        let status =
            Status::resource_exhausted("gRPC message exceeds maximum size 52428800: 60000000");
        assert!(says_message_too_large(&status));

        let status =
            Status::resource_exhausted("Received message larger than max (60000000 vs. 52428800)");
        assert!(says_message_too_large(&status));
    }

    #[test]
    fn lifetime_expiry_and_vague_wording_are_not_oversized() {
        let status = Status::resource_exhausted(
            "The stream reached its maximum lifetime; open a new stream",
        );
        assert!(!says_message_too_large(&status));

        let status = Status::resource_exhausted("message exceeds the stream lifetime");
        assert!(!says_message_too_large(&status));

        let status = Status::resource_exhausted("Message size limit exceeded");
        assert!(!says_message_too_large(&status));
    }

    #[test]
    fn oversized_requires_resource_exhausted() {
        let status = Status::invalid_argument("gRPC message exceeds maximum size 52428800");
        assert!(!says_message_too_large(&status));

        let status = Status::unavailable("gRPC message exceeds maximum size 52428800");
        assert!(!says_message_too_large(&status));
    }

    #[test]
    fn classifies_rejection_codes() {
        for code in [
            Code::ResourceExhausted,
            Code::Unavailable,
            Code::Internal,
            Code::Aborted,
            Code::DeadlineExceeded,
            Code::Unknown,
        ] {
            assert!(is_transient_rejection(code), "{code:?}");
            assert_eq!(
                DeclarationFailure::of(Some(code)),
                DeclarationFailure::Transient
            );
        }
        assert_eq!(
            DeclarationFailure::of(Some(Code::Cancelled)),
            DeclarationFailure::Transient
        );
        for code in [Code::Unauthenticated, Code::PermissionDenied] {
            assert!(is_auth_code(code));
            assert_eq!(DeclarationFailure::of(Some(code)), DeclarationFailure::Auth);
        }
        for code in [
            Code::InvalidArgument,
            Code::FailedPrecondition,
            Code::AlreadyExists,
        ] {
            assert!(!is_transient_rejection(code));
            assert_eq!(
                DeclarationFailure::of(Some(code)),
                DeclarationFailure::Permanent
            );
        }
        assert_eq!(DeclarationFailure::of(None), DeclarationFailure::Permanent);
    }

    #[test]
    fn jitter_stays_within_half_to_full_delay_and_is_deterministic() {
        let delay = Duration::from_millis(1_000);
        let mut a = XorShift64::seeded(3);
        let mut b = XorShift64::seeded(3);
        let mut other = XorShift64::seeded(4);
        let mut differs = false;
        for _ in 0..1_000 {
            let jittered = a.jitter(delay);
            assert!(jittered >= delay / 2 && jittered <= delay, "{jittered:?}");
            assert_eq!(jittered, b.jitter(delay));
            differs |= jittered != other.jitter(delay);
        }
        assert!(
            differs,
            "different streams must not share a jitter sequence"
        );
    }

    #[test]
    fn exponential_delay_doubles_and_caps() {
        let initial = Duration::from_millis(100);
        let max = Duration::from_secs(1);
        assert_eq!(exponential_delay(initial, max, 0), initial);
        assert_eq!(exponential_delay(initial, max, 1), initial);
        assert_eq!(exponential_delay(initial, max, 2), initial * 2);
        assert_eq!(exponential_delay(initial, max, 4), initial * 8);
        assert_eq!(exponential_delay(initial, max, 5), max);
        assert_eq!(exponential_delay(initial, max, 1_000), max);
    }

    #[test]
    fn completes_only_waiters_below_oldest_outstanding_chunk() {
        let mut waiters: VecDeque<(u64, &str)> =
            VecDeque::from([(0, "empty"), (2, "two"), (3, "three"), (5, "five")]);

        assert_eq!(
            take_completed_waiters(&mut waiters, 3),
            vec!["empty", "two"]
        );
        assert_eq!(waiters.len(), 2);

        assert!(take_completed_waiters(&mut waiters, 3).is_empty());

        assert_eq!(
            take_completed_waiters(&mut waiters, u64::MAX),
            vec!["three", "five"]
        );
        assert!(waiters.is_empty());
    }
}

//! Single-owner task that drives one channel-writer v2 `WriteStream` (RFC §6.1, §6.4).
//!
//! Each stream in the pool is owned by exactly one tokio task running [`run_stream_owner`]. The
//! task owns all per-stream state (ready chunks, the unacknowledged FIFO, declared schemas, flush
//! waiters and reconnect backoff), so no locks are needed here. Producers only interact with it
//! through the shared [`StreamBuffer`] and the [`StreamControl`] channel.
//!
//! The event loop never awaits a gRPC send directly: it reserves a slot on the bounded outbound
//! channel only while a message may be sent, and always keeps receiving responses as a branch of
//! the same `select!`, so acknowledgments can always be read even when HTTP/2 flow control blocks
//! outbound data (RFC §6.4 R2).

use std::collections::HashSet;
use std::collections::VecDeque;
use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use nominal_api::tonic::nominal::channel_writer::v2::write_stream_request::Request;
use nominal_api::tonic::nominal::channel_writer::v2::write_stream_response::Response;
use nominal_api::tonic::nominal::channel_writer::v2::DeclareSchemas;
use nominal_api::tonic::nominal::channel_writer::v2::Rejected;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamRequest;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamResponse;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::SendError;
use tokio::sync::mpsc::OwnedPermit;
use tokio::sync::oneshot;
use tokio::time::Instant;
use tokio::time::MissedTickBehavior;
use tonic::codec::Streaming;
use tonic::Code;
use tonic::Status;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::trace;
use tracing::warn;

use super::budget::ByteBudget;
use super::chunk_builder::build_chunks;
use super::chunk_builder::PreparedChunk;
use super::chunk_builder::StreamBuffer;
use super::config::V2StreamOpts;
use super::config::MAX_SCHEMAS_PER_DECLARATION;
use super::error::ChannelPointCount;
use super::error::V2StreamError;
use super::error::V2StreamErrorKind;
use super::metrics::V2StreamMetrics;
use super::schema::PoolSchemaRegistry;
use super::transport::GrpcWriteStreamClient;
use crate::listener::NominalStreamListener;

/// How long shutdown waits for channel-writer to finish the RPC after the client half-closes.
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
/// Lower bound for the periodic buffer drain, since a zero-period interval panics.
const MIN_DRAIN_INTERVAL: Duration = Duration::from_millis(1);

/// Commands sent to a stream owner task.
pub(crate) enum StreamControl {
    /// Resolve the sender once every point buffered before this command has been acknowledged,
    /// rejected or dropped.
    Flush(oneshot::Sender<()>),
    /// Send everything still buffered, then close the stream and exit.
    Shutdown,
}

/// Everything a stream owner task needs; moved into [`run_stream_owner`].
pub(crate) struct StreamOwnerContext {
    pub stream_index: usize,
    pub client: GrpcWriteStreamClient,
    pub registry: Arc<PoolSchemaRegistry>,
    pub buffer: Arc<StreamBuffer>,
    pub budget: Arc<ByteBudget>,
    pub metrics: Arc<V2StreamMetrics>,
    pub listener: Arc<dyn NominalStreamListener>,
    pub opts: V2StreamOpts,
    pub max_request_delay: Duration,
    pub control_rx: mpsc::UnboundedReceiver<StreamControl>,
}

/// Returns whether `status` is gRPC's oversized-message `RESOURCE_EXHAUSTED`.
///
/// Channel-writer also uses `RESOURCE_EXHAUSTED` for a clean stream lifetime expiry ("The stream
/// reached its maximum lifetime; open a new stream"), which must not drop any message, so this
/// matches only grpc-java's "gRPC message exceeds maximum size ..." style of message.
pub(crate) fn is_oversized_message_status(status: &Status) -> bool {
    if status.code() != Code::ResourceExhausted {
        return false;
    }
    let message = status.message().to_ascii_lowercase();
    message.contains("message")
        && (message.contains("exceeds")
            || message.contains("maximum size")
            || message.contains("size limit"))
        && !message.contains("lifetime")
}

/// Runs the owner task for one pooled stream until it is shut down and fully drained.
pub(crate) async fn run_stream_owner(ctx: StreamOwnerContext) {
    StreamOwner::new(ctx).run().await;
}

type OpenFuture = BoxFuture<'static, Result<Streaming<WriteStreamResponse>, Box<Status>>>;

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

/// The response half of a `WriteStream` call.
struct Inbound {
    /// The pending call. Channel-writer may not send response headers until it answers the first
    /// request, so requests are sent while this is still pending.
    opening: Option<OpenFuture>,
    responses: Option<Streaming<WriteStreamResponse>>,
}

impl Inbound {
    /// Returns the next response, `Ok(None)` when the server ends the stream cleanly, or the
    /// terminal status. Cancel safe: the pending call and the response stream stay stored here.
    async fn next(&mut self) -> Result<Option<WriteStreamResponse>, Box<Status>> {
        if let Some(opening) = self.opening.as_mut() {
            let result = opening.await;
            self.opening = None;
            self.responses = Some(result?);
        }
        match self.responses.as_mut() {
            Some(responses) => responses.message().await.map_err(Box::new),
            None => pending().await,
        }
    }
}

/// State of the currently open gRPC stream. Dropping it cancels the RPC.
struct ActiveStream {
    outbound_tx: mpsc::Sender<WriteStreamRequest>,
    inbound: Inbound,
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
    /// True once the server accepted anything on this stream.
    had_accepted: bool,
    /// Set when the outbound channel's receiver is gone; the response half reports why.
    outbound_closed: bool,
}

impl ActiveStream {
    fn new(outbound_tx: mpsc::Sender<WriteStreamRequest>, opening: OpenFuture) -> Self {
        Self {
            outbound_tx,
            inbound: Inbound {
                opening: Some(opening),
                responses: None,
            },
            declared_schemas: HashSet::new(),
            pending_declaration: false,
            unacked: VecDeque::new(),
            last_progress_at: Instant::now(),
            next_seq: 1,
            had_accepted: false,
            outbound_closed: false,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum ReconnectPolicy {
    /// Clean end of stream (lifetime expiry, drain, EOF): reconnect at once if the stream had
    /// made progress, otherwise back off.
    ImmediateIfAccepted,
    /// Transport, auth or protocol failure: always back off.
    Backoff,
}

enum LoopEvent {
    Response(Result<Option<WriteStreamResponse>, Box<Status>>),
    Control(Option<StreamControl>),
    LivenessExpired,
    SendSlot(Result<OwnedPermit<WriteStreamRequest>, SendError<()>>),
    DrainBuffer,
    ReconnectDue,
}

struct StreamOwner {
    ctx: StreamOwnerContext,
    /// Chunks waiting to be sent, in `chunk_id` order. Replayed chunks return to the front.
    ready_chunks: VecDeque<(u64, PreparedChunk)>,
    next_chunk_id: u64,
    /// Flush requests with the highest `chunk_id` they wait for, in ascending order.
    flush_waiters: VecDeque<(u64, oneshot::Sender<()>)>,
    shutting_down: bool,
    control_open: bool,
    active: Option<ActiveStream>,
    next_backoff: Duration,
    reconnect_at: Option<Instant>,
    streams_opened: u64,
}

impl StreamOwner {
    fn new(ctx: StreamOwnerContext) -> Self {
        let next_backoff = ctx.opts.initial_reconnect_backoff;
        Self {
            ctx,
            ready_chunks: VecDeque::new(),
            next_chunk_id: 1,
            flush_waiters: VecDeque::new(),
            shutting_down: false,
            control_open: true,
            active: None,
            next_backoff,
            reconnect_at: None,
            streams_opened: 0,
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
            if self.is_finished() {
                break;
            }
            self.maybe_connect();

            let send_tx = if self.can_send() {
                self.active.as_ref().map(|a| a.outbound_tx.clone())
            } else {
                None
            };
            let liveness_timeout = self.ctx.opts.liveness_timeout;
            let liveness_deadline = self.active.as_ref().and_then(|a| {
                (!a.unacked.is_empty()).then_some(a.last_progress_at + liveness_timeout)
            });
            let reconnect_deadline = if self.active.is_none() && !self.ready_chunks.is_empty() {
                self.reconnect_at
            } else {
                None
            };
            let control_open = self.control_open;

            let event = tokio::select! {
                biased;
                response = next_response(self.active.as_mut().map(|a| &mut a.inbound)) => {
                    LoopEvent::Response(response)
                }
                control = self.ctx.control_rx.recv(), if control_open => {
                    LoopEvent::Control(control)
                }
                () = sleep_until_opt(liveness_deadline) => LoopEvent::LivenessExpired,
                slot = reserve_slot(send_tx) => LoopEvent::SendSlot(slot),
                () = self.ctx.buffer.notified() => LoopEvent::DrainBuffer,
                _ = drain_tick.tick() => LoopEvent::DrainBuffer,
                () = sleep_until_opt(reconnect_deadline) => LoopEvent::ReconnectDue,
            };

            match event {
                LoopEvent::Response(Ok(Some(response))) => self.handle_response(response),
                LoopEvent::Response(Ok(None)) => self.handle_end_of_stream(),
                LoopEvent::Response(Err(status)) => self.handle_stream_error(*status),
                LoopEvent::Control(Some(StreamControl::Flush(tx))) => self.handle_flush(tx),
                LoopEvent::Control(Some(StreamControl::Shutdown)) => self.begin_shutdown(),
                LoopEvent::Control(None) => {
                    // Every handle is gone, so nobody can ask for a shutdown any more.
                    self.control_open = false;
                    self.begin_shutdown();
                }
                LoopEvent::LivenessExpired => self.handle_liveness_expired(),
                LoopEvent::SendSlot(Ok(permit)) => self.send_next(permit),
                LoopEvent::SendSlot(Err(_)) => self.handle_outbound_closed(),
                LoopEvent::DrainBuffer => self.drain_buffer(),
                // The next iteration reconnects.
                LoopEvent::ReconnectDue => {}
            }
        }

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
            && nothing_unacked
    }

    fn can_send(&self) -> bool {
        let Some(active) = &self.active else {
            return false;
        };
        !self.ready_chunks.is_empty()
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
        let client = self.ctx.client.clone();
        let opening: OpenFuture = Box::pin(async move { client.open_stream(outbound_rx).await });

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
        self.active = Some(ActiveStream::new(outbound_tx, opening));
    }

    /// Sends the next message with a reserved outbound slot: a schema declaration if the front
    /// chunk uses undeclared schemas, otherwise the front chunk itself.
    fn send_next(&mut self, permit: OwnedPermit<WriteStreamRequest>) {
        let Some(active) = self.active.as_mut() else {
            return;
        };
        let Some((_, front)) = self.ready_chunks.front() else {
            return;
        };

        let undeclared: Vec<u32> = front
            .schemas_used
            .iter()
            .copied()
            .filter(|schema_id| !active.declared_schemas.contains(schema_id))
            .take(MAX_SCHEMAS_PER_DECLARATION)
            .collect();

        if !undeclared.is_empty() {
            let mut schemas = Vec::with_capacity(undeclared.len());
            let mut missing = Vec::new();
            for &schema_id in &undeclared {
                match self.ctx.registry.get_proto(schema_id) {
                    Some(schema) => schemas.push(schema),
                    None => missing.push(schema_id),
                }
            }
            if !missing.is_empty() {
                // Every chunk's schemas are registered before it is buffered, so this is a bug;
                // drop the affected chunks rather than retrying the declaration forever.
                error!(
                    stream_index = self.ctx.stream_index,
                    ?missing,
                    "v2 schema ids missing from the registry; dropping chunks that use them"
                );
                drop(permit);
                self.drop_ready_chunks_requiring(
                    &missing,
                    V2StreamErrorKind::ClientValidation,
                    "schema missing from the client schema registry",
                    None,
                );
                self.complete_ready_flushes();
                return;
            }

            let seq = active.next_seq;
            active.next_seq += 1;
            permit.send(WriteStreamRequest {
                sequence_number: seq,
                request: Some(Request::DeclareSchemas(DeclareSchemas { schemas })),
            });
            trace!(
                stream_index = self.ctx.stream_index,
                seq,
                schemas = undeclared.len(),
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
                kind: InFlightKind::DeclareSchemas {
                    schema_ids: undeclared,
                },
            });
            return;
        }

        let Some((chunk_id, prepared)) = self.ready_chunks.pop_front() else {
            return;
        };
        let seq = active.next_seq;
        active.next_seq += 1;
        // The chunk stays in the unacknowledged FIFO for replay, so the request gets a copy.
        permit.send(WriteStreamRequest {
            sequence_number: seq,
            request: Some(Request::Chunk(prepared.chunk.clone())),
        });
        trace!(
            stream_index = self.ctx.stream_index,
            seq,
            chunk_id,
            points = prepared.total_points,
            bytes = prepared.encoded_bytes,
            "sent v2 chunk"
        );
        self.ctx
            .metrics
            .record_chunk_sent(prepared.total_points, prepared.encoded_bytes);
        self.ctx.metrics.inc_in_flight_chunks();
        let now = Instant::now();
        if active.unacked.is_empty() {
            active.last_progress_at = now;
        }
        active.unacked.push_back(InFlightEntry {
            seq,
            sent_at: now,
            kind: InFlightKind::Chunk {
                chunk_id,
                chunk: prepared,
            },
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

    fn handle_accepted(&mut self, sequence_numbers: Vec<u64>) {
        for seq in sequence_numbers {
            let Some(active) = self.active.as_mut() else {
                return;
            };
            let head_seq = active.unacked.front().map(|entry| entry.seq);
            if head_seq != Some(seq) {
                error!(
                    stream_index = self.ctx.stream_index,
                    seq,
                    expected = ?head_seq,
                    "v2 WriteStream accepted an unexpected sequence number; reconnecting"
                );
                self.teardown(ReconnectPolicy::Backoff);
                self.complete_ready_flushes();
                return;
            }
            let Some(entry) = active.unacked.pop_front() else {
                return;
            };
            active.last_progress_at = Instant::now();
            active.had_accepted = true;
            self.next_backoff = self.ctx.opts.initial_reconnect_backoff;

            match entry.kind {
                InFlightKind::DeclareSchemas { schema_ids } => {
                    let count = schema_ids.len();
                    active.declared_schemas.extend(schema_ids);
                    active.pending_declaration = false;
                    self.ctx.metrics.record_schemas_declared(count);
                }
                InFlightKind::Chunk { chunk, .. } => {
                    self.ctx.metrics.dec_in_flight_chunks();
                    self.ctx.metrics.record_chunk_acked(
                        chunk.total_points,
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
            error!(
                stream_index = self.ctx.stream_index,
                seq,
                expected = ?head_seq,
                "v2 WriteStream rejected an unexpected sequence number; reconnecting"
            );
            self.teardown(ReconnectPolicy::Backoff);
            self.complete_ready_flushes();
            return;
        }
        // Auth rejections are transient/session failures, not data errors: leave the entry at the
        // head of `unacked` so `teardown` replays it and every subsequent unacked chunk in order.
        if matches!(code, Some(Code::Unauthenticated | Code::PermissionDenied)) {
            active.last_progress_at = Instant::now();
            error!(
                stream_index = self.ctx.stream_index,
                seq,
                ?code,
                status_message = %message,
                "channel-writer rejected a v2 message with an auth error; reconnecting to replay"
            );
            self.report(V2StreamErrorKind::Auth, message, status_code, Vec::new());
            self.teardown(ReconnectPolicy::Backoff);
            self.complete_ready_flushes();
            return;
        }

        let Some(entry) = active.unacked.pop_front() else {
            return;
        };
        active.last_progress_at = Instant::now();

        match entry.kind {
            InFlightKind::DeclareSchemas { schema_ids } => {
                active.pending_declaration = false;
                error!(
                    stream_index = self.ctx.stream_index,
                    seq,
                    ?code,
                    status_message = %message,
                    schemas = schema_ids.len(),
                    "channel-writer rejected a v2 schema declaration; dropping chunks that use it"
                );
                // Never re-declare a rejected schema: that would loop forever (RFC §6.4 case 5).
                self.drop_ready_chunks_requiring(
                    &schema_ids,
                    V2StreamErrorKind::ServerRejected,
                    &format!("schema declaration rejected: {message}"),
                    status_code,
                );
            }
            InFlightKind::Chunk {
                chunk_id,
                mut chunk,
            } => {
                self.ctx.metrics.dec_in_flight_chunks();
                self.ctx.metrics.record_chunk_rejected(chunk.total_points);
                error!(
                    stream_index = self.ctx.stream_index,
                    seq,
                    chunk_id,
                    points = chunk.total_points,
                    ?code,
                    status_message = %message,
                    "channel-writer rejected a v2 chunk; dropping it"
                );
                // A rejected chunk is never retried; dropping it releases its budget.
                let affected = std::mem::take(&mut chunk.channel_point_counts);
                self.report(
                    V2StreamErrorKind::ServerRejected,
                    format!("chunk rejected: {message}"),
                    status_code,
                    affected,
                );
            }
        }
        self.complete_ready_flushes();
    }

    fn handle_end_of_stream(&mut self) {
        let unacked = self.active.as_ref().map_or(0, |a| a.unacked.len());
        info!(
            stream_index = self.ctx.stream_index,
            unacked, "channel-writer ended the v2 WriteStream; reconnecting"
        );
        self.teardown(ReconnectPolicy::ImmediateIfAccepted);
        self.complete_ready_flushes();
    }

    /// Applies RFC §6.4 Client Rule 2 to a terminal stream status.
    fn handle_stream_error(&mut self, status: Status) {
        let code = status.code();
        if code == Code::InvalidArgument {
            self.drop_unacked_head(&status, V2StreamErrorKind::StreamValidationHeadDropped);
            self.teardown(ReconnectPolicy::ImmediateIfAccepted);
        } else if is_oversized_message_status(&status) {
            self.drop_unacked_head(&status, V2StreamErrorKind::OversizedMessageHeadDropped);
            self.teardown(ReconnectPolicy::ImmediateIfAccepted);
        } else if matches!(code, Code::Unauthenticated | Code::PermissionDenied) {
            error!(
                stream_index = self.ctx.stream_index,
                ?code,
                status_message = status.message(),
                "v2 WriteStream auth failure; reconnecting with backoff"
            );
            self.report(
                V2StreamErrorKind::Auth,
                status.message(),
                Some(code as i32),
                Vec::new(),
            );
            self.teardown(ReconnectPolicy::Backoff);
        } else if matches!(code, Code::ResourceExhausted | Code::Unavailable) {
            // Lifetime expiry or server drain.
            info!(
                stream_index = self.ctx.stream_index,
                ?code,
                status_message = status.message(),
                "v2 WriteStream closed by channel-writer; reconnecting"
            );
            self.teardown(ReconnectPolicy::ImmediateIfAccepted);
        } else {
            warn!(
                stream_index = self.ctx.stream_index,
                ?code,
                status_message = status.message(),
                "v2 WriteStream failed; reconnecting with backoff"
            );
            self.teardown(ReconnectPolicy::Backoff);
        }
        self.complete_ready_flushes();
    }

    /// Drops the head unacknowledged message, which the server blamed for ending the stream. It is
    /// never replayed; the rest of the FIFO is replayed by the following teardown.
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
            InFlightKind::Chunk {
                chunk_id,
                mut chunk,
            } => {
                self.ctx.metrics.dec_in_flight_chunks();
                self.ctx.metrics.record_chunk_dropped(chunk.total_points);
                error!(
                    stream_index = self.ctx.stream_index,
                    seq = entry.seq,
                    chunk_id,
                    points = chunk.total_points,
                    ?kind,
                    code = ?status.code(),
                    status_message = status.message(),
                    metadata = ?status.metadata(),
                    "dropping the head v2 chunk and replaying the rest"
                );
                let affected = std::mem::take(&mut chunk.channel_point_counts);
                self.report(kind, message, status_code, affected);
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
                    "dropping the head v2 schema declaration and the chunks that use it"
                );
                self.drop_ready_chunks_requiring(&schema_ids, kind, &message, status_code);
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
        self.teardown(ReconnectPolicy::Backoff);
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

    /// Closes the active stream, returns every unacknowledged chunk to the front of
    /// `ready_chunks` in its original order, and schedules the reconnect.
    fn teardown(&mut self, policy: ReconnectPolicy) {
        let Some(active) = self.active.take() else {
            return;
        };
        let had_accepted = active.had_accepted;
        let mut replayed = 0_usize;
        // Unacknowledged declarations are dropped: the next stream declares schemas again.
        for entry in active.unacked.into_iter().rev() {
            if let InFlightKind::Chunk { chunk_id, chunk } = entry.kind {
                self.ctx.metrics.dec_in_flight_chunks();
                self.ctx.metrics.record_replayed_chunk();
                self.ready_chunks.push_front((chunk_id, chunk));
                replayed += 1;
            }
        }
        // The rest of `active` (the outbound sender and the response half) is dropped when this
        // function returns, which cancels the RPC.

        let delay = if matches!(policy, ReconnectPolicy::ImmediateIfAccepted) && had_accepted {
            None
        } else {
            let delay = self.next_backoff;
            self.next_backoff = self
                .next_backoff
                .saturating_mul(2)
                .min(self.ctx.opts.max_reconnect_backoff);
            Some(delay)
        };
        self.reconnect_at = delay.map(|delay| Instant::now() + delay);
        debug!(
            stream_index = self.ctx.stream_index,
            ?policy,
            had_accepted,
            replayed,
            reconnect_delay = ?delay,
            budget_used_bytes = self.ctx.budget.used_bytes(),
            "closed v2 WriteStream"
        );
    }

    /// Drops every ready chunk that uses any of `schema_ids`, reporting each to the listener.
    fn drop_ready_chunks_requiring(
        &mut self,
        schema_ids: &[u32],
        kind: V2StreamErrorKind,
        message: &str,
        status_code: Option<i32>,
    ) {
        let ready = std::mem::take(&mut self.ready_chunks);
        for (chunk_id, mut chunk) in ready {
            if !chunk.schemas_used.iter().any(|id| schema_ids.contains(id)) {
                self.ready_chunks.push_back((chunk_id, chunk));
                continue;
            }
            match kind {
                V2StreamErrorKind::ServerRejected => {
                    self.ctx.metrics.record_chunk_rejected(chunk.total_points)
                }
                _ => self.ctx.metrics.record_chunk_dropped(chunk.total_points),
            }
            warn!(
                stream_index = self.ctx.stream_index,
                chunk_id,
                points = chunk.total_points,
                ?kind,
                "dropping v2 chunk that uses an undeclared schema"
            );
            let affected = std::mem::take(&mut chunk.channel_point_counts);
            self.report(kind, message, status_code, affected);
        }
    }

    fn report(
        &self,
        kind: V2StreamErrorKind,
        message: impl Into<String>,
        status_code: Option<i32>,
        affected_channels: Vec<ChannelPointCount>,
    ) {
        let error = V2StreamError::new(kind, message, status_code, affected_channels);
        self.ctx.listener.on_v2_error(&error);
    }

    fn handle_flush(&mut self, tx: oneshot::Sender<()>) {
        self.drain_buffer();
        let watermark = self.next_chunk_id - 1;
        self.flush_waiters.push_back((watermark, tx));
        self.complete_ready_flushes();
    }

    fn begin_shutdown(&mut self) {
        if !self.shutting_down {
            debug!(
                stream_index = self.ctx.stream_index,
                "v2 stream owner shutting down"
            );
        }
        self.shutting_down = true;
        self.drain_buffer();
    }

    /// Moves everything buffered so far into `ready_chunks` as protocol-valid chunks.
    fn drain_buffer(&mut self) {
        let Some((columns, permit)) = self.ctx.buffer.take() else {
            return;
        };
        let chunks = build_chunks(
            columns,
            permit,
            &self.ctx.registry,
            self.ctx.opts.max_chunk_bytes,
        );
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
        let oldest_outstanding = unacked_ids.chain(ready_ids).min().unwrap_or(u64::MAX);
        for tx in take_completed_waiters(&mut self.flush_waiters, oldest_outstanding) {
            // The flusher may have stopped waiting.
            let _ = tx.send(());
        }
    }

    async fn finish(&mut self) {
        if let Some(active) = self.active.take() {
            let ActiveStream {
                outbound_tx,
                mut inbound,
                ..
            } = active;
            // Dropping the only sender half-closes the request stream, so channel-writer can end
            // the RPC with OK.
            drop(outbound_tx);
            let drained = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, async {
                while let Ok(Some(_)) = inbound.next().await {}
            })
            .await;
            if drained.is_err() {
                debug!(
                    stream_index = self.ctx.stream_index,
                    "timed out waiting for channel-writer to close the v2 WriteStream"
                );
            }
        }
        for (_, tx) in self.flush_waiters.drain(..) {
            let _ = tx.send(());
        }
        debug!(
            stream_index = self.ctx.stream_index,
            "v2 stream owner stopped"
        );
    }
}

/// Pops the waiters whose watermark is below `oldest_outstanding`, the smallest `chunk_id` still
/// unacknowledged or waiting to be sent (`u64::MAX` when none is).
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
    inbound: Option<&mut Inbound>,
) -> Result<Option<WriteStreamResponse>, Box<Status>> {
    match inbound {
        Some(inbound) => inbound.next().await,
        None => pending().await,
    }
}

async fn reserve_slot(
    tx: Option<mpsc::Sender<WriteStreamRequest>>,
) -> Result<OwnedPermit<WriteStreamRequest>, SendError<()>> {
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
    fn oversized_message_status_matches_grpc_java_message() {
        let status =
            Status::resource_exhausted("gRPC message exceeds maximum size 52428800: 60000000");
        assert!(is_oversized_message_status(&status));

        let status = Status::resource_exhausted("Message size limit exceeded");
        assert!(is_oversized_message_status(&status));
    }

    #[test]
    fn lifetime_expiry_is_not_oversized() {
        let status = Status::resource_exhausted(
            "The stream reached its maximum lifetime; open a new stream",
        );
        assert!(!is_oversized_message_status(&status));

        let status = Status::resource_exhausted("message exceeds the stream lifetime");
        assert!(!is_oversized_message_status(&status));
    }

    #[test]
    fn oversized_requires_resource_exhausted() {
        let status = Status::invalid_argument("gRPC message exceeds maximum size 52428800");
        assert!(!is_oversized_message_status(&status));

        let status = Status::unavailable("gRPC message exceeds maximum size 52428800");
        assert!(!is_oversized_message_status(&status));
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

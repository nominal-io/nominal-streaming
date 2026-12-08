//! The async Core path on the channel-writer v2 `WriteStream` gRPC API.
//!
//! Select it with [`NominalStreamOpts::with_transport`](crate::stream::NominalStreamOpts::with_transport)
//! and [`Transport::V2Grpc`]. The v1 HTTP path is unchanged and stays the default.
//!
//! ```text
//! writers → one series buffer → one batch thread, which for every flush runs:
//!                                  │
//!                                  ▼
//!                             chunk builder (columnar ChannelData, ≤50k values per column, byte target)
//!                                  │  each chunk waits for the global byte budget,
//!                                  │  then for room in its stream's queue
//!                                  ▼
//!                             stream pool (fixed K streams, one tonic Channel)
//!                                  ├─ stream i: a queue of 4 chunks, and one owner task
//!                                  │     at most W chunks held, in the order received (for replay)
//!                                  │     one WriteStream call at a time, opened when there is data
//!                                  │     at most W messages unanswered on the call
//!                                  │     schemas the server accepted on the call
//!                                  └─ ...
//! backpressure: push() blocks while the series buffer is full. The buffer stops emptying while
//!               the byte budget is full, or while one stream holds W chunks and has 4 queued.
//! ```
//!
//! Each schema is pinned to one stream, and the v2 path has one buffer and one batch thread
//! where v1 has two of each. So a channel's points reach the server in the order they were
//! written, except that a replay after a reconnect can repeat points: delivery is
//! at-least-once.
//!
//! This is a first pass. It has a fixed number of streams, one pool per
//! [`NominalDatasetStream`](crate::stream::NominalDatasetStream), no file fallback and a static
//! token. Points the client or the server refuses are dropped and reported to listeners.
//! Dropping the stream waits, without a deadline, until every point is acknowledged or dropped.
//!
//! # Module map
//!
//! | Module | Owns |
//! | --- | --- |
//! | `schema` | Schema keys, schema ids, pinning a key to a stream, the per-stream schema budget |
//! | `chunk` | Building encoded `WriteChunk`s from buffered points, client-side limit checks |
//! | `limits` | The per-field limits channel-writer validates, checked on the client |
//! | `session` | The owner task of one stream: window, acks, declarations, reconnect and replay |
//! | `transport` | The tonic channel: TLS, endpoint, bearer token, the raw-bytes codec |
//! | `pool` | K sessions and their queues, routing chunks to their stream |
//! | `budget` | The global byte budget for chunks that are built and not resolved yet |
//! | `accounting` | What happens to points when they leave the pipeline |
//! | `metrics` | Counters and the ack-latency histogram |

// The modules below are filled in by separate changes; the contract in this file is what they
// share. Remove once every item is used.
#![allow(dead_code)]

mod accounting;
mod budget;
mod chunk;
#[cfg(test)]
mod end_to_end_tests;
mod limits;
mod metrics;
mod pool;
mod schema;
mod session;
#[cfg(test)]
mod testing;
mod transport;
#[cfg(test)]
mod wire_tests;

use std::fmt;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;

use bytes::BufMut;
use bytes::Bytes;
use futures::Stream;
pub use metrics::WriteStreamMetricsSnapshot;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;
use nominal_api::tonic::nominal::channel_writer::v2::Schema;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamResponse;
use prost::encoding::encode_key;
use prost::encoding::encode_varint;
use prost::encoding::encoded_len_varint;
use prost::encoding::key_len;
use prost::encoding::WireType;

use crate::types::ChannelDescriptor;

/// The transport the Core path of a
/// [`NominalDatasetStream`](crate::stream::NominalDatasetStream) uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
#[non_exhaustive]
pub enum Transport {
    /// HTTP POSTs to `/storage/writer/v1/nominal/{rid}`. Works wherever HTTPS does.
    #[default]
    V1Http,
    /// The channel-writer v2 `WriteStream` bidirectional gRPC stream. Needs gRPC (HTTP/2) to
    /// reach the root of the API host: the path of the base API URL is dropped.
    ///
    /// File fallback and `stream_to_file` are not supported with it yet:
    /// [`try_build`](crate::stream::NominalDatasetStreamBuilder::try_build) returns an error
    /// for either. Delivery is at-least-once, and points the client or the server refuses are
    /// dropped and reported, see [`WriteStreamError`].
    V2Grpc,
}

impl Transport {
    /// The name used in configuration: `v1-http` or `v2-grpc`.
    pub fn as_str(&self) -> &'static str {
        match self {
            Transport::V1Http => "v1-http",
            Transport::V2Grpc => "v2-grpc",
        }
    }
}

impl fmt::Display for Transport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The error for a transport name that is neither `v1-http` nor `v2-grpc`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown transport {0:?}, expected \"v1-http\" or \"v2-grpc\"")]
pub struct UnknownTransport(pub String);

impl FromStr for Transport {
    type Err = UnknownTransport;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "v1-http" => Ok(Transport::V1Http),
            "v2-grpc" => Ok(Transport::V2Grpc),
            other => Err(UnknownTransport(other.to_string())),
        }
    }
}

/// Per-message compression of requests on the v2 gRPC transport.
///
/// channel-writer's gRPC server accepts identity and gzip, and zstd from channel-writer 0.1086.0
/// on. The 50 MiB message cap applies to the uncompressed message, so compression saves wire
/// bytes and never fits more points in a message.
/// The client measures the same way: [`WriteStreamOpts::target_chunk_bytes`],
/// [`WriteStreamOpts::max_in_flight_bytes`] and the byte counters of
/// [`WriteStreamMetricsSnapshot`] are all sizes before compression.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
#[non_exhaustive]
pub enum WriteStreamCompression {
    /// Messages are sent uncompressed. The default.
    #[default]
    None,
    /// Every request message is compressed with gzip.
    Gzip,
    /// Every request message is compressed with zstd (`grpc-encoding: zstd`). The server must be
    /// channel-writer 0.1086.0 or later; an older one fails the call with `UNIMPLEMENTED`.
    Zstd,
}

/// Options for the v2 gRPC transport. They have no effect on [`Transport::V1Http`].
///
/// Construct with [`WriteStreamOpts::default`] and customise with the `with_*` methods.
/// [`try_build`](crate::stream::NominalDatasetStreamBuilder::try_build) returns an error for
/// options that are out of range.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WriteStreamOpts {
    /// Number of streams in the pool (K), fixed for the life of the
    /// [`NominalDatasetStream`](crate::stream::NominalDatasetStream). Must be between 1 and 64.
    ///
    /// Each stream is one `WriteStream` call at a time. The call is opened when the stream
    /// first has data, and replaced when it ends and there is data to send. The server writes
    /// one message at a time per stream, so throughput scales with this. Each open call counts
    /// as an in-flight request on the server for its whole life, so keep it modest.
    ///
    /// It also bounds how many channels the pool can hold. Every combination of channel name,
    /// tags and type is a schema. A schema is pinned to one stream by a hash, and a stream
    /// holds at most 1000 schemas, or 8 MiB of schema data. A schema is never freed: not by a
    /// reconnect, and not when its channel goes quiet. The hash does not fill the streams
    /// evenly, so set this to at least the number of schemas divided by 850, rounded up. The
    /// default of 4 is enough for about 3400 schemas, and the most, 64, for about 54,000. One
    /// stream alone holds exactly 1000. Points of a channel that does not fit are dropped with
    /// [`WriteStreamError::SchemaBudgetExhausted`].
    pub streams: usize,
    /// Messages sent but not yet answered, per stream (W). Schema declarations count as well as
    /// chunks. Two or more hides the round trip. Must be greater than zero.
    ///
    /// A stream also holds at most this many chunks at a time, and four more wait in its queue.
    pub max_in_flight_messages: usize,
    /// Target size of one encoded `WriteChunk`, in bytes before compression. A chunk is closed
    /// when the next point would take it past this size. It is also closed when one channel has
    /// 50,000 values in it and at the end of every flush of the write buffer, so chunks are
    /// often smaller. A single point larger than the target is sent in a chunk of its own.
    ///
    /// Every flush therefore sends at least one chunk on each stream that has points in it,
    /// however few. See
    /// [`NominalStreamOpts::max_request_delay`](crate::stream::NominalStreamOpts::max_request_delay)
    /// for what that means for the flush delay.
    ///
    /// Must be greater than zero and at most the server's 50 MiB message cap. No chunk is filled
    /// past 64 KiB below that cap. Keep it well below the cap: the server acks a message only
    /// after writing all of it, so large messages add latency and make replay expensive.
    pub target_chunk_bytes: usize,
    /// Global budget for encoded chunks that are not answered yet, in bytes before compression:
    /// queued for a stream, in flight or waiting for replay. Must be greater than zero.
    ///
    /// While it is full no more chunks are queued, the write buffer fills, and then `push()`
    /// blocks. A chunk larger than the whole budget is admitted once the budget is empty.
    ///
    /// `push()` can also block with room left here. A stream that is not sending holds
    /// `max_in_flight_messages` chunks and four more in its queue, and the next chunk for it
    /// blocks the flush for every channel, whatever stream the channel is pinned to. From then
    /// on no stream gets new data until that stream recovers, or its liveness timeout fires and
    /// replaces the stalled call. The other streams send what they already hold and run dry.
    pub max_in_flight_bytes: usize,
    /// How long the oldest unanswered message of a stream may wait, counted from when it was
    /// sent or from the stream's last answer, whichever is later. After that the call is
    /// treated as dead and cancelled, and everything unanswered is replayed on a new one. The
    /// wait includes the time to upload the message, so keep it well above what one chunk
    /// takes on the slowest link. At least 1 ms.
    pub liveness_timeout: Duration,
    /// The first delay before a new call replaces one that ended. At least 1 ms.
    ///
    /// The new call opens at once only after a call on which the server accepted a chunk, and
    /// which did not end on a message the server can't accept
    /// ([`WriteStreamError::PoisonMessage`]) or on a refused token ([`WriteStreamError::Auth`]).
    /// An accepted schema declaration does not count as a chunk, and neither does a rejected
    /// chunk.
    ///
    /// After every other call the stream waits: this long the first time, and twice as long
    /// each time after that, up to `reconnect_backoff_max`. The delay goes back to this value
    /// when the server next accepts a chunk.
    pub reconnect_backoff_initial: Duration,
    /// The longest delay between two calls. Not below `reconnect_backoff_initial`.
    pub reconnect_backoff_max: Duration,
    /// Timeout for one attempt to establish the connection, TLS handshake included. At least
    /// 1 ms.
    pub connect_timeout: Duration,
    /// Compression of request messages. Off by default.
    pub compression: WriteStreamCompression,
}

impl Default for WriteStreamOpts {
    fn default() -> Self {
        Self {
            streams: 4,
            max_in_flight_messages: 4,
            target_chunk_bytes: 1024 * 1024,
            max_in_flight_bytes: 64 * 1024 * 1024,
            liveness_timeout: Duration::from_secs(30),
            reconnect_backoff_initial: Duration::from_millis(100),
            reconnect_backoff_max: Duration::from_secs(10),
            connect_timeout: Duration::from_secs(5),
            compression: WriteStreamCompression::None,
        }
    }
}

impl WriteStreamOpts {
    /// Sets [`streams`](Self::streams): how many streams the pool has, which also bounds how
    /// many channels it can hold. Zero, or more than 64, is an error when the stream is built.
    pub fn with_streams(mut self, streams: usize) -> Self {
        self.streams = streams;
        self
    }

    /// Sets [`max_in_flight_messages`](Self::max_in_flight_messages): the messages sent and not
    /// yet answered, per stream. Zero is an error when the stream is built.
    pub fn with_max_in_flight_messages(mut self, max_in_flight_messages: usize) -> Self {
        self.max_in_flight_messages = max_in_flight_messages;
        self
    }

    /// Sets [`target_chunk_bytes`](Self::target_chunk_bytes): the encoded size a chunk is
    /// filled to. Zero, or more than 50 MiB, is an error when the stream is built.
    pub fn with_target_chunk_bytes(mut self, target_chunk_bytes: usize) -> Self {
        self.target_chunk_bytes = target_chunk_bytes;
        self
    }

    /// Sets [`max_in_flight_bytes`](Self::max_in_flight_bytes): the budget for chunks that are
    /// not answered yet. Zero is an error when the stream is built.
    pub fn with_max_in_flight_bytes(mut self, max_in_flight_bytes: usize) -> Self {
        self.max_in_flight_bytes = max_in_flight_bytes;
        self
    }

    /// Sets [`liveness_timeout`](Self::liveness_timeout): how long a stream's oldest unanswered
    /// message may wait before its call is replaced. Less than 1 ms is an error when the stream
    /// is built.
    pub fn with_liveness_timeout(mut self, liveness_timeout: Duration) -> Self {
        self.liveness_timeout = liveness_timeout;
        self
    }

    /// Sets [`reconnect_backoff_initial`](Self::reconnect_backoff_initial) and
    /// [`reconnect_backoff_max`](Self::reconnect_backoff_max). An `initial` under 1 ms, or a
    /// `max` under `initial`, is an error when the stream is built.
    pub fn with_reconnect_backoff(mut self, initial: Duration, max: Duration) -> Self {
        self.reconnect_backoff_initial = initial;
        self.reconnect_backoff_max = max;
        self
    }

    /// Sets [`connect_timeout`](Self::connect_timeout): the limit on one attempt to connect.
    /// Less than 1 ms is an error when the stream is built.
    pub fn with_connect_timeout(mut self, connect_timeout: Duration) -> Self {
        self.connect_timeout = connect_timeout;
        self
    }

    /// Sets [`compression`](Self::compression) of request messages.
    pub fn with_compression(mut self, compression: WriteStreamCompression) -> Self {
        self.compression = compression;
        self
    }

    /// Returns what is wrong with these options, if anything.
    pub(crate) fn validate(&self) -> Result<(), &'static str> {
        if self.streams == 0 {
            return Err("write_stream.streams must be greater than zero");
        }
        if self.streams > MAX_STREAMS {
            return Err("write_stream.streams must not exceed 64");
        }
        if self.max_in_flight_messages == 0 {
            return Err("write_stream.max_in_flight_messages must be greater than zero");
        }
        if self.target_chunk_bytes == 0 {
            return Err("write_stream.target_chunk_bytes must be greater than zero");
        }
        if self.target_chunk_bytes > MAX_MESSAGE_BYTES {
            return Err("write_stream.target_chunk_bytes must not exceed the 50 MiB message cap");
        }
        if self.max_in_flight_bytes == 0 {
            return Err("write_stream.max_in_flight_bytes must be greater than zero");
        }
        // A zero here is not a fast setting, it is a stream that can never deliver: every call
        // is cancelled as soon as a message is in flight, or reconnects without ever waiting.
        if self.liveness_timeout < MIN_DURATION {
            return Err("write_stream.liveness_timeout must be at least 1 ms");
        }
        if self.reconnect_backoff_initial < MIN_DURATION {
            return Err("write_stream.reconnect_backoff_initial must be at least 1 ms");
        }
        if self.reconnect_backoff_max < self.reconnect_backoff_initial {
            return Err(
                "write_stream.reconnect_backoff_max must not be below reconnect_backoff_initial",
            );
        }
        if self.connect_timeout < MIN_DURATION {
            return Err("write_stream.connect_timeout must be at least 1 ms");
        }
        Ok(())
    }
}

/// Why the v2 transport dropped points or lost a stream.
///
/// Reported to listeners through
/// [`NominalStreamListener::on_write_stream_event`](crate::listener::NominalStreamListener::on_write_stream_event).
/// Server statuses are carried as text (`"CODE: message"`).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum WriteStreamError {
    /// Points can't be sent because they break a channel-writer limit. Found on the client,
    /// before sending.
    ///
    /// A point is dropped on its own when it has no timestamp, when its timestamp does not fit
    /// in int64 nanoseconds since the epoch (1677-09-21 to 2262-04-11) or has nanos outside
    /// 0 to 999,999,999, when its string or struct value is over 65,536 bytes, when its array
    /// has more than 999 elements, or when a string in its array is over 256 bytes.
    ///
    /// A channel loses all of its points, on every flush, when its name is empty or over 512
    /// characters, when it has more than 64 tags, or when a tag has an empty name, a name over
    /// 256 bytes or a value over 4096 bytes. Every channel does when the dataset rid is not of
    /// the form `ri.catalog.<instance>.dataset.<id>` or is over 256 bytes.
    #[error("value exceeds a channel-writer limit: {0}")]
    LimitExceeded(String),
    /// A new channel would push its stream over the per-stream schema budget (1000 schemas or
    /// 8 MiB of schema data). All of the channel's points are dropped, on every flush, for the
    /// life of the stream. Build the stream with more [`WriteStreamOpts::streams`]; the docs of
    /// that field say how many.
    #[error(
        "stream {stream_index} has no room for another schema ({schemas} schemas, \
         {schema_bytes} bytes); raise the number of streams"
    )]
    SchemaBudgetExhausted {
        stream_index: usize,
        schemas: usize,
        schema_bytes: usize,
    },
    /// The server answered a chunk with `Rejected`, and a status other than `UNAUTHENTICATED`
    /// or `PERMISSION_DENIED`. The whole chunk is dropped, whatever that status is, and is not
    /// sent again.
    ///
    /// A `Rejected` with one of those two codes is about the token and drops nothing: see
    /// [`Auth`](Self::Auth).
    #[error("the server rejected a chunk: {0}")]
    Rejected(String),
    /// The server refused a schema: it answered the declaration of that one schema with
    /// `Rejected`, or ended the call on it.
    ///
    /// Every chunk the stream holds at that moment that uses the schema is dropped, with the
    /// points of every channel in it. What happens next depends on the status:
    ///
    /// - `UNAVAILABLE`, `INTERNAL`, `UNKNOWN`, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`,
    ///   `ABORTED`, `CANCELLED`, or no status at all: the server could not take the schema just
    ///   now. A chunk that arrives later declares it again.
    /// - Any other status, and a call that ended on the declaration with `INVALID_ARGUMENT`:
    ///   the server's verdict on the schema itself, such as a channel that exists with another
    ///   type. The schema is refused for the life of the
    ///   [`NominalDatasetStream`](crate::stream::NominalDatasetStream) and never declared
    ///   again. Chunks already built with it are dropped whole as they reach their stream.
    ///   From the next flush on, the channel's points are dropped on the client before they
    ///   are built into a chunk, with this error and on every flush. The points of other
    ///   channels are then no longer dropped with them.
    ///
    /// `UNAUTHENTICATED` and `PERMISSION_DENIED` refuse no schema: see [`Auth`](Self::Auth).
    ///
    /// A refused declaration of several schemas drops nothing: its schemas are declared again
    /// one per message, to find the one the server refuses.
    #[error("the server rejected a schema declaration: {0}")]
    DeclarationRejected(String),
    /// A call ended on a chunk the server will never accept: with `INVALID_ARGUMENT`, or with
    /// `RESOURCE_EXHAUSTED` and a gRPC runtime's own words for an oversized message, which are
    /// a description that contains `message exceeds maximum size` or `received message larger
    /// than max`. The oldest unanswered chunk is dropped and not replayed. The rest are, on a
    /// new call that always waits for the reconnect backoff first.
    ///
    /// A `RESOURCE_EXHAUSTED` in any other words drops nothing: see
    /// [`StreamEnded`](Self::StreamEnded). When the oldest unanswered message is a schema
    /// declaration and not a chunk, its schema is refused instead: see
    /// [`DeclarationRejected`](Self::DeclarationRejected).
    #[error("the stream ended on a message the server can't accept, so it was dropped: {0}")]
    PoisonMessage(String),
    /// The server refused the token: a call ended with `UNAUTHENTICATED` or `PERMISSION_DENIED`,
    /// or the server answered a message with `Rejected` and one of those codes, which ends the
    /// call the same way. Nothing is dropped. The token is fixed, so the stream reconnects with
    /// the same one, always after the reconnect backoff, and replays everything unanswered.
    #[error("authentication failed: {0}")]
    Auth(String),
    /// In a [`StreamError`](crate::listener::WriteStreamEvent::StreamError): a call ended
    /// abnormally, and the client reconnects and replays what was not answered. That is a call
    /// that ended before the server answered anything on it (which includes a connection that
    /// could not be made), one that ended with a status that is not routine, and one on which
    /// the server answered out of order.
    ///
    /// Routine ends are not reported at all. Once the server has answered something on a call,
    /// these are routine: `UNAVAILABLE`, a clean close, and `RESOURCE_EXHAUSTED` in any words
    /// but a gRPC runtime's own for an oversized message (see
    /// [`PoisonMessage`](Self::PoisonMessage)), which is taken to be the call's maximum
    /// lifetime.
    ///
    /// In a [`PointsDropped`](crate::listener::WriteStreamEvent::PointsDropped): the task of
    /// the chunk's stream stopped, for example because its runtime shut down, so the chunk can
    /// never be answered.
    #[error("the stream ended: {0}")]
    StreamEnded(String),
    /// No answer for a stream's oldest unanswered message within
    /// [`WriteStreamOpts::liveness_timeout`] of its send or of the stream's last answer,
    /// whichever is later. The call is cancelled and everything unanswered is replayed.
    #[error("no response within {0:?}; the stream is treated as dead")]
    LivenessTimeout(Duration),
}

// ---------------------------------------------------------------------------------------------
// Server limits. Sources: the proto's buf.validate rules (bundled with nominal-api-proto under
// definitions/protos/nominal/protos/channel_writer/v2/nominal_channel_writer.proto) and
// channel-writer's SchemaRegistry.
// ---------------------------------------------------------------------------------------------

/// The server's cap on one decompressed gRPC message.
pub(crate) const MAX_MESSAGE_BYTES: usize = 50 * 1024 * 1024;
/// Values per column in one `ChannelData`.
pub(crate) const MAX_VALUES_PER_COLUMN: usize = 50_000;
/// `ChannelData` entries per `WriteChunk`.
pub(crate) const MAX_CHANNELS_PER_CHUNK: usize = 10_000;
/// `Schema` entries per `DeclareSchemas`.
pub(crate) const MAX_SCHEMAS_PER_DECLARE: usize = 100;
/// Schemas one stream may declare over its life. There is no undeclare.
pub(crate) const MAX_SCHEMAS_PER_STREAM: usize = 1000;
/// Encoded schema bytes one stream may declare over its life.
pub(crate) const MAX_SCHEMA_BYTES_PER_STREAM: usize = 8 * 1024 * 1024;

/// The most streams one pool may open. All of a pool's calls share one HTTP/2 connection, and
/// an ingress caps the calls open on a connection (nginx defaults to 128).
pub(crate) const MAX_STREAMS: usize = 64;
/// The shortest timeout or backoff the options accept.
const MIN_DURATION: Duration = Duration::from_millis(1);

// ---------------------------------------------------------------------------------------------
// Contract between the chunk builder, the pool and the sessions.
// ---------------------------------------------------------------------------------------------

pub(crate) type SchemaId = u32;

/// What identifies a schema: channel name, tags and type. The unit is not part of the key.
///
/// A channel pushed with a second type gets a second schema, not a type mismatch.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct SchemaKey {
    pub descriptor: ChannelDescriptor,
    pub channel_type: ChannelType,
}

/// A schema registered on the client. Its id is unique within the pool, and it is pinned to one
/// stream for the life of the pool, so a channel's data arrives in order.
#[derive(Debug)]
pub(crate) struct SchemaEntry {
    pub id: SchemaId,
    pub key: SchemaKey,
    /// The stream this schema is pinned to, in `0..streams`.
    pub stream_index: usize,
    /// The declaration to send. `schema_id`, `dataset_rid`, `channel`, `tags` and `type` are
    /// set; `unit` and `session_name` are left unset in this pass.
    pub proto: Schema,
    /// `proto.encoded_len()`, counted against the stream's schema byte budget.
    pub encoded_len: usize,
    /// Set once the server has refused this schema for good. See [`SchemaEntry::refuse`].
    pub refusal: OnceLock<String>,
}

impl SchemaEntry {
    /// Records that the server refused this schema's declaration, and that asking again will
    /// not help (the channel exists with another type, the schema is invalid).
    ///
    /// The session calls this when a declaration of this schema alone is refused. From then on
    /// the chunk builder refuses the key's points before they are packed, so they no longer
    /// take the other channels of their chunk down with them. Only the first reason is kept.
    pub fn refuse(&self, reason: &str) {
        let _ = self.refusal.set(reason.to_owned());
    }

    /// Why the server refused this schema for good, if it did.
    pub fn refusal(&self) -> Option<&str> {
        self.refusal.get().map(String::as_str)
    }
}

/// One `ChannelData` of a built chunk.
#[derive(Debug, Clone)]
pub(crate) struct ChunkChannel {
    pub schema: Arc<SchemaEntry>,
    pub points: usize,
}

/// One `WriteChunk`, encoded once on the builder's thread. All of its channels are pinned to
/// `stream_index` and belong to one dataset. No schema id appears twice.
#[derive(Debug, Clone)]
pub(crate) struct BuiltChunk {
    pub stream_index: usize,
    /// The prost-encoded `WriteChunk`. Cloning is a reference-count bump, so replay is free.
    pub encoded: Bytes,
    /// One entry per `ChannelData`, in the chunk's order.
    pub channels: Vec<ChunkChannel>,
    /// Total points in the chunk: the sum of `channels[..].points`.
    pub points: usize,
}

impl BuiltChunk {
    /// Bytes this chunk holds of the global byte budget.
    pub fn budget_bytes(&self) -> usize {
        self.encoded.len()
    }

    /// Point counts per channel, for reporting a dropped chunk.
    pub fn channel_points(&self) -> Vec<(ChannelDescriptor, usize)> {
        self.channels
            .iter()
            .map(|c| (c.schema.key.descriptor.clone(), c.points))
            .collect()
    }
}

/// A chunk on its way from the pool to a session.
///
/// A built chunk must reach [`Accounting`] exactly once, or the stream's shutdown waits for it
/// forever. Between the pool and a session nobody is watching it: the session may stop (its
/// task is aborted, its runtime shuts down, it panics) while a batch thread is in the middle
/// of handing a chunk over. So the chunk travels in this wrapper. The session takes it out
/// with [`into_chunk`](Self::into_chunk) and is responsible for it from then on. A
/// `QueuedChunk` dropped anywhere else, such as in a queue nobody reads any more, reports its
/// chunk as dropped.
///
/// For that to happen the queue itself has to be freed, so the pool lets go of a session's
/// sender as soon as it sees the session's receiver closed.
#[derive(Debug)]
#[must_use = "a queued chunk is reported as dropped unless a session takes it"]
pub(crate) struct QueuedChunk {
    chunk: Option<BuiltChunk>,
    accounting: Arc<Accounting>,
}

impl QueuedChunk {
    pub fn new(chunk: BuiltChunk, accounting: Arc<Accounting>) -> Self {
        Self {
            chunk: Some(chunk),
            accounting,
        }
    }

    /// Takes the chunk out. The caller now owes [`Accounting`] its resolution.
    pub fn into_chunk(mut self) -> BuiltChunk {
        self.chunk
            .take()
            .expect("the chunk is only taken by into_chunk or drop")
    }
}

impl Drop for QueuedChunk {
    fn drop(&mut self) {
        if let Some(chunk) = self.chunk.take() {
            self.accounting.chunk_dropped(
                &chunk,
                &WriteStreamError::StreamEnded(
                    "the stream's task stopped before it took the chunk".to_string(),
                ),
            );
        }
    }
}

/// The payload of a `WriteStreamRequest`, already encoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OutboundBody {
    /// A prost-encoded `DeclareSchemas`.
    DeclareSchemas(Bytes),
    /// A prost-encoded `WriteChunk`.
    Chunk(Bytes),
}

/// A `WriteStreamRequest` whose payload was encoded ahead of time.
///
/// The transport writes it to the wire with [`OutboundMessage::encode`] instead of building and
/// encoding a `WriteStreamRequest`, so a chunk is encoded once however often it is replayed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutboundMessage {
    pub sequence_number: u64,
    pub body: OutboundBody,
}

const SEQUENCE_NUMBER_TAG: u32 = 1;
const DECLARE_SCHEMAS_TAG: u32 = 2;
const CHUNK_TAG: u32 = 3;

impl OutboundMessage {
    fn body_parts(&self) -> (u32, &Bytes) {
        match &self.body {
            OutboundBody::DeclareSchemas(bytes) => (DECLARE_SCHEMAS_TAG, bytes),
            OutboundBody::Chunk(bytes) => (CHUNK_TAG, bytes),
        }
    }

    /// The length of the encoded `WriteStreamRequest`.
    pub fn encoded_len(&self) -> usize {
        let (tag, bytes) = self.body_parts();
        let sequence_number = if self.sequence_number == 0 {
            0
        } else {
            key_len(SEQUENCE_NUMBER_TAG) + encoded_len_varint(self.sequence_number)
        };
        sequence_number + key_len(tag) + encoded_len_varint(bytes.len() as u64) + bytes.len()
    }

    /// Writes the bytes of the equivalent `WriteStreamRequest`.
    pub fn encode(&self, buf: &mut impl BufMut) {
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

/// The responses of one `WriteStream` call.
///
/// It yields `Ok` for each response. It ends with `None` after a clean close, or with one
/// `Err(status)` when the call fails, including when the connection can't be made at all.
pub(crate) type ResponseStream =
    Pin<Box<dyn Stream<Item = Result<WriteStreamResponse, tonic::Status>> + Send + 'static>>;

/// Opens `WriteStream` calls. Implemented by the tonic transport and by the in-memory test
/// server.
pub(crate) trait StreamConnector: Send + Sync + 'static {
    /// Opens one call. It returns at once and connects in the background.
    ///
    /// Messages received on `requests` are written to the call in order. Dropping the sender
    /// half-closes the call. Dropping the returned stream cancels it.
    ///
    /// The server sends response headers only with its first response, so the caller must be
    /// able to send before it has seen anything from the returned stream.
    fn open(&self, requests: tokio::sync::mpsc::Receiver<OutboundMessage>) -> ResponseStream;
}

pub(crate) use accounting::Accounting;
pub(crate) use budget::ByteBudget;
pub(crate) use metrics::WriteStreamMetrics;
pub(crate) use pool::WriteStreamPool;
pub(crate) use transport::TonicConnector;

#[cfg(test)]
mod contract_tests {
    use nominal_api::tonic::nominal::channel_writer::v2::write_stream_request::Request;
    use nominal_api::tonic::nominal::channel_writer::v2::ChannelData;
    use nominal_api::tonic::nominal::channel_writer::v2::DeclareSchemas;
    use nominal_api::tonic::nominal::channel_writer::v2::WriteChunk;
    use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamRequest;
    use prost::Message;

    use super::*;

    #[test]
    fn transport_names_round_trip() {
        for transport in [Transport::V1Http, Transport::V2Grpc] {
            assert_eq!(transport.as_str().parse::<Transport>(), Ok(transport));
        }
        assert!("grpc".parse::<Transport>().is_err());
        assert_eq!(Transport::default(), Transport::V1Http);
    }

    #[test]
    fn default_opts_are_valid() {
        assert_eq!(WriteStreamOpts::default().validate(), Ok(()));
        assert!(WriteStreamOpts::default()
            .with_streams(0)
            .validate()
            .is_err());
    }

    #[test]
    fn options_that_could_never_deliver_are_refused() {
        let ms = Duration::from_millis;
        let refused = [
            WriteStreamOpts::default().with_streams(MAX_STREAMS + 1),
            WriteStreamOpts::default().with_liveness_timeout(Duration::ZERO),
            WriteStreamOpts::default().with_reconnect_backoff(Duration::ZERO, ms(10)),
            WriteStreamOpts::default().with_reconnect_backoff(ms(10), ms(9)),
            WriteStreamOpts::default().with_connect_timeout(Duration::ZERO),
        ];
        for opts in refused {
            assert!(opts.validate().is_err(), "{opts:?} should be refused");
        }

        let accepted = [
            WriteStreamOpts::default().with_streams(MAX_STREAMS),
            WriteStreamOpts::default().with_liveness_timeout(ms(1)),
            WriteStreamOpts::default().with_reconnect_backoff(ms(1), ms(1)),
            WriteStreamOpts::default().with_connect_timeout(ms(1)),
        ];
        for opts in accepted {
            assert_eq!(opts.validate(), Ok(()), "{opts:?} should be accepted");
        }
    }

    #[test]
    fn a_schema_keeps_the_first_reason_it_was_refused_for() {
        let entry = SchemaEntry {
            id: 1,
            key: SchemaKey {
                descriptor: ChannelDescriptor::new("a"),
                channel_type: ChannelType::Double,
            },
            stream_index: 0,
            proto: Schema::default(),
            encoded_len: 0,
            refusal: Default::default(),
        };
        assert_eq!(entry.refusal(), None);
        entry.refuse("exists with another type");
        entry.refuse("something else");
        assert_eq!(entry.refusal(), Some("exists with another type"));
    }

    #[test]
    fn outbound_chunk_encodes_as_write_stream_request() {
        let chunk = WriteChunk {
            channels: vec![ChannelData {
                schema_id: 7,
                data: None,
            }],
        };
        let message = OutboundMessage {
            sequence_number: 300,
            body: OutboundBody::Chunk(Bytes::from(chunk.encode_to_vec())),
        };
        let mut buf = Vec::new();
        message.encode(&mut buf);
        assert_eq!(buf.len(), message.encoded_len());

        let expected = WriteStreamRequest {
            sequence_number: 300,
            request: Some(Request::Chunk(chunk)),
        };
        assert_eq!(
            WriteStreamRequest::decode(buf.as_slice()).unwrap(),
            expected
        );
        assert_eq!(buf, expected.encode_to_vec());
    }

    #[test]
    fn outbound_declaration_encodes_as_write_stream_request() {
        let declare = DeclareSchemas {
            schemas: vec![Schema {
                schema_id: 1,
                dataset_rid: "ri.catalog.main.dataset.1".to_string(),
                channel: "a".to_string(),
                r#type: ChannelType::Double as i32,
                ..Default::default()
            }],
        };
        let message = OutboundMessage {
            sequence_number: 1,
            body: OutboundBody::DeclareSchemas(Bytes::from(declare.encode_to_vec())),
        };
        let mut buf = Vec::new();
        message.encode(&mut buf);
        assert_eq!(buf.len(), message.encoded_len());

        let expected = WriteStreamRequest {
            sequence_number: 1,
            request: Some(Request::DeclareSchemas(declare)),
        };
        assert_eq!(
            WriteStreamRequest::decode(buf.as_slice()).unwrap(),
            expected
        );
    }
}

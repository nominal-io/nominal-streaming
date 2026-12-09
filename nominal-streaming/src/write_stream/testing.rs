//! An in-memory stand-in for channel-writer's `WriteStream`, for tests.
//!
//! [`FakeChannelWriter`] is a [`StreamConnector`] whose calls behave like the server's
//! `WriteStreamSession` and `SchemaRegistry`:
//!
//! - One message at a time per call: it answers a message before it looks at the next one. What
//!   the client sends meanwhile waits in a buffer, as it does in the real transport (see
//!   [`FakeChannelWriter::set_read_ahead`]).
//! - A sequence number that does not increase is answered with `Rejected`.
//! - Each call has its own schema registry. A declaration is applied whole or not at all. It is
//!   `Rejected` when an id is already declared on the call or appears twice in the declaration
//!   (`SCHEMA_ID_IN_USE`), or when it would exceed the call's schema budget.
//! - A chunk is `Rejected`, and nothing of it is written, when it repeats a schema id, uses an
//!   undeclared one, or carries values of another type than declared.
//! - A message that breaks one of the proto's validation rules ends the call with
//!   `INVALID_ARGUMENT` and no answer. Only the rules listed at [`validation_error`] are checked.
//! - A scripted end (lifetime expiry, drain) is sent right after a response, like the server's.
//! - When the client half-closes, the call ends cleanly.
//!
//! Accepted points are recorded per channel, so a test can check that every point arrived, count
//! duplicates and check the order. Faults are scripted with the `fail_*`, `end_*`, `reject_*`,
//! `stall_*` and `lose_*` methods, or at random with [`Chaos`].
//!
//! ```ignore
//! let server = FakeChannelWriter::new();
//! server.end_calls_after(1, 3, End::Status(lifetime_expired()));
//! let connector: Arc<dyn StreamConnector> = Arc::new(server.clone());
//! // ... run sessions or a pool against `connector` ...
//! assert_eq!(server.timestamps(&ChannelDescriptor::new("a")), vec![1, 2, 3]);
//! ```
//!
//! [`ManualConnector`] hands both ends of each call to the test instead, for cases that need a
//! server no real one would be: answers out of order, several sequence numbers in one `Accepted`,
//! or a transport that stops taking requests.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::error::Error;
use std::fmt;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use futures::Stream;
use nominal_api::tonic::google::protobuf::Timestamp;
use nominal_api::tonic::google::rpc::Status as RpcStatus;
use nominal_api::tonic::io::nominal::scout::api::proto::WriteRequestNominal;
use nominal_api::tonic::nominal::channel_writer::v2::channel_data::Data;
use nominal_api::tonic::nominal::channel_writer::v2::values;
use nominal_api::tonic::nominal::channel_writer::v2::write_stream_request::Request;
use nominal_api::tonic::nominal::channel_writer::v2::write_stream_response::Response;
use nominal_api::tonic::nominal::channel_writer::v2::Accepted;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelData;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;
use nominal_api::tonic::nominal::channel_writer::v2::DeclareSchemas;
use nominal_api::tonic::nominal::channel_writer::v2::Doubles;
use nominal_api::tonic::nominal::channel_writer::v2::PointData;
use nominal_api::tonic::nominal::channel_writer::v2::Rejected;
use nominal_api::tonic::nominal::channel_writer::v2::Schema;
use nominal_api::tonic::nominal::channel_writer::v2::Values;
use nominal_api::tonic::nominal::channel_writer::v2::WriteChunk;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamRequest;
use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamResponse;
use nominal_api::tonic::nominal::domains::v1::axis_values::Domain;
use nominal_api::tonic::nominal::domains::v1::AxisValues;
use nominal_api::tonic::nominal::domains::v1::TimeAxisValues;
use parking_lot::Mutex;
use prost::Message;
use tokio::sync::mpsc;
use tonic::Code;
use tonic::Status;

use crate::listener::NominalStreamListener;
use crate::listener::WriteStreamEvent;
use crate::types::ChannelDescriptor;
use crate::write_stream::BuiltChunk;
use crate::write_stream::ChunkChannel;
use crate::write_stream::OutboundMessage;
use crate::write_stream::ResponseStream;
use crate::write_stream::SchemaEntry;
use crate::write_stream::SchemaId;
use crate::write_stream::SchemaKey;
use crate::write_stream::StreamConnector;
use crate::write_stream::WriteStreamError;
use crate::write_stream::MAX_CHANNELS_PER_CHUNK;
use crate::write_stream::MAX_SCHEMAS_PER_DECLARE;
use crate::write_stream::MAX_SCHEMAS_PER_STREAM;
use crate::write_stream::MAX_SCHEMA_BYTES_PER_STREAM;

/// The dataset every schema made by [`schema_entry`] belongs to.
pub(crate) const TEST_DATASET_RID: &str = "ri.catalog.main.dataset.write-stream-test";

type ChunkPredicate = Arc<dyn Fn(&WriteChunk) -> bool + Send + Sync>;
type DeclarationPredicate = Arc<dyn Fn(&DeclareSchemas) -> bool + Send + Sync>;
type ResponseItem = Result<WriteStreamResponse, Status>;

// ---------------------------------------------------------------------------------------------
// Statuses the real server and its gRPC runtime end a call with.
// ---------------------------------------------------------------------------------------------

/// What the server ends a call with when it reaches its maximum lifetime.
pub(crate) fn lifetime_expired() -> Status {
    Status::resource_exhausted("The stream reached its maximum lifetime; open a new stream")
}

/// What the server ends a call with, and refuses new calls with, while it shuts down.
pub(crate) fn shutting_down() -> Status {
    Status::unavailable("The server is shutting down; open a new stream")
}

/// What grpc-java ends a call with when a message is over the server's size limit.
pub(crate) fn message_too_large() -> Status {
    Status::resource_exhausted("gRPC message exceeds maximum size 52428800: 60000000")
}

// ---------------------------------------------------------------------------------------------
// Builders for the session's input.
// ---------------------------------------------------------------------------------------------

/// A schema for a channel without tags, pinned to stream 0, as the client's registry makes one.
pub(crate) fn schema_entry(
    id: SchemaId,
    name: &str,
    channel_type: ChannelType,
) -> Arc<SchemaEntry> {
    let proto = Schema {
        schema_id: id,
        dataset_rid: TEST_DATASET_RID.to_string(),
        channel: name.to_string(),
        r#type: channel_type as i32,
        ..Default::default()
    };
    Arc::new(SchemaEntry {
        id,
        key: SchemaKey {
            descriptor: ChannelDescriptor::new(name),
            channel_type,
        },
        stream_index: 0,
        refusal: Default::default(),
        proto,
    })
}

/// One column of double points at the given timestamps (unix nanoseconds), for `schema_id`.
pub(crate) fn double_column(schema_id: SchemaId, timestamps: &[i64]) -> ChannelData {
    ChannelData {
        schema_id,
        data: Some(Data::Points(PointData {
            axes: Some(AxisValues {
                domain: Some(Domain::Time(TimeAxisValues {
                    timestamps: timestamps
                        .iter()
                        .map(|nanos| Timestamp {
                            seconds: nanos.div_euclid(1_000_000_000),
                            nanos: nanos.rem_euclid(1_000_000_000) as i32,
                        })
                        .collect(),
                })),
            }),
            values: Some(Values {
                values: Some(values::Values::Doubles(Doubles {
                    values: timestamps.iter().map(|nanos| *nanos as f64).collect(),
                })),
            }),
        })),
    }
}

/// A chunk for stream 0 with one column of double points per `(schema, timestamps)`.
pub(crate) fn double_chunk(columns: &[(&Arc<SchemaEntry>, &[i64])]) -> BuiltChunk {
    let chunk = WriteChunk {
        channels: columns
            .iter()
            .map(|(schema, timestamps)| double_column(schema.id, timestamps))
            .collect(),
    };
    BuiltChunk {
        stream_index: 0,
        encoded: Bytes::from(chunk.encode_to_vec()),
        channels: columns
            .iter()
            .map(|(schema, timestamps)| ChunkChannel {
                schema: Arc::clone(schema),
                points: timestamps.len(),
            })
            .collect(),
        points: columns.iter().map(|(_, timestamps)| timestamps.len()).sum(),
    }
}

/// The timestamps (unix nanoseconds) of every column of `chunk`, in order. For predicates.
pub(crate) fn chunk_timestamps(chunk: &WriteChunk) -> Vec<i64> {
    chunk.channels.iter().flat_map(column_timestamps).collect()
}

/// The request a session's outbound message decodes to on the server.
pub(crate) fn decode_request(message: &OutboundMessage) -> WriteStreamRequest {
    let mut buf = Vec::with_capacity(message.encoded_len());
    message.encode(&mut buf);
    WriteStreamRequest::decode(buf.as_slice()).expect("the session sent an undecodable request")
}

fn column_timestamps(column: &ChannelData) -> Vec<i64> {
    let timestamps: &[Timestamp] = match &column.data {
        Some(Data::Points(points)) => match points.axes.as_ref().and_then(|a| a.domain.as_ref()) {
            Some(Domain::Time(time)) => &time.timestamps,
            None => &[],
        },
        Some(Data::Logs(logs)) => match &logs.timestamps {
            Some(time) => &time.timestamps,
            None => &[],
        },
        None => &[],
    };
    timestamps
        .iter()
        .map(|t| t.seconds * 1_000_000_000 + i64::from(t.nanos))
        .collect()
}

/// The value of one point as the server decoded it.
///
/// Doubles are kept as their bits, so that a NaN equals itself and a test can require the exact
/// value back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PointValue {
    Double(u64),
    String(String),
    Int(i64),
    Uint64(u64),
    DoubleArray(Vec<u64>),
    StringArray(Vec<String>),
    Struct(String),
}

impl PointValue {
    pub fn double(value: f64) -> Self {
        Self::Double(value.to_bits())
    }

    pub fn double_array(values: &[f64]) -> Self {
        Self::DoubleArray(values.iter().map(|value| value.to_bits()).collect())
    }
}

/// The points of one column, in order: timestamp (unix nanoseconds) and value.
///
/// Panics if the column has another number of timestamps than of values, which the server's
/// validation refuses. Log columns have no values and give no points.
pub(crate) fn column_points(column: &ChannelData) -> Vec<(i64, PointValue)> {
    let Some(Data::Points(points)) = &column.data else {
        return Vec::new();
    };
    let values: Vec<PointValue> = match points.values.as_ref().and_then(|v| v.values.as_ref()) {
        Some(values::Values::Doubles(v)) => {
            v.values.iter().map(|x| PointValue::double(*x)).collect()
        }
        Some(values::Values::Strings(v)) => {
            v.values.iter().cloned().map(PointValue::String).collect()
        }
        Some(values::Values::Ints(v)) => v.values.iter().copied().map(PointValue::Int).collect(),
        Some(values::Values::Uint64s(v)) => {
            v.values.iter().copied().map(PointValue::Uint64).collect()
        }
        Some(values::Values::DoubleArrays(v)) => v
            .arrays
            .iter()
            .map(|array| PointValue::double_array(&array.values))
            .collect(),
        Some(values::Values::StringArrays(v)) => v
            .arrays
            .iter()
            .map(|array| PointValue::StringArray(array.values.clone()))
            .collect(),
        Some(values::Values::Structs(v)) => {
            v.values.iter().cloned().map(PointValue::Struct).collect()
        }
        None => Vec::new(),
    };
    let timestamps = column_timestamps(column);
    assert_eq!(
        timestamps.len(),
        values.len(),
        "a column must have as many timestamps as values"
    );
    timestamps.into_iter().zip(values).collect()
}

/// One column of a chunk the server accepted, with the schema it was declared under.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct WrittenColumn {
    /// The call the chunk arrived on: an index into [`FakeChannelWriter::calls`].
    pub call: usize,
    pub schema: Schema,
    pub data: ChannelData,
}

impl WrittenColumn {
    /// The channel the schema names, as the client describes it.
    pub fn channel(&self) -> ChannelDescriptor {
        descriptor(&self.schema)
    }

    /// The declared type. Panics on a number that is not a `ChannelType`, which the server's
    /// validation refuses.
    pub fn channel_type(&self) -> ChannelType {
        ChannelType::try_from(self.schema.r#type).expect("a declared schema has a defined type")
    }
}

// ---------------------------------------------------------------------------------------------
// A listener that records what the transport reports.
// ---------------------------------------------------------------------------------------------

/// One `PointsDropped` event.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DroppedPoints {
    pub error: WriteStreamError,
    pub channels: Vec<(ChannelDescriptor, usize)>,
}

/// Records every [`WriteStreamEvent`].
#[derive(Debug, Default)]
pub(crate) struct RecordingListener {
    // std's mutex, because a listener must be `RefUnwindSafe`.
    dropped: std::sync::Mutex<Vec<DroppedPoints>>,
    stream_errors: std::sync::Mutex<Vec<(usize, WriteStreamError)>>,
}

impl RecordingListener {
    pub fn dropped(&self) -> Vec<DroppedPoints> {
        self.dropped.lock().unwrap().clone()
    }

    pub fn stream_errors(&self) -> Vec<(usize, WriteStreamError)> {
        self.stream_errors.lock().unwrap().clone()
    }
}

impl NominalStreamListener for RecordingListener {
    fn on_error(&self, _error: &dyn Error, _request: &WriteRequestNominal) {}

    fn on_write_stream_event(&self, event: &WriteStreamEvent<'_>) {
        match event {
            WriteStreamEvent::PointsDropped { error, channels } => {
                self.dropped.lock().unwrap().push(DroppedPoints {
                    error: (*error).clone(),
                    channels: channels.to_vec(),
                });
            }
            WriteStreamEvent::StreamError {
                stream_index,
                error,
            } => {
                self.stream_errors
                    .lock()
                    .unwrap()
                    .push((*stream_index, (*error).clone()));
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// What the fake server saw.
// ---------------------------------------------------------------------------------------------

/// The payload of a message the server read, in short.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReceivedRequest {
    /// The schema ids declared, in order.
    DeclareSchemas(Vec<SchemaId>),
    /// The schema ids of the chunk's columns, in order, and its total points.
    Chunk {
        schema_ids: Vec<SchemaId>,
        points: usize,
    },
    /// Neither: the request oneof was not set.
    Empty,
}

/// What the server did with a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Accepted,
    Rejected(Code),
    /// The call ended on this message, without an answer and without a write.
    EndedCall(Code),
    /// The write was applied, and then the call ended without an answer.
    AckLost,
    /// The message was applied, and then the server went silent.
    Stalled,
}

/// One message the server read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Received {
    pub sequence_number: u64,
    pub request: ReceivedRequest,
    pub outcome: Outcome,
    /// How many messages the client had sent on this call when the answer to this one was
    /// handed to it. `None` if the client never took the answer.
    pub client_sent_when_answered: Option<usize>,
}

impl Received {
    pub fn is_declaration(&self) -> bool {
        matches!(self.request, ReceivedRequest::DeclareSchemas(_))
    }

    pub fn is_chunk(&self) -> bool {
        matches!(self.request, ReceivedRequest::Chunk { .. })
    }
}

/// How a call ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CallEnd {
    /// The call never opened: the first thing the client got was this status.
    FailedToOpen(Code),
    /// The server ended the call with this status.
    Status(Code),
    /// The server closed the call cleanly, on its own or after the client half-closed.
    Closed,
    /// The client dropped the response stream.
    Cancelled,
}

/// Everything the server saw of one call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct CallLog {
    /// The messages the server read, in order.
    pub messages: Vec<Received>,
    /// `None` while the call is open.
    pub end: Option<CallEnd>,
    /// Answers the client has taken.
    delivered: usize,
}

impl CallLog {
    pub fn sequence_numbers(&self) -> Vec<u64> {
        self.messages.iter().map(|m| m.sequence_number).collect()
    }

    pub fn declarations(&self) -> Vec<&Received> {
        self.messages
            .iter()
            .filter(|m| m.is_declaration())
            .collect()
    }

    pub fn chunks(&self) -> Vec<&Received> {
        self.messages.iter().filter(|m| m.is_chunk()).collect()
    }
}

// ---------------------------------------------------------------------------------------------
// Fault scripts.
// ---------------------------------------------------------------------------------------------

/// How the server ends a call.
#[derive(Debug, Clone)]
pub(crate) enum End {
    Status(Status),
    /// A clean close: the response stream just ends.
    Clean,
}

impl End {
    fn log(&self) -> CallEnd {
        match self {
            End::Status(status) => CallEnd::Status(status.code()),
            End::Clean => CallEnd::Closed,
        }
    }
}

/// Random faults, drawn from a seeded generator so that a run can be repeated.
///
/// Every field is a probability in `0.0..=1.0`, except the seed and the delay.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Chaos {
    pub seed: u64,
    /// Per call: it fails to open, with `UNAVAILABLE`.
    pub fail_open: f64,
    /// Per response: the call ends right after it, with lifetime expiry, drain, a clean close or
    /// `INTERNAL`.
    pub end_after_response: f64,
    /// Per accepted chunk: the call dies after the write and before the answer.
    pub lose_ack: f64,
    /// Per message: the server applies it and then goes silent.
    pub stall: f64,
    /// Per chunk: it is answered with `Rejected`.
    pub reject_chunk: f64,
    /// Per declaration: it is answered with `Rejected`.
    pub reject_declaration: f64,
    /// Per message: the call ends on it with `INVALID_ARGUMENT`, or with the oversized-message
    /// `RESOURCE_EXHAUSTED`, and no answer.
    pub poison: f64,
    /// Each answer is delayed by a random time up to this.
    pub max_response_delay: Duration,
}

/// A fault that applies to the next `calls_left` calls that open.
struct PerCall<T> {
    calls_left: usize,
    value: T,
}

impl<T: Clone> PerCall<T> {
    fn take(script: &mut Option<Self>) -> Option<T> {
        let per_call = script.as_mut()?;
        if per_call.calls_left == 0 {
            return None;
        }
        per_call.calls_left -= 1;
        Some(per_call.value.clone())
    }
}

#[derive(Default)]
struct Faults {
    open_failures: Option<PerCall<Status>>,
    end_after: Option<PerCall<(usize, End)>>,
    stall_after: Option<PerCall<usize>>,
    reject_every_chunk: Option<PerCall<Status>>,
    lose_acks: usize,
    response_delay: Duration,
    /// `None` is no limit.
    read_ahead: Option<usize>,
    reject_chunk: Option<(Status, ChunkPredicate)>,
    reject_declaration: Option<(Status, DeclarationPredicate)>,
    invalid_chunk: Option<ChunkPredicate>,
    invalid_declaration: Option<DeclarationPredicate>,
    oversized_chunk: Option<ChunkPredicate>,
    chaos: Option<Chaos>,
    rng: TestRng,
}

impl Faults {
    fn chance(&mut self, probability: impl Fn(&Chaos) -> f64) -> bool {
        match self.chaos.as_ref().map(probability) {
            Some(probability) => self.rng.chance(probability),
            None => false,
        }
    }

    fn response_delay(&mut self) -> Duration {
        let max = self.chaos.map_or(Duration::ZERO, |c| c.max_response_delay);
        if max.is_zero() {
            return self.response_delay;
        }
        let nanos = self.rng.below(max.as_nanos() as u64 + 1);
        self.response_delay + Duration::from_nanos(nanos)
    }
}

/// A small seeded generator (xorshift64*), so that a test with random input can be repeated.
#[derive(Debug, Clone)]
pub(crate) struct TestRng(u64);

impl Default for TestRng {
    fn default() -> Self {
        Self::new(0)
    }
}

impl TestRng {
    pub fn new(seed: u64) -> Self {
        // Spread the seed's bits, and keep away from zero, where xorshift stays.
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// A number in `0..bound`. `bound` must not be zero.
    pub fn below(&mut self, bound: u64) -> u64 {
        self.next_u64() % bound
    }

    /// `true` with the given probability.
    pub fn chance(&mut self, probability: f64) -> bool {
        // 53 random bits make a uniform float in [0, 1).
        probability > 0.0 && ((self.next_u64() >> 11) as f64) / ((1u64 << 53) as f64) < probability
    }
}

// ---------------------------------------------------------------------------------------------
// The fake server.
// ---------------------------------------------------------------------------------------------

#[derive(Default)]
struct State {
    calls: Vec<CallLog>,
    /// Accepted timestamps per channel, in the order they were written, duplicates included.
    accepted: HashMap<ChannelDescriptor, Vec<i64>>,
    /// Every column of every accepted chunk, in the order they were written.
    columns: Vec<WrittenColumn>,
    max_outstanding: usize,
    faults: Faults,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
}

/// The request half of one call: the client's queue, and the requests the transport has already
/// taken off it for the server to read later.
struct RequestQueue {
    inner: Mutex<QueueInner>,
}

struct QueueInner {
    /// `None` once the call is over, or when it never opened.
    receiver: Option<mpsc::Receiver<OutboundMessage>>,
    buffered: VecDeque<OutboundMessage>,
}

impl RequestQueue {
    fn new(receiver: Option<mpsc::Receiver<OutboundMessage>>) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(QueueInner {
                receiver,
                buffered: VecDeque::new(),
            }),
        })
    }

    /// Requests the client has sent and the server has not read.
    fn queued(&self) -> usize {
        let inner = self.inner.lock();
        inner.buffered.len() + inner.receiver.as_ref().map_or(0, |r| r.len())
    }

    /// The next request, in the order the client sent them. `None` once the client has dropped
    /// its sender and everything it sent has been read.
    async fn recv(&self) -> Option<OutboundMessage> {
        // The lock is taken per poll, not across the wait, so `queued` never blocks behind it.
        poll_fn(|cx| {
            let mut inner = self.inner.lock();
            if let Some(message) = inner.buffered.pop_front() {
                return Poll::Ready(Some(message));
            }
            match inner.receiver.as_mut() {
                Some(receiver) => receiver.poll_recv(cx),
                None => Poll::Ready(None),
            }
        })
        .await
    }

    /// Takes one request off the client's queue into the buffer, then returns. While `limit`
    /// requests are buffered, or once the client has dropped its sender, it waits forever.
    async fn read_ahead(&self, limit: usize) {
        let moved = poll_fn(|cx| {
            let mut inner = self.inner.lock();
            if inner.buffered.len() >= limit {
                return Poll::Ready(false);
            }
            let Some(receiver) = inner.receiver.as_mut() else {
                return Poll::Ready(false);
            };
            match receiver.poll_recv(cx) {
                Poll::Ready(Some(message)) => {
                    inner.buffered.push_back(message);
                    Poll::Ready(true)
                }
                Poll::Ready(None) => Poll::Ready(false),
                Poll::Pending => Poll::Pending,
            }
        })
        .await;
        if !moved {
            std::future::pending::<()>().await;
        }
    }

    /// Stops taking requests, as the transport does when a call is over.
    fn close(&self) {
        let mut inner = self.inner.lock();
        inner.receiver = None;
        inner.buffered.clear();
    }
}

/// An in-memory `WriteStream` server. Clones share one server.
///
/// See the [module documentation](self) for how it behaves.
#[derive(Clone, Default)]
pub(crate) struct FakeChannelWriter {
    shared: Arc<Shared>,
}

impl fmt::Debug for FakeChannelWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FakeChannelWriter")
            .field("calls_opened", &self.calls_opened())
            .finish()
    }
}

impl FakeChannelWriter {
    pub fn new() -> Self {
        Self::default()
    }

    // -- Faults ------------------------------------------------------------------------------

    /// The next `times` calls fail to open: the client gets `status` and nothing else.
    pub fn fail_opens(&self, times: usize, status: Status) {
        self.shared.state.lock().faults.open_failures = Some(PerCall {
            calls_left: times,
            value: status,
        });
    }

    /// Each of the next `times` calls that open ends with `end` right after its `responses`-th
    /// response. The server ends a call the same way on lifetime expiry and on drain.
    pub fn end_calls_after(&self, times: usize, responses: usize, end: End) {
        self.shared.state.lock().faults.end_after = Some(PerCall {
            calls_left: times,
            value: (responses, end),
        });
    }

    /// Each of the next `times` calls that open goes silent after `responses` responses: it
    /// applies one more message, so a chunk is written, and then neither answers nor reads.
    pub fn stall_calls(&self, times: usize, responses: usize) {
        self.shared.state.lock().faults.stall_after = Some(PerCall {
            calls_left: times,
            value: responses,
        });
    }

    /// Each of the next `times` calls that open answers every chunk with `Rejected` carrying
    /// `status`, for as long as the call lives, and writes none of them. Declarations are
    /// accepted. This is a server that does not take the call's token: RFC §8 Q6, a token that
    /// "fails every chunk until the client reconnects".
    pub fn reject_every_chunk_of_calls(&self, times: usize, status: Status) {
        self.shared.state.lock().faults.reject_every_chunk = Some(PerCall {
            calls_left: times,
            value: status,
        });
    }

    /// For the next `times` accepted chunks, the write is recorded and then the call ends with
    /// `UNAVAILABLE` before the answer, so a replay writes the chunk twice.
    pub fn lose_acks(&self, times: usize) {
        self.shared.state.lock().faults.lose_acks = times;
    }

    /// Waits this long before each answer.
    pub fn set_response_delay(&self, delay: Duration) {
        self.shared.state.lock().faults.response_delay = delay;
    }

    /// Limits how many requests the transport takes off the client's queue ahead of the server
    /// reading them, on calls opened from now on. Without a limit, which is the default,
    /// whatever the client sends while the server is busy waits in the server's buffers, as
    /// small messages do. Zero leaves a request in the client's queue until the server is ready
    /// for it, as when HTTP/2 flow control is full.
    pub fn set_read_ahead(&self, messages: usize) {
        self.shared.state.lock().faults.read_ahead = Some(messages);
    }

    /// Chunks matching `predicate` are answered with `Rejected` carrying `status`.
    pub fn reject_chunks_when(
        &self,
        status: Status,
        predicate: impl Fn(&WriteChunk) -> bool + Send + Sync + 'static,
    ) {
        self.shared.state.lock().faults.reject_chunk = Some((status, Arc::new(predicate)));
    }

    /// Declarations matching `predicate` are answered with `Rejected` carrying `status`.
    pub fn reject_declarations_when(
        &self,
        status: Status,
        predicate: impl Fn(&DeclareSchemas) -> bool + Send + Sync + 'static,
    ) {
        self.shared.state.lock().faults.reject_declaration = Some((status, Arc::new(predicate)));
    }

    /// Chunks matching `predicate` fail validation: the call ends with `INVALID_ARGUMENT`, with
    /// no answer and no write.
    pub fn fail_validation_of_chunks_when(
        &self,
        predicate: impl Fn(&WriteChunk) -> bool + Send + Sync + 'static,
    ) {
        self.shared.state.lock().faults.invalid_chunk = Some(Arc::new(predicate));
    }

    /// Declarations matching `predicate` fail validation, like chunks above.
    pub fn fail_validation_of_declarations_when(
        &self,
        predicate: impl Fn(&DeclareSchemas) -> bool + Send + Sync + 'static,
    ) {
        self.shared.state.lock().faults.invalid_declaration = Some(Arc::new(predicate));
    }

    /// Chunks matching `predicate` are over the size limit: the call ends with grpc-java's
    /// `RESOURCE_EXHAUSTED` ([`message_too_large`]), with no answer and no write.
    pub fn treat_chunks_as_oversized_when(
        &self,
        predicate: impl Fn(&WriteChunk) -> bool + Send + Sync + 'static,
    ) {
        self.shared.state.lock().faults.oversized_chunk = Some(Arc::new(predicate));
    }

    /// Turns random faults on. They add to the scripted ones.
    pub fn set_chaos(&self, chaos: Chaos) {
        let mut state = self.shared.state.lock();
        state.faults.rng = TestRng::new(chaos.seed);
        state.faults.chaos = Some(chaos);
    }

    /// Turns every fault off, scripted and random. Calls already open keep the script they
    /// were given when they opened.
    pub fn clear_faults(&self) {
        self.shared.state.lock().faults = Faults::default();
    }

    // -- What the server saw -----------------------------------------------------------------

    /// How many calls the client tried to open, including the ones that failed to.
    pub fn calls_opened(&self) -> usize {
        self.shared.state.lock().calls.len()
    }

    /// Every call so far, in the order they were opened.
    pub fn calls(&self) -> Vec<CallLog> {
        self.shared.state.lock().calls.clone()
    }

    /// The most messages the client had sent and not yet taken an answer for, on any one call.
    pub fn max_outstanding(&self) -> usize {
        self.shared.state.lock().max_outstanding
    }

    /// The timestamps (unix nanoseconds) written for `channel`, in the order they arrived,
    /// duplicates included. A channel declared with no tags is `ChannelDescriptor::new(name)`.
    pub fn timestamps(&self, channel: &ChannelDescriptor) -> Vec<i64> {
        self.shared
            .state
            .lock()
            .accepted
            .get(channel)
            .cloned()
            .unwrap_or_default()
    }

    /// Every channel written to, with its timestamps as in [`Self::timestamps`].
    pub fn written(&self) -> HashMap<ChannelDescriptor, Vec<i64>> {
        self.shared.state.lock().accepted.clone()
    }

    /// Every column of every accepted chunk with its schema, in the order they were written,
    /// replays included.
    pub fn written_columns(&self) -> Vec<WrittenColumn> {
        self.shared.state.lock().columns.clone()
    }

    /// The points written for each channel and type, in the order they arrived, duplicates
    /// included. Unlike [`Self::written`] it keeps the values and tells apart two schemas that
    /// share a channel and differ in type.
    pub fn written_points(
        &self,
    ) -> BTreeMap<(ChannelDescriptor, ChannelType), Vec<(i64, PointValue)>> {
        let state = self.shared.state.lock();
        let mut points: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for column in &state.columns {
            points
                .entry((column.channel(), column.channel_type()))
                .or_default()
                .extend(column_points(&column.data));
        }
        points
    }

    /// Points written, counting a point once for each time it was written.
    pub fn points_written(&self) -> usize {
        self.shared
            .state
            .lock()
            .accepted
            .values()
            .map(Vec::len)
            .sum()
    }

    /// Points written more than once, counted once for each extra write.
    pub fn duplicate_points(&self) -> usize {
        let state = self.shared.state.lock();
        state
            .accepted
            .values()
            .map(|timestamps| timestamps.len() - timestamps.iter().collect::<HashSet<_>>().len())
            .sum()
    }

    /// Channels where a timestamp first arrived after a later one. With timestamps that increase
    /// in the order the points were pushed, this lists the channels written out of order. A
    /// replay repeats old points and is not out of order.
    pub fn channels_out_of_order(&self) -> Vec<ChannelDescriptor> {
        let state = self.shared.state.lock();
        let mut out_of_order: Vec<_> = state
            .accepted
            .iter()
            .filter(|(_, timestamps)| {
                let mut seen = HashSet::new();
                let mut latest = i64::MIN;
                timestamps.iter().any(|timestamp| {
                    let is_new = seen.insert(*timestamp);
                    let late = is_new && *timestamp < latest;
                    latest = latest.max(*timestamp);
                    late
                })
            })
            .map(|(channel, _)| channel.clone())
            .collect();
        out_of_order.sort();
        out_of_order
    }

    /// Chunks that were sent before the client had the `Accepted` for every schema they use, as
    /// one line of text each. The server would have taken some of them, since it reads a
    /// declaration before the chunk behind it. The client must not rely on that.
    pub fn declare_before_use_violations(&self) -> Vec<String> {
        let state = self.shared.state.lock();
        let mut violations = Vec::new();
        for (call_index, call) in state.calls.iter().enumerate() {
            // Schema id → how many messages the client had sent when it got the acceptance.
            let mut accepted_after: HashMap<SchemaId, usize> = HashMap::new();
            for (index, message) in call.messages.iter().enumerate() {
                match &message.request {
                    ReceivedRequest::DeclareSchemas(ids)
                        if message.outcome == Outcome::Accepted =>
                    {
                        let sent = message.client_sent_when_answered.unwrap_or(usize::MAX);
                        accepted_after.extend(ids.iter().map(|id| (*id, sent)));
                    }
                    ReceivedRequest::Chunk { schema_ids, .. } => {
                        for id in schema_ids {
                            // The chunk is message `index`, so it was sent after the acceptance
                            // only if fewer than `index + 1` messages had been sent by then.
                            if accepted_after.get(id).is_none_or(|sent| *sent > index) {
                                violations.push(format!(
                                    "call {call_index}: message {} uses schema {id} before its \
                                     declaration was accepted",
                                    message.sequence_number
                                ));
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        violations
    }
}

impl StreamConnector for FakeChannelWriter {
    /// Opens a call. It must be called from within a tokio runtime, as sessions do.
    fn open(&self, requests: mpsc::Receiver<OutboundMessage>) -> ResponseStream {
        let (responses, receiver) = mpsc::unbounded_channel();
        let mut state = self.shared.state.lock();
        let index = state.calls.len();
        state.calls.push(CallLog::default());

        let failure = PerCall::take(&mut state.faults.open_failures)
            .or_else(|| state.faults.chance(|c| c.fail_open).then(shutting_down));
        if let Some(status) = failure {
            state.calls[index].end = Some(CallEnd::FailedToOpen(status.code()));
            // The receiver is still held, so this can't fail.
            let _ = responses.send(Err(status));
            return Box::pin(Responses {
                receiver,
                shared: Arc::clone(&self.shared),
                queue: RequestQueue::new(None),
                index,
            });
        }

        let queue = RequestQueue::new(Some(requests));
        let call = ServerCall {
            index,
            shared: Arc::clone(&self.shared),
            queue: Arc::clone(&queue),
            responses,
            registry: HashMap::new(),
            schema_bytes: 0,
            last_sequence_number: 0,
            responses_sent: 0,
            end_after: PerCall::take(&mut state.faults.end_after),
            stall_after: PerCall::take(&mut state.faults.stall_after),
            reject_every_chunk: PerCall::take(&mut state.faults.reject_every_chunk),
            read_ahead: state.faults.read_ahead.unwrap_or(usize::MAX),
        };
        drop(state);
        tokio::spawn(call.serve());

        Box::pin(Responses {
            receiver,
            shared: Arc::clone(&self.shared),
            queue,
            index,
        })
    }
}

/// The client's end of a call's responses. It notes when the client takes each answer, which is
/// what "outstanding" and "accepted before use" are measured against.
struct Responses {
    receiver: mpsc::UnboundedReceiver<ResponseItem>,
    shared: Arc<Shared>,
    queue: Arc<RequestQueue>,
    index: usize,
}

impl Stream for Responses {
    type Item = ResponseItem;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let item = std::task::ready!(this.receiver.poll_recv(cx));
        if matches!(item, Some(Ok(_))) {
            // Counted under the lock. The server moves a message from the queue to the call's
            // log in two steps, and the second needs this lock. A count of the queue taken
            // before it could be followed by both, and the message would be counted twice: once
            // as queued and once as read.
            let mut state = this.shared.state.lock();
            let queued = this.queue.queued();
            state.answer_taken(this.index, queued);
        }
        Poll::Ready(item)
    }
}

impl State {
    /// Messages the client has sent on a call: the ones read plus the ones still queued.
    fn note_outstanding(&mut self, index: usize, queued: usize) -> usize {
        let call = &self.calls[index];
        let sent = call.messages.len() + queued;
        self.max_outstanding = self.max_outstanding.max(sent - call.delivered);
        sent
    }

    fn answer_taken(&mut self, index: usize, queued: usize) {
        let sent = self.note_outstanding(index, queued);
        let call = &mut self.calls[index];
        // The server answers every message it reads, in order, so the n-th answer taken belongs
        // to the n-th message read.
        if let Some(message) = call.messages.get_mut(call.delivered) {
            message.client_sent_when_answered = Some(sent);
        }
        call.delivered += 1;
    }
}

/// What to do with a message once it has been applied.
enum Action {
    Respond {
        response: WriteStreamResponse,
        delay: Duration,
        /// End the call right after the response.
        then: Option<End>,
    },
    /// End the call without answering.
    End(End),
    Stall,
}

/// The server's side of one call: `WriteStreamSession` and its `SchemaRegistry`.
struct ServerCall {
    index: usize,
    shared: Arc<Shared>,
    queue: Arc<RequestQueue>,
    responses: mpsc::UnboundedSender<ResponseItem>,
    registry: HashMap<SchemaId, Schema>,
    schema_bytes: usize,
    last_sequence_number: u64,
    responses_sent: usize,
    end_after: Option<(usize, End)>,
    stall_after: Option<usize>,
    /// The status every chunk of this call is rejected with, if the call's token is not taken.
    reject_every_chunk: Option<Status>,
    read_ahead: usize,
}

impl ServerCall {
    async fn serve(mut self) {
        let end = self.run().await;
        self.queue.close();
        self.shared.state.lock().calls[self.index].end = Some(end);
    }

    async fn run(&mut self) -> CallEnd {
        loop {
            // One message at a time: the next is not looked at until this one is answered.
            let message = tokio::select! {
                biased;
                message = self.queue.recv() => message,
                () = self.responses.closed() => return CallEnd::Cancelled,
            };
            let Some(message) = message else {
                // The client dropped its sender. A session that cancels drops its response
                // stream in the same breath; one that only half-closes keeps it.
                return if self.responses.is_closed() {
                    CallEnd::Cancelled
                } else {
                    CallEnd::Closed
                };
            };
            let request = decode_request(&message);
            let queued = self.queue.queued();
            match self.handle(request, queued) {
                Action::End(end) => return self.end(end),
                Action::Stall => {
                    self.wait(None).await;
                    return CallEnd::Cancelled;
                }
                Action::Respond {
                    response,
                    delay,
                    then,
                } => {
                    if !delay.is_zero() && !self.wait(Some(delay)).await {
                        return CallEnd::Cancelled;
                    }
                    if self.responses.send(Ok(response)).is_err() {
                        return CallEnd::Cancelled;
                    }
                    self.responses_sent += 1;
                    if let Some(end) = then {
                        return self.end(end);
                    }
                }
            }
        }
    }

    /// Waits for `delay`, or for good with `None`, while the transport goes on buffering what
    /// the client sends. Returns `false` if the client dropped the response stream meanwhile.
    async fn wait(&self, delay: Option<Duration>) -> bool {
        let timer = async {
            match delay {
                Some(delay) => tokio::time::sleep(delay).await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(timer);
        loop {
            tokio::select! {
                biased;
                () = self.responses.closed() => return false,
                () = &mut timer => return true,
                () = self.queue.read_ahead(self.read_ahead) => {}
            }
        }
    }

    fn end(&mut self, end: End) -> CallEnd {
        if let End::Status(status) = &end {
            // If the client is gone it does not need the status.
            let _ = self.responses.send(Err(status.clone()));
        }
        end.log()
    }

    /// Applies one message and decides how to answer it.
    fn handle(&mut self, request: WriteStreamRequest, queued: usize) -> Action {
        let shared = Arc::clone(&self.shared);
        let mut state = shared.state.lock();
        let message_index = state.calls[self.index].messages.len();
        state.calls[self.index].messages.push(Received {
            sequence_number: request.sequence_number,
            request: summarize(&request),
            // Replaced below, once the outcome is known.
            outcome: Outcome::Stalled,
            client_sent_when_answered: None,
        });
        state.note_outstanding(self.index, queued);

        let (outcome, action) = self.decide(&mut state, request);
        state.calls[self.index].messages[message_index].outcome = outcome;
        action
    }

    fn decide(&mut self, state: &mut State, request: WriteStreamRequest) -> (Outcome, Action) {
        // What the gRPC runtime and the validation interceptor do before the session sees the
        // message: either of them ends the whole call.
        if let Some(status) = self.intercept(state, &request) {
            return (
                Outcome::EndedCall(status.code()),
                Action::End(End::Status(status)),
            );
        }

        // sequence_number is a uint64 and the server compares it unsigned, as u64 does.
        let verdict = if request.sequence_number <= self.last_sequence_number {
            Err(rejection(
                Code::InvalidArgument,
                "sequence_number must increase on every request",
            ))
        } else {
            self.last_sequence_number = request.sequence_number;
            match &request.request {
                Some(Request::DeclareSchemas(declaration)) => self.register(state, declaration),
                Some(Request::Chunk(chunk)) => self.write(state, chunk),
                // The interceptor has already ended the call on a request with no payload.
                None => Err(rejection(Code::InvalidArgument, "")),
            }
        };

        let wrote_chunk = verdict.is_ok() && matches!(request.request, Some(Request::Chunk(_)));
        if wrote_chunk {
            let scripted = state.faults.lose_acks > 0;
            if scripted {
                state.faults.lose_acks -= 1;
            }
            if scripted || state.faults.chance(|c| c.lose_ack) {
                return (
                    Outcome::AckLost,
                    Action::End(End::Status(Status::unavailable(
                        "the connection was lost before the answer",
                    ))),
                );
            }
        }
        if self.stall_after == Some(self.responses_sent) || state.faults.chance(|c| c.stall) {
            return (Outcome::Stalled, Action::Stall);
        }

        let (outcome, response) = match verdict {
            Ok(()) => (
                Outcome::Accepted,
                Response::Accepted(Accepted {
                    sequence_numbers: vec![request.sequence_number],
                }),
            ),
            Err(status) => (
                Outcome::Rejected(Code::from(status.code)),
                Response::Rejected(Rejected {
                    sequence_number: request.sequence_number,
                    status: Some(status),
                }),
            ),
        };

        // Lifetime expiry and drain are checked right after a response is sent.
        let then = match &self.end_after {
            Some((responses, end)) if *responses == self.responses_sent + 1 => Some(end.clone()),
            _ if state.faults.chance(|c| c.end_after_response) => {
                Some(match state.faults.rng.below(4) {
                    0 => End::Status(lifetime_expired()),
                    1 => End::Status(shutting_down()),
                    2 => End::Status(Status::internal("the server made a mistake")),
                    _ => End::Clean,
                })
            }
            _ => None,
        };

        (
            outcome,
            Action::Respond {
                response: WriteStreamResponse {
                    response: Some(response),
                },
                delay: state.faults.response_delay(),
                then,
            },
        )
    }

    /// The status the call ends with before the session sees `request`, if any.
    fn intercept(&self, state: &mut State, request: &WriteStreamRequest) -> Option<Status> {
        let faults = &mut state.faults;
        let (oversized, invalid) = match &request.request {
            Some(Request::Chunk(chunk)) => (
                faults.oversized_chunk.as_ref().is_some_and(|p| p(chunk)),
                faults.invalid_chunk.as_ref().is_some_and(|p| p(chunk)),
            ),
            Some(Request::DeclareSchemas(declaration)) => (
                false,
                faults
                    .invalid_declaration
                    .as_ref()
                    .is_some_and(|p| p(declaration)),
            ),
            None => (false, false),
        };
        // The size check is the gRPC runtime's, so it comes before validation.
        if oversized {
            return Some(message_too_large());
        }
        if let Some(violation) = validation_error(request) {
            return Some(Status::invalid_argument(violation));
        }
        if invalid {
            return Some(Status::invalid_argument("injected validation failure"));
        }
        if faults.chance(|c| c.poison) {
            return Some(if faults.rng.below(2) == 0 {
                Status::invalid_argument("injected validation failure")
            } else {
                message_too_large()
            });
        }
        None
    }

    /// `SchemaRegistry.register`: all of the declaration or none of it.
    fn register(
        &mut self,
        state: &mut State,
        declaration: &DeclareSchemas,
    ) -> Result<(), RpcStatus> {
        let faults = &mut state.faults;
        if let Some((status, predicate)) = &faults.reject_declaration {
            if predicate(declaration) {
                return Err(rejection(status.code(), status.message()));
            }
        }
        if faults.chance(|c| c.reject_declaration) {
            return Err(rejection(Code::Internal, "injected rejection"));
        }

        let mut registered = self.registry.clone();
        let mut bytes = self.schema_bytes;
        for schema in &declaration.schemas {
            // An id that repeats within one declaration fails the same way as one that was
            // declared earlier.
            if registered
                .insert(schema.schema_id, schema.clone())
                .is_some()
            {
                return Err(rejection(
                    Code::InvalidArgument,
                    "A schema ID is already declared on this stream.",
                ));
            }
            bytes += schema.encoded_len();
        }
        if registered.len() > MAX_SCHEMAS_PER_STREAM || bytes > MAX_SCHEMA_BYTES_PER_STREAM {
            return Err(rejection(
                Code::ResourceExhausted,
                "The declaration exceeds the stream's schema budget.",
            ));
        }
        self.registry = registered;
        self.schema_bytes = bytes;
        Ok(())
    }

    /// `SchemaRegistry.toWriteRequests` and the write: all of the chunk or none of it.
    fn write(&mut self, state: &mut State, chunk: &WriteChunk) -> Result<(), RpcStatus> {
        if let Some(status) = &self.reject_every_chunk {
            return Err(rejection(status.code(), status.message()));
        }
        let faults = &mut state.faults;
        if let Some((status, predicate)) = &faults.reject_chunk {
            if predicate(chunk) {
                return Err(rejection(status.code(), status.message()));
            }
        }
        if faults.chance(|c| c.reject_chunk) {
            return Err(rejection(Code::Internal, "injected rejection"));
        }

        let mut seen = HashSet::new();
        let mut columns = Vec::with_capacity(chunk.channels.len());
        let mut written = Vec::with_capacity(chunk.channels.len());
        for column in &chunk.channels {
            if !seen.insert(column.schema_id) {
                return Err(rejection(
                    Code::InvalidArgument,
                    "Schema IDs must be unique within a declaration or chunk.",
                ));
            }
            let Some(schema) = self.registry.get(&column.schema_id) else {
                return Err(rejection(
                    Code::InvalidArgument,
                    "The schema ID is not declared on this stream.",
                ));
            };
            if !type_matches(schema, column) {
                return Err(rejection(
                    Code::InvalidArgument,
                    "Values must match the channel's declared type.",
                ));
            }
            columns.push((descriptor(schema), column_timestamps(column)));
            written.push(WrittenColumn {
                call: self.index,
                schema: schema.clone(),
                data: column.clone(),
            });
        }
        state.columns.extend(written);
        for (channel, timestamps) in columns {
            state
                .accepted
                .entry(channel)
                .or_default()
                .extend(timestamps);
        }
        Ok(())
    }
}

fn rejection(code: Code, message: &str) -> RpcStatus {
    RpcStatus {
        code: code as i32,
        message: message.to_string(),
        details: Vec::new(),
    }
}

fn descriptor(schema: &Schema) -> ChannelDescriptor {
    if schema.tags.is_empty() {
        ChannelDescriptor::new(schema.channel.clone())
    } else {
        ChannelDescriptor::with_tags(schema.channel.clone(), schema.tags.clone())
    }
}

fn summarize(request: &WriteStreamRequest) -> ReceivedRequest {
    match &request.request {
        Some(Request::DeclareSchemas(declaration)) => ReceivedRequest::DeclareSchemas(
            declaration.schemas.iter().map(|s| s.schema_id).collect(),
        ),
        Some(Request::Chunk(chunk)) => ReceivedRequest::Chunk {
            schema_ids: chunk.channels.iter().map(|c| c.schema_id).collect(),
            points: chunk
                .channels
                .iter()
                .map(|c| column_timestamps(c).len())
                .sum(),
        },
        None => ReceivedRequest::Empty,
    }
}

/// The type of a values column and its length.
fn values_shape(values: &Values) -> Option<(ChannelType, usize)> {
    Some(match values.values.as_ref()? {
        values::Values::Doubles(v) => (ChannelType::Double, v.values.len()),
        values::Values::Strings(v) => (ChannelType::String, v.values.len()),
        values::Values::Ints(v) => (ChannelType::Int64, v.values.len()),
        values::Values::Uint64s(v) => (ChannelType::Uint64, v.values.len()),
        values::Values::DoubleArrays(v) => (ChannelType::DoubleArray, v.arrays.len()),
        values::Values::StringArrays(v) => (ChannelType::StringArray, v.arrays.len()),
        values::Values::Structs(v) => (ChannelType::Struct, v.values.len()),
    })
}

/// `SchemaRegistry.batch`: whether a column carries what its schema declared.
fn type_matches(schema: &Schema, column: &ChannelData) -> bool {
    match &column.data {
        Some(Data::Logs(_)) => schema.r#type == ChannelType::Log as i32,
        Some(Data::Points(points)) => points
            .values
            .as_ref()
            .and_then(values_shape)
            .is_some_and(|(channel_type, _)| schema.r#type == channel_type as i32),
        None => false,
    }
}

/// The proto validation rules this fake checks, as the server's `ValidationInterceptor` does
/// before the session sees a message. Returns what is wrong with `request`, if anything.
///
/// Checked: a sequence number above zero; a payload; 1 to 100 schemas per declaration, each with
/// an id above zero and a defined type; 1 to 10,000 columns per chunk, each with an id above
/// zero and data; and, for points, axes and values of the same length. The rules on string and
/// tag sizes, value counts and the dataset rid format are not checked.
pub(crate) fn validation_error(request: &WriteStreamRequest) -> Option<String> {
    if request.sequence_number == 0 {
        return Some("sequence_number: value must be greater than 0".to_string());
    }
    match request.request.as_ref() {
        None => Some("request: exactly one field is required in oneof".to_string()),
        Some(Request::DeclareSchemas(declaration)) => {
            if !(1..=MAX_SCHEMAS_PER_DECLARE).contains(&declaration.schemas.len()) {
                return Some("declare_schemas.schemas: must have 1 to 100 items".to_string());
            }
            declaration.schemas.iter().find_map(|schema| {
                if schema.schema_id == 0 {
                    return Some("schema_id: value must be greater than 0".to_string());
                }
                match ChannelType::try_from(schema.r#type) {
                    Ok(ChannelType::Unspecified) | Err(_) => {
                        Some("type: value must be a defined, specified type".to_string())
                    }
                    Ok(_) => None,
                }
            })
        }
        Some(Request::Chunk(chunk)) => {
            if !(1..=MAX_CHANNELS_PER_CHUNK).contains(&chunk.channels.len()) {
                return Some("chunk.channels: must have 1 to 10000 items".to_string());
            }
            chunk.channels.iter().find_map(|column| {
                if column.schema_id == 0 {
                    return Some("schema_id: value must be greater than 0".to_string());
                }
                match &column.data {
                    None => Some("data: exactly one field is required in oneof".to_string()),
                    Some(Data::Logs(logs)) => (column_timestamps(column).len() != logs.logs.len())
                        .then(|| "timestamps and logs must be the same length".to_string()),
                    Some(Data::Points(points)) => {
                        let values = points.values.as_ref().and_then(values_shape);
                        match (points.axes.as_ref(), values) {
                            (Some(_), Some((_, len))) => (column_timestamps(column).len() != len)
                                .then(|| "axes and values must be the same length".to_string()),
                            _ => Some("axes and values are required".to_string()),
                        }
                    }
                }
            })
        }
    }
}

// ---------------------------------------------------------------------------------------------
// A connector driven by hand.
// ---------------------------------------------------------------------------------------------

/// A [`StreamConnector`] that hands both ends of every call to the test.
///
/// The test plays the server: it reads what the session sent when it chooses to, and answers
/// with whatever it likes, in any order. Until it reads, the session's requests stay queued, as
/// they do when HTTP/2 flow control is full.
pub(crate) struct ManualConnector {
    calls: mpsc::UnboundedSender<ManualCall>,
}

impl ManualConnector {
    /// Returns the connector and the calls the session opens on it, in order.
    pub fn new() -> (Arc<Self>, mpsc::UnboundedReceiver<ManualCall>) {
        let (calls, opened) = mpsc::unbounded_channel();
        (Arc::new(Self { calls }), opened)
    }
}

impl StreamConnector for ManualConnector {
    fn open(&self, requests: mpsc::Receiver<OutboundMessage>) -> ResponseStream {
        let (responses, mut receiver) = mpsc::unbounded_channel();
        // If the test has stopped listening, the call just never answers.
        let _ = self.calls.send(ManualCall {
            requests,
            responses,
        });
        Box::pin(futures::stream::poll_fn(move |cx| receiver.poll_recv(cx)))
    }
}

/// The server's end of one call opened on a [`ManualConnector`].
pub(crate) struct ManualCall {
    pub requests: mpsc::Receiver<OutboundMessage>,
    pub responses: mpsc::UnboundedSender<ResponseItem>,
}

impl ManualCall {
    /// Reads the next request. `None` once the session has dropped its sender.
    pub async fn next(&mut self) -> Option<WriteStreamRequest> {
        self.requests.recv().await.as_ref().map(decode_request)
    }

    /// Answers `Accepted` for all of `sequence_numbers` in one response.
    pub fn accept(&self, sequence_numbers: &[u64]) {
        self.respond(Response::Accepted(Accepted {
            sequence_numbers: sequence_numbers.to_vec(),
        }));
    }

    /// Ends the call with `status`.
    pub fn fail(&self, status: Status) {
        // If the session has dropped the call it does not need the status.
        let _ = self.responses.send(Err(status));
    }

    fn respond(&self, response: Response) {
        // If the session has dropped the call it does not need the answer.
        let _ = self.responses.send(Ok(WriteStreamResponse {
            response: Some(response),
        }));
    }
}

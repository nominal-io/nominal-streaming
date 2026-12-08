//! Building encoded `WriteChunk`s from buffered points.
//!
//! One chunk is filled per stream. A channel's points are appended to its stream's open chunk
//! until the next point would take the chunk past the byte target or the column past its value
//! cap; the chunk is then encoded and the channel carries on in a new one. Because a channel
//! only ever continues in a later chunk, no chunk holds a schema twice and a channel's pieces
//! come out in point order.
//!
//! A chunk's encoded size is tracked while it is filled. Each point's size is taken from prost
//! when the point is added, and the sizes of the messages wrapped around the columns follow from
//! those (`channel_data_len`), so deciding where to split never means measuring a chunk again.

use std::collections::HashMap;
use std::mem;
use std::sync::Arc;

use bytes::Bytes;
use conjure_object::ResourceIdentifier;
use nominal_api::tonic::google::protobuf::Timestamp;
use nominal_api::tonic::io::nominal::scout::api::proto::array_points::ArrayType;
use nominal_api::tonic::io::nominal::scout::api::proto::points::PointsType;
use nominal_api::tonic::io::nominal::scout::api::proto::DoubleArrayPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoint;
use nominal_api::tonic::io::nominal::scout::api::proto::IntegerPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StringArrayPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StringPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StructPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::Uint64Point;
use nominal_api::tonic::nominal::channel_writer::v2::channel_data::Data;
use nominal_api::tonic::nominal::channel_writer::v2::values;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelData;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;
use nominal_api::tonic::nominal::channel_writer::v2::DoubleArray;
use nominal_api::tonic::nominal::channel_writer::v2::DoubleArrays;
use nominal_api::tonic::nominal::channel_writer::v2::Doubles;
use nominal_api::tonic::nominal::channel_writer::v2::Ints;
use nominal_api::tonic::nominal::channel_writer::v2::PointData;
use nominal_api::tonic::nominal::channel_writer::v2::StringArray;
use nominal_api::tonic::nominal::channel_writer::v2::StringArrays;
use nominal_api::tonic::nominal::channel_writer::v2::Strings;
use nominal_api::tonic::nominal::channel_writer::v2::Structs;
use nominal_api::tonic::nominal::channel_writer::v2::Uint64s;
use nominal_api::tonic::nominal::channel_writer::v2::Values;
use nominal_api::tonic::nominal::channel_writer::v2::WriteChunk;
use nominal_api::tonic::nominal::domains::v1::axis_values::Domain;
use nominal_api::tonic::nominal::domains::v1::AxisValues;
use nominal_api::tonic::nominal::domains::v1::TimeAxisValues;
use prost::encoding;
use prost::encoding::encoded_len_varint;
use prost::encoding::key_len;
use prost::Message;

use crate::types::ChannelDescriptor;
use crate::write_stream::limits::check_double_array;
use crate::write_stream::limits::check_string;
use crate::write_stream::limits::check_string_array;
use crate::write_stream::limits::check_struct;
use crate::write_stream::limits::check_timestamp;
use crate::write_stream::limits::PointViolation;
use crate::write_stream::schema::SchemaRegistry;
use crate::write_stream::BuiltChunk;
use crate::write_stream::ChunkChannel;
use crate::write_stream::SchemaEntry;
use crate::write_stream::SchemaId;
use crate::write_stream::WriteStreamError;
use crate::write_stream::WriteStreamOpts;
use crate::write_stream::MAX_CHANNELS_PER_CHUNK;
use crate::write_stream::MAX_MESSAGE_BYTES;
use crate::write_stream::MAX_VALUES_PER_COLUMN;

/// Kept free under the server's message cap. The cap is on the whole `WriteStreamRequest`, which
/// puts a sequence number and a field header (under 20 bytes) around the chunk. The rest is
/// margin: going over the cap ends the stream, so it is not a limit to run up against.
const MESSAGE_HEADROOM_BYTES: usize = 64 * 1024;

/// The most a chunk is filled to, whatever the target says.
///
/// A chunk can only exceed its target by holding a single point, and the per-value limits keep
/// one point under 260 KB (a full string array), so no chunk exceeds this either.
const MAX_CHUNK_BYTES: usize = MAX_MESSAGE_BYTES - MESSAGE_HEADROOM_BYTES;

// Field numbers in nominal_channel_writer.proto and domains/v1/axes.proto.
const WRITE_CHUNK_CHANNELS: u32 = 1;
const CHANNEL_DATA_SCHEMA_ID: u32 = 1;
const CHANNEL_DATA_POINTS: u32 = 2;
const POINT_DATA_AXES: u32 = 1;
const POINT_DATA_VALUES: u32 = 2;
const AXIS_VALUES_TIME: u32 = 1;
const TIME_AXIS_VALUES_TIMESTAMPS: u32 = 1;
/// Every column message (`Doubles`, `Strings`, `DoubleArrays`, ...) has its one field at 1.
const COLUMN_VALUES: u32 = 1;

/// The most `channel_data_len` adds to its columns: seven one-byte field keys, six length
/// prefixes of up to five bytes, and a schema id of up to five bytes.
///
/// Reserved for the open column when deciding whether a point still fits, which keeps that
/// decision to an addition and a comparison per point. A chunk therefore closes at most this
/// many bytes early.
const MAX_CHANNEL_DATA_OVERHEAD: usize = 7 + 6 * 5 + 5;

/// Points the builder refused, with the reason. They were never sent.
#[derive(Debug)]
pub(crate) struct RejectedPoints {
    pub descriptor: ChannelDescriptor,
    pub points: usize,
    pub error: WriteStreamError,
}

#[derive(Debug, Default)]
pub(crate) struct BuildOutput {
    /// Chunks ready to send. For any one channel, chunks appear in the order its points must be
    /// sent.
    pub chunks: Vec<BuiltChunk>,
    /// At most one entry per channel and reason.
    pub rejected: Vec<RejectedPoints>,
}

/// Turns the points taken from a series buffer into encoded `WriteChunk`s, one dataset per
/// chunk, each chunk for one stream.
///
/// It builds columnar `ChannelData` straight from the buffered points, without going through a
/// v1 `WriteRequestNominal`. Shared by the two batch threads.
///
/// # What is not sent
///
/// Anything that would fail the server's validation ends the whole stream, so it is caught here
/// and reported in [`BuildOutput::rejected`]:
///
/// - A channel whose schema the registry refuses loses all of its points.
/// - A point that breaks a per-value limit is dropped on its own.
/// - A point without a timestamp is dropped. The v2 format pairs timestamps and values by index
///   and requires as many of one as of the other, so it has no way to carry such a point, and
///   sending it at the epoch would file it under 1970.
#[derive(Debug)]
pub(crate) struct ChunkBuilder {
    registry: SchemaRegistry,
    /// Where a chunk is closed: the configured target, held under `MAX_CHUNK_BYTES`.
    target_chunk_bytes: usize,
}

impl ChunkBuilder {
    pub fn new(dataset_rid: &ResourceIdentifier, opts: &WriteStreamOpts) -> Self {
        Self {
            registry: SchemaRegistry::new(dataset_rid, opts.streams),
            target_chunk_bytes: opts.target_chunk_bytes.min(MAX_CHUNK_BYTES),
        }
    }

    /// Builds chunks for every channel in `points`.
    ///
    /// Every input point ends up in exactly one of `chunks` (counted in `BuiltChunk::points`) or
    /// `rejected`.
    pub fn build(&self, points: HashMap<ChannelDescriptor, PointsType>) -> BuildOutput {
        let mut build = Build {
            registry: &self.registry,
            open: (0..self.registry.streams())
                .map(|stream_index| OpenChunk::new(stream_index, self.target_chunk_bytes))
                .collect(),
            output: BuildOutput::default(),
        };
        for (descriptor, points) in points {
            match points {
                PointsType::DoublePoints(points) => build.channel(descriptor, points.points),
                PointsType::StringPoints(points) => build.channel(descriptor, points.points),
                PointsType::IntegerPoints(points) => build.channel(descriptor, points.points),
                PointsType::Uint64Points(points) => build.channel(descriptor, points.points),
                PointsType::StructPoints(points) => build.channel(descriptor, points.points),
                PointsType::ArrayPoints(points) => match points.array_type {
                    Some(ArrayType::DoubleArrayPoints(points)) => {
                        build.channel(descriptor, points.points)
                    }
                    Some(ArrayType::StringArrayPoints(points)) => {
                        build.channel(descriptor, points.points)
                    }
                    // An array channel that was never given an element type holds no points.
                    None => {}
                },
            }
        }
        build.finish()
    }
}

/// The state of one [`ChunkBuilder::build`] call.
struct Build<'a> {
    registry: &'a SchemaRegistry,
    /// The chunk being filled for each stream, by stream index. Routing each channel straight
    /// to its stream's chunk groups channels by stream in one pass over the input.
    open: Vec<OpenChunk>,
    output: BuildOutput,
}

impl Build<'_> {
    fn channel<P: ColumnPoint>(&mut self, descriptor: ChannelDescriptor, points: Vec<P>) {
        if points.is_empty() {
            return;
        }
        match self.registry.get_or_register(&descriptor, P::CHANNEL_TYPE) {
            Ok(schema) => {
                self.open[schema.stream_index].pack(&schema, points, &mut self.output);
            }
            Err(error) => self.output.rejected.push(RejectedPoints {
                descriptor,
                points: points.len(),
                error,
            }),
        }
    }

    fn finish(mut self) -> BuildOutput {
        for open in &mut self.open {
            open.flush(&mut self.output.chunks);
        }
        self.output
    }
}

/// A v1 point type, and the v2 column its values go into.
trait ColumnPoint: Sized {
    /// One element of the v2 column.
    type Value;
    const CHANNEL_TYPE: ChannelType;
    /// The field number of this column in the `Values` oneof.
    const VALUES_ARM: u32;

    /// Takes the point apart without copying its value.
    fn into_parts(self) -> (Option<Timestamp>, Self::Value);
    /// Checks the proto's per-value rules for this column.
    fn check(value: &Self::Value) -> Result<(), PointViolation>;
    /// The bytes `value` adds to its encoded column, with its field key.
    ///
    /// The generated code does not pack the scalar columns (`packed = "false"`), so each scalar
    /// carries its own key. The tests compare the tracked sizes with the encoding, and fail if
    /// that ever changes.
    fn encoded_len(value: &Self::Value) -> usize;
    fn into_values(column: Vec<Self::Value>) -> values::Values;
}

impl ColumnPoint for DoublePoint {
    type Value = f64;
    const CHANNEL_TYPE: ChannelType = ChannelType::Double;
    const VALUES_ARM: u32 = 1;

    fn into_parts(self) -> (Option<Timestamp>, f64) {
        (self.timestamp, self.value)
    }

    fn check(_: &f64) -> Result<(), PointViolation> {
        Ok(())
    }

    fn encoded_len(value: &f64) -> usize {
        encoding::double::encoded_len(COLUMN_VALUES, value)
    }

    fn into_values(values: Vec<f64>) -> values::Values {
        values::Values::Doubles(Doubles { values })
    }
}

impl ColumnPoint for StringPoint {
    type Value = String;
    const CHANNEL_TYPE: ChannelType = ChannelType::String;
    const VALUES_ARM: u32 = 2;

    fn into_parts(self) -> (Option<Timestamp>, String) {
        (self.timestamp, self.value)
    }

    fn check(value: &String) -> Result<(), PointViolation> {
        check_string(value)
    }

    fn encoded_len(value: &String) -> usize {
        encoding::string::encoded_len(COLUMN_VALUES, value)
    }

    fn into_values(values: Vec<String>) -> values::Values {
        values::Values::Strings(Strings { values })
    }
}

impl ColumnPoint for IntegerPoint {
    type Value = i64;
    const CHANNEL_TYPE: ChannelType = ChannelType::Int64;
    const VALUES_ARM: u32 = 3;

    fn into_parts(self) -> (Option<Timestamp>, i64) {
        (self.timestamp, self.value)
    }

    fn check(_: &i64) -> Result<(), PointViolation> {
        Ok(())
    }

    fn encoded_len(value: &i64) -> usize {
        encoding::int64::encoded_len(COLUMN_VALUES, value)
    }

    fn into_values(values: Vec<i64>) -> values::Values {
        values::Values::Ints(Ints { values })
    }
}

impl ColumnPoint for Uint64Point {
    type Value = u64;
    const CHANNEL_TYPE: ChannelType = ChannelType::Uint64;
    const VALUES_ARM: u32 = 4;

    fn into_parts(self) -> (Option<Timestamp>, u64) {
        (self.timestamp, self.value)
    }

    fn check(_: &u64) -> Result<(), PointViolation> {
        Ok(())
    }

    fn encoded_len(value: &u64) -> usize {
        encoding::uint64::encoded_len(COLUMN_VALUES, value)
    }

    fn into_values(values: Vec<u64>) -> values::Values {
        values::Values::Uint64s(Uint64s { values })
    }
}

impl ColumnPoint for DoubleArrayPoint {
    type Value = DoubleArray;
    const CHANNEL_TYPE: ChannelType = ChannelType::DoubleArray;
    const VALUES_ARM: u32 = 5;

    fn into_parts(self) -> (Option<Timestamp>, DoubleArray) {
        (self.timestamp, DoubleArray { values: self.value })
    }

    fn check(array: &DoubleArray) -> Result<(), PointViolation> {
        check_double_array(&array.values)
    }

    fn encoded_len(array: &DoubleArray) -> usize {
        encoding::message::encoded_len(COLUMN_VALUES, array)
    }

    fn into_values(arrays: Vec<DoubleArray>) -> values::Values {
        values::Values::DoubleArrays(DoubleArrays { arrays })
    }
}

impl ColumnPoint for StringArrayPoint {
    type Value = StringArray;
    const CHANNEL_TYPE: ChannelType = ChannelType::StringArray;
    const VALUES_ARM: u32 = 6;

    fn into_parts(self) -> (Option<Timestamp>, StringArray) {
        (self.timestamp, StringArray { values: self.value })
    }

    fn check(array: &StringArray) -> Result<(), PointViolation> {
        check_string_array(&array.values)
    }

    fn encoded_len(array: &StringArray) -> usize {
        encoding::message::encoded_len(COLUMN_VALUES, array)
    }

    fn into_values(arrays: Vec<StringArray>) -> values::Values {
        values::Values::StringArrays(StringArrays { arrays })
    }
}

impl ColumnPoint for StructPoint {
    type Value = String;
    const CHANNEL_TYPE: ChannelType = ChannelType::Struct;
    const VALUES_ARM: u32 = 7;

    fn into_parts(self) -> (Option<Timestamp>, String) {
        (self.timestamp, self.json_string)
    }

    fn check(json: &String) -> Result<(), PointViolation> {
        check_struct(json)
    }

    fn encoded_len(json: &String) -> usize {
        encoding::string::encoded_len(COLUMN_VALUES, json)
    }

    fn into_values(values: Vec<String>) -> values::Values {
        values::Values::Structs(Structs { values })
    }
}

/// One channel's columns for the chunk being filled: the next `ChannelData`.
struct Piece<P: ColumnPoint> {
    timestamps: Vec<Timestamp>,
    values: Vec<P::Value>,
    /// The encoded size of `timestamps`, as entries of `TimeAxisValues.timestamps`.
    timestamp_bytes: usize,
    /// The encoded size of `values`, as entries of their column.
    value_bytes: usize,
}

impl<P: ColumnPoint> Default for Piece<P> {
    fn default() -> Self {
        Self {
            timestamps: Vec::new(),
            values: Vec::new(),
            timestamp_bytes: 0,
            value_bytes: 0,
        }
    }
}

impl<P: ColumnPoint> Piece<P> {
    fn len(&self) -> usize {
        self.values.len()
    }

    fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    fn reserve(&mut self, points: usize) {
        self.timestamps.reserve_exact(points);
        self.values.reserve_exact(points);
    }

    fn push(
        &mut self,
        timestamp: Timestamp,
        timestamp_len: usize,
        value: P::Value,
        value_len: usize,
    ) {
        self.timestamps.push(timestamp);
        self.timestamp_bytes += timestamp_len;
        self.values.push(value);
        self.value_bytes += value_len;
    }
}

/// The chunk being filled for one stream.
struct OpenChunk {
    stream_index: usize,
    target_bytes: usize,
    channels: Vec<ChannelData>,
    /// One entry per element of `channels`.
    built: Vec<ChunkChannel>,
    /// The encoded size of a `WriteChunk` holding `channels`.
    bytes: usize,
    points: usize,
}

impl OpenChunk {
    fn new(stream_index: usize, target_bytes: usize) -> Self {
        Self {
            stream_index,
            target_bytes,
            channels: Vec::new(),
            built: Vec::new(),
            bytes: 0,
            points: 0,
        }
    }

    /// Appends one channel's points, emitting chunks into `output` as they fill up, and reports
    /// the points that can't be sent.
    fn pack<P: ColumnPoint>(
        &mut self,
        schema: &Arc<SchemaEntry>,
        points: Vec<P>,
        output: &mut BuildOutput,
    ) {
        let mut violations = Violations::default();
        let mut piece = Piece::<P>::default();
        let mut points = points.into_iter();
        while let Some(point) = points.next() {
            let (timestamp, value) = point.into_parts();
            let Some(timestamp) = timestamp else {
                violations.count(PointViolation::MissingTimestamp);
                continue;
            };
            if let Err(violation) = check_timestamp(&timestamp).and_then(|()| P::check(&value)) {
                violations.count(violation);
                continue;
            }

            let timestamp_len =
                encoding::message::encoded_len(TIME_AXIS_VALUES_TIMESTAMPS, &timestamp);
            let value_len = P::encoded_len(&value);
            let point_len = timestamp_len + value_len;

            if !self.has_room(&piece, point_len) {
                // The channel can't appear twice in a chunk, so the chunk goes out with what the
                // column holds so far, and the channel continues in the next one. The point is
                // added to that one whatever its size: a point that is over the target on its
                // own still has to go out, and this is what sends it alone.
                self.close(schema, mem::take(&mut piece));
                self.flush(&mut output.chunks);
            }
            if piece.is_empty() {
                piece.reserve(self.capacity_for(points.len() + 1, point_len));
            }
            piece.push(timestamp, timestamp_len, value, value_len);
        }
        self.close(schema, piece);
        violations.report(schema, &mut output.rejected);
    }

    /// Whether a point of `point_len` encoded bytes can be added to `piece` in this chunk
    /// without breaking a limit or passing the byte target.
    fn has_room<P: ColumnPoint>(&self, piece: &Piece<P>, point_len: usize) -> bool {
        piece.len() < MAX_VALUES_PER_COLUMN
            && self.channels.len() < MAX_CHANNELS_PER_CHUNK
            && self.bytes
                + MAX_CHANNEL_DATA_OVERHEAD
                + piece.timestamp_bytes
                + piece.value_bytes
                + point_len
                <= self.target_bytes
    }

    /// How many points to make room for in a piece that starts with a point of
    /// `first_point_len` bytes, when `remaining` points of the channel are left.
    ///
    /// No more than the column may hold, and no more than fit in the chunk if the rest are
    /// about the size of the first. Without the second bound, a channel of large strings would
    /// reserve a full column for every handful it places.
    fn capacity_for(&self, remaining: usize, first_point_len: usize) -> usize {
        let room = self
            .target_bytes
            .saturating_sub(self.bytes + MAX_CHANNEL_DATA_OVERHEAD);
        let fitting = room / first_point_len.max(1) + 1;
        remaining
            .min(MAX_VALUES_PER_COLUMN)
            .min(fitting.saturating_add(fitting / 8))
    }

    /// Moves a finished piece into the chunk as one `ChannelData`.
    fn close<P: ColumnPoint>(&mut self, schema: &Arc<SchemaEntry>, piece: Piece<P>) {
        let points = piece.len();
        if points == 0 {
            return;
        }
        self.bytes += channel_data_len(
            schema.id,
            P::VALUES_ARM,
            piece.timestamp_bytes,
            piece.value_bytes,
        );
        self.points += points;
        self.channels.push(ChannelData {
            schema_id: schema.id,
            data: Some(Data::Points(PointData {
                axes: Some(AxisValues {
                    domain: Some(Domain::Time(TimeAxisValues {
                        timestamps: piece.timestamps,
                    })),
                }),
                values: Some(Values {
                    values: Some(P::into_values(piece.values)),
                }),
            })),
        });
        self.built.push(ChunkChannel {
            schema: Arc::clone(schema),
            points,
        });
    }

    /// Encodes the chunk and starts an empty one. Does nothing if the chunk is empty: a
    /// `WriteChunk` without channels fails validation.
    fn flush(&mut self, chunks: &mut Vec<BuiltChunk>) {
        if self.channels.is_empty() {
            return;
        }
        let chunk = WriteChunk {
            channels: mem::take(&mut self.channels),
        };
        let encoded = Bytes::from(chunk.encode_to_vec());
        debug_assert_eq!(
            encoded.len(),
            self.bytes,
            "the tracked chunk size is not its encoded size"
        );
        chunks.push(BuiltChunk {
            stream_index: self.stream_index,
            encoded,
            channels: mem::take(&mut self.built),
            points: mem::take(&mut self.points),
        });
        self.bytes = 0;
    }
}

/// The encoded size of one `WriteChunk.channels` entry whose columns hold `timestamp_bytes` of
/// encoded timestamps and `value_bytes` of encoded values.
///
/// The entry is `ChannelData { schema_id, points: PointData { axes: AxisValues { time:
/// TimeAxisValues { timestamps } }, values: Values { <arm>: <column> { values } } } }`, and each
/// level adds a field key and a length prefix to what it wraps.
fn channel_data_len(
    schema_id: SchemaId,
    values_arm: u32,
    timestamp_bytes: usize,
    value_bytes: usize,
) -> usize {
    let axes = delimited_len(AXIS_VALUES_TIME, timestamp_bytes);
    let values = delimited_len(values_arm, value_bytes);
    let point_data =
        delimited_len(POINT_DATA_AXES, axes) + delimited_len(POINT_DATA_VALUES, values);
    let channel_data = encoding::uint32::encoded_len(CHANNEL_DATA_SCHEMA_ID, &schema_id)
        + delimited_len(CHANNEL_DATA_POINTS, point_data);
    delimited_len(WRITE_CHUNK_CHANNELS, channel_data)
}

/// The size of a length-delimited field holding `len` bytes: key, length prefix and content.
fn delimited_len(tag: u32, len: usize) -> usize {
    key_len(tag) + encoded_len_varint(len as u64) + len
}

/// How many of one channel's points broke each limit.
#[derive(Default)]
struct Violations {
    counts: [usize; PointViolation::ALL.len()],
}

impl Violations {
    #[cold]
    fn count(&mut self, violation: PointViolation) {
        self.counts[violation as usize] += 1;
    }

    /// Reports each broken limit once, with the number of points it cost.
    fn report(self, schema: &SchemaEntry, rejected: &mut Vec<RejectedPoints>) {
        for (violation, points) in PointViolation::ALL.into_iter().zip(self.counts) {
            if points > 0 {
                rejected.push(RejectedPoints {
                    descriptor: schema.key.descriptor.clone(),
                    points,
                    error: violation.error(),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::ops::Range;

    use nominal_api::tonic::io::nominal::scout::api::proto::ArrayPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::DoubleArrayPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::IntegerPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::StringArrayPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::StringPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::StructPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::Uint64Points;
    use nominal_api::tonic::nominal::channel_writer::v2::Schema;

    use super::*;
    use crate::write_stream::limits::MAX_ARRAY_ELEMENTS;
    use crate::write_stream::limits::MAX_ARRAY_STRING_BYTES;
    use crate::write_stream::limits::MAX_STRING_BYTES;
    use crate::write_stream::OutboundBody;
    use crate::write_stream::OutboundMessage;
    use crate::write_stream::SchemaKey;
    use crate::write_stream::MAX_SCHEMAS_PER_STREAM;

    const DATASET: &str = "ri.catalog.main.dataset.chunk-tests";
    const MIB: usize = 1024 * 1024;

    fn builder(streams: usize, target_chunk_bytes: usize) -> ChunkBuilder {
        let opts = WriteStreamOpts::default()
            .with_streams(streams)
            .with_target_chunk_bytes(target_chunk_bytes);
        ChunkBuilder::new(&ResourceIdentifier::new(DATASET).unwrap(), &opts)
    }

    /// A distinct, increasing timestamp per index, with nanos that encode at different widths.
    fn at(index: usize) -> Option<Timestamp> {
        Some(Timestamp {
            seconds: 1_700_000_000 + (index / 1000) as i64,
            nanos: (index % 1000) as i32 * 1_000_000,
        })
    }

    fn name(index: usize) -> ChannelDescriptor {
        ChannelDescriptor::new(format!("channel.{index}"))
    }

    fn double_points(values: impl IntoIterator<Item = (Option<Timestamp>, f64)>) -> PointsType {
        PointsType::DoublePoints(DoublePoints {
            points: values
                .into_iter()
                .map(|(timestamp, value)| DoublePoint { timestamp, value })
                .collect(),
        })
    }

    /// One point per index, at `at(index)` with the index as its value.
    fn doubles(indices: Range<usize>) -> PointsType {
        double_points(indices.map(|i| (at(i), i as f64)))
    }

    fn ints(values: impl IntoIterator<Item = (Option<Timestamp>, i64)>) -> PointsType {
        PointsType::IntegerPoints(IntegerPoints {
            points: values
                .into_iter()
                .map(|(timestamp, value)| IntegerPoint { timestamp, value })
                .collect(),
        })
    }

    fn uints(values: impl IntoIterator<Item = (Option<Timestamp>, u64)>) -> PointsType {
        PointsType::Uint64Points(Uint64Points {
            points: values
                .into_iter()
                .map(|(timestamp, value)| Uint64Point { timestamp, value })
                .collect(),
        })
    }

    fn structs(values: impl IntoIterator<Item = (Option<Timestamp>, String)>) -> PointsType {
        PointsType::StructPoints(StructPoints {
            points: values
                .into_iter()
                .map(|(timestamp, json_string)| StructPoint {
                    timestamp,
                    json_string,
                })
                .collect(),
        })
    }

    fn strings(values: impl IntoIterator<Item = (Option<Timestamp>, String)>) -> PointsType {
        PointsType::StringPoints(StringPoints {
            points: values
                .into_iter()
                .map(|(timestamp, value)| StringPoint { timestamp, value })
                .collect(),
        })
    }

    fn double_arrays(
        values: impl IntoIterator<Item = (Option<Timestamp>, Vec<f64>)>,
    ) -> PointsType {
        PointsType::ArrayPoints(ArrayPoints {
            array_type: Some(ArrayType::DoubleArrayPoints(DoubleArrayPoints {
                points: values
                    .into_iter()
                    .map(|(timestamp, value)| DoubleArrayPoint { timestamp, value })
                    .collect(),
            })),
        })
    }

    fn string_arrays(
        values: impl IntoIterator<Item = (Option<Timestamp>, Vec<String>)>,
    ) -> PointsType {
        PointsType::ArrayPoints(ArrayPoints {
            array_type: Some(ArrayType::StringArrayPoints(StringArrayPoints {
                points: values
                    .into_iter()
                    .map(|(timestamp, value)| StringArrayPoint { timestamp, value })
                    .collect(),
            })),
        })
    }

    fn point_count(points: &PointsType) -> usize {
        match points {
            PointsType::DoublePoints(points) => points.points.len(),
            PointsType::StringPoints(points) => points.points.len(),
            PointsType::IntegerPoints(points) => points.points.len(),
            PointsType::Uint64Points(points) => points.points.len(),
            PointsType::StructPoints(points) => points.points.len(),
            PointsType::ArrayPoints(points) => match &points.array_type {
                Some(ArrayType::DoubleArrayPoints(points)) => points.points.len(),
                Some(ArrayType::StringArrayPoints(points)) => points.points.len(),
                None => 0,
            },
        }
    }

    fn column_len(values: &values::Values) -> usize {
        match values {
            values::Values::Doubles(column) => column.values.len(),
            values::Values::Strings(column) => column.values.len(),
            values::Values::Ints(column) => column.values.len(),
            values::Values::Uint64s(column) => column.values.len(),
            values::Values::DoubleArrays(column) => column.arrays.len(),
            values::Values::StringArrays(column) => column.arrays.len(),
            values::Values::Structs(column) => column.values.len(),
        }
    }

    fn column_type(values: &values::Values) -> ChannelType {
        match values {
            values::Values::Doubles(_) => ChannelType::Double,
            values::Values::Strings(_) => ChannelType::String,
            values::Values::Ints(_) => ChannelType::Int64,
            values::Values::Uint64s(_) => ChannelType::Uint64,
            values::Values::DoubleArrays(_) => ChannelType::DoubleArray,
            values::Values::StringArrays(_) => ChannelType::StringArray,
            values::Values::Structs(_) => ChannelType::Struct,
        }
    }

    /// One `ChannelData` as the server would read it, with the schema the chunk lists for it.
    struct Sent {
        schema: Arc<SchemaEntry>,
        timestamps: Vec<Timestamp>,
        values: values::Values,
    }

    /// Decodes a chunk's bytes and checks them against what the chunk says about itself.
    fn decode(chunk: &BuiltChunk) -> Vec<Sent> {
        let decoded = WriteChunk::decode(chunk.encoded.clone()).unwrap();
        assert_eq!(decoded.channels.len(), chunk.channels.len());
        decoded
            .channels
            .into_iter()
            .zip(&chunk.channels)
            .map(|(data, listed)| {
                assert_eq!(data.schema_id, listed.schema.id);
                let Some(Data::Points(points)) = data.data else {
                    panic!("expected point data");
                };
                let Some(Domain::Time(time)) = points.axes.unwrap().domain else {
                    panic!("expected a time axis");
                };
                let values = points.values.unwrap().values.unwrap();
                assert_eq!(time.timestamps.len(), listed.points);
                assert_eq!(column_len(&values), listed.points);
                Sent {
                    schema: Arc::clone(&listed.schema),
                    timestamps: time.timestamps,
                    values,
                }
            })
            .collect()
    }

    /// Checks everything that must hold for any output, and returns the points it carries.
    fn check_chunks(output: &BuildOutput, target_chunk_bytes: usize) -> usize {
        let mut total = 0;
        for chunk in &output.chunks {
            let sent = decode(chunk);
            assert!(!sent.is_empty());
            assert!(sent.len() <= MAX_CHANNELS_PER_CHUNK);

            let mut ids = HashSet::new();
            let mut points = 0;
            for channel in &sent {
                assert!(ids.insert(channel.schema.id), "a schema id is repeated");
                assert_eq!(channel.schema.stream_index, chunk.stream_index);
                assert_eq!(
                    channel.schema.key.channel_type,
                    column_type(&channel.values)
                );
                let len = column_len(&channel.values);
                assert!((1..=MAX_VALUES_PER_COLUMN).contains(&len));
                assert_eq!(channel.timestamps.len(), len);
                points += len;
            }
            assert_eq!(chunk.points, points);

            assert!(chunk.encoded.len() <= MAX_CHUNK_BYTES);
            assert!(
                chunk.encoded.len() <= target_chunk_bytes || chunk.points == 1,
                "a chunk of {} bytes and {} points is over the target",
                chunk.encoded.len(),
                chunk.points
            );
            total += points;
        }
        total
    }

    /// Each channel's sent columns, in the order its chunks come out.
    fn sent_by_channel(output: &BuildOutput) -> HashMap<String, Vec<Sent>> {
        let mut by_channel: HashMap<String, Vec<Sent>> = HashMap::new();
        for chunk in &output.chunks {
            for sent in decode(chunk) {
                by_channel
                    .entry(sent.schema.key.descriptor.name.clone())
                    .or_default()
                    .push(sent);
            }
        }
        by_channel
    }

    /// The `(timestamp, value)` pairs sent for a double channel, in sending order.
    fn sent_doubles(pieces: &[Sent]) -> Vec<(Timestamp, f64)> {
        pieces
            .iter()
            .flat_map(|sent| {
                let values::Values::Doubles(column) = &sent.values else {
                    panic!("expected doubles");
                };
                sent.timestamps
                    .iter()
                    .copied()
                    .zip(column.values.iter().copied())
            })
            .collect()
    }

    fn expected_doubles(indices: Range<usize>) -> Vec<(Timestamp, f64)> {
        indices.map(|i| (at(i).unwrap(), i as f64)).collect()
    }

    fn rejected_points(output: &BuildOutput) -> usize {
        output.rejected.iter().map(|rejected| rejected.points).sum()
    }

    /// The rejections as `(channel, points, error)`, in a fixed order.
    fn rejections(output: &BuildOutput) -> Vec<(String, usize, WriteStreamError)> {
        let mut rejections: Vec<_> = output
            .rejected
            .iter()
            .map(|rejected| {
                (
                    rejected.descriptor.name.clone(),
                    rejected.points,
                    rejected.error.clone(),
                )
            })
            .collect();
        rejections.sort_by(|a, b| (&a.0, a.2.to_string()).cmp(&(&b.0, b.2.to_string())));
        rejections
    }

    #[test]
    fn builder_is_shared_between_threads() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<ChunkBuilder>();
    }

    #[test]
    fn empty_input_builds_nothing() {
        let output = builder(4, MIB).build(HashMap::new());
        assert!(output.chunks.is_empty());
        assert!(output.rejected.is_empty());
    }

    #[test]
    fn maps_every_point_type_to_its_column() {
        let t = |i: usize| at(i).unwrap();
        let input = HashMap::from([
            (
                ChannelDescriptor::new("double"),
                double_points([(at(0), 1.5), (at(1), -2.5), (at(2), f64::INFINITY)]),
            ),
            (
                ChannelDescriptor::new("string"),
                strings([
                    (at(3), "a".to_string()),
                    (at(4), String::new()),
                    (at(5), "héllo".to_string()),
                ]),
            ),
            (
                ChannelDescriptor::new("int"),
                ints([(at(6), i64::MIN), (at(7), 0), (at(8), i64::MAX)]),
            ),
            (
                ChannelDescriptor::new("uint"),
                uints([(at(9), 0), (at(10), u64::MAX)]),
            ),
            (
                ChannelDescriptor::new("struct"),
                structs([
                    (at(11), r#"{"a":1}"#.to_string()),
                    (at(12), "{}".to_string()),
                ]),
            ),
            (
                ChannelDescriptor::new("double_array"),
                double_arrays([(at(13), vec![1.0, 2.0]), (at(14), vec![])]),
            ),
            (
                ChannelDescriptor::new("string_array"),
                string_arrays([
                    (at(15), vec!["a".to_string(), "b".to_string()]),
                    (at(16), vec![]),
                ]),
            ),
            (
                ChannelDescriptor::new("untyped_array"),
                PointsType::ArrayPoints(ArrayPoints { array_type: None }),
            ),
            (ChannelDescriptor::new("empty"), doubles(0..0)),
        ]);

        let output = builder(1, MIB).build(input);

        assert!(output.rejected.is_empty());
        assert_eq!(check_chunks(&output, MIB), 17);
        assert_eq!(output.chunks.len(), 1);
        assert_eq!(output.chunks[0].stream_index, 0);

        let mut sent = sent_by_channel(&output);
        let mut take = |channel: &str| {
            let mut pieces = sent.remove(channel).unwrap();
            assert_eq!(pieces.len(), 1);
            let piece = pieces.remove(0);
            (piece.timestamps, piece.values)
        };
        assert_eq!(
            take("double"),
            (
                vec![t(0), t(1), t(2)],
                values::Values::Doubles(Doubles {
                    values: vec![1.5, -2.5, f64::INFINITY]
                })
            )
        );
        assert_eq!(
            take("string"),
            (
                vec![t(3), t(4), t(5)],
                values::Values::Strings(Strings {
                    values: vec!["a".to_string(), String::new(), "héllo".to_string()]
                })
            )
        );
        assert_eq!(
            take("int"),
            (
                vec![t(6), t(7), t(8)],
                values::Values::Ints(Ints {
                    values: vec![i64::MIN, 0, i64::MAX]
                })
            )
        );
        assert_eq!(
            take("uint"),
            (
                vec![t(9), t(10)],
                values::Values::Uint64s(Uint64s {
                    values: vec![0, u64::MAX]
                })
            )
        );
        assert_eq!(
            take("struct"),
            (
                vec![t(11), t(12)],
                values::Values::Structs(Structs {
                    values: vec![r#"{"a":1}"#.to_string(), "{}".to_string()]
                })
            )
        );
        assert_eq!(
            take("double_array"),
            (
                vec![t(13), t(14)],
                values::Values::DoubleArrays(DoubleArrays {
                    arrays: vec![
                        DoubleArray {
                            values: vec![1.0, 2.0]
                        },
                        DoubleArray { values: vec![] }
                    ]
                })
            )
        );
        assert_eq!(
            take("string_array"),
            (
                vec![t(15), t(16)],
                values::Values::StringArrays(StringArrays {
                    arrays: vec![
                        StringArray {
                            values: vec!["a".to_string(), "b".to_string()]
                        },
                        StringArray { values: vec![] }
                    ]
                })
            )
        );
        // Channels without points are not sent at all.
        assert!(sent.is_empty());
    }

    #[test]
    fn splits_a_column_at_the_value_cap() {
        // Small ints are about 17 bytes a point, so the byte target is far away.
        let target = 16 * MIB;
        let points = 2 * MAX_VALUES_PER_COLUMN + 1;
        let input = HashMap::from([(name(0), ints((0..points).map(|i| (at(i), i as i64))))]);

        let output = builder(1, target).build(input);

        assert!(output.rejected.is_empty());
        assert_eq!(check_chunks(&output, target), points);
        let sizes: Vec<_> = output.chunks.iter().map(|chunk| chunk.points).collect();
        assert_eq!(sizes, [MAX_VALUES_PER_COLUMN, MAX_VALUES_PER_COLUMN, 1]);

        let sent: Vec<i64> = output
            .chunks
            .iter()
            .flat_map(decode)
            .flat_map(|sent| match sent.values {
                values::Values::Ints(column) => column.values,
                other => panic!("expected ints, got {other:?}"),
            })
            .collect();
        assert_eq!(sent, (0..points as i64).collect::<Vec<_>>());
    }

    #[test]
    fn splits_one_large_channel_by_bytes() {
        // 50k doubles are about 1.1 MB: under the value cap, over the default 1 MiB target.
        let builder = ChunkBuilder::new(
            &ResourceIdentifier::new(DATASET).unwrap(),
            &WriteStreamOpts::default().with_streams(1),
        );
        let points = MAX_VALUES_PER_COLUMN;

        let output = builder.build(HashMap::from([(name(0), doubles(0..points))]));

        assert!(output.rejected.is_empty());
        assert_eq!(check_chunks(&output, MIB), points);
        assert_eq!(output.chunks.len(), 2);
        // The first chunk is filled to within a point of the target.
        let first = output.chunks[0].encoded.len();
        assert!(first > MIB - MAX_CHANNEL_DATA_OVERHEAD - 32, "{first}");
        assert_eq!(
            sent_doubles(&sent_by_channel(&output)["channel.0"]),
            expected_doubles(0..points)
        );
    }

    #[test]
    fn splits_many_channels_by_bytes_and_keeps_streams_apart() {
        let streams = 3;
        let target = 32 * 1024;
        let channels = 1500;
        let per_channel = 40;
        let input: HashMap<_, _> = (0..channels)
            .map(|c| (name(c), doubles(c * 100..c * 100 + per_channel)))
            .collect();

        let output = builder(streams, target).build(input);

        assert!(output.rejected.is_empty());
        assert_eq!(check_chunks(&output, target), channels * per_channel);

        // Every stream gets chunks, and all but its last are full: within one point of the
        // target, since a channel is split where the chunk ends.
        let mut by_stream = vec![Vec::new(); streams];
        for chunk in &output.chunks {
            by_stream[chunk.stream_index].push(chunk.encoded.len());
        }
        for sizes in by_stream {
            assert!(sizes.len() > 1);
            for size in &sizes[..sizes.len() - 1] {
                assert!(*size > target - MAX_CHANNEL_DATA_OVERHEAD - 32, "{size}");
            }
        }

        let sent = sent_by_channel(&output);
        assert_eq!(sent.len(), channels);
        for c in 0..channels {
            assert_eq!(
                sent_doubles(&sent[&format!("channel.{c}")]),
                expected_doubles(c * 100..c * 100 + per_channel)
            );
        }
    }

    #[test]
    fn keeps_a_channels_points_in_order_across_chunks() {
        // Each channel is several chunks long, so every channel is split more than once and
        // shares chunks with the channels before and after it.
        let target = 4 * 1024;
        let channels = 40;
        let per_channel = 1000;
        let input: HashMap<_, _> = (0..channels)
            .map(|c| (name(c), doubles(c * 10_000..c * 10_000 + per_channel)))
            .collect();

        let output = builder(2, target).build(input);

        assert_eq!(check_chunks(&output, target), channels * per_channel);
        let sent = sent_by_channel(&output);
        for c in 0..channels {
            let pieces = &sent[&format!("channel.{c}")];
            assert!(pieces.len() > 2);
            assert_eq!(
                sent_doubles(pieces),
                expected_doubles(c * 10_000..c * 10_000 + per_channel)
            );
        }
    }

    #[test]
    fn a_point_larger_than_the_target_goes_out_alone() {
        let target = 4 * 1024;
        let huge = vec!["s".repeat(MAX_ARRAY_STRING_BYTES); MAX_ARRAY_ELEMENTS];
        let small = |text: &str| vec![text.to_string()];
        let input = HashMap::from([
            (
                ChannelDescriptor::new("arrays"),
                string_arrays([
                    (at(0), small("before")),
                    (at(1), huge.clone()),
                    (at(2), small("after")),
                    (at(3), huge.clone()),
                ]),
            ),
            (ChannelDescriptor::new("doubles"), doubles(0..300)),
        ]);

        let output = builder(1, target).build(input);

        assert!(output.rejected.is_empty());
        assert_eq!(check_chunks(&output, target), 304);
        let oversized: Vec<_> = output
            .chunks
            .iter()
            .filter(|chunk| chunk.encoded.len() > target)
            .collect();
        assert_eq!(oversized.len(), 2);
        for chunk in oversized {
            assert_eq!(chunk.points, 1);
            assert_eq!(chunk.channels.len(), 1);
            // The largest point the limits allow.
            assert!(chunk.encoded.len() < 260_000);
        }

        let arrays: Vec<Vec<String>> = sent_by_channel(&output)["arrays"]
            .iter()
            .flat_map(|sent| match &sent.values {
                values::Values::StringArrays(column) => column.arrays.clone(),
                other => panic!("expected string arrays, got {other:?}"),
            })
            .map(|array| array.values)
            .collect();
        assert_eq!(
            arrays,
            [small("before"), huge.clone(), small("after"), huge]
        );
    }

    #[test]
    fn a_target_smaller_than_any_point_sends_each_point_alone() {
        let input = HashMap::from([
            (name(0), doubles(0..20)),
            (name(1), doubles(100..120)),
            (name(2), strings((0..20).map(|i| (at(i), "x".repeat(i))))),
        ]);

        let output = builder(2, 1).build(input);

        assert!(output.rejected.is_empty());
        assert_eq!(check_chunks(&output, 1), 60);
        assert_eq!(output.chunks.len(), 60);
        let sent = sent_by_channel(&output);
        assert_eq!(sent_doubles(&sent["channel.0"]), expected_doubles(0..20));
        assert_eq!(sent_doubles(&sent["channel.1"]), expected_doubles(100..120));
    }

    #[test]
    fn drops_only_the_points_that_break_a_limit() {
        let limit = |violation: PointViolation| violation.error();
        let stamp = |seconds, nanos| Some(Timestamp { seconds, nanos });
        let long_string = "s".repeat(MAX_STRING_BYTES + 1);
        let input = HashMap::from([
            (
                ChannelDescriptor::new("timestamps"),
                double_points([
                    (at(0), 0.0),
                    (None, 1.0),
                    (stamp(1, -1), 2.0),
                    (stamp(1, 1_000_000_000), 3.0),
                    (stamp(i64::MAX, 0), 4.0),
                    (None, 5.0),
                    (at(6), 6.0),
                ]),
            ),
            (
                ChannelDescriptor::new("strings"),
                strings([
                    (at(0), "s".repeat(MAX_STRING_BYTES)),
                    (at(1), long_string.clone()),
                    (at(2), "ok".to_string()),
                ]),
            ),
            (
                ChannelDescriptor::new("structs"),
                structs([
                    (at(0), long_string.clone()),
                    (at(1), "{}".to_string()),
                    (at(2), long_string),
                ]),
            ),
            (
                ChannelDescriptor::new("double_arrays"),
                double_arrays([
                    (at(0), vec![0.5; MAX_ARRAY_ELEMENTS]),
                    (at(1), vec![0.5; MAX_ARRAY_ELEMENTS + 1]),
                ]),
            ),
            (
                ChannelDescriptor::new("string_arrays"),
                string_arrays([
                    (at(0), vec![String::new(); MAX_ARRAY_ELEMENTS + 1]),
                    (at(1), vec!["s".repeat(MAX_ARRAY_STRING_BYTES)]),
                    (
                        at(2),
                        vec!["ok".to_string(), "s".repeat(MAX_ARRAY_STRING_BYTES + 1)],
                    ),
                    (None, vec!["no timestamp".to_string()]),
                    (at(4), vec!["s".repeat(MAX_ARRAY_STRING_BYTES + 1)]),
                ]),
            ),
            (
                ChannelDescriptor::new("nothing_left"),
                strings([(None, "a".to_string()), (None, "b".to_string())]),
            ),
        ]);
        let input_points: usize = input.values().map(point_count).sum();

        let output = builder(1, MIB).build(input);

        assert_eq!(
            rejections(&output),
            [
                (
                    "double_arrays".to_string(),
                    1,
                    limit(PointViolation::ArrayTooLong)
                ),
                (
                    "nothing_left".to_string(),
                    2,
                    limit(PointViolation::MissingTimestamp)
                ),
                (
                    "string_arrays".to_string(),
                    1,
                    limit(PointViolation::MissingTimestamp)
                ),
                (
                    "string_arrays".to_string(),
                    2,
                    limit(PointViolation::ArrayStringTooLong)
                ),
                (
                    "string_arrays".to_string(),
                    1,
                    limit(PointViolation::ArrayTooLong)
                ),
                (
                    "strings".to_string(),
                    1,
                    limit(PointViolation::StringTooLong)
                ),
                (
                    "structs".to_string(),
                    2,
                    limit(PointViolation::StructTooLong)
                ),
                (
                    "timestamps".to_string(),
                    2,
                    limit(PointViolation::MissingTimestamp)
                ),
                (
                    "timestamps".to_string(),
                    1,
                    limit(PointViolation::TimestampRange)
                ),
                (
                    "timestamps".to_string(),
                    2,
                    limit(PointViolation::TimestampNanos)
                ),
            ]
        );
        assert_eq!(rejected_points(&output), 15);
        assert_eq!(
            check_chunks(&output, MIB) + rejected_points(&output),
            input_points
        );

        // What is left of each channel is sent, in order.
        let sent = sent_by_channel(&output);
        assert!(!sent.contains_key("nothing_left"));
        assert_eq!(
            sent_doubles(&sent["timestamps"]),
            [(at(0).unwrap(), 0.0), (at(6).unwrap(), 6.0)]
        );
        let kept = |channel: &str| {
            let pieces = &sent[channel];
            assert_eq!(pieces.len(), 1);
            (pieces[0].timestamps.clone(), pieces[0].values.clone())
        };
        assert_eq!(
            kept("strings"),
            (
                vec![at(0).unwrap(), at(2).unwrap()],
                values::Values::Strings(Strings {
                    values: vec!["s".repeat(MAX_STRING_BYTES), "ok".to_string()]
                })
            )
        );
        assert_eq!(
            kept("structs"),
            (
                vec![at(1).unwrap()],
                values::Values::Structs(Structs {
                    values: vec!["{}".to_string()]
                })
            )
        );
        assert_eq!(
            kept("double_arrays"),
            (
                vec![at(0).unwrap()],
                values::Values::DoubleArrays(DoubleArrays {
                    arrays: vec![DoubleArray {
                        values: vec![0.5; MAX_ARRAY_ELEMENTS]
                    }]
                })
            )
        );
        assert_eq!(
            kept("string_arrays"),
            (
                vec![at(1).unwrap()],
                values::Values::StringArrays(StringArrays {
                    arrays: vec![StringArray {
                        values: vec!["s".repeat(MAX_ARRAY_STRING_BYTES)]
                    }]
                })
            )
        );
    }

    #[test]
    fn rejects_every_point_of_a_channel_whose_schema_is_refused() {
        let builder = builder(1, MIB);
        let too_many_tags = ChannelDescriptor::with_tags(
            "too_many_tags",
            (0..65).map(|i| (format!("tag{i}"), "v".to_string())),
        );
        // One stream holds 1000 schemas, so one of these 1001 channels has no room.
        let mut input: HashMap<_, _> = (0..=MAX_SCHEMAS_PER_STREAM)
            .map(|c| (name(c), doubles(0..2)))
            .collect();
        input.insert(too_many_tags.clone(), doubles(0..7));

        let output = builder.build(input);

        assert_eq!(check_chunks(&output, MIB), 2 * MAX_SCHEMAS_PER_STREAM);
        let rejected = rejections(&output);
        assert_eq!(rejected.len(), 2);
        let (channel, points, budget_error) = rejected[0].clone();
        assert_eq!(points, 2);
        assert!(matches!(
            budget_error,
            WriteStreamError::SchemaBudgetExhausted {
                stream_index: 0,
                schemas: MAX_SCHEMAS_PER_STREAM,
                ..
            }
        ));
        assert_eq!(rejected[1].0, "too_many_tags");
        assert_eq!(rejected[1].1, 7);
        let WriteStreamError::LimitExceeded(message) = &rejected[1].2 else {
            panic!("expected LimitExceeded, got {:?}", rejected[1].2);
        };
        assert!(message.contains("64 tags"));

        // The refused channels are refused again on the next flush, with the same errors.
        let again = builder.build(HashMap::from([
            (ChannelDescriptor::new(channel.clone()), doubles(0..3)),
            (too_many_tags, doubles(0..1)),
            (ChannelDescriptor::new("a_new_channel"), doubles(0..4)),
        ]));
        assert!(again.chunks.is_empty());
        assert_eq!(
            rejections(&again),
            [
                ("a_new_channel".to_string(), 4, budget_error.clone()),
                (channel, 3, budget_error),
                ("too_many_tags".to_string(), 1, rejected[1].2.clone()),
            ]
        );
    }

    #[test]
    fn every_point_is_either_built_or_rejected() {
        // A mix of every type, sizes from one point to several chunks, a few bad points in
        // each channel, and channels whose schema is refused.
        let target = 8 * 1024;
        let mut input = HashMap::new();
        let mut expected_rejected = 0;
        for c in 0..210usize {
            let points = 1 + (c * 37) % 700;
            // Every 50th point of every third channel has no timestamp.
            let stamp = |i: usize| {
                if c % 3 == 0 && i % 50 == 49 {
                    None
                } else {
                    at(i)
                }
            };
            let missing_timestamps = if c % 3 == 0 { points / 50 } else { 0 };
            // Every 70th channel has an empty tag name, which refuses its schema.
            let refused = c % 70 == 69;
            expected_rejected += if refused { points } else { missing_timestamps };
            let descriptor = ChannelDescriptor::with_tags(
                format!("channel.{c}"),
                [(if refused { "" } else { "kind" }, "mixed")],
            );
            let data = match c % 7 {
                0 => double_points((0..points).map(|i| (stamp(i), i as f64))),
                1 => strings((0..points).map(|i| (stamp(i), "x".repeat(i % 300)))),
                2 => ints((0..points).map(|i| (stamp(i), -(i as i64)))),
                3 => uints((0..points).map(|i| (stamp(i), (i as u64) << 40))),
                4 => structs((0..points).map(|i| (stamp(i), format!(r#"{{"i":{i}}}"#)))),
                5 => double_arrays((0..points).map(|i| (stamp(i), vec![i as f64; i % 40]))),
                _ => string_arrays(
                    (0..points).map(|i| (stamp(i), vec![format!("element {i}"); i % 9])),
                ),
            };
            input.insert(descriptor, data);
        }
        input.insert(
            ChannelDescriptor::new("untyped"),
            PointsType::ArrayPoints(ArrayPoints { array_type: None }),
        );
        let input_points: usize = input.values().map(point_count).sum();

        let output = builder(3, target).build(input);

        let built = check_chunks(&output, target);
        assert_eq!(rejected_points(&output), expected_rejected);
        assert_eq!(built + expected_rejected, input_points);
        assert!(expected_rejected > 0 && built > 0);
        let streams: HashSet<_> = output
            .chunks
            .iter()
            .map(|chunk| chunk.stream_index)
            .collect();
        assert_eq!(streams, HashSet::from([0, 1, 2]));

        // Nothing is reported twice for one channel and reason.
        let mut reported = HashSet::new();
        for rejected in &output.rejected {
            assert!(reported.insert((rejected.descriptor.name.clone(), rejected.error.to_string())));
        }
    }

    fn schema_for_test(id: SchemaId) -> Arc<SchemaEntry> {
        Arc::new(SchemaEntry {
            id,
            key: SchemaKey {
                descriptor: name(id as usize),
                channel_type: ChannelType::Double,
            },
            stream_index: 0,
            proto: Schema::default(),
            encoded_len: 0,
            refusal: Default::default(),
        })
    }

    #[test]
    fn caps_the_channels_in_a_chunk() {
        // A stream holds at most 1000 schemas, so the builder can't reach 10,000 channels in a
        // chunk through the registry. The cap is checked on the chunk itself.
        let mut open = OpenChunk::new(0, 64 * MIB);
        let mut output = BuildOutput::default();
        for id in 1..=MAX_CHANNELS_PER_CHUNK as SchemaId + 1 {
            let point = DoublePoint {
                timestamp: at(0),
                value: 1.0,
            };
            open.pack(&schema_for_test(id), vec![point], &mut output);
        }
        open.flush(&mut output.chunks);

        let sizes: Vec<_> = output
            .chunks
            .iter()
            .map(|chunk| chunk.channels.len())
            .collect();
        assert_eq!(sizes, [MAX_CHANNELS_PER_CHUNK, 1]);
        assert_eq!(
            WriteChunk::decode(output.chunks[0].encoded.clone())
                .unwrap()
                .channels
                .len(),
            MAX_CHANNELS_PER_CHUNK
        );
    }

    /// Packs `points` into one chunk for a schema with this id, and returns the size tracked
    /// for it and its encoded size.
    fn tracked_and_encoded<P: ColumnPoint>(id: SchemaId, points: Vec<P>) -> (usize, usize) {
        let mut open = OpenChunk::new(0, usize::MAX / 2);
        let mut output = BuildOutput::default();
        open.pack(&schema_for_test(id), points, &mut output);
        let tracked = open.bytes;
        open.flush(&mut output.chunks);
        assert_eq!(output.chunks.len(), 1);
        (tracked, output.chunks[0].encoded.len())
    }

    #[test]
    fn tracks_the_encoded_size_exactly() {
        // Column lengths and schema ids on both sides of the points where a length prefix or
        // the id grows by a byte.
        for id in [1, 127, 128, 16_383, 16_384, u32::MAX] {
            for points in [1, 2, 6, 7, 13, 14, 15, 63, 64, 910, 911, 1820, 1821, 50_000] {
                let doubles: Vec<_> = (0..points)
                    .map(|i| DoublePoint {
                        timestamp: at(i),
                        value: i as f64,
                    })
                    .collect();
                let (tracked, encoded) = tracked_and_encoded(id, doubles);
                assert_eq!(tracked, encoded, "{points} doubles with schema id {id}");
            }
        }

        let ints: Vec<_> = (0..2000)
            .map(|i| IntegerPoint {
                timestamp: at(i),
                value: (i as i64 - 1000) << (i % 50),
            })
            .collect();
        let uints: Vec<_> = (0..2000)
            .map(|i| Uint64Point {
                timestamp: at(i),
                value: 1u64 << (i % 64),
            })
            .collect();
        let strings: Vec<_> = (0..600)
            .map(|i| StringPoint {
                timestamp: at(i),
                value: "s".repeat(i * 100),
            })
            .collect();
        let structs: Vec<_> = (0..600)
            .map(|i| StructPoint {
                timestamp: at(i),
                json_string: format!(r#"{{"k":"{}"}}"#, "v".repeat(i)),
            })
            .collect();
        let double_arrays: Vec<_> = (0..MAX_ARRAY_ELEMENTS)
            .map(|i| DoubleArrayPoint {
                timestamp: at(i),
                value: vec![1.0; i],
            })
            .collect();
        let string_arrays: Vec<_> = (0..300)
            .map(|i| StringArrayPoint {
                timestamp: at(i),
                value: vec!["s".repeat(i % 257); i],
            })
            .collect();
        // Seconds and nanos at every encoded width, zero included.
        let timestamps: Vec<_> = (0..63)
            .flat_map(|shift| {
                [0, 1, 999_999_999].map(|nanos| DoublePoint {
                    timestamp: Some(Timestamp {
                        seconds: (1i64 << shift) % 9_000_000_000,
                        nanos,
                    }),
                    value: 0.0,
                })
            })
            .chain([DoublePoint {
                timestamp: Some(Timestamp {
                    seconds: -1,
                    nanos: 0,
                }),
                value: 0.0,
            }])
            .collect();

        let cases = [
            ("ints", tracked_and_encoded(1, ints)),
            ("uints", tracked_and_encoded(1, uints)),
            ("strings", tracked_and_encoded(1, strings)),
            ("structs", tracked_and_encoded(1, structs)),
            ("double arrays", tracked_and_encoded(1, double_arrays)),
            ("string arrays", tracked_and_encoded(1, string_arrays)),
            ("timestamps", tracked_and_encoded(1, timestamps)),
        ];
        for (case, (tracked, encoded)) in cases {
            assert_eq!(tracked, encoded, "{case}");
        }
    }

    #[test]
    fn reserves_enough_for_the_wrapping_of_any_column() {
        for id in [1, u32::MAX] {
            for arm in 1..=7 {
                for bytes in [0, 1, 127, 128, 1 << 14, 1 << 21, 1 << 28] {
                    let overhead = channel_data_len(id, arm, bytes, bytes) - 2 * bytes;
                    assert!(overhead <= MAX_CHANNEL_DATA_OVERHEAD, "{overhead}");
                }
            }
        }
        // Reached once a column needs a five-byte length prefix, at 256 MiB.
        assert_eq!(
            channel_data_len(u32::MAX, 7, 1 << 28, 1 << 28) - (2 << 28),
            MAX_CHANNEL_DATA_OVERHEAD
        );
    }

    #[test]
    fn keeps_headroom_under_the_message_cap() {
        let builder = builder(1, MAX_MESSAGE_BYTES);
        assert_eq!(builder.target_chunk_bytes, MAX_CHUNK_BYTES);

        // The largest chunk, in the largest request the transport can wrap around it.
        let request = OutboundMessage {
            sequence_number: u64::MAX,
            body: OutboundBody::Chunk(Bytes::from(vec![0u8; MAX_CHUNK_BYTES])),
        };
        assert!(request.encoded_len() < MAX_MESSAGE_BYTES);
    }

    #[test]
    fn channels_that_differ_only_in_tags_are_separate_schemas() {
        let tagged = ChannelDescriptor::with_tags("speed", [("vehicle", "x1")]);
        let input = HashMap::from([
            (tagged, doubles(0..5)),
            (ChannelDescriptor::new("speed"), doubles(10..15)),
        ]);

        let output = builder(1, MIB).build(input);

        assert_eq!(check_chunks(&output, MIB), 10);
        let channels: Vec<_> = output.chunks.iter().flat_map(decode).collect();
        assert_eq!(channels.len(), 2);
        assert_ne!(channels[0].schema.id, channels[1].schema.id);
        // Each column goes out under the schema that declares its own tags.
        for sent in channels {
            let expected = if sent.schema.proto.tags.is_empty() {
                expected_doubles(10..15)
            } else {
                assert_eq!(sent.schema.proto.tags["vehicle"], "x1");
                expected_doubles(0..5)
            };
            assert_eq!(sent_doubles(&[sent]), expected);
        }
    }
}

//! Columnar buffering and chunk construction for the channel-writer v2 `WriteStream` transport.
//!
//! Points are accumulated per schema id directly in columnar form ([`ColumnarPoints`]) and are
//! later split into [`PreparedChunk`]s that satisfy every protocol invariant (RFC §5.1, §6.1,
//! §6.4):
//!
//! * `1..=MAX_CHANNELS_PER_CHUNK` channels per chunk, each schema id at most once per chunk;
//! * `1..=MAX_POINTS_PER_COLUMN` points per column, `timestamps.len() == values.len()`;
//! * the exact encoded `WriteStreamRequest` size is `<= max_chunk_bytes` (except when a single
//!   point on its own is larger, which is emitted alone so progress is always made).
//!
//! Sizes are computed analytically per point (exact, not an estimate) so a column is sliced in
//! O(points) rather than re-encoding candidate chunks.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::sync::Arc;

use nominal_api::tonic::google::protobuf::Timestamp;
use nominal_api::tonic::io::nominal::scout::api::proto::array_points::ArrayType;
use nominal_api::tonic::io::nominal::scout::api::proto::points::PointsType;
use nominal_api::tonic::nominal::channel_writer::v2::channel_data;
use nominal_api::tonic::nominal::channel_writer::v2::values;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelData;
use nominal_api::tonic::nominal::channel_writer::v2::DoubleArray;
use nominal_api::tonic::nominal::channel_writer::v2::DoubleArrays;
use nominal_api::tonic::nominal::channel_writer::v2::Doubles;
use nominal_api::tonic::nominal::channel_writer::v2::Ints;
use nominal_api::tonic::nominal::channel_writer::v2::LogData;
use nominal_api::tonic::nominal::channel_writer::v2::PointData;
use nominal_api::tonic::nominal::channel_writer::v2::StringArray;
use nominal_api::tonic::nominal::channel_writer::v2::StringArrays;
use nominal_api::tonic::nominal::channel_writer::v2::Strings;
use nominal_api::tonic::nominal::channel_writer::v2::Structs;
use nominal_api::tonic::nominal::channel_writer::v2::Uint64s;
use nominal_api::tonic::nominal::channel_writer::v2::Values;
use nominal_api::tonic::nominal::channel_writer::v2::WriteChunk;
use nominal_api::tonic::nominal::domains::v1::axis_values;
use nominal_api::tonic::nominal::domains::v1::AxisValues;
use nominal_api::tonic::nominal::domains::v1::TimeAxisValues;
use parking_lot::Mutex;
use prost::bytes::Bytes;
use prost::encoding::encoded_len_varint;
use prost::Message;
use tokio::sync::futures::Notified;
use tokio::sync::Notify;

use super::budget::BudgetPermit;
use super::config::MAX_CHANNELS_PER_CHUNK;
use super::config::MAX_POINTS_PER_COLUMN;
use super::error::ChannelPointCount;
use super::schema::PoolSchemaRegistry;
use crate::types::ChannelDescriptor;

/// A chunk ready to be sent, together with its exact size and budget permit.
///
/// The `WriteChunk` is encoded exactly once when the chunk is built; sending or replaying it only
/// clones the reference-counted [`Bytes`]. It is decoded again only on the cold fallback path.
#[derive(Debug)]
pub(crate) struct PreparedChunk {
    /// The prost-encoded `WriteChunk`.
    pub encoded_chunk: Bytes,
    /// Exact `encoded_len` of the `WriteStreamRequest` carrying this chunk (sequence number
    /// counted at its maximum width).
    pub encoded_bytes: usize,
    pub point_count: usize,
    /// Unique schema ids in the chunk, in channel order.
    pub schema_ids: Vec<u32>,
    pub affected_channels: Vec<ChannelPointCount>,
    /// How many times the server rejected this chunk with a transient status.
    pub retry_count: usize,
    /// Held as an RAII guard until the chunk is acknowledged, spilled, or dropped.
    #[allow(dead_code)]
    pub permit: BudgetPermit,
}

impl PreparedChunk {
    /// Decodes the chunk again (tests and cold paths only).
    #[cfg(test)]
    pub(crate) fn decode_chunk(&self) -> WriteChunk {
        WriteChunk::decode(self.encoded_chunk.as_ref()).expect("encoded chunk must decode")
    }
}

/// Points of a single channel in columnar form.
#[derive(Debug)]
pub(crate) enum ColumnarPoints {
    Doubles {
        timestamps: Vec<Timestamp>,
        values: Vec<f64>,
    },
    Strings {
        timestamps: Vec<Timestamp>,
        values: Vec<String>,
    },
    Ints {
        timestamps: Vec<Timestamp>,
        values: Vec<i64>,
    },
    Uint64s {
        timestamps: Vec<Timestamp>,
        values: Vec<u64>,
    },
    DoubleArrays {
        timestamps: Vec<Timestamp>,
        values: Vec<Vec<f64>>,
    },
    StringArrays {
        timestamps: Vec<Timestamp>,
        values: Vec<Vec<String>>,
    },
    Structs {
        timestamps: Vec<Timestamp>,
        values: Vec<String>,
    },
}

fn extend_column<P, V>(
    timestamps: &mut Vec<Timestamp>,
    values: &mut Vec<V>,
    points: Vec<P>,
    split: impl Fn(P) -> (Option<Timestamp>, V),
) {
    timestamps.reserve(points.len());
    values.reserve(points.len());
    for point in points {
        let (ts, value) = split(point);
        timestamps.push(ts.unwrap_or_default());
        values.push(value);
    }
}

impl ColumnarPoints {
    fn empty_for(points: &PointsType) -> Option<Self> {
        let timestamps = Vec::new();
        Some(match points {
            PointsType::DoublePoints(_) => Self::Doubles {
                timestamps,
                values: Vec::new(),
            },
            PointsType::StringPoints(_) => Self::Strings {
                timestamps,
                values: Vec::new(),
            },
            PointsType::IntegerPoints(_) => Self::Ints {
                timestamps,
                values: Vec::new(),
            },
            PointsType::Uint64Points(_) => Self::Uint64s {
                timestamps,
                values: Vec::new(),
            },
            PointsType::StructPoints(_) => Self::Structs {
                timestamps,
                values: Vec::new(),
            },
            PointsType::ArrayPoints(arrays) => match arrays.array_type.as_ref()? {
                ArrayType::DoubleArrayPoints(_) => Self::DoubleArrays {
                    timestamps,
                    values: Vec::new(),
                },
                ArrayType::StringArrayPoints(_) => Self::StringArrays {
                    timestamps,
                    values: Vec::new(),
                },
            },
        })
    }

    /// Converts v1 points into a column. Returns `None` for an unset array type.
    ///
    /// Callers validate timestamps beforehand; a missing one defaults defensively.
    pub(crate) fn from_points_type(points: PointsType) -> Option<Self> {
        let mut column = Self::empty_for(&points)?;
        column.extend_from_points_type(points);
        Some(column)
    }

    /// Appends `points` to this column.
    ///
    /// Panics if the point type differs from the column's, which cannot happen for a given
    /// schema id.
    pub(crate) fn extend_from_points_type(&mut self, points: PointsType) {
        match (self, points) {
            (Self::Doubles { timestamps, values }, PointsType::DoublePoints(p)) => {
                extend_column(timestamps, values, p.points, |p| (p.timestamp, p.value));
            }
            (Self::Strings { timestamps, values }, PointsType::StringPoints(p)) => {
                extend_column(timestamps, values, p.points, |p| (p.timestamp, p.value));
            }
            (Self::Ints { timestamps, values }, PointsType::IntegerPoints(p)) => {
                extend_column(timestamps, values, p.points, |p| (p.timestamp, p.value));
            }
            (Self::Uint64s { timestamps, values }, PointsType::Uint64Points(p)) => {
                extend_column(timestamps, values, p.points, |p| (p.timestamp, p.value));
            }
            (Self::Structs { timestamps, values }, PointsType::StructPoints(p)) => {
                extend_column(timestamps, values, p.points, |p| {
                    (p.timestamp, p.json_string)
                });
            }
            (Self::DoubleArrays { timestamps, values }, PointsType::ArrayPoints(a)) => {
                match a.array_type {
                    Some(ArrayType::DoubleArrayPoints(p)) => {
                        extend_column(timestamps, values, p.points, |p| (p.timestamp, p.value));
                    }
                    other => panic!("point type mismatch for schema: {other:?}"),
                }
            }
            (Self::StringArrays { timestamps, values }, PointsType::ArrayPoints(a)) => {
                match a.array_type {
                    Some(ArrayType::StringArrayPoints(p)) => {
                        extend_column(timestamps, values, p.points, |p| (p.timestamp, p.value));
                    }
                    other => panic!("point type mismatch for schema: {other:?}"),
                }
            }
            (column, other) => {
                panic!("point type mismatch for schema: column {column:?}, points {other:?}")
            }
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Doubles { timestamps, .. }
            | Self::Strings { timestamps, .. }
            | Self::Ints { timestamps, .. }
            | Self::Uint64s { timestamps, .. }
            | Self::DoubleArrays { timestamps, .. }
            | Self::StringArrays { timestamps, .. }
            | Self::Structs { timestamps, .. } => timestamps.len(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn into_cursor(self) -> Cursor {
        match self {
            Self::Doubles { timestamps, values } => Cursor::Doubles(Col::new(timestamps, values)),
            Self::Strings { timestamps, values } => Cursor::Strings(Col::new(timestamps, values)),
            Self::Ints { timestamps, values } => Cursor::Ints(Col::new(timestamps, values)),
            Self::Uint64s { timestamps, values } => Cursor::Uint64s(Col::new(timestamps, values)),
            Self::DoubleArrays { timestamps, values } => {
                Cursor::DoubleArrays(Col::new(timestamps, values))
            }
            Self::StringArrays { timestamps, values } => {
                Cursor::StringArrays(Col::new(timestamps, values))
            }
            Self::Structs { timestamps, values } => {
                let values = values.into_iter().map(StructJson).collect();
                Cursor::Structs(Col::new(timestamps, values))
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Exact wire-size arithmetic
// ---------------------------------------------------------------------------------------------

fn varint_len(value: usize) -> usize {
    encoded_len_varint(value as u64)
}

/// Size of a length-delimited field with a one-byte tag and a payload of `len` bytes.
fn field_len(len: usize) -> usize {
    1 + varint_len(len) + len
}

/// Size of one `repeated Timestamp` element, including its tag and length prefix.
fn timestamp_wire_size(ts: &Timestamp) -> usize {
    field_len(ts.encoded_len())
}

/// Size of one `repeated string` element, including its tag and length prefix.
fn string_wire_size(s: &str) -> usize {
    field_len(s.len())
}

/// Exact size of a `WriteStreamRequest` carrying a chunk whose channel entries total
/// `chunk_len` bytes, with `sequence_number == u64::MAX` (a 10-byte varint plus its tag).
fn request_len(chunk_len: usize) -> usize {
    11 + field_len(chunk_len)
}

/// Exact size of a `ChannelData` entry within `WriteChunk.channels` (tag and length included).
///
/// `time_bytes` is the sum of the timestamps' wire sizes; `value_bytes` is the packed payload
/// size for packed value types or the sum of element wire sizes otherwise. The column is
/// assumed non-empty.
fn channel_entry_len(schema_id: u32, time_bytes: usize, value_bytes: usize, packed: bool) -> usize {
    let domain = field_len(time_bytes);
    let axes = field_len(domain);
    let typed = if packed {
        field_len(value_bytes)
    } else {
        value_bytes
    };
    let values_msg = field_len(typed);
    let values_field = field_len(values_msg);
    let point_data = axes + values_field;
    let schema = if schema_id == 0 {
        0
    } else {
        1 + varint_len(schema_id as usize)
    };
    let channel = schema + field_len(point_data);
    field_len(channel)
}

// ---------------------------------------------------------------------------------------------
// Column cursor (O(k) prefix extraction)
// ---------------------------------------------------------------------------------------------

/// Newtype so struct JSON columns convert to `Structs` rather than `Strings`.
struct StructJson(String);

trait ColumnValue: Sized {
    /// Whether the proto field is a packed scalar (`Doubles`, `Ints`, `Uint64s`).
    const PACKED: bool;

    /// Payload bytes contributed by one value (see [`channel_entry_len`]).
    fn wire_size(&self) -> usize;

    fn into_values(values: Vec<Self>) -> values::Values;
}

impl ColumnValue for f64 {
    // `nominal_channel_writer.proto` uses editions-unpacked repeated fields (`packed = "false"`).
    const PACKED: bool = false;

    fn wire_size(&self) -> usize {
        1 + 8
    }

    fn into_values(values: Vec<Self>) -> values::Values {
        values::Values::Doubles(Doubles { values })
    }
}

impl ColumnValue for i64 {
    const PACKED: bool = false;

    fn wire_size(&self) -> usize {
        1 + encoded_len_varint(*self as u64)
    }

    fn into_values(values: Vec<Self>) -> values::Values {
        values::Values::Ints(Ints { values })
    }
}

impl ColumnValue for u64 {
    const PACKED: bool = false;

    fn wire_size(&self) -> usize {
        1 + encoded_len_varint(*self)
    }

    fn into_values(values: Vec<Self>) -> values::Values {
        values::Values::Uint64s(Uint64s { values })
    }
}

impl ColumnValue for String {
    const PACKED: bool = false;

    fn wire_size(&self) -> usize {
        string_wire_size(self)
    }

    fn into_values(values: Vec<Self>) -> values::Values {
        values::Values::Strings(Strings { values })
    }
}

impl ColumnValue for StructJson {
    const PACKED: bool = false;

    fn wire_size(&self) -> usize {
        string_wire_size(&self.0)
    }

    fn into_values(values: Vec<Self>) -> values::Values {
        values::Values::Structs(Structs {
            values: values.into_iter().map(|v| v.0).collect(),
        })
    }
}

impl ColumnValue for Vec<f64> {
    const PACKED: bool = false;

    fn wire_size(&self) -> usize {
        field_len(self.len() * 9)
    }

    fn into_values(values: Vec<Self>) -> values::Values {
        values::Values::DoubleArrays(DoubleArrays {
            arrays: values
                .into_iter()
                .map(|values| DoubleArray { values })
                .collect(),
        })
    }
}

impl ColumnValue for Vec<String> {
    const PACKED: bool = false;

    fn wire_size(&self) -> usize {
        field_len(self.iter().map(|s| string_wire_size(s)).sum())
    }

    fn into_values(values: Vec<Self>) -> values::Values {
        values::Values::StringArrays(StringArrays {
            arrays: values
                .into_iter()
                .map(|values| StringArray { values })
                .collect(),
        })
    }
}

/// A column that supports peeking at sizes and removing a prefix in O(prefix length).
struct Col<T> {
    timestamps: VecDeque<Timestamp>,
    values: VecDeque<T>,
}

impl<T: ColumnValue> Col<T> {
    fn new(timestamps: Vec<Timestamp>, values: Vec<T>) -> Self {
        debug_assert_eq!(timestamps.len(), values.len());
        Self {
            timestamps: timestamps.into(),
            values: values.into(),
        }
    }

    fn len(&self) -> usize {
        self.timestamps.len()
    }

    /// Largest `k <= MAX_POINTS_PER_COLUMN` such that appending the first `k` points as one
    /// channel entry keeps the request within `max_request_bytes`, given the chunk already holds
    /// `chunk_len` bytes of entries.
    fn fit(&self, schema_id: u32, chunk_len: usize, max_request_bytes: usize) -> usize {
        let mut time_bytes = 0;
        let mut value_bytes = 0;
        let mut fit = 0;
        for (i, (ts, value)) in self
            .timestamps
            .iter()
            .zip(self.values.iter())
            .take(MAX_POINTS_PER_COLUMN)
            .enumerate()
        {
            time_bytes += timestamp_wire_size(ts);
            value_bytes += value.wire_size();
            let entry = channel_entry_len(schema_id, time_bytes, value_bytes, T::PACKED);
            if request_len(chunk_len + entry) > max_request_bytes {
                break;
            }
            fit = i + 1;
        }
        fit
    }

    /// Removes the first `count` points, returning them as a `ChannelData` and its exact entry
    /// size within the chunk.
    fn take(&mut self, schema_id: u32, count: usize) -> (ChannelData, usize) {
        let timestamps: Vec<Timestamp> = self.timestamps.drain(..count).collect();
        let values: Vec<T> = self.values.drain(..count).collect();
        let time_bytes = timestamps.iter().map(timestamp_wire_size).sum();
        let value_bytes = values.iter().map(ColumnValue::wire_size).sum();
        let entry = channel_entry_len(schema_id, time_bytes, value_bytes, T::PACKED);
        let data = ChannelData {
            schema_id,
            data: Some(channel_data::Data::Points(PointData {
                axes: Some(AxisValues {
                    domain: Some(axis_values::Domain::Time(TimeAxisValues { timestamps })),
                }),
                values: Some(Values {
                    values: Some(T::into_values(values)),
                }),
            })),
        };
        debug_assert_eq!(field_len(data.encoded_len()), entry);
        (data, entry)
    }
}

enum Cursor {
    Doubles(Col<f64>),
    Strings(Col<String>),
    Ints(Col<i64>),
    Uint64s(Col<u64>),
    DoubleArrays(Col<Vec<f64>>),
    StringArrays(Col<Vec<String>>),
    Structs(Col<StructJson>),
}

macro_rules! with_col {
    ($cursor:expr, $col:ident => $body:expr) => {
        match $cursor {
            Cursor::Doubles($col) => $body,
            Cursor::Strings($col) => $body,
            Cursor::Ints($col) => $body,
            Cursor::Uint64s($col) => $body,
            Cursor::DoubleArrays($col) => $body,
            Cursor::StringArrays($col) => $body,
            Cursor::Structs($col) => $body,
        }
    };
}

impl Cursor {
    fn len(&self) -> usize {
        with_col!(self, c => c.len())
    }

    fn fit(&self, schema_id: u32, chunk_len: usize, max_request_bytes: usize) -> usize {
        with_col!(self, c => c.fit(schema_id, chunk_len, max_request_bytes))
    }

    fn take(&mut self, schema_id: u32, count: usize) -> (ChannelData, usize) {
        with_col!(self, c => c.take(schema_id, count))
    }
}

// ---------------------------------------------------------------------------------------------
// Chunk building
// ---------------------------------------------------------------------------------------------

/// A sealed, encoded chunk before its permit is assigned.
struct Draft {
    encoded_chunk: Bytes,
    schema_ids: Vec<u32>,
    counts: Vec<(u32, usize)>,
    total_points: usize,
    encoded_bytes: usize,
}

/// The chunk currently being filled.
#[derive(Default)]
struct Accumulator {
    channels: Vec<ChannelData>,
    counts: Vec<(u32, usize)>,
    /// Sum of the entries' sizes (the encoded size of the `WriteChunk`).
    chunk_len: usize,
}

impl Accumulator {
    fn seal(&mut self) -> Option<Draft> {
        if self.channels.is_empty() {
            return None;
        }
        let acc = std::mem::take(self);
        let schema_ids = acc.counts.iter().map(|(id, _)| *id).collect();
        let total_points = acc.counts.iter().map(|(_, n)| *n).sum();
        let chunk = WriteChunk {
            channels: acc.channels,
        };
        debug_assert_eq!(chunk.encoded_len(), acc.chunk_len);
        let encoded_chunk = Bytes::from(chunk.encode_to_vec());
        let encoded_bytes = request_len(encoded_chunk.len());
        Some(Draft {
            encoded_chunk,
            schema_ids,
            counts: acc.counts,
            total_points,
            encoded_bytes,
        })
    }
}

/// Splits the buffered `columns` into protocol-valid chunks, distributing `permit` so that each
/// chunk's permit equals its `encoded_bytes` and no bytes are leaked.
pub(crate) fn build_chunks(
    columns: BTreeMap<u32, ColumnarPoints>,
    permit: BudgetPermit,
    registry: &PoolSchemaRegistry,
    max_chunk_bytes: usize,
) -> Vec<PreparedChunk> {
    build_chunks_with(columns, permit, max_chunk_bytes, |id| {
        registry.get_descriptor(id)
    })
}

fn build_chunks_with(
    columns: BTreeMap<u32, ColumnarPoints>,
    mut permit: BudgetPermit,
    max_chunk_bytes: usize,
    describe: impl Fn(u32) -> Option<ChannelDescriptor>,
) -> Vec<PreparedChunk> {
    let mut pending: VecDeque<(u32, Cursor)> = columns
        .into_iter()
        .filter(|(_, column)| !column.is_empty())
        .map(|(id, column)| (id, column.into_cursor()))
        .collect();

    let mut drafts: Vec<Draft> = Vec::new();
    let mut acc = Accumulator::default();

    while let Some((schema_id, cursor)) = pending.front_mut() {
        let schema_id = *schema_id;
        if cursor.len() == 0 {
            pending.pop_front();
            continue;
        }
        if acc.channels.len() >= MAX_CHANNELS_PER_CHUNK {
            drafts.extend(acc.seal());
            continue;
        }
        let mut count = cursor.fit(schema_id, acc.chunk_len, max_chunk_bytes);
        if count == 0 {
            if !acc.channels.is_empty() {
                drafts.extend(acc.seal());
                continue;
            }
            // A single point larger than the target: emit it alone to make progress.
            count = 1;
        }
        let (data, entry) = cursor.take(schema_id, count);
        acc.channels.push(data);
        acc.counts.push((schema_id, count));
        acc.chunk_len += entry;
        if cursor.len() == 0 {
            pending.pop_front();
        } else {
            // The column did not fit entirely; its remainder must go to a fresh chunk so a
            // schema id never repeats within one chunk.
            drafts.extend(acc.seal());
        }
    }
    drafts.extend(acc.seal());

    let Some(last) = drafts.pop() else {
        return Vec::new();
    };
    let mut prepared = Vec::with_capacity(drafts.len() + 1);
    for draft in drafts {
        let mut chunk_permit = permit.split_off(draft.encoded_bytes);
        chunk_permit.adjust(draft.encoded_bytes);
        prepared.push(finish(draft, chunk_permit, &describe));
    }
    permit.adjust(last.encoded_bytes);
    prepared.push(finish(last, permit, &describe));
    prepared
}

fn finish(
    draft: Draft,
    permit: BudgetPermit,
    describe: &impl Fn(u32) -> Option<ChannelDescriptor>,
) -> PreparedChunk {
    let affected_channels = draft
        .counts
        .iter()
        .filter_map(|(id, points)| {
            describe(*id).map(|channel| ChannelPointCount {
                channel,
                points: *points,
            })
        })
        .collect();
    PreparedChunk {
        encoded_chunk: draft.encoded_chunk,
        encoded_bytes: draft.encoded_bytes,
        point_count: draft.total_points,
        schema_ids: draft.schema_ids,
        affected_channels,
        retry_count: 0,
        permit,
    }
}

/// The columns and points of a chunk that the server named.
#[derive(Debug, Default)]
pub(crate) struct Carve {
    pub columns: BTreeSet<usize>,
    /// Point indexes per column.
    pub points: BTreeMap<usize, BTreeSet<usize>>,
}

/// Splits `chunk` into what stays and what `carve` takes out, in that order.
///
/// The part that stays is `None` when `carve` takes everything. Gives the chunk back unchanged
/// when it does not decode or when `carve` names nothing in it. The permit is divided so each
/// part's permit equals its `encoded_bytes`.
pub(crate) fn carve_chunk(
    chunk: PreparedChunk,
    carve: &Carve,
    registry: &PoolSchemaRegistry,
) -> Result<(Option<PreparedChunk>, PreparedChunk), PreparedChunk> {
    carve_chunk_with(chunk, carve, |id| registry.get_descriptor(id))
}

fn carve_chunk_with(
    chunk: PreparedChunk,
    carve: &Carve,
    describe: impl Fn(u32) -> Option<ChannelDescriptor>,
) -> Result<(Option<PreparedChunk>, PreparedChunk), PreparedChunk> {
    let Ok(decoded) = WriteChunk::decode(chunk.encoded_chunk.as_ref()) else {
        return Err(chunk);
    };
    let mut kept = Vec::new();
    let mut taken = Vec::new();
    for (index, column) in decoded.channels.into_iter().enumerate() {
        if carve.columns.contains(&index) {
            taken.push(column);
            continue;
        }
        match carve.points.get(&index) {
            Some(points) => {
                let (stays, goes) = split_points(column, points);
                kept.extend(stays);
                taken.extend(goes);
            }
            None => kept.push(column),
        }
    }
    if taken.is_empty() {
        return Err(chunk);
    }
    let PreparedChunk {
        mut permit,
        retry_count,
        ..
    } = chunk;

    let taken = draft_of(taken);
    let mut taken_permit = permit.split_off(taken.encoded_bytes);
    taken_permit.adjust(taken.encoded_bytes);
    let mut taken = finish(taken, taken_permit, &describe);
    taken.retry_count = retry_count;

    let kept = (!kept.is_empty()).then(|| {
        let kept = draft_of(kept);
        permit.adjust(kept.encoded_bytes);
        let mut kept = finish(kept, permit, &describe);
        kept.retry_count = retry_count;
        kept
    });
    Ok((kept, taken))
}

/// Splits one column into the points not in `points` and the points in it. Either side is
/// `None` when it has no points.
fn split_points(
    column: ChannelData,
    points: &BTreeSet<usize>,
) -> (Option<ChannelData>, Option<ChannelData>) {
    let schema_id = column.schema_id;
    let (stays, goes) = match column.data {
        Some(channel_data::Data::Points(data)) => {
            let timestamps = data
                .axes
                .and_then(|axes| axes.domain)
                .map(|axis_values::Domain::Time(time)| time.timestamps)
                .unwrap_or_default();
            let (stay_times, go_times) = partition_by_index(timestamps, points);
            let (stay_values, go_values) = match data.values.and_then(|v| v.values) {
                Some(values) => {
                    let (stays, goes) = split_values(values, points);
                    (Some(stays), Some(goes))
                }
                None => (None, None),
            };
            (
                (!stay_times.is_empty()).then(|| time_points(stay_times, stay_values)),
                (!go_times.is_empty()).then(|| time_points(go_times, go_values)),
            )
        }
        Some(channel_data::Data::Logs(data)) => {
            let timestamps = data.timestamps.map(|t| t.timestamps).unwrap_or_default();
            let (stay_times, go_times) = partition_by_index(timestamps, points);
            let (stay_logs, go_logs) = partition_by_index(data.logs, points);
            let logs = |timestamps: Vec<Timestamp>, logs| {
                (!timestamps.is_empty()).then_some(channel_data::Data::Logs(LogData {
                    timestamps: Some(TimeAxisValues { timestamps }),
                    logs,
                }))
            };
            (logs(stay_times, stay_logs), logs(go_times, go_logs))
        }
        None => (None, None),
    };
    let column = |data| ChannelData {
        schema_id,
        data: Some(data),
    };
    (stays.map(column), goes.map(column))
}

fn time_points(timestamps: Vec<Timestamp>, values: Option<values::Values>) -> channel_data::Data {
    channel_data::Data::Points(PointData {
        axes: Some(AxisValues {
            domain: Some(axis_values::Domain::Time(TimeAxisValues { timestamps })),
        }),
        values: Some(Values { values }),
    })
}

fn split_values(
    values: values::Values,
    points: &BTreeSet<usize>,
) -> (values::Values, values::Values) {
    macro_rules! split {
        ($variant:ident, $field:ident, $wrapped:expr) => {{
            let (stays, goes) = partition_by_index($wrapped.$field, points);
            (
                values::Values::$variant($variant { $field: stays }),
                values::Values::$variant($variant { $field: goes }),
            )
        }};
    }
    match values {
        values::Values::Doubles(v) => split!(Doubles, values, v),
        values::Values::Strings(v) => split!(Strings, values, v),
        values::Values::Ints(v) => split!(Ints, values, v),
        values::Values::Uint64s(v) => split!(Uint64s, values, v),
        values::Values::DoubleArrays(v) => split!(DoubleArrays, arrays, v),
        values::Values::StringArrays(v) => split!(StringArrays, arrays, v),
        values::Values::Structs(v) => split!(Structs, values, v),
    }
}

fn partition_by_index<T>(items: Vec<T>, indexes: &BTreeSet<usize>) -> (Vec<T>, Vec<T>) {
    let (goes, stays): (Vec<_>, Vec<_>) = items
        .into_iter()
        .enumerate()
        .partition(|(index, _)| indexes.contains(index));
    (
        stays.into_iter().map(|(_, item)| item).collect(),
        goes.into_iter().map(|(_, item)| item).collect(),
    )
}

/// Encodes `columns` as one chunk carrying `permit`, resized to the chunk's exact size.
pub(crate) fn chunk_of_columns(
    columns: Vec<ChannelData>,
    mut permit: BudgetPermit,
    retry_count: usize,
    registry: &PoolSchemaRegistry,
) -> PreparedChunk {
    let draft = draft_of(columns);
    permit.adjust(draft.encoded_bytes);
    let mut chunk = finish(draft, permit, &|id| registry.get_descriptor(id));
    chunk.retry_count = retry_count;
    chunk
}

/// Splits `chunk` roughly in half, by columns when it has several and by points otherwise.
/// Gives it back when it holds a single point.
pub(crate) fn halve_chunk(
    chunk: PreparedChunk,
    registry: &PoolSchemaRegistry,
) -> Result<(PreparedChunk, PreparedChunk), PreparedChunk> {
    let columns = chunk.schema_ids.len();
    let carve = if columns > 1 {
        Carve {
            columns: (columns / 2..columns).collect(),
            ..Carve::default()
        }
    } else {
        let points = chunk.point_count;
        Carve {
            points: BTreeMap::from([(0, (points / 2..points).collect())]),
            ..Carve::default()
        }
    };
    match carve_chunk(chunk, &carve, registry) {
        Ok((Some(first), second)) => Ok((first, second)),
        Ok((None, whole)) | Err(whole) => Err(whole),
    }
}

fn draft_of(channels: Vec<ChannelData>) -> Draft {
    let counts: Vec<(u32, usize)> = channels
        .iter()
        .map(|column| (column.schema_id, points_in(column)))
        .collect();
    let schema_ids = counts.iter().map(|(id, _)| *id).collect();
    let total_points = counts.iter().map(|(_, n)| *n).sum();
    let encoded_chunk = Bytes::from(WriteChunk { channels }.encode_to_vec());
    let encoded_bytes = request_len(encoded_chunk.len());
    Draft {
        encoded_chunk,
        schema_ids,
        counts,
        total_points,
        encoded_bytes,
    }
}

fn points_in(column: &ChannelData) -> usize {
    match &column.data {
        Some(channel_data::Data::Points(points)) => points
            .axes
            .as_ref()
            .and_then(|axes| axes.domain.as_ref())
            .map_or(0, |axis_values::Domain::Time(time)| time.timestamps.len()),
        Some(channel_data::Data::Logs(logs)) => logs
            .timestamps
            .as_ref()
            .map_or(0, |time| time.timestamps.len()),
        None => 0,
    }
}

// ---------------------------------------------------------------------------------------------
// Stream buffer
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Default)]
struct StreamBufferInner {
    columns: BTreeMap<u32, ColumnarPoints>,
    permit: Option<BudgetPermit>,
    total_points: usize,
}

/// Per-stream columnar accumulation buffer shared between producers and the sender task.
#[derive(Debug)]
pub(crate) struct StreamBuffer {
    inner: Mutex<StreamBufferInner>,
    notify: Notify,
}

impl StreamBuffer {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(StreamBufferInner::default()),
            notify: Notify::new(),
        })
    }

    /// Appends `points` to the column for `schema_id`, retaining `permit` until [`Self::take`].
    ///
    /// Wakes the sender once any trigger is reached.
    pub(crate) fn push(
        &self,
        schema_id: u32,
        points: PointsType,
        permit: BudgetPermit,
        max_points_trigger: usize,
        max_bytes_trigger: usize,
    ) {
        let should_notify = {
            let mut inner = self.inner.lock();
            let (added, column_len) = match inner.columns.entry(schema_id) {
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    let column = entry.get_mut();
                    let before = column.len();
                    column.extend_from_points_type(points);
                    (column.len() - before, column.len())
                }
                std::collections::btree_map::Entry::Vacant(entry) => {
                    match ColumnarPoints::from_points_type(points) {
                        Some(column) if !column.is_empty() => {
                            let len = column.len();
                            entry.insert(column);
                            (len, len)
                        }
                        // Nothing to buffer: dropping the permit releases its bytes.
                        _ => return,
                    }
                }
            };
            inner.total_points += added;
            match inner.permit.as_mut() {
                Some(existing) => existing.merge(permit),
                None => inner.permit = Some(permit),
            }
            let estimated_bytes = inner.permit.as_ref().map_or(0, BudgetPermit::bytes);
            inner.total_points >= max_points_trigger
                || estimated_bytes >= max_bytes_trigger
                || column_len >= MAX_POINTS_PER_COLUMN
        };
        // The mutex is released before waking the consumer.
        if should_notify {
            self.notify.notify_one();
        }
    }

    /// Drains the buffer, returning `None` if it holds no points.
    pub(crate) fn take(&self) -> Option<(BTreeMap<u32, ColumnarPoints>, BudgetPermit)> {
        let mut inner = self.inner.lock();
        if inner.total_points == 0 || inner.columns.is_empty() {
            return None;
        }
        let permit = inner.permit.take()?;
        inner.total_points = 0;
        Some((std::mem::take(&mut inner.columns), permit))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.inner.lock().total_points == 0
    }

    pub(crate) fn notified(&self) -> Notified<'_> {
        self.notify.notified()
    }

    pub(crate) fn wake(&self) {
        self.notify.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use nominal_api::tonic::io::nominal::scout::api::proto::ArrayPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::DoubleArrayPoint;
    use nominal_api::tonic::io::nominal::scout::api::proto::DoubleArrayPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoint;
    use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::IntegerPoint;
    use nominal_api::tonic::io::nominal::scout::api::proto::IntegerPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::StringArrayPoint;
    use nominal_api::tonic::io::nominal::scout::api::proto::StringArrayPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::StringPoint;
    use nominal_api::tonic::io::nominal::scout::api::proto::StringPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::StructPoint;
    use nominal_api::tonic::io::nominal::scout::api::proto::StructPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::Uint64Point;
    use nominal_api::tonic::io::nominal::scout::api::proto::Uint64Points;

    use nominal_api::tonic::nominal::channel_writer::v2::write_stream_request;
    use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamRequest;

    use super::super::budget::ByteBudget;
    use super::*;

    fn ts(i: usize) -> Option<Timestamp> {
        Some(Timestamp {
            seconds: 1_700_000_000 + i as i64,
            nanos: (i as i32 * 7) % 1_000_000_000,
        })
    }

    fn doubles(n: usize) -> PointsType {
        PointsType::DoublePoints(DoublePoints {
            points: (0..n)
                .map(|i| DoublePoint {
                    timestamp: ts(i),
                    value: i as f64 * 0.5,
                })
                .collect(),
        })
    }

    fn strings(n: usize, len: usize) -> PointsType {
        PointsType::StringPoints(StringPoints {
            points: (0..n)
                .map(|i| StringPoint {
                    timestamp: ts(i),
                    value: format!("{i:0>len$}"),
                })
                .collect(),
        })
    }

    fn string_arrays(n: usize, elements: usize) -> PointsType {
        PointsType::ArrayPoints(ArrayPoints {
            array_type: Some(ArrayType::StringArrayPoints(StringArrayPoints {
                points: (0..n)
                    .map(|i| StringArrayPoint {
                        timestamp: ts(i),
                        value: (0..elements).map(|e| format!("e{i}-{e}")).collect(),
                    })
                    .collect(),
            })),
        })
    }

    fn describe(id: u32) -> Option<ChannelDescriptor> {
        Some(ChannelDescriptor::new(format!("ch{id}")))
    }

    fn permit_for(columns: &BTreeMap<u32, ColumnarPoints>) -> (Arc<ByteBudget>, BudgetPermit) {
        let budget = ByteBudget::new(1 << 30);
        let bytes = columns.values().map(|c| c.len() * 16).sum::<usize>().max(1);
        let permit = budget.acquire_blocking(bytes);
        (budget, permit)
    }

    fn build(
        columns: BTreeMap<u32, ColumnarPoints>,
        max: usize,
    ) -> (Arc<ByteBudget>, Vec<PreparedChunk>) {
        let (budget, permit) = permit_for(&columns);
        let chunks = build_chunks_with(columns, permit, max, describe);
        (budget, chunks)
    }

    fn point_data(channel: &ChannelData) -> &PointData {
        match channel.data.as_ref().unwrap() {
            channel_data::Data::Points(p) => p,
            other => panic!("unexpected data {other:?}"),
        }
    }

    fn timestamps_of(pd: &PointData) -> &[Timestamp] {
        match pd.axes.as_ref().unwrap().domain.as_ref().unwrap() {
            axis_values::Domain::Time(t) => &t.timestamps,
        }
    }

    fn values_of(pd: &PointData) -> &values::Values {
        pd.values.as_ref().unwrap().values.as_ref().unwrap()
    }

    fn column_len(pd: &PointData) -> usize {
        match values_of(pd) {
            values::Values::Doubles(v) => v.values.len(),
            values::Values::Strings(v) => v.values.len(),
            values::Values::Ints(v) => v.values.len(),
            values::Values::Uint64s(v) => v.values.len(),
            values::Values::DoubleArrays(v) => v.arrays.len(),
            values::Values::StringArrays(v) => v.arrays.len(),
            values::Values::Structs(v) => v.values.len(),
        }
    }

    /// Asserts every protocol invariant on `chunks` and returns the total point count.
    fn check_invariants(chunks: &[PreparedChunk], max: usize) -> usize {
        let mut total = 0;
        for c in chunks {
            let chunk = c.decode_chunk();
            assert!(!chunk.channels.is_empty());
            assert!(chunk.channels.len() <= MAX_CHANNELS_PER_CHUNK);
            let mut ids: Vec<u32> = chunk.channels.iter().map(|ch| ch.schema_id).collect();
            assert_eq!(ids, c.schema_ids);
            ids.sort_unstable();
            ids.dedup();
            assert_eq!(ids.len(), chunk.channels.len(), "schema id repeated");
            assert_eq!(c.retry_count, 0);
            let mut points = 0;
            for ch in &chunk.channels {
                let pd = point_data(ch);
                let n = column_len(pd);
                assert!((1..=MAX_POINTS_PER_COLUMN).contains(&n));
                assert_eq!(timestamps_of(pd).len(), n);
                points += n;
            }
            assert_eq!(points, c.point_count);
            assert_eq!(
                points,
                c.affected_channels.iter().map(|p| p.points).sum::<usize>()
            );
            let encoded = WriteStreamRequest {
                sequence_number: u64::MAX,
                request: Some(write_stream_request::Request::Chunk(chunk.clone())),
            }
            .encoded_len();
            assert_eq!(encoded, c.encoded_bytes);
            if c.point_count > 1 {
                assert!(c.encoded_bytes <= max, "{} > {max}", c.encoded_bytes);
            }
            assert_eq!(c.permit.bytes(), c.encoded_bytes);
            total += points;
        }
        total
    }

    fn column_of(points: PointsType) -> BTreeMap<u32, ColumnarPoints> {
        BTreeMap::from([(1, ColumnarPoints::from_points_type(points).unwrap())])
    }

    #[test]
    fn all_point_types_round_trip() {
        let n = 5;
        let mut columns = BTreeMap::new();
        columns.insert(1, ColumnarPoints::from_points_type(doubles(n)).unwrap());
        columns.insert(2, ColumnarPoints::from_points_type(strings(n, 3)).unwrap());
        columns.insert(
            3,
            ColumnarPoints::from_points_type(PointsType::IntegerPoints(IntegerPoints {
                points: (0..n)
                    .map(|i| IntegerPoint {
                        timestamp: ts(i),
                        value: i as i64 - 2_000_000_000_000,
                    })
                    .collect(),
            }))
            .unwrap(),
        );
        columns.insert(
            4,
            ColumnarPoints::from_points_type(PointsType::Uint64Points(Uint64Points {
                points: (0..n)
                    .map(|i| Uint64Point {
                        timestamp: ts(i),
                        value: u64::MAX - i as u64,
                    })
                    .collect(),
            }))
            .unwrap(),
        );
        columns.insert(
            5,
            ColumnarPoints::from_points_type(PointsType::ArrayPoints(ArrayPoints {
                array_type: Some(ArrayType::DoubleArrayPoints(DoubleArrayPoints {
                    points: (0..n)
                        .map(|i| DoubleArrayPoint {
                            timestamp: ts(i),
                            value: (0..i).map(|v| v as f64).collect(),
                        })
                        .collect(),
                })),
            }))
            .unwrap(),
        );
        columns.insert(
            6,
            ColumnarPoints::from_points_type(string_arrays(n, 2)).unwrap(),
        );
        columns.insert(
            7,
            ColumnarPoints::from_points_type(PointsType::StructPoints(StructPoints {
                points: (0..n)
                    .map(|i| StructPoint {
                        timestamp: ts(i),
                        json_string: format!("{{\"a\":{i}}}"),
                    })
                    .collect(),
            }))
            .unwrap(),
        );

        let (_budget, chunks) = build(columns, 1 << 20);
        assert_eq!(chunks.len(), 1);
        assert_eq!(check_invariants(&chunks, 1 << 20), 7 * n);
        let expected_ts: Vec<Timestamp> = (0..n).map(|i| ts(i).unwrap()).collect();
        for ch in &chunks[0].decode_chunk().channels {
            let pd = point_data(ch);
            assert_eq!(timestamps_of(pd), expected_ts.as_slice());
            match (ch.schema_id, values_of(pd)) {
                (1, values::Values::Doubles(v)) => {
                    assert_eq!(v.values, (0..n).map(|i| i as f64 * 0.5).collect::<Vec<_>>());
                }
                (2, values::Values::Strings(v)) => {
                    assert_eq!(
                        v.values,
                        (0..n).map(|i| format!("{i:0>3}")).collect::<Vec<_>>()
                    );
                }
                (3, values::Values::Ints(v)) => {
                    assert_eq!(
                        v.values,
                        (0..n)
                            .map(|i| i as i64 - 2_000_000_000_000)
                            .collect::<Vec<_>>()
                    );
                }
                (4, values::Values::Uint64s(v)) => {
                    assert_eq!(
                        v.values,
                        (0..n).map(|i| u64::MAX - i as u64).collect::<Vec<_>>()
                    );
                }
                (5, values::Values::DoubleArrays(v)) => {
                    for (i, a) in v.arrays.iter().enumerate() {
                        assert_eq!(a.values, (0..i).map(|x| x as f64).collect::<Vec<_>>());
                    }
                }
                (6, values::Values::StringArrays(v)) => {
                    for (i, a) in v.arrays.iter().enumerate() {
                        assert_eq!(a.values, vec![format!("e{i}-0"), format!("e{i}-1")]);
                    }
                }
                (7, values::Values::Structs(v)) => {
                    assert_eq!(
                        v.values,
                        (0..n).map(|i| format!("{{\"a\":{i}}}")).collect::<Vec<_>>()
                    );
                }
                (id, other) => panic!("schema {id}: unexpected {other:?}"),
            }
        }
    }

    #[test]
    fn extend_appends_in_order() {
        let mut column = ColumnarPoints::from_points_type(doubles(3)).unwrap();
        column.extend_from_points_type(doubles(2));
        assert_eq!(column.len(), 5);
        assert!(!column.is_empty());
        match column {
            ColumnarPoints::Doubles { timestamps, values } => {
                assert_eq!(timestamps.len(), 5);
                assert_eq!(values, vec![0.0, 0.5, 1.0, 0.0, 0.5]);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn over_fifty_thousand_points_split_with_unique_schema_per_chunk() {
        let n = 2 * MAX_POINTS_PER_COLUMN + 123;
        let (_budget, chunks) = build(column_of(doubles(n)), 48 * 1024 * 1024);
        assert_eq!(chunks.len(), 3);
        assert_eq!(check_invariants(&chunks, 48 * 1024 * 1024), n);
        // Order is preserved across the split.
        let mut expected = 0;
        for c in &chunks {
            let chunk = c.decode_chunk();
            assert_eq!(chunk.channels.len(), 1);
            match values_of(point_data(&chunk.channels[0])) {
                values::Values::Doubles(v) => {
                    for value in &v.values {
                        assert_eq!(*value, expected as f64 * 0.5);
                        expected += 1;
                    }
                }
                other => panic!("unexpected {other:?}"),
            }
        }
    }

    #[test]
    fn large_strings_split_by_encoded_bytes() {
        let max = 100_000;
        let n = 500;
        let (_budget, chunks) = build(column_of(strings(n, 10_000)), max);
        assert!(chunks.len() > 1);
        assert!(chunks.iter().all(|c| c.point_count < MAX_POINTS_PER_COLUMN));
        assert_eq!(check_invariants(&chunks, max), n);
        // Chunks are packed tightly: all but the last must not have room for another string.
        for c in &chunks[..chunks.len() - 1] {
            assert!(c.encoded_bytes + 10_000 > max);
        }
    }

    #[test]
    fn full_string_arrays_split_by_encoded_bytes() {
        let max = 64 * 1024;
        let n = 200;
        let (_budget, chunks) = build(column_of(string_arrays(n, 999)), max);
        assert!(chunks.len() > 1);
        assert_eq!(check_invariants(&chunks, max), n);
    }

    #[test]
    fn many_channels_respect_limits_and_order() {
        let channels = 300u32;
        let per_channel = 40;
        let max = 20_000;
        let mut columns = BTreeMap::new();
        for id in 1..=channels {
            let points = if id % 2 == 0 {
                doubles(per_channel)
            } else {
                strings(per_channel, 20)
            };
            columns.insert(id, ColumnarPoints::from_points_type(points).unwrap());
        }
        let (_budget, chunks) = build(columns, max);
        assert!(chunks.len() > 1);
        assert_eq!(
            check_invariants(&chunks, max),
            channels as usize * per_channel
        );
        // Each channel's points are contiguous and in order.
        let mut seen: BTreeMap<u32, usize> = BTreeMap::new();
        for c in &chunks {
            for ch in &c.decode_chunk().channels {
                let pd = point_data(ch);
                let start = *seen.get(&ch.schema_id).unwrap_or(&0);
                for (j, t) in timestamps_of(pd).iter().enumerate() {
                    assert_eq!(*t, ts(start + j).unwrap());
                }
                *seen.entry(ch.schema_id).or_default() += column_len(pd);
            }
        }
        assert_eq!(seen.len(), channels as usize);
        assert!(seen.values().all(|n| *n == per_channel));
    }

    #[test]
    fn oversized_single_point_still_makes_progress() {
        let (_budget, chunks) = build(column_of(strings(3, 1_000)), 10);
        assert_eq!(chunks.len(), 3);
        assert!(chunks.iter().all(|c| c.point_count == 1));
    }

    #[test]
    fn permits_match_encoded_bytes_and_release_on_drop() {
        let n = 3 * MAX_POINTS_PER_COLUMN;
        let columns = column_of(doubles(n));
        let budget = ByteBudget::new(1 << 30);
        let permit = budget.acquire_blocking(n * 16);
        let chunks = build_chunks_with(columns, permit, 1 << 20, describe);
        assert!(chunks.len() > 3);
        let sum: usize = chunks.iter().map(|c| c.encoded_bytes).sum();
        assert_eq!(chunks.iter().map(|c| c.permit.bytes()).sum::<usize>(), sum);
        assert_eq!(budget.used_bytes(), sum);
        drop(chunks);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn carve_separates_named_columns_and_divides_the_permit() {
        let mut columns = BTreeMap::new();
        columns.insert(1, ColumnarPoints::from_points_type(doubles(3)).unwrap());
        columns.insert(2, ColumnarPoints::from_points_type(strings(2, 4)).unwrap());
        columns.insert(3, ColumnarPoints::from_points_type(doubles(5)).unwrap());
        let (budget, mut chunks) = build(columns, 1 << 20);
        let mut chunk = chunks.pop().unwrap();
        chunk.retry_count = 2;

        let carve = Carve {
            columns: BTreeSet::from([1]),
            ..Carve::default()
        };
        let (sent, held) = carve_chunk_with(chunk, &carve, describe).unwrap();
        let sent = sent.unwrap();

        assert_eq!(sent.schema_ids, vec![1, 3]);
        assert_eq!(sent.point_count, 8);
        assert_eq!(held.schema_ids, vec![2]);
        assert_eq!(held.point_count, 2);
        assert_eq!(
            held.affected_channels[0].channel,
            ChannelDescriptor::new("ch2")
        );
        assert_eq!((sent.retry_count, held.retry_count), (2, 2));
        assert_eq!(sent.decode_chunk().channels.len(), 2);
        for part in [&sent, &held] {
            assert_eq!(part.permit.bytes(), part.encoded_bytes);
            assert_eq!(part.encoded_bytes, request_len(part.encoded_chunk.len()));
        }
        assert_eq!(budget.used_bytes(), sent.encoded_bytes + held.encoded_bytes);
        drop((sent, held));
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn carve_takes_named_points_and_keeps_the_rest_of_their_column() {
        let mut columns = BTreeMap::new();
        columns.insert(1, ColumnarPoints::from_points_type(doubles(4)).unwrap());
        columns.insert(2, ColumnarPoints::from_points_type(strings(2, 4)).unwrap());
        let (budget, mut chunks) = build(columns, 1 << 20);
        let chunk = chunks.pop().unwrap();
        let original = chunk.decode_chunk();

        let carve = Carve {
            points: BTreeMap::from([(0, BTreeSet::from([1, 3]))]),
            ..Carve::default()
        };
        let (kept, taken) = carve_chunk_with(chunk, &carve, describe).unwrap();
        let kept = kept.unwrap();

        assert_eq!(kept.schema_ids, vec![1, 2]);
        assert_eq!(kept.point_count, 4);
        assert_eq!(taken.schema_ids, vec![1]);
        assert_eq!(taken.point_count, 2);
        let original_times = timestamps_of(point_data(&original.channels[0]));
        let kept_chunk = kept.decode_chunk();
        let taken_chunk = taken.decode_chunk();
        assert_eq!(
            timestamps_of(point_data(&kept_chunk.channels[0])),
            &[original_times[0], original_times[2]]
        );
        assert_eq!(
            timestamps_of(point_data(&taken_chunk.channels[0])),
            &[original_times[1], original_times[3]]
        );
        assert_eq!(kept_chunk.channels[1], original.channels[1]);
        assert_eq!(
            budget.used_bytes(),
            kept.encoded_bytes + taken.encoded_bytes
        );
    }

    #[test]
    fn carve_of_every_column_leaves_nothing_and_releases_the_rest_of_the_permit() {
        let mut columns = BTreeMap::new();
        columns.insert(1, ColumnarPoints::from_points_type(doubles(3)).unwrap());
        columns.insert(2, ColumnarPoints::from_points_type(doubles(3)).unwrap());
        let (budget, mut chunks) = build(columns, 1 << 20);
        let chunk = chunks.pop().unwrap();

        let carve = Carve {
            columns: BTreeSet::from([0, 1]),
            ..Carve::default()
        };
        let (kept, taken) = carve_chunk_with(chunk, &carve, describe).unwrap();
        assert!(kept.is_none());
        assert_eq!(taken.schema_ids, vec![1, 2]);
        assert_eq!(budget.used_bytes(), taken.encoded_bytes);
    }

    #[test]
    fn carve_naming_nothing_in_the_chunk_gives_it_back() {
        let mut columns = BTreeMap::new();
        columns.insert(1, ColumnarPoints::from_points_type(doubles(3)).unwrap());
        let (_budget, mut chunks) = build(columns, 1 << 20);
        let chunk = chunks.pop().unwrap();

        let carve = Carve {
            columns: BTreeSet::from([7]),
            points: BTreeMap::from([(0, BTreeSet::from([9]))]),
        };
        let chunk = carve_chunk_with(chunk, &carve, describe).unwrap_err();
        assert_eq!(chunk.schema_ids, vec![1]);
    }

    #[test]
    fn empty_input_releases_permit() {
        let budget = ByteBudget::new(1024);
        let permit = budget.acquire_blocking(100);
        let chunks = build_chunks_with(BTreeMap::new(), permit, 1024, describe);
        assert!(chunks.is_empty());
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn stream_buffer_merges_pushes_and_takes() {
        let budget = ByteBudget::new(1 << 20);
        let buffer = StreamBuffer::new();
        assert!(buffer.is_empty());
        assert!(buffer.take().is_none());
        buffer.push(1, doubles(3), budget.acquire_blocking(30), 1_000, 1_000);
        buffer.push(1, doubles(2), budget.acquire_blocking(20), 1_000, 1_000);
        buffer.push(2, strings(1, 4), budget.acquire_blocking(10), 1_000, 1_000);
        assert!(!buffer.is_empty());
        let (columns, permit) = buffer.take().unwrap();
        assert_eq!(permit.bytes(), 60);
        assert_eq!(columns[&1].len(), 5);
        assert_eq!(columns[&2].len(), 1);
        assert!(buffer.is_empty());
        drop(permit);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[tokio::test]
    async fn stream_buffer_notifies_on_trigger() {
        let budget = ByteBudget::new(1 << 20);
        let buffer = StreamBuffer::new();
        buffer.push(1, doubles(2), budget.acquire_blocking(8), 3, usize::MAX);
        buffer.push(1, doubles(2), budget.acquire_blocking(8), 3, usize::MAX);
        // `notify_one` stores a permit, so this resolves immediately.
        tokio::time::timeout(std::time::Duration::from_secs(5), buffer.notified())
            .await
            .expect("trigger should notify");
    }
}

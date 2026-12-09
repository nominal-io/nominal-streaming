//! Experiment 1: wire size and compression of the adversarial profiles, without a server.
//!
//! The v1 side is the reference's: one `WriteRequestNominal`, its prost bytes and their zstd
//! size. The v2 side is what this branch's client sends for the same entries. They are grouped
//! into flushes of the write buffer the way the stream groups them, and each flush goes through
//! the chunk builder the stream pool runs (`write_stream::bench_support`). The reference built
//! one `WriteChunk` by hand instead, with a schema id per entry.
//!
//! Two more sizes are printed beside those, to say where a difference comes from:
//!
//! - `ref v2`: the reference's own hand-built chunk (`to_v2_chunk`, copied with the workloads)
//!   for the same entries. These are the reference harness's v2 numbers, reproduced here.
//! - `v2*`: this branch's chunks, decoded and encoded again with prost's generated types, which
//!   is how the reference encodes: every double and integer behind its own key instead of
//!   packed. From `ref v2` to `v2*` is what the chunking changes, and from `v2*` to `v2` what
//!   the packing changes.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::mem;
use std::time::Instant;

use nominal_api::tonic::nominal::channel_writer::v2::WriteChunk;
use nominal_streaming::prelude::*;
use nominal_streaming::write_stream::bench_support::OfflineChunk;
use nominal_streaming::write_stream::bench_support::OfflineChunkBuilder;
use nominal_streaming::write_stream::bench_support::OfflineDeclaration;
use prost::Message;

use crate::args::Args;
use crate::checksum::entries_checksum;
use crate::count_points;
use crate::csv::decimal;
use crate::csv::Row;
use crate::csv::Sink;
use crate::generate_entries;
use crate::selected_profiles;
use crate::to_v1_request;
use crate::to_v2_chunk;
use crate::Profile;
use crate::ZSTD_LEVEL;

/// The dataset the offline builder declares schemas for. Its length is part of every `Schema`,
/// so it shows in the raw size of a `DeclareSchemas`, and hardly in the compressed size. It
/// does not appear in a chunk.
const OFFLINE_DATASET_RID: &str = "ri.catalog.bench.dataset.00000000-0000-0000-0000-000000000000";

/// The second zstd level measured, for the CSV and for experiment 2.
pub const ZSTD_LEVEL_3: i32 = 3;

pub fn zstd_len(bytes: &[u8], level: i32) -> usize {
    zstd::bulk::compress(bytes, level)
        .expect("zstd compress")
        .len()
}

/// The points of one entry. `count_points`, from the reference, does this for a list.
pub fn points_in(points: &PointsType) -> usize {
    match points {
        PointsType::DoublePoints(p) => p.points.len(),
        PointsType::StringPoints(p) => p.points.len(),
        PointsType::IntegerPoints(p) => p.points.len(),
        PointsType::Uint64Points(p) => p.points.len(),
        PointsType::StructPoints(p) => p.points.len(),
        PointsType::ArrayPoints(p) => match &p.array_type {
            Some(ArrayType::DoubleArrayPoints(p)) => p.points.len(),
            Some(ArrayType::StringArrayPoints(p)) => p.points.len(),
            None => 0,
        },
    }
}

/// A number that differs between any two point types the write buffer can't merge.
pub fn type_of(points: &PointsType) -> u8 {
    match points {
        PointsType::DoublePoints(_) => 1,
        PointsType::StringPoints(_) => 2,
        PointsType::IntegerPoints(_) => 3,
        PointsType::Uint64Points(_) => 4,
        PointsType::StructPoints(_) => 5,
        PointsType::ArrayPoints(p) => match &p.array_type {
            Some(ArrayType::DoubleArrayPoints(_)) => 6,
            Some(ArrayType::StringArrayPoints(_)) => 7,
            None => 8,
        },
    }
}

/// Appends `new` to `existing`, which has the same type, as the write buffer does.
fn append(existing: &mut PointsType, new: PointsType) {
    match (existing, new) {
        (PointsType::DoublePoints(a), PointsType::DoublePoints(b)) => a.points.extend(b.points),
        (PointsType::StringPoints(a), PointsType::StringPoints(b)) => a.points.extend(b.points),
        (PointsType::IntegerPoints(a), PointsType::IntegerPoints(b)) => a.points.extend(b.points),
        (PointsType::Uint64Points(a), PointsType::Uint64Points(b)) => a.points.extend(b.points),
        (PointsType::StructPoints(a), PointsType::StructPoints(b)) => a.points.extend(b.points),
        (PointsType::ArrayPoints(a), PointsType::ArrayPoints(b)) => {
            match (&mut a.array_type, b.array_type) {
                (Some(ArrayType::DoubleArrayPoints(a)), Some(ArrayType::DoubleArrayPoints(b))) => {
                    a.points.extend(b.points)
                }
                (Some(ArrayType::StringArrayPoints(a)), Some(ArrayType::StringArrayPoints(b))) => {
                    a.points.extend(b.points)
                }
                _ => {}
            }
        }
        _ => unreachable!("only points of one type are appended"),
    }
}

/// Groups `entries` into flushes of the stream's write buffer: what the batch thread takes from
/// it at once, when every entry is enqueued well within one `max_request_delay`.
///
/// It follows the stream's `SeriesBuffer`. Points of a channel that is already in the buffer
/// are appended to it. A new flush starts where the stream makes one:
///
/// - when the buffer holds points and the next entry would take it past `capacity`
///   (`max_points_per_record`), where a writer waits for the batch thread;
/// - when the next entry has a channel that is in the buffer with another type. The stream
///   panics there ("mismatched types"), so a producer has to wait for the buffer to be flushed
///   before it changes a channel's type, and the live modes of this harness do.
pub fn into_flushes(
    entries: Vec<(ChannelDescriptor, PointsType)>,
    capacity: usize,
) -> Vec<HashMap<ChannelDescriptor, PointsType>> {
    let mut flushes = Vec::new();
    let mut buffer: HashMap<ChannelDescriptor, PointsType> = HashMap::new();
    let mut buffered = 0;
    for (descriptor, points) in entries {
        let count = points_in(&points);
        // The buffer ignores an entry without points.
        if count == 0 {
            continue;
        }
        let full = buffered != 0 && buffered + count > capacity;
        let mismatched = buffer
            .get(&descriptor)
            .is_some_and(|existing| type_of(existing) != type_of(&points));
        if full || mismatched {
            flushes.push(mem::take(&mut buffer));
            buffered = 0;
        }
        match buffer.entry(descriptor) {
            Entry::Occupied(mut existing) => append(existing.get_mut(), points),
            Entry::Vacant(vacant) => {
                vacant.insert(points);
            }
        }
        buffered += count;
    }
    if !buffer.is_empty() {
        flushes.push(buffer);
    }
    flushes
}

/// What shapes the chunks: the pool's size, the chunk target and the write buffer's capacity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuilderOpts {
    pub pool_size: usize,
    pub chunk_bytes: usize,
    pub buffer_points: usize,
}

impl BuilderOpts {
    pub fn from_args(args: &Args) -> Self {
        Self {
            pool_size: args.pool_size,
            chunk_bytes: args.chunk_bytes,
            buffer_points: args.buffer_points(args.pool_size),
        }
    }

    pub fn builder(&self) -> Result<OfflineChunkBuilder, String> {
        let dataset_rid =
            ResourceIdentifier::new(OFFLINE_DATASET_RID).expect("the offline rid is valid");
        let opts = WriteStreamOpts::default()
            .with_streams(self.pool_size)
            .with_target_chunk_bytes(self.chunk_bytes);
        OfflineChunkBuilder::new(&dataset_rid, &opts).map_err(str::to_string)
    }

    pub fn describe(&self) -> String {
        format!(
            "streams (K)={}, target_chunk_bytes (S)={}, write buffer={} points",
            self.pool_size, self.chunk_bytes, self.buffer_points
        )
    }
}

/// Everything this branch's client sends for a list of entries.
#[derive(Debug, Clone, Default)]
pub struct Built {
    pub flushes: usize,
    pub chunks: Vec<OfflineChunk>,
    pub declarations: Vec<OfflineDeclaration>,
    /// The size of the `WriteStreamRequest`s around the chunks: each chunk with its field
    /// header and the sequence number it gets on its stream.
    pub request_bytes: usize,
    pub refused_points: usize,
    /// One line per refusal.
    pub refusals: Vec<String>,
}

impl Built {
    /// The points in the chunks: the points given, less the ones the builder refused.
    pub fn points(&self) -> usize {
        self.chunks.iter().map(|chunk| chunk.points).sum()
    }

    /// Every chunk as prost's generated types encode it, which is how the reference harness
    /// encodes the chunk it builds by hand: the same fields and values, but every double and
    /// integer behind its own key, where this branch's builder packs a column's values behind
    /// one key and a length.
    pub fn unpacked(&self) -> Vec<Vec<u8>> {
        self.chunks
            .iter()
            .map(|chunk| {
                WriteChunk::decode(chunk.encoded.as_ref())
                    .expect("the builder's chunk is a valid WriteChunk")
                    .encode_to_vec()
            })
            .collect()
    }

    /// The encoded `WriteChunk`s. This is what the reference measured, and what the
    /// transport's `bytes_acked` counts.
    pub fn raw_bytes(&self) -> usize {
        self.chunks.iter().map(|chunk| chunk.encoded.len()).sum()
    }

    /// The chunks compressed one by one, as gRPC compresses per message.
    pub fn zstd_bytes(&self, level: i32) -> usize {
        self.chunks
            .iter()
            .map(|chunk| zstd_len(&chunk.encoded, level))
            .sum()
    }

    pub fn schemas(&self) -> usize {
        self.declarations.iter().map(|d| d.schemas).sum()
    }

    pub fn declare_raw_bytes(&self) -> usize {
        self.declarations.iter().map(|d| d.encoded.len()).sum()
    }

    pub fn declare_zstd_bytes(&self, level: i32) -> usize {
        self.declarations
            .iter()
            .map(|d| zstd_len(&d.encoded, level))
            .sum()
    }
}

/// Builds the chunks and declarations for `entries` on a new pool.
pub fn build(
    entries: Vec<(ChannelDescriptor, PointsType)>,
    opts: &BuilderOpts,
) -> Result<Built, String> {
    let mut builder = opts.builder()?;
    let mut built = Built::default();
    // A session numbers the messages of a call from 1, declarations included.
    let mut next_sequence_number = vec![1u64; opts.pool_size];
    for flush in into_flushes(entries, opts.buffer_points) {
        let flush = builder.build_flush(flush);
        built.flushes += 1;
        for declaration in &flush.declarations {
            next_sequence_number[declaration.stream_index] += 1;
        }
        for chunk in &flush.chunks {
            let sequence_number = &mut next_sequence_number[chunk.stream_index];
            built.request_bytes += chunk.request_len(*sequence_number);
            *sequence_number += 1;
        }
        for rejected in &flush.rejected {
            built.refused_points += rejected.points;
            built.refusals.push(format!(
                "{} points of {}: {}",
                rejected.points, rejected.descriptor.name, rejected.reason
            ));
        }
        built.chunks.extend(flush.chunks);
        built.declarations.extend(flush.declarations);
    }
    Ok(built)
}

/// One row of experiment 1.
#[derive(Debug, Clone)]
pub struct Measured {
    pub profile: Profile,
    pub points: usize,
    pub checksum: u64,
    pub v1_raw: usize,
    pub v1_zstd1: usize,
    pub v1_zstd3: usize,
    pub v1_ms: f64,
    pub v2: Built,
    pub v2_raw: usize,
    pub v2_zstd1: usize,
    pub v2_zstd3: usize,
    pub v2_ms: f64,
    /// The chunks re-encoded as the reference encodes ([`Built::unpacked`]), and their zstd
    /// sizes.
    pub v2_unpacked_raw: usize,
    pub v2_unpacked_zstd1: usize,
    pub v2_unpacked_zstd3: usize,
    /// The chunk the reference harness builds by hand for the same entries, and its zstd sizes.
    pub ref_v2_raw: usize,
    pub ref_v2_zstd1: usize,
    pub ref_v2_zstd3: usize,
}

pub fn measure(
    profile: Profile,
    points: usize,
    seed: u64,
    opts: &BuilderOpts,
) -> Result<Measured, String> {
    let entries = generate_entries(profile, points, seed);
    let actual_points = count_points(&entries);
    let checksum = entries_checksum(&entries);
    // The stream takes ownership of what is enqueued, so the copy is not part of the timing.
    let owned = entries.clone();

    // As in the reference: build, encode and compress, timed together.
    let v1_start = Instant::now();
    let v1_req = to_v1_request(&entries);
    let v1_raw = v1_req.encode_to_vec();
    let v1_zstd1 = zstd_len(&v1_raw, ZSTD_LEVEL);
    let v1_ms = v1_start.elapsed().as_secs_f64() * 1000.0;

    let v2_start = Instant::now();
    let v2 = build(owned, opts)?;
    let v2_zstd1 = v2.zstd_bytes(ZSTD_LEVEL);
    let v2_ms = v2_start.elapsed().as_secs_f64() * 1000.0;
    let unpacked = v2.unpacked();
    let ref_v2 = to_v2_chunk(&entries).encode_to_vec();

    Ok(Measured {
        profile,
        points: actual_points,
        checksum,
        v1_raw: v1_raw.len(),
        v1_zstd1,
        v1_zstd3: zstd_len(&v1_raw, ZSTD_LEVEL_3),
        v1_ms,
        v2_raw: v2.raw_bytes(),
        v2_zstd1,
        v2_zstd3: v2.zstd_bytes(ZSTD_LEVEL_3),
        v2,
        v2_ms,
        v2_unpacked_raw: unpacked.iter().map(Vec::len).sum(),
        v2_unpacked_zstd1: unpacked.iter().map(|c| zstd_len(c, ZSTD_LEVEL)).sum(),
        v2_unpacked_zstd3: unpacked.iter().map(|c| zstd_len(c, ZSTD_LEVEL_3)).sum(),
        ref_v2_raw: ref_v2.len(),
        ref_v2_zstd1: zstd_len(&ref_v2, ZSTD_LEVEL),
        ref_v2_zstd3: zstd_len(&ref_v2, ZSTD_LEVEL_3),
    })
}

impl Measured {
    fn row(&self, args: &Args, opts: &BuilderOpts) -> Row {
        let mut row = Row::default();
        row.set("label", &args.label)
            .set("mode", "offline")
            .set(
                "key",
                format!(
                    "offline/{}/points={}/seed={}/k={}",
                    self.profile.name(),
                    args.points,
                    args.seed,
                    opts.pool_size
                ),
            )
            .set("status", "ok")
            .set("profile", self.profile.name())
            .set("points_requested", args.points)
            .set("seed", args.seed)
            .set("points", self.points)
            .set("checksum", format!("{:016x}", self.checksum))
            .set("pool_size", opts.pool_size)
            .set("chunk_bytes", opts.chunk_bytes)
            .set("max_points_per_record", opts.buffer_points)
            .set("v1_raw_bytes", self.v1_raw)
            .set("v1_zstd1_bytes", self.v1_zstd1)
            .set("v1_zstd3_bytes", self.v1_zstd3)
            .set("v2_raw_bytes", self.v2_raw)
            .set("v2_request_bytes", self.v2.request_bytes)
            .set("v2_zstd1_bytes", self.v2_zstd1)
            .set("v2_zstd3_bytes", self.v2_zstd3)
            .set("v2_unpacked_raw_bytes", self.v2_unpacked_raw)
            .set("v2_unpacked_zstd1_bytes", self.v2_unpacked_zstd1)
            .set("v2_unpacked_zstd3_bytes", self.v2_unpacked_zstd3)
            .set("ref_v2_raw_bytes", self.ref_v2_raw)
            .set("ref_v2_zstd1_bytes", self.ref_v2_zstd1)
            .set("ref_v2_zstd3_bytes", self.ref_v2_zstd3)
            .set("v2_chunks", self.v2.chunks.len())
            .set("v2_flushes", self.v2.flushes)
            .set("v2_refused_points", self.v2.refused_points)
            .set("declare_schemas", self.v2.schemas())
            .set("declare_messages", self.v2.declarations.len())
            .set("declare_raw_bytes", self.v2.declare_raw_bytes())
            .set(
                "declare_zstd1_bytes",
                self.v2.declare_zstd_bytes(ZSTD_LEVEL),
            )
            .set(
                "declare_zstd3_bytes",
                self.v2.declare_zstd_bytes(ZSTD_LEVEL_3),
            )
            .set("v1_ms", decimal(self.v1_ms, 2))
            .set("v2_ms", decimal(self.v2_ms, 2));
        row
    }
}

fn per_point(bytes: usize, points: usize) -> f64 {
    bytes as f64 / points.max(1) as f64
}

/// Says what the builder refused, as the client would refuse it before sending: the total, and
/// the first few reasons.
pub fn print_refusals(built: &Built) {
    const SHOWN: usize = 3;
    if built.refusals.is_empty() {
        return;
    }
    println!(
        "  !! the builder refused {} points in {} entries before sending; the v2 sizes are of the \
         {} points it took",
        built.refused_points,
        built.refusals.len(),
        built.points(),
    );
    for refusal in built.refusals.iter().take(SHOWN) {
        println!("  !!   {refusal}");
    }
    if built.refusals.len() > SHOWN {
        println!("  !!   and {} more", built.refusals.len() - SHOWN);
    }
}

pub fn run(args: &Args, csv: &Sink) -> Result<(), String> {
    let opts = BuilderOpts::from_args(args);
    // Fail on bad options before printing half a table.
    opts.builder()?;

    println!(
        "experiment 1: offline wire size, zstd level {ZSTD_LEVEL}, --points {} --seed {}",
        args.points, args.seed
    );
    println!("v1: one WriteRequestNominal, as in the reference harness");
    println!(
        "v2: this branch's chunk builder, {}; each chunk compressed on its own",
        opts.describe()
    );
    println!();
    // The reference's columns, then this harness's own.
    println!(
        "{:<22} {:>8} {:>11} {:>11} {:>7} {:>11} {:>11} {:>7} {:>7} {:>7} {:>7}  {:>5} {:>4} {:>16}",
        "profile",
        "points",
        "v1_raw_B",
        "v1_zstd_B",
        "v1_rat",
        "v2_raw_B",
        "v2_zstd_B",
        "v2_rat",
        "v2/v1",
        "v1_ms",
        "v2_ms",
        "chnk",
        "flsh",
        "checksum"
    );
    let mut measured = Vec::new();
    for profile in selected_profiles(&args.profile) {
        let m = measure(profile, args.points, args.seed, &opts)?;
        println!(
            "{:<22} {:>8} {:>11} {:>11} {:>6.2}x {:>11} {:>11} {:>6.2}x {:>6.2}x {:>7.1} {:>7.1}  {:>5} {:>4} {:016x}",
            m.profile.name(),
            m.points,
            m.v1_raw,
            m.v1_zstd1,
            m.v1_raw as f64 / m.v1_zstd1.max(1) as f64,
            m.v2_raw,
            m.v2_zstd1,
            m.v2_raw as f64 / m.v2_zstd1.max(1) as f64,
            m.v2_raw as f64 / m.v1_raw.max(1) as f64,
            m.v1_ms,
            m.v2_ms,
            m.v2.chunks.len(),
            m.v2.flushes,
            m.checksum,
        );
        print_refusals(&m.v2);
        csv.write(&m.row(args, &opts))?;
        measured.push(m);
    }

    println!();
    println!(
        "bytes per point (the layout of the reference's readout, then ref v2, v2* and chunks)"
    );
    println!(
        "{:<22} {:>8} {:>12} {:>12} {:>15} {:>15} {:>14}  {:>10} {:>13} {:>10} {:>13} {:>6}",
        "profile",
        "points",
        "v1 raw B/pt",
        "v2 raw B/pt",
        "v1 zstd-1 B/pt",
        "v2 zstd-1 B/pt",
        "v2 zstd ratio",
        "ref v2 raw",
        "ref v2 zstd-1",
        "v2* raw",
        "v2* zstd-1",
        "chunks"
    );
    for m in &measured {
        println!(
            "{:<22} {:>8} {:>12.2} {:>12.2} {:>15.2} {:>15.2} {:>13.2}x  {:>10.2} {:>13.2} {:>10.2} {:>13.2} {:>6}",
            m.profile.name(),
            m.points,
            per_point(m.v1_raw, m.points),
            // Per point in the chunks, which is fewer than generated if the builder refused any.
            per_point(m.v2_raw, m.v2.points()),
            per_point(m.v1_zstd1, m.points),
            per_point(m.v2_zstd1, m.v2.points()),
            m.v2_raw as f64 / m.v2_zstd1.max(1) as f64,
            per_point(m.ref_v2_raw, m.points),
            per_point(m.ref_v2_zstd1, m.points),
            per_point(m.v2_unpacked_raw, m.v2.points()),
            per_point(m.v2_unpacked_zstd1, m.v2.points()),
            m.v2.chunks.len(),
        );
    }
    println!();
    println!(
        "ref v2: the chunk the reference harness builds by hand for the same entries \
         (to_v2_chunk): one chunk, a schema id per entry, in the order generated. These are the \
         reference's v2 numbers."
    );
    println!(
        "v2*: this branch's chunks re-encoded with prost's generated types, as the reference \
         encodes: every double and integer behind its own key instead of packed. From ref v2 to \
         v2* is what the chunking changes; from v2* to v2 is what the packing changes."
    );
    println!(
        "v2_raw_B is the encoded WriteChunks. The WriteStreamRequest around each adds its field \
         header and sequence number: {} bytes over these {} chunks.",
        measured
            .iter()
            .map(|m| m.v2.request_bytes - m.v2_raw)
            .sum::<usize>(),
        measured.iter().map(|m| m.v2.chunks.len()).sum::<usize>(),
    );
    println!(
        "With several channels the order of the channels in a chunk, and of the tags in a v1 \
         request, changes from run to run, and the compressed sizes with it."
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use nominal_api::tonic::nominal::channel_writer::v2::channel_data::Data;
    use nominal_api::tonic::nominal::channel_writer::v2::values::Values;
    use nominal_api::tonic::nominal::channel_writer::v2::WriteChunk;

    use super::*;
    use crate::ALL_PROFILES;

    const OPTS: BuilderOpts = BuilderOpts {
        pool_size: 4,
        chunk_bytes: 4 * 1024 * 1024,
        buffer_points: 250_000,
    };

    /// `v1_raw_B` and `v2_raw_B` printed by the reference harness, unmodified, at commit 37abb40
    /// for `--profile all --points 50000 --seed 42`.
    const REFERENCE: &[(&str, usize, usize, usize)] = &[
        ("best-case", 50_000, 1_235_740, 1_135_752),
        ("random-doubles", 50_000, 1_236_224, 1_136_226),
        ("noisy-signals", 50_000, 1_236_228, 1_136_226),
        ("irregular-timestamps", 50_000, 1_207_828, 1_107_835),
        ("high-entropy-strings", 2_000, 4_397_084, 4_391_479),
        ("max-arrays", 200, 4_198_472, 4_298_052),
        ("random-structs", 5_000, 340_894, 330_893),
        ("channel-tag-churn", 1_200, 85_240, 38_273),
        ("type-flapping", 49_998, 972_423, 872_420),
        ("tiny-chunks", 2_000, 71_991, 63_873),
        ("max-chunks", 50_000, 1_236_215, 1_136_226),
        ("mixed-worst-case", 37_000, 5_474_105, 5_398_506),
    ];

    fn reference(profile: Profile) -> (usize, usize, usize) {
        let (_, points, v1_raw, v2_raw) = REFERENCE
            .iter()
            .find(|(name, ..)| *name == profile.name())
            .expect("every profile has a reference row");
        (*points, *v1_raw, *v2_raw)
    }

    /// The values in a chunk, counted with the generated types.
    fn decoded_values(chunk: &OfflineChunk) -> usize {
        let decoded = WriteChunk::decode(chunk.encoded.as_ref()).expect("a valid WriteChunk");
        assert_eq!(decoded.channels.len(), chunk.channels);
        decoded
            .channels
            .iter()
            .map(|channel| {
                let Some(Data::Points(points)) = &channel.data else {
                    panic!("a channel without points");
                };
                match points.values.as_ref().and_then(|v| v.values.as_ref()) {
                    Some(Values::Doubles(v)) => v.values.len(),
                    Some(Values::Strings(v)) => v.values.len(),
                    Some(Values::Ints(v)) => v.values.len(),
                    Some(Values::Uint64s(v)) => v.values.len(),
                    Some(Values::Structs(v)) => v.values.len(),
                    Some(Values::DoubleArrays(v)) => v.arrays.len(),
                    Some(Values::StringArrays(v)) => v.arrays.len(),
                    None => 0,
                }
            })
            .sum()
    }

    #[test]
    fn the_v1_side_is_byte_for_byte_the_reference() {
        for &profile in ALL_PROFILES {
            let (points, v1_raw, _) = reference(profile);
            let entries = generate_entries(profile, 50_000, 42);
            assert_eq!(count_points(&entries), points, "{}", profile.name());
            assert_eq!(
                to_v1_request(&entries).encoded_len(),
                v1_raw,
                "{}",
                profile.name()
            );
        }
    }

    #[test]
    fn the_reference_chunk_is_byte_for_byte_the_reference() {
        // `to_v2_chunk` is the reference's, and the generated types are the same on both
        // branches, so the `ref v2` columns are the reference harness's own numbers.
        for &profile in ALL_PROFILES {
            let (_, _, v2_raw) = reference(profile);
            let m = measure(profile, 50_000, 42, &OPTS).unwrap();
            assert_eq!(m.ref_v2_raw, v2_raw, "{}", profile.name());
        }
        // Compressed sizes too, where the chunk has no map in it to order at random. From the
        // reference's own output: `v2_zstd_B`.
        for (name, v2_zstd1) in [
            ("best-case", 12_355),
            ("random-doubles", 440_719),
            ("noisy-signals", 388_628),
            ("irregular-timestamps", 564_553),
            ("random-structs", 140_215),
            ("type-flapping", 123_444),
            ("max-chunks", 82_866),
        ] {
            let m = measure(Profile::parse(name).unwrap(), 50_000, 42, &OPTS).unwrap();
            assert_eq!(m.ref_v2_zstd1, v2_zstd1, "{name}");
        }
    }

    #[test]
    fn unpacked_again_a_single_column_is_the_reference_chunk() {
        // One channel in one chunk: decoded and encoded again without packing, this branch's
        // chunk is the reference's but for the schema id, which is one byte in both.
        for name in [
            "noisy-signals",
            "random-doubles",
            "irregular-timestamps",
            "max-chunks",
        ] {
            let profile = Profile::parse(name).unwrap();
            let m = measure(profile, 50_000, 42, &OPTS).unwrap();
            assert_eq!(m.v2_unpacked_raw, m.ref_v2_raw, "{name}");
            assert_eq!(m.v2_unpacked_zstd1, m.ref_v2_zstd1, "{name}");
        }
    }

    #[test]
    fn every_generated_point_is_in_exactly_one_chunk() {
        for &profile in ALL_PROFILES {
            let m = measure(profile, 50_000, 42, &OPTS).unwrap();
            let name = profile.name();
            assert_eq!(m.v2.refused_points, 0, "{name}: {:?}", m.v2.refusals);
            assert_eq!(m.v2.points(), m.points, "{name}");
            let decoded: usize = m.v2.chunks.iter().map(decoded_values).sum();
            assert_eq!(decoded, m.points, "{name}");
            assert_eq!(m.v2_raw, m.v2.raw_bytes());
            assert!(m.v2.request_bytes > m.v2_raw, "{name}");
            // At most 20 bytes around each chunk.
            assert!(m.v2.request_bytes <= m.v2_raw + 20 * m.v2.chunks.len());
            for chunk in &m.v2.chunks {
                assert!(chunk.stream_index < OPTS.pool_size);
                // One point over the target at most, and no point here is over 9 KB.
                assert!(chunk.encoded.len() <= OPTS.chunk_bytes + 10_000, "{name}");
            }
        }
    }

    #[test]
    fn a_packed_double_column_saves_a_byte_a_point_over_the_reference() {
        // One channel of 50,000 doubles is one column in one chunk on either branch. The
        // reference writes a key in front of each of the 50,000 values. This branch writes one
        // key and a three-byte length in front of all of them.
        for name in [
            "noisy-signals",
            "random-doubles",
            "irregular-timestamps",
            "max-chunks",
        ] {
            let profile = Profile::parse(name).unwrap();
            let (_, _, reference_v2_raw) = reference(profile);
            let m = measure(profile, 50_000, 42, &OPTS).unwrap();
            assert_eq!(m.v2.chunks.len(), 1, "{name}");
            assert_eq!(m.v2.flushes, 1, "{name}");
            assert_eq!(m.v2_raw, reference_v2_raw - 50_000 + 4, "{name}");
        }
    }

    #[test]
    fn the_size_of_a_single_channel_does_not_depend_on_the_pool() {
        let profile = Profile::NoisySignals;
        let four = measure(profile, 50_000, 42, &OPTS).unwrap();
        let one = measure(
            profile,
            50_000,
            42,
            &BuilderOpts {
                pool_size: 1,
                ..OPTS
            },
        )
        .unwrap();
        assert_eq!(one.v2_raw, four.v2_raw);
        assert_eq!(one.v2_zstd1, four.v2_zstd1);
        assert_eq!(one.checksum, four.checksum);
    }

    #[test]
    fn a_smaller_chunk_target_makes_more_chunks_of_the_same_points() {
        let small = BuilderOpts {
            chunk_bytes: 64 * 1024,
            ..OPTS
        };
        let m = measure(Profile::NoisySignals, 50_000, 42, &small).unwrap();
        assert!(m.v2.chunks.len() > 10, "{} chunks", m.v2.chunks.len());
        assert_eq!(m.v2.points(), 50_000);
        for chunk in &m.v2.chunks {
            assert!(chunk.encoded.len() <= 64 * 1024);
        }
    }

    #[test]
    fn a_channel_that_changes_type_is_flushed_between_types() {
        // type-flapping pushes one channel as ints, doubles and strings.
        let entries = generate_entries(Profile::TypeFlapping, 50_000, 42);
        let flushes = into_flushes(entries, 250_000);
        assert_eq!(flushes.len(), 3);
        let types: Vec<u8> = flushes
            .iter()
            .map(|flush| {
                assert_eq!(flush.len(), 1);
                type_of(flush.values().next().unwrap())
            })
            .collect();
        assert_eq!(types, [3, 1, 2]);

        let m = measure(Profile::TypeFlapping, 50_000, 42, &OPTS).unwrap();
        assert_eq!(m.v2.flushes, 3);
        assert_eq!(m.v2.chunks.len(), 3);
        // Three types of one channel are three schemas.
        assert_eq!(m.v2.schemas(), 3);
    }

    #[test]
    fn points_of_one_channel_and_type_are_merged_in_the_buffer() {
        // tiny-chunks is 2,000 entries of one point each, all for one channel.
        let entries = generate_entries(Profile::TinyChunks, 50_000, 42);
        assert_eq!(entries.len(), 2_000);
        let flushes = into_flushes(entries, 250_000);
        assert_eq!(flushes.len(), 1);
        assert_eq!(flushes[0].len(), 1);
        assert_eq!(points_in(flushes[0].values().next().unwrap()), 2_000);

        let m = measure(Profile::TinyChunks, 50_000, 42, &OPTS).unwrap();
        assert_eq!(m.v2.chunks.len(), 1);
        assert_eq!(m.v2.chunks[0].channels, 1);
        assert_eq!(m.v2.schemas(), 1);
    }

    #[test]
    fn a_full_buffer_starts_a_new_flush() {
        let entries = generate_entries(Profile::BestCase, 50_000, 42);
        // Four channels of 12,500 points: two fit in 25,000.
        let flushes = into_flushes(entries.clone(), 25_000);
        assert_eq!(flushes.len(), 2);
        assert!(flushes.iter().all(|flush| flush.len() == 2));
        // An entry larger than the buffer is admitted into an empty one, as the stream does.
        let flushes = into_flushes(entries, 100);
        assert_eq!(flushes.len(), 4);
    }

    #[test]
    fn bad_builder_options_are_an_error() {
        let zero_streams = BuilderOpts {
            pool_size: 0,
            ..OPTS
        };
        assert!(measure(Profile::BestCase, 100, 42, &zero_streams).is_err());
        let too_many = BuilderOpts {
            pool_size: 65,
            ..OPTS
        };
        assert!(too_many.builder().is_err());
    }

    #[test]
    fn rows_carry_the_configuration_and_the_sizes() {
        let args =
            match crate::args::parse(["--label", "ours", "--points", "1000"].map(String::from)) {
                Ok(crate::args::Command::Run(args)) => *args,
                other => panic!("{other:?}"),
            };
        let opts = BuilderOpts::from_args(&args);
        let m = measure(Profile::NoisySignals, args.points, args.seed, &opts).unwrap();
        let row = m.row(&args, &opts);
        assert_eq!(row.get("label"), Some("ours"));
        assert_eq!(row.get("mode"), Some("offline"));
        assert_eq!(
            row.get("key"),
            Some("offline/noisy-signals/points=1000/seed=42/k=4")
        );
        assert_eq!(row.get("points"), Some("1000"));
        assert_eq!(row.get("checksum"), Some("86a29934666a7fb9"));
        assert_eq!(row.get("pool_size"), Some("4"));
        assert_eq!(row.get("chunk_bytes"), Some("4194304"));
        assert_eq!(row.get("v1_raw_bytes"), Some("24752"));
        assert_eq!(row.get("v2_chunks"), Some("1"));
        assert_eq!(row.get("declare_schemas"), Some("1"));
        assert_eq!(row.get("v2_raw_bytes"), Some(m.v2_raw.to_string().as_str()));
    }
}

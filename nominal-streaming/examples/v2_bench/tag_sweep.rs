//! Experiment 2: the offline sweep of 200 series with 10 tags each.
//!
//! **This mode is not in the reference harness at 37abb40.** The reference's readout reports
//! the experiment, but the code that produced it was never committed, so this is built from the
//! readout's description, and its rows are comparable only as far as the assumptions below hold.
//!
//! What the readout fixes: 200 series with 10 tags each; 1, 10 and 500 points per series in a
//! flush; "noisy" and "steady" doubles; "realistic" and "unique" tag values; v1 as one
//! `WriteRequestNominal` at zstd-1 and zstd-3; v2 as a steady-state `WriteChunk` at zstd-3,
//! with the one-time `DeclareSchemas` reported apart.
//!
//! What is assumed here:
//!
//! - **Timestamps.** Point `i` of every series is at `BASE_EPOCH_SECS + i / 1000` seconds and
//!   `(i % 1000)` milliseconds, the scheme of every generator in the reference harness. With it
//!   the v1 points alone come to 19, 233 and 12,224 bytes for 1, 10 and 500 points, which is
//!   what the readout's raw sizes imply, so this one is close to certain.
//! - **Sizes of names and tags.** The readout's v1 raw sizes (315.0, 53.1 and 25.0 bytes per
//!   point with realistic tags; 464.0, 68.0 and 25.3 with unique ones) are met exactly when a
//!   series' channel name, tag names and tag values add up to 225 bytes (realistic) or 374 bytes
//!   (unique). The names and vocabularies below are sized to that. What they say is made up.
//! - **Realistic tags.** Ten tag names a telemetry channel might carry. Two values are the same
//!   for every series, and the rest come from vocabularies of 3 to 20 values: some follow the
//!   series number and some are drawn from the seeded generator.
//! - **Unique tags.** The same ten names. Every value is different for every series: seeded
//!   hexadecimal text.
//! - **Noisy.** The reference's own noisy batch generator (the one its `--sweep` uses): a random
//!   walk per series around `1000 + series`, with 36 random mantissa bits.
//! - **Steady.** A constant per series, `100 + series`, as in the `best-case` profile.
//! - **Steady state.** The chunk of any flush after the schemas are declared. A chunk does not
//!   depend on what was declared before, so it is the chunk of the first flush.
//! - **`DeclareSchemas`.** What a new pool sends for the 200 series before its first chunks:
//!   one message per stream that has series, of at most 100 schemas, each compressed on its own.
//!
//! The v2 side goes through this branch's chunk builder with `--pool-size` streams, so with more
//! than one stream the 200 series are spread over as many chunks. Use `--pool-size 1` for the
//! single chunk the reference most likely measured.
//!
//! The order of the tags in a v1 request and in a `Schema`, and of the channels in a chunk, is
//! that of a `HashMap`, and changes from run to run. Compressed sizes move by a percent or so
//! with it.

use nominal_streaming::prelude::*;
use nominal_streaming::types::IntoPoints;
use prost::Message;

use crate::args::Args;
use crate::checksum::entries_checksum;
use crate::csv::Row;
use crate::csv::Sink;
use crate::offline::build;
use crate::offline::zstd_len;
use crate::offline::BuilderOpts;
use crate::offline::Built;
use crate::offline::ZSTD_LEVEL_3;
use crate::sweep_templates;
use crate::to_v1_request;
use crate::SeededRng;
use crate::BASE_EPOCH_SECS;
use crate::ZSTD_LEVEL;

pub const SERIES: usize = 200;
pub const TAGS: usize = 10;
pub const POINTS_PER_FLUSH: [usize; 3] = [1, 10, 500];

/// The ten tag names: 95 bytes together.
const TAG_NAMES: [&str; TAGS] = [
    "vehicle_id",
    "launch_site",
    "environment",
    "subsystem",
    "component",
    "sensor_type",
    "units",
    "test_campaign",
    "operator",
    "firmware",
];

/// The width of each unique value. With the tag names and a 41-byte channel name they make the
/// 374 bytes the readout's raw sizes imply.
const UNIQUE_VALUE_BYTES: [usize; TAGS] = [24, 24, 24, 24, 24, 24, 24, 24, 23, 23];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TagStyle {
    Realistic,
    Unique,
}

impl TagStyle {
    pub fn name(self) -> &'static str {
        match self {
            TagStyle::Realistic => "realistic",
            TagStyle::Unique => "unique",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    Noisy,
    Steady,
}

impl Signal {
    pub fn name(self) -> &'static str {
        match self {
            Signal::Noisy => "noisy",
            Signal::Steady => "steady",
        }
    }
}

/// A 41-byte channel name.
fn channel_name(series: usize) -> String {
    format!("telemetry.stage1.propulsion.engine.ch_{series:03}")
}

/// The realistic values of one series: 89 bytes together, whatever is drawn, because the values
/// of a vocabulary all have one length.
fn realistic_values(series: usize, rng: &mut SeededRng) -> [String; TAGS] {
    const SITES: [&str; 3] = ["slc-40", "lc-39a", "slc-4e"];
    const SUBSYSTEMS: [&str; 4] = ["propulsion", "navigation", "structures", "electrical"];
    const SENSORS: [(&str, &str); 4] = [
        ("pressure", "kPa"),
        ("position", "deg"),
        ("velocity", "m/s"),
        ("humidity", "pct"),
    ];
    const FIRMWARE: [&str; 3] = ["v4.12.0", "v4.12.1", "v4.13.0"];
    let (sensor_type, units) = SENSORS[rng.next_range(SENSORS.len())];
    [
        // Fifty series to a vehicle.
        format!("falcon-b{}", 1062 + series / 50),
        SITES[(series / 50) % SITES.len()].to_string(),
        "staging".to_string(),
        // Ten series to a subsystem, in turn.
        SUBSYSTEMS[(series / 10) % SUBSYSTEMS.len()].to_string(),
        format!("unit-{:02}", series % 20),
        sensor_type.to_string(),
        units.to_string(),
        "static-fire-2025-11".to_string(),
        format!("ops-team-{}", ["a", "b", "c", "d", "e"][rng.next_range(5)]),
        FIRMWARE[rng.next_range(FIRMWARE.len())].to_string(),
    ]
}

fn hex(rng: &mut SeededRng, len: usize) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    (0..len)
        .map(|_| DIGITS[rng.next_range(DIGITS.len())] as char)
        .collect()
}

/// The 200 tagged channels.
pub fn descriptors(style: TagStyle, seed: u64) -> Vec<ChannelDescriptor> {
    let mut rng = SeededRng::new(seed);
    (0..SERIES)
        .map(|series| {
            let values = match style {
                TagStyle::Realistic => realistic_values(series, &mut rng),
                TagStyle::Unique => UNIQUE_VALUE_BYTES.map(|len| hex(&mut rng, len)),
            };
            ChannelDescriptor::with_tags(channel_name(series), TAG_NAMES.into_iter().zip(values))
        })
        .collect()
}

/// One flush: `points` points for each of `descriptors`.
pub fn flush_entries(
    descriptors: &[ChannelDescriptor],
    signal: Signal,
    points: usize,
    seed: u64,
) -> Vec<(ChannelDescriptor, PointsType)> {
    let columns: Vec<Vec<DoublePoint>> = match signal {
        // The reference's noisy batches, with their timestamps.
        Signal::Noisy => sweep_templates(seed, descriptors.len(), points).1,
        Signal::Steady => (0..descriptors.len())
            .map(|series| {
                (0..points)
                    .map(|i| DoublePoint {
                        timestamp: Some(Timestamp {
                            seconds: BASE_EPOCH_SECS + (i as i64) / 1000,
                            nanos: ((i % 1000) * 1_000_000) as i32,
                        }),
                        value: 100.0 + series as f64,
                    })
                    .collect()
            })
            .collect(),
    };
    descriptors
        .iter()
        .cloned()
        .zip(columns.into_iter().map(IntoPoints::into_points))
        .collect()
}

/// One row of the sweep.
#[derive(Debug, Clone)]
pub struct Measured {
    pub signal: Signal,
    pub style: TagStyle,
    pub points_per_series: usize,
    pub points: usize,
    pub checksum: u64,
    pub v1_raw: usize,
    pub v1_zstd1: usize,
    pub v1_zstd3: usize,
    pub v2: Built,
    pub v2_raw: usize,
    pub v2_zstd1: usize,
    pub v2_zstd3: usize,
}

pub fn measure(
    signal: Signal,
    style: TagStyle,
    points_per_series: usize,
    seed: u64,
    opts: &BuilderOpts,
) -> Result<Measured, String> {
    let entries = flush_entries(&descriptors(style, seed), signal, points_per_series, seed);
    let v1_raw = to_v1_request(&entries).encode_to_vec();
    let checksum = entries_checksum(&entries);
    let v2 = build(entries, opts)?;
    Ok(Measured {
        signal,
        style,
        points_per_series,
        points: SERIES * points_per_series,
        checksum,
        v1_raw: v1_raw.len(),
        v1_zstd1: zstd_len(&v1_raw, ZSTD_LEVEL),
        v1_zstd3: zstd_len(&v1_raw, ZSTD_LEVEL_3),
        v2_raw: v2.raw_bytes(),
        v2_zstd1: v2.zstd_bytes(ZSTD_LEVEL),
        v2_zstd3: v2.zstd_bytes(ZSTD_LEVEL_3),
        v2,
    })
}

impl Measured {
    fn workload(&self) -> String {
        format!(
            "{} f64 + {TAGS} {} tags",
            self.signal.name(),
            self.style.name()
        )
    }

    fn per_point(&self, bytes: usize) -> f64 {
        bytes as f64 / self.points as f64
    }

    fn saving(&self) -> f64 {
        self.v1_zstd3 as f64 / self.v2_zstd3.max(1) as f64
    }

    fn row(&self, args: &Args, opts: &BuilderOpts) -> Row {
        let mut row = Row::default();
        row.set("label", &args.label)
            .set("mode", "tag-sweep")
            .set(
                "key",
                format!(
                    "tag-sweep/{}/{}/points-per-series={}/seed={}",
                    self.signal.name(),
                    self.style.name(),
                    self.points_per_series,
                    args.seed
                ),
            )
            .set("status", "ok")
            .set("workload", self.workload())
            .set("points_requested", self.points_per_series)
            .set("seed", args.seed)
            .set("points", self.points)
            .set("checksum", format!("{:016x}", self.checksum))
            .set("pool_size", opts.pool_size)
            .set("chunk_bytes", opts.chunk_bytes)
            .set("max_points_per_record", opts.buffer_points)
            .set("channels", SERIES)
            .set("v1_raw_bytes", self.v1_raw)
            .set("v1_zstd1_bytes", self.v1_zstd1)
            .set("v1_zstd3_bytes", self.v1_zstd3)
            .set("v2_raw_bytes", self.v2_raw)
            .set("v2_request_bytes", self.v2.request_bytes)
            .set("v2_zstd1_bytes", self.v2_zstd1)
            .set("v2_zstd3_bytes", self.v2_zstd3)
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
            );
        row
    }
}

pub fn run(args: &Args, csv: &Sink) -> Result<(), String> {
    let opts = BuilderOpts::from_args(args);
    opts.builder()?;

    println!(
        "experiment 2: offline sweep of {SERIES} series x {TAGS} tags, --seed {}",
        args.seed
    );
    println!(
        "NOT in the reference harness at 37abb40: rebuilt from its readout, see the assumptions \
         at the top of examples/v2_bench/tag_sweep.rs. Rows may not be exactly comparable."
    );
    println!("v1: one WriteRequestNominal per flush");
    println!(
        "v2: this branch's chunk builder, {}; each chunk compressed on its own",
        opts.describe()
    );
    println!();
    println!(
        "{:<30} {:>5} {:>12} {:>15} {:>15} {:>12} {:>15} {:>7} {:>6}",
        "workload",
        "pts",
        "v1 raw B/pt",
        "v1 zstd-1 B/pt",
        "v1 zstd-3 B/pt",
        "v2 raw B/pt",
        "v2 zstd-3 B/pt",
        "saving",
        "chunks"
    );
    let mut declarations = Vec::new();
    for signal in [Signal::Noisy, Signal::Steady] {
        for style in [TagStyle::Realistic, TagStyle::Unique] {
            for points_per_series in POINTS_PER_FLUSH {
                let m = measure(signal, style, points_per_series, args.seed, &opts)?;
                println!(
                    "{:<30} {:>5} {:>12.1} {:>15.2} {:>15.2} {:>12.2} {:>15.2} {:>6.2}x {:>6}",
                    m.workload(),
                    m.points_per_series,
                    m.per_point(m.v1_raw),
                    m.per_point(m.v1_zstd1),
                    m.per_point(m.v1_zstd3),
                    m.per_point(m.v2_raw),
                    m.per_point(m.v2_zstd3),
                    m.saving(),
                    m.v2.chunks.len(),
                );
                for refusal in &m.v2.refusals {
                    println!("  !! the builder refused {refusal}");
                }
                csv.write(&m.row(args, &opts))?;
                if signal == Signal::Noisy && points_per_series == POINTS_PER_FLUSH[0] {
                    declarations.push((style, m.v2));
                }
            }
        }
    }

    println!();
    println!("one-time DeclareSchemas for the {SERIES} series, sent before the first chunks");
    println!(
        "{:<12} {:>8} {:>9} {:>10} {:>12} {:>12} {:>14}",
        "tags", "schemas", "messages", "raw B", "zstd-1 B", "zstd-3 B", "zstd-3 KiB"
    );
    for (style, built) in &declarations {
        let zstd3 = built.declare_zstd_bytes(ZSTD_LEVEL_3);
        println!(
            "{:<12} {:>8} {:>9} {:>10} {:>12} {:>12} {:>14.1}",
            style.name(),
            built.schemas(),
            built.declarations.len(),
            built.declare_raw_bytes(),
            built.declare_zstd_bytes(ZSTD_LEVEL),
            zstd3,
            zstd3 as f64 / 1024.0,
        );
    }
    println!();
    println!(
        "saving = v1 zstd-3 / v2 zstd-3. The tag order in a v1 request and in a Schema, and the \
         channel order in a chunk, change from run to run, and the compressed sizes with them."
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    const ONE_STREAM: BuilderOpts = BuilderOpts {
        pool_size: 1,
        chunk_bytes: 4 * 1024 * 1024,
        buffer_points: 250_000,
    };

    fn name_and_tag_bytes(descriptor: &ChannelDescriptor) -> usize {
        let tags = descriptor.tags.as_ref().expect("a tagged channel");
        assert_eq!(tags.len(), TAGS);
        descriptor.name.len() + tags.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>()
    }

    #[test]
    fn names_and_tags_are_sized_to_the_readout() {
        for (style, bytes) in [(TagStyle::Realistic, 225), (TagStyle::Unique, 374)] {
            let descriptors = descriptors(style, 42);
            assert_eq!(descriptors.len(), SERIES);
            for descriptor in &descriptors {
                assert_eq!(name_and_tag_bytes(descriptor), bytes, "{descriptor:?}");
            }
            let names: HashSet<&str> = descriptors.iter().map(|d| d.name.as_str()).collect();
            assert_eq!(names.len(), SERIES);
        }
    }

    #[test]
    fn unique_values_are_unique_and_realistic_ones_repeat() {
        let values = |style| -> Vec<String> {
            descriptors(style, 42)
                .iter()
                .flat_map(|d| d.tags.as_ref().unwrap().values().cloned().collect::<Vec<_>>())
                .collect()
        };
        let unique = values(TagStyle::Unique);
        assert_eq!(unique.iter().collect::<HashSet<_>>().len(), SERIES * TAGS);
        let realistic = values(TagStyle::Realistic);
        let distinct = realistic.iter().collect::<HashSet<_>>().len();
        assert!(distinct < 60, "{distinct} distinct realistic values");
    }

    #[test]
    fn the_v1_raw_sizes_are_the_readouts() {
        // Bytes per point from the reference's readout, exact to the digits it prints.
        for (style, expected) in [
            (TagStyle::Realistic, [315.0, 53.1, 25.0]),
            (TagStyle::Unique, [464.0, 68.0, 25.3]),
        ] {
            for signal in [Signal::Noisy, Signal::Steady] {
                for (points, expected) in POINTS_PER_FLUSH.into_iter().zip(expected) {
                    let m = measure(signal, style, points, 42, &ONE_STREAM).unwrap();
                    let per_point = m.per_point(m.v1_raw);
                    assert!(
                        (per_point - expected).abs() < 0.05,
                        "{} at {points}: {per_point} B/pt, the readout has {expected}",
                        m.workload()
                    );
                }
            }
        }
    }

    #[test]
    fn the_same_seed_generates_the_same_flush() {
        for signal in [Signal::Noisy, Signal::Steady] {
            for style in [TagStyle::Realistic, TagStyle::Unique] {
                let a = measure(signal, style, 10, 42, &ONE_STREAM).unwrap();
                let b = measure(signal, style, 10, 42, &ONE_STREAM).unwrap();
                assert_eq!(a.checksum, b.checksum);
                assert_eq!(a.v1_raw, b.v1_raw);
                assert_eq!(a.v2_raw, b.v2_raw);
                let other_seed = measure(signal, style, 10, 43, &ONE_STREAM).unwrap();
                if signal == Signal::Noisy || style == TagStyle::Unique {
                    assert_ne!(a.checksum, other_seed.checksum);
                }
            }
        }
    }

    #[test]
    fn steady_values_are_constant_and_noisy_ones_are_not() {
        let descriptors = descriptors(TagStyle::Realistic, 42);
        let distinct_values = |signal| -> Vec<usize> {
            flush_entries(&descriptors, signal, 500, 42)
                .into_iter()
                .map(|(_, points)| match points {
                    PointsType::DoublePoints(points) => {
                        assert_eq!(points.points.len(), 500);
                        points
                            .points
                            .iter()
                            .map(|p| p.value.to_bits())
                            .collect::<HashSet<_>>()
                            .len()
                    }
                    other => panic!("{other:?}"),
                })
                .collect()
        };
        assert!(distinct_values(Signal::Steady).iter().all(|n| *n == 1));
        assert!(distinct_values(Signal::Noisy).iter().all(|n| *n == 500));
    }

    #[test]
    fn one_stream_sends_one_chunk_and_declares_each_series_once() {
        let m = measure(Signal::Noisy, TagStyle::Realistic, 10, 42, &ONE_STREAM).unwrap();
        assert_eq!(m.points, 2_000);
        assert_eq!(m.v2.points(), 2_000);
        assert_eq!(m.v2.refused_points, 0);
        assert_eq!(m.v2.chunks.len(), 1);
        assert_eq!(m.v2.chunks[0].channels, SERIES);
        assert_eq!(m.v2.schemas(), SERIES);
        // At most 100 schemas to a message.
        assert_eq!(m.v2.declarations.len(), 2);

        // The chunk does not carry the tags, so it is the same size whatever they are.
        let unique = measure(Signal::Noisy, TagStyle::Unique, 10, 42, &ONE_STREAM).unwrap();
        assert_eq!(unique.v2_raw, m.v2_raw);
        assert!(unique.v2.declare_raw_bytes() > m.v2.declare_raw_bytes());
        // And the tags make v1 far larger than v2 at one point per series.
        let one = measure(Signal::Steady, TagStyle::Unique, 1, 42, &ONE_STREAM).unwrap();
        assert!(one.saving() > 5.0, "saving {}", one.saving());
    }

    #[test]
    fn four_streams_spread_the_series_over_four_chunks() {
        let opts = BuilderOpts {
            pool_size: 4,
            ..ONE_STREAM
        };
        let m = measure(Signal::Steady, TagStyle::Realistic, 1, 42, &opts).unwrap();
        assert_eq!(m.v2.chunks.len(), 4);
        assert_eq!(m.v2.chunks.iter().map(|c| c.channels).sum::<usize>(), SERIES);
        assert_eq!(m.v2.declarations.len(), 4);
        let row = m.row(
            &match crate::args::parse(["--tag-sweep".to_string()]) {
                Ok(crate::args::Command::Run(args)) => *args,
                other => panic!("{other:?}"),
            },
            &opts,
        );
        assert_eq!(row.get("mode"), Some("tag-sweep"));
        assert_eq!(
            row.get("key"),
            Some("tag-sweep/steady/realistic/points-per-series=1/seed=42")
        );
        assert_eq!(row.get("workload"), Some("steady f64 + 10 realistic tags"));
        assert_eq!(row.get("v2_chunks"), Some("4"));
        assert_eq!(row.get("declare_schemas"), Some("200"));
    }
}

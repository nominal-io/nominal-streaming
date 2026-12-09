//! Seeded, deterministic adversarial data generator and encoding/streaming benchmark (RFC §7.2).
//!
//! Usage:
//! - Offline encode/size/compression comparison (v1 raw + zstd-1 vs v2 columnar raw):
//!   `cargo run --release --example v2_bench -- --profile all --points 50000 --seed 42`
//! - Live end-to-end streaming run (requires explicit `NOMINAL_API_URL` or `--api-url`,
//!   `NOMINAL_TOKEN`, and `NOMINAL_DATASET_RID`; there is no production URL fallback):
//!   `cargo run --release --example v2_bench -- --live --transport v2-grpc --profile noisy-signals --points 100000`
//! - Bounded live sweep with fresh values, 4 producers, CSV output:
//!   `cargo run --release --example v2_bench -- --sweep pool --producers 4 --warmup-secs 2 --steady-secs 10 --csv out.csv --label run1`
//!
//! Run with `--help` for all flags. Exit codes: 0 success, 1 fatal runtime error, 2 invalid
//! flags/env, 4 sweep stopped early.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

use conjure_object::BearerToken;
use conjure_object::ResourceIdentifier;
use nominal_api::tonic::google::protobuf::Timestamp;
use nominal_api::tonic::io::nominal::scout::api::proto::array_points::ArrayType;
use nominal_api::tonic::io::nominal::scout::api::proto::points::PointsType;
use nominal_api::tonic::io::nominal::scout::api::proto::ArrayPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::Channel;
use nominal_api::tonic::io::nominal::scout::api::proto::DoubleArrayPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::DoubleArrayPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoint;
use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoints;
use nominal_api::tonic::io::nominal::scout::api::proto::IntegerPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::IntegerPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::Points;
use nominal_api::tonic::io::nominal::scout::api::proto::Series;
use nominal_api::tonic::io::nominal::scout::api::proto::StringArrayPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StringArrayPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::StringPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StringPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::StructPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StructPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::WriteRequestNominal;
use nominal_api::tonic::nominal::channel_writer::v2::channel_data;
use nominal_api::tonic::nominal::channel_writer::v2::values;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelData;
use nominal_api::tonic::nominal::channel_writer::v2::DoubleArray;
use nominal_api::tonic::nominal::channel_writer::v2::DoubleArrays;
use nominal_api::tonic::nominal::channel_writer::v2::Doubles;
use nominal_api::tonic::nominal::channel_writer::v2::Ints;
use nominal_api::tonic::nominal::channel_writer::v2::PointData;
use nominal_api::tonic::nominal::channel_writer::v2::StringArray;
use nominal_api::tonic::nominal::channel_writer::v2::StringArrays;
use nominal_api::tonic::nominal::channel_writer::v2::Strings;
use nominal_api::tonic::nominal::channel_writer::v2::Structs;
use nominal_api::tonic::nominal::channel_writer::v2::Values;
use nominal_api::tonic::nominal::channel_writer::v2::WriteChunk;
use nominal_api::tonic::nominal::domains::v1::axis_values;
use nominal_api::tonic::nominal::domains::v1::AxisValues;
use nominal_api::tonic::nominal::domains::v1::TimeAxisValues;
use nominal_streaming::listener::NominalStreamListener;
use nominal_streaming::prelude::*;
use nominal_streaming::stream::NominalDatasetStreamBuilder;
use nominal_streaming::types::IntoPoints;
use prost::Message;

const ZSTD_LEVEL: i32 = 1;
const BASE_EPOCH_SECS: i64 = 1_765_000_000;

/// Deterministic SplitMix64 PRNG so every benchmark profile is 100% reproducible.
#[derive(Clone, Debug)]
struct SeededRng {
    state: u64,
}

impl SeededRng {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn next_range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper.max(1)
    }

    fn next_f64_unit(&mut self) -> f64 {
        ((self.next_u64() >> 11) as f64) * (1.0 / ((1u64 << 53) as f64))
    }

    fn next_utf8_string(&mut self, target_bytes: usize) -> String {
        const ALPHABET: &[char] = &[
            'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', '0', '1', '2', '3', '4', '5', 'é', 'Ω', '🚀',
        ];
        let mut out = String::with_capacity(target_bytes);
        while out.len() < target_bytes {
            let ch = ALPHABET[self.next_range(ALPHABET.len())];
            if out.len() + ch.len_utf8() > target_bytes {
                out.push('x');
            } else {
                out.push(ch);
            }
        }
        out
    }
}

#[derive(Clone, Copy, Debug)]
enum Profile {
    BestCase,
    RandomDoubles,
    NoisySignals,
    IrregularTimestamps,
    HighEntropyStrings,
    MaxArrays,
    RandomStructs,
    ChannelTagChurn,
    TypeFlapping,
    TinyChunks,
    MaxChunks,
    MixedWorstCase,
}

const ALL_PROFILES: &[Profile] = &[
    Profile::BestCase,
    Profile::RandomDoubles,
    Profile::NoisySignals,
    Profile::IrregularTimestamps,
    Profile::HighEntropyStrings,
    Profile::MaxArrays,
    Profile::RandomStructs,
    Profile::ChannelTagChurn,
    Profile::TypeFlapping,
    Profile::TinyChunks,
    Profile::MaxChunks,
    Profile::MixedWorstCase,
];

impl Profile {
    fn name(self) -> &'static str {
        match self {
            Self::BestCase => "best-case",
            Self::RandomDoubles => "random-doubles",
            Self::NoisySignals => "noisy-signals",
            Self::IrregularTimestamps => "irregular-timestamps",
            Self::HighEntropyStrings => "high-entropy-strings",
            Self::MaxArrays => "max-arrays",
            Self::RandomStructs => "random-structs",
            Self::ChannelTagChurn => "channel-tag-churn",
            Self::TypeFlapping => "type-flapping",
            Self::TinyChunks => "tiny-chunks",
            Self::MaxChunks => "max-chunks",
            Self::MixedWorstCase => "mixed-worst-case",
        }
    }

    fn parse(name: &str) -> Option<Self> {
        ALL_PROFILES.iter().copied().find(|p| p.name() == name)
    }
}

fn generate_entries(
    profile: Profile,
    points: usize,
    seed: u64,
) -> Vec<(ChannelDescriptor, PointsType)> {
    let mut rng = SeededRng::new(seed);
    match profile {
        Profile::BestCase => {
            let channels = 4;
            let per_ch = (points / channels).max(1);
            (0..channels)
                .map(|c| {
                    let pts = (0..per_ch)
                        .map(|i| DoublePoint {
                            timestamp: Some(Timestamp {
                                seconds: BASE_EPOCH_SECS + (i as i64) / 1000,
                                nanos: ((i % 1000) * 1_000_000) as i32,
                            }),
                            value: 100.0 + c as f64,
                        })
                        .collect::<Vec<_>>();
                    (
                        ChannelDescriptor::new(format!("const_{c}")),
                        pts.into_points(),
                    )
                })
                .collect()
        }
        Profile::RandomDoubles => {
            let mut pts = Vec::with_capacity(points);
            for i in 0..points {
                let bits = match i % 32 {
                    0 => f64::INFINITY.to_bits(),
                    1 => f64::NEG_INFINITY.to_bits(),
                    2 => 0x7ff8_0000_0000_0001u64 | (rng.next_u64() & 0x0007_ffff_ffff_ffff),
                    3 => rng.next_u64() & 0x000f_ffff_ffff_ffff, // subnormal
                    _ => rng.next_u64(),
                };
                pts.push(DoublePoint {
                    timestamp: Some(Timestamp {
                        seconds: BASE_EPOCH_SECS + (i as i64) / 1000,
                        nanos: ((i % 1000) * 1_000_000) as i32,
                    }),
                    value: f64::from_bits(bits),
                });
            }
            vec![(ChannelDescriptor::new("rand_f64"), pts.into_points())]
        }
        Profile::NoisySignals => {
            let mut walk = 1000.0_f64;
            let mut pts = Vec::with_capacity(points);
            for i in 0..points {
                walk += (rng.next_f64_unit() - 0.5) * 0.01;
                // Inject entropy into low 36 mantissa bits while keeping sign+exponent steady.
                let noisy_bits = (walk.to_bits() & !0x0000_000f_ffff_ffff)
                    | (rng.next_u64() & 0x0000_000f_ffff_ffff);
                pts.push(DoublePoint {
                    timestamp: Some(Timestamp {
                        seconds: BASE_EPOCH_SECS + (i as i64) / 1000,
                        nanos: ((i % 1000) * 1_000_000) as i32,
                    }),
                    value: f64::from_bits(noisy_bits),
                });
            }
            vec![(ChannelDescriptor::new("noisy_signal"), pts.into_points())]
        }
        Profile::IrregularTimestamps => {
            let mut pts = Vec::with_capacity(points);
            let mut sec = BASE_EPOCH_SECS;
            for i in 0..points {
                let ts = match i % 10 {
                    0 => Timestamp {
                        seconds: sec,
                        nanos: 0,
                    }, // duplicate / zero nanos
                    1 => Timestamp {
                        seconds: sec - (rng.next_range(1000) as i64),
                        nanos: (rng.next_range(1_000_000_000)) as i32,
                    }, // out of order
                    2 => Timestamp {
                        seconds: 946_684_800 + (rng.next_range(100_000) as i64),
                        nanos: (rng.next_range(1_000_000_000)) as i32,
                    }, // year 2000 epoch jump
                    _ => {
                        sec += rng.next_range(60) as i64;
                        Timestamp {
                            seconds: sec,
                            nanos: (rng.next_range(1_000_000_000)) as i32,
                        }
                    }
                };
                pts.push(DoublePoint {
                    timestamp: Some(ts),
                    value: i as f64 * 0.1,
                });
            }
            vec![(ChannelDescriptor::new("irregular_ts"), pts.into_points())]
        }
        Profile::HighEntropyStrings => {
            let count = points.clamp(1, 2_000);
            let mut pts = Vec::with_capacity(count);
            for i in 0..count {
                let len = match i % 5 {
                    0 => 16,
                    1 => 128,
                    2 => 512,
                    3 => 2048,
                    _ => 8192,
                };
                pts.push(StringPoint {
                    timestamp: Some(Timestamp {
                        seconds: BASE_EPOCH_SECS + i as i64,
                        nanos: (rng.next_range(1_000_000_000)) as i32,
                    }),
                    value: rng.next_utf8_string(len),
                });
            }
            vec![(
                ChannelDescriptor::new("high_entropy_str"),
                pts.into_points(),
            )]
        }
        Profile::MaxArrays => {
            let count = (points / 500).clamp(1, 200);
            let mut double_arrays = Vec::with_capacity(count);
            let mut string_arrays = Vec::with_capacity(count);
            for i in 0..count {
                let ts = Some(Timestamp {
                    seconds: BASE_EPOCH_SECS + i as i64,
                    nanos: 0,
                });
                let d_vals: Vec<f64> = (0..999).map(|_| rng.next_f64_unit() * 1e6).collect();
                let s_vals: Vec<String> = (0..999).map(|_| rng.next_utf8_string(32)).collect();
                double_arrays.push(DoubleArrayPoint {
                    timestamp: ts,
                    value: d_vals,
                });
                string_arrays.push(StringArrayPoint {
                    timestamp: ts,
                    value: s_vals,
                });
            }
            vec![
                (
                    ChannelDescriptor::new("max_double_arr"),
                    double_arrays.into_points(),
                ),
                (
                    ChannelDescriptor::new("max_string_arr"),
                    string_arrays.into_points(),
                ),
            ]
        }
        Profile::RandomStructs => {
            let count = points.clamp(1, 5_000);
            let mut pts = Vec::with_capacity(count);
            for i in 0..count {
                let k1 = rng.next_utf8_string(8);
                let k2 = rng.next_utf8_string(8);
                let v = rng.next_u64();
                let json = format!(r#"{{"{k1}":{{"{k2}":{v},"idx":{i}}}}}"#);
                pts.push(StructPoint {
                    timestamp: Some(Timestamp {
                        seconds: BASE_EPOCH_SECS + i as i64,
                        nanos: 0,
                    }),
                    json_string: json,
                });
            }
            vec![(ChannelDescriptor::new("rand_struct"), pts.into_points())]
        }
        Profile::ChannelTagChurn => {
            let num_channels = points.clamp(1, 1_200);
            (0..num_channels)
                .map(|i| {
                    let desc = ChannelDescriptor::with_tags(
                        format!("churn_{i}"),
                        [
                            ("run", format!("r_{}", rng.next_u64() % 100_000)),
                            ("sensor", format!("s_{i}")),
                        ],
                    );
                    let pts = vec![DoublePoint {
                        timestamp: Some(Timestamp {
                            seconds: BASE_EPOCH_SECS + i as i64,
                            nanos: 0,
                        }),
                        value: i as f64,
                    }];
                    (desc, pts.into_points())
                })
                .collect()
        }
        Profile::TypeFlapping => {
            let count = (points / 3).max(1);
            let desc = ChannelDescriptor::new("flapping_channel");
            let ints: Vec<IntegerPoint> = (0..count)
                .map(|i| IntegerPoint {
                    timestamp: Some(Timestamp {
                        seconds: BASE_EPOCH_SECS + i as i64,
                        nanos: 1,
                    }),
                    value: i as i64,
                })
                .collect();
            let doubles: Vec<DoublePoint> = (0..count)
                .map(|i| DoublePoint {
                    timestamp: Some(Timestamp {
                        seconds: BASE_EPOCH_SECS + i as i64,
                        nanos: 2,
                    }),
                    value: i as f64 * 0.5,
                })
                .collect();
            let strings: Vec<StringPoint> = (0..count)
                .map(|i| StringPoint {
                    timestamp: Some(Timestamp {
                        seconds: BASE_EPOCH_SECS + i as i64,
                        nanos: 3,
                    }),
                    value: format!("val_{i}"),
                })
                .collect();
            vec![
                (desc.clone(), ints.into_points()),
                (desc.clone(), doubles.into_points()),
                (desc, strings.into_points()),
            ]
        }
        Profile::TinyChunks => {
            let count = points.clamp(1, 2_000);
            (0..count)
                .map(|i| {
                    (
                        ChannelDescriptor::new("tiny_ch"),
                        vec![DoublePoint {
                            timestamp: Some(Timestamp {
                                seconds: BASE_EPOCH_SECS + i as i64,
                                nanos: 0,
                            }),
                            value: i as f64,
                        }]
                        .into_points(),
                    )
                })
                .collect()
        }
        Profile::MaxChunks => {
            let channels = (points / 50_000).max(1);
            (0..channels)
                .map(|c| {
                    let pts: Vec<DoublePoint> = (0..50_000)
                        .map(|i| DoublePoint {
                            timestamp: Some(Timestamp {
                                seconds: BASE_EPOCH_SECS + (i as i64) / 1000,
                                nanos: ((i % 1000) * 1_000_000) as i32,
                            }),
                            value: (c * 50_000 + i) as f64,
                        })
                        .collect();
                    (
                        ChannelDescriptor::new(format!("max_ch_{c}")),
                        pts.into_points(),
                    )
                })
                .collect()
        }
        Profile::MixedWorstCase => {
            let sub = (points / 5).max(1);
            let mut entries = Vec::new();
            entries.extend(generate_entries(Profile::RandomDoubles, sub, seed ^ 1));
            entries.extend(generate_entries(Profile::NoisySignals, sub, seed ^ 2));
            entries.extend(generate_entries(
                Profile::IrregularTimestamps,
                sub,
                seed ^ 3,
            ));
            entries.extend(generate_entries(Profile::HighEntropyStrings, sub, seed ^ 4));
            entries.extend(generate_entries(Profile::RandomStructs, sub, seed ^ 5));
            entries
        }
    }
}

fn to_v1_request(entries: &[(ChannelDescriptor, PointsType)]) -> WriteRequestNominal {
    let series = entries
        .iter()
        .map(|(desc, pts)| Series {
            channel: Some(Channel {
                name: desc.name.clone(),
            }),
            tags: desc
                .tags
                .as_ref()
                .map(|t| t.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
                .unwrap_or_default(),
            points: Some(Points {
                points_type: Some(pts.clone()),
            }),
        })
        .collect();
    WriteRequestNominal {
        series,
        session_name: None,
    }
}

fn to_v2_chunk(entries: &[(ChannelDescriptor, PointsType)]) -> WriteChunk {
    let mut channels = Vec::with_capacity(entries.len());
    for (idx, (_, pts)) in entries.iter().enumerate() {
        let schema_id = (idx as u32) + 1;
        let (timestamps, values) = match pts {
            PointsType::DoublePoints(DoublePoints { points }) => (
                points
                    .iter()
                    .map(|p| p.timestamp.unwrap_or_default())
                    .collect(),
                values::Values::Doubles(Doubles {
                    values: points.iter().map(|p| p.value).collect(),
                }),
            ),
            PointsType::StringPoints(StringPoints { points }) => (
                points
                    .iter()
                    .map(|p| p.timestamp.unwrap_or_default())
                    .collect(),
                values::Values::Strings(Strings {
                    values: points.iter().map(|p| p.value.clone()).collect(),
                }),
            ),
            PointsType::IntegerPoints(IntegerPoints { points }) => (
                points
                    .iter()
                    .map(|p| p.timestamp.unwrap_or_default())
                    .collect(),
                values::Values::Ints(Ints {
                    values: points.iter().map(|p| p.value).collect(),
                }),
            ),
            PointsType::StructPoints(StructPoints { points }) => (
                points
                    .iter()
                    .map(|p| p.timestamp.unwrap_or_default())
                    .collect(),
                values::Values::Structs(Structs {
                    values: points.iter().map(|p| p.json_string.clone()).collect(),
                }),
            ),
            PointsType::ArrayPoints(ArrayPoints {
                array_type: Some(ArrayType::DoubleArrayPoints(DoubleArrayPoints { points })),
            }) => (
                points
                    .iter()
                    .map(|p| p.timestamp.unwrap_or_default())
                    .collect(),
                values::Values::DoubleArrays(DoubleArrays {
                    arrays: points
                        .iter()
                        .map(|p| DoubleArray {
                            values: p.value.clone(),
                        })
                        .collect(),
                }),
            ),
            PointsType::ArrayPoints(ArrayPoints {
                array_type: Some(ArrayType::StringArrayPoints(StringArrayPoints { points })),
            }) => (
                points
                    .iter()
                    .map(|p| p.timestamp.unwrap_or_default())
                    .collect(),
                values::Values::StringArrays(StringArrays {
                    arrays: points
                        .iter()
                        .map(|p| StringArray {
                            values: p.value.clone(),
                        })
                        .collect(),
                }),
            ),
            _ => continue,
        };
        channels.push(ChannelData {
            schema_id,
            data: Some(channel_data::Data::Points(PointData {
                axes: Some(AxisValues {
                    domain: Some(axis_values::Domain::Time(TimeAxisValues { timestamps })),
                }),
                values: Some(Values {
                    values: Some(values),
                }),
            })),
        });
    }
    WriteChunk { channels }
}

fn count_points(entries: &[(ChannelDescriptor, PointsType)]) -> usize {
    entries
        .iter()
        .map(|(_, pts)| match pts {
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
        })
        .sum()
}

fn run_offline_profile(profile: Profile, points: usize, seed: u64) {
    let entries = generate_entries(profile, points, seed);
    let actual_points = count_points(&entries);

    let v1_start = Instant::now();
    let v1_req = to_v1_request(&entries);
    let v1_raw = v1_req.encode_to_vec();
    let v1_zstd = zstd::bulk::compress(&v1_raw, ZSTD_LEVEL).expect("zstd compress");
    let v1_ms = v1_start.elapsed().as_secs_f64() * 1000.0;

    let v2_start = Instant::now();
    let v2_chunk = to_v2_chunk(&entries);
    let v2_raw = v2_chunk.encode_to_vec();
    let v2_zstd = zstd::bulk::compress(&v2_raw, ZSTD_LEVEL).expect("zstd compress");
    let v2_ms = v2_start.elapsed().as_secs_f64() * 1000.0;

    let v1_ratio = v1_raw.len() as f64 / v1_zstd.len().max(1) as f64;
    let v2_ratio = v2_raw.len() as f64 / v2_zstd.len().max(1) as f64;
    let raw_saving = v2_raw.len() as f64 / v1_raw.len().max(1) as f64;

    println!(
        "{:<22} {:>8} {:>11} {:>11} {:>6.2}x {:>11} {:>11} {:>6.2}x {:>6.2}x {:>7.1} {:>7.1}",
        profile.name(),
        actual_points,
        v1_raw.len(),
        v1_zstd.len(),
        v1_ratio,
        v2_raw.len(),
        v2_zstd.len(),
        v2_ratio,
        raw_saving,
        v1_ms,
        v2_ms,
    );
}

#[derive(Debug)]
struct LiveErrorTracker {
    v1_errors: AtomicU64,
    v2_errors: AtomicU64,
    samples: Mutex<Vec<String>>,
}

impl LiveErrorTracker {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            v1_errors: AtomicU64::new(0),
            v2_errors: AtomicU64::new(0),
            samples: Mutex::new(Vec::new()),
        })
    }

    fn total_errors(&self) -> u64 {
        self.v1_errors.load(Ordering::Relaxed) + self.v2_errors.load(Ordering::Relaxed)
    }

    fn first_sample(&self) -> Option<String> {
        self.samples.lock().unwrap().first().cloned()
    }
}

impl NominalStreamListener for LiveErrorTracker {
    fn on_error(&self, error: &dyn std::error::Error, _request: &WriteRequestNominal) {
        self.v1_errors.fetch_add(1, Ordering::Relaxed);
        let mut s = self.samples.lock().unwrap();
        if s.len() < 5 {
            s.push(format!("v1: {error}"));
        }
    }

    fn on_v2_error(&self, err: &V2StreamError) {
        self.v2_errors.fetch_add(1, Ordering::Relaxed);
        let mut s = self.samples.lock().unwrap();
        if s.len() < 5 {
            let pts: usize = err.affected_channels.iter().map(|c| c.points).sum();
            s.push(format!(
                "v2 {:?} (code={:?}, pts={pts}): {}",
                err.kind, err.status_code, err.message
            ));
        }
    }
}

/// Exit code: stream failed to build/start, or a fatal runtime error occurred.
const EXIT_FATAL: i32 = 1;
/// Exit code: invalid CLI flags or missing required environment variables.
const EXIT_USAGE: i32 = 2;
/// Exit code: `--sweep` stopped early (server rejection, fallback spill, or stream error).
const EXIT_SWEEP_STOPPED: i32 = 4;

const CSV_HEADER: &str = "label,mode,profile,transport,compression,k,s_bytes,w,producers,fresh,points_acked,points_spilled,points_rejected,bytes_acked,bytes_per_pt,mib_per_s,pts_per_s,chunks_acked,reconnects,p50_ms,p99_ms,errors";

const USAGE: &str = "\
v2_bench: seeded adversarial encoding benchmark and live streaming harness

USAGE:
    v2_bench [OPTIONS]                       offline encode/size/compression comparison
    v2_bench --live [OPTIONS]                live end-to-end streaming run
    v2_bench --sweep [rate|pool|zstd|both]   bounded live rate/concurrency sweep (default: both)

COMMON OPTIONS:
    --profile <name|all>     data profile (default: all)
    --points <usize>         points per profile (default: 50000)
    --seed <u64>             PRNG seed (default: 42)
    -h, --help               print this help and exit 0

LIVE / SWEEP OPTIONS (require explicit NOMINAL_API_URL or --api-url, NOMINAL_TOKEN,
and NOMINAL_DATASET_RID; there is NO production URL fallback):
    --api-url <url>          overrides NOMINAL_API_URL
    --csv <path>             append one CSV row per run/step (header written if file is empty)
    --label <name>           label column value for CSV rows (default: empty)

LIVE-ONLY OPTIONS:
    --transport <v1-http|v2-grpc>        (default: v2-grpc)
    --pool-size <usize>                  K
    --chunk-bytes <usize>                S
    --compression <none|gzip|zstd>

LIVE / SWEEP OPTION:
    --window <usize>                     W (sweep default: V2StreamOpts::default())

SWEEP-ONLY OPTIONS:
    --step-secs <u64>        measurement window per step when --steady-secs is unset (default: 5)
    --steady-secs <u64>      steady-state measurement window per step (overrides --step-secs)
    --warmup-secs <u64>      warmup before the measurement window starts (default: 0)
    --producers <usize>      concurrent producer threads per step (default: 1)
    --batch-size <usize>     points per enqueued batch (default: 5000)
    --channels <usize>       channels per step (default: 8)
    --fresh                  generate fresh noisy doubles per batch (default)
    --replay-template        replay one pre-generated template per channel (best case for
                             deep buffers under zstd; labelled [replay-template] in output)

Reported MiB/s and pts/s in sweeps are steady-state rates over the measurement window
(drain time after the window is reported separately as drain_s). bytes_per_pt uses
whole-run totals.

EXIT CODES:
    0  success
    1  stream failed to build/start, or fatal runtime error
    2  invalid CLI flags or missing required environment variables
    4  --sweep stopped early (server rejection, fallback spill, or error)
";

fn die(msg: &str) -> ! {
    eprintln!("error: {msg}");
    eprintln!("Run with --help for usage.");
    std::process::exit(EXIT_USAGE);
}

struct Cli {
    profile: String,
    points: usize,
    seed: u64,
    live: bool,
    sweep: Option<String>,
    transport: StreamTransport,
    pool_size: Option<usize>,
    window: Option<usize>,
    chunk_bytes: Option<usize>,
    compression: Option<V2Compression>,
    api_url: Option<String>,
    csv: Option<PathBuf>,
    label: String,
    step_secs: u64,
    steady_secs: Option<u64>,
    warmup_secs: u64,
    producers: usize,
    batch_size: usize,
    channels: usize,
    replay_template: bool,
}

fn parse_num<T: std::str::FromStr>(flag: &str, raw: &str) -> T {
    raw.parse()
        .unwrap_or_else(|_| die(&format!("invalid value {raw:?} for {flag}")))
}

fn parse_cli() -> Cli {
    let mut cli = Cli {
        profile: "all".into(),
        points: 50_000,
        seed: 42,
        live: false,
        sweep: None,
        transport: StreamTransport::V2Grpc,
        pool_size: None,
        window: None,
        chunk_bytes: None,
        compression: None,
        api_url: None,
        csv: None,
        label: String::new(),
        step_secs: 5,
        steady_secs: None,
        warmup_secs: 0,
        producers: 1,
        batch_size: 5_000,
        channels: 8,
        replay_template: false,
    };
    // Flags that are only meaningful in a particular mode, recorded to validate after parsing.
    let mut live_only: Vec<&'static str> = Vec::new();
    let mut sweep_only: Vec<&'static str> = Vec::new();
    let mut fresh_given = false;

    let mut args = std::env::args().skip(1).peekable();
    while let Some(arg) = args.next() {
        if arg == "-h" || arg == "--help" {
            print!("{USAGE}");
            std::process::exit(0);
        }
        let Some(flag) = arg.strip_prefix("--") else {
            die(&format!("unexpected argument {arg:?}"));
        };
        // Boolean flags first (no value).
        match flag {
            "live" => {
                cli.live = true;
                continue;
            }
            "fresh" => {
                fresh_given = true;
                sweep_only.push("--fresh");
                continue;
            }
            "replay-template" => {
                cli.replay_template = true;
                sweep_only.push("--replay-template");
                continue;
            }
            "sweep" => {
                // Optional mode value: only consume the next token if it is not another flag.
                let mode = match args.peek() {
                    Some(next) if !next.starts_with('-') => args.next().unwrap(),
                    _ => "both".to_string(),
                };
                if !matches!(mode.as_str(), "rate" | "pool" | "zstd" | "both") {
                    die(&format!(
                        "invalid --sweep mode {mode:?}; use rate, pool, zstd, or both"
                    ));
                }
                cli.sweep = Some(mode);
                continue;
            }
            _ => {}
        }
        let known = matches!(
            flag,
            "profile"
                | "points"
                | "seed"
                | "transport"
                | "pool-size"
                | "window"
                | "chunk-bytes"
                | "compression"
                | "api-url"
                | "csv"
                | "label"
                | "step-secs"
                | "steady-secs"
                | "warmup-secs"
                | "producers"
                | "batch-size"
                | "channels"
        );
        if !known {
            die(&format!("unknown flag {arg:?}"));
        }
        let raw = match args.next() {
            Some(v) if !v.starts_with("--") => v,
            _ => die(&format!("missing value for {arg}")),
        };
        match flag {
            "profile" => cli.profile = raw,
            "points" => cli.points = parse_num(&arg, &raw),
            "seed" => cli.seed = parse_num(&arg, &raw),
            "transport" => {
                live_only.push("--transport");
                cli.transport = match raw.as_str() {
                    "v1-http" => StreamTransport::V1Http,
                    "v2-grpc" => StreamTransport::V2Grpc,
                    other => die(&format!(
                        "unknown --transport {other:?}; use v1-http or v2-grpc"
                    )),
                };
            }
            "pool-size" => {
                live_only.push("--pool-size");
                cli.pool_size = Some(parse_num(&arg, &raw));
            }
            "window" => cli.window = Some(parse_num(&arg, &raw)),
            "chunk-bytes" => {
                live_only.push("--chunk-bytes");
                cli.chunk_bytes = Some(parse_num(&arg, &raw));
            }
            "compression" => {
                live_only.push("--compression");
                cli.compression = Some(match raw.as_str() {
                    "none" => V2Compression::None,
                    "gzip" => V2Compression::Gzip,
                    "zstd" => V2Compression::Zstd,
                    other => die(&format!(
                        "unknown --compression {other:?}; use none, gzip, or zstd"
                    )),
                });
            }
            "api-url" => cli.api_url = Some(raw),
            "csv" => cli.csv = Some(PathBuf::from(raw)),
            "label" => cli.label = raw,
            "step-secs" => {
                sweep_only.push("--step-secs");
                cli.step_secs = parse_num(&arg, &raw);
            }
            "steady-secs" => {
                sweep_only.push("--steady-secs");
                cli.steady_secs = Some(parse_num(&arg, &raw));
            }
            "warmup-secs" => {
                sweep_only.push("--warmup-secs");
                cli.warmup_secs = parse_num(&arg, &raw);
            }
            "producers" => {
                sweep_only.push("--producers");
                cli.producers = parse_num(&arg, &raw);
            }
            "batch-size" => {
                sweep_only.push("--batch-size");
                cli.batch_size = parse_num(&arg, &raw);
            }
            "channels" => {
                sweep_only.push("--channels");
                cli.channels = parse_num(&arg, &raw);
            }
            _ => unreachable!("flag {flag:?} validated above"),
        }
    }

    if cli.live && cli.sweep.is_some() {
        die("--live and --sweep are mutually exclusive");
    }
    if fresh_given && cli.replay_template {
        die("--fresh and --replay-template are mutually exclusive");
    }
    let remote = cli.live || cli.sweep.is_some();
    if !remote {
        for (flag, given) in [
            ("--api-url", cli.api_url.is_some()),
            ("--csv", cli.csv.is_some()),
            ("--label", !cli.label.is_empty()),
            ("--window", cli.window.is_some()),
        ] {
            if given {
                die(&format!("{flag} requires --live or --sweep"));
            }
        }
        if let Some(flag) = live_only.first().or(sweep_only.first()) {
            die(&format!("{flag} requires --live or --sweep"));
        }
    }
    if cli.sweep.is_some() {
        if let Some(flag) = live_only.first() {
            die(&format!("{flag} is only valid with --live"));
        }
    }
    if cli.live {
        if let Some(flag) = sweep_only.first() {
            die(&format!("{flag} is only valid with --sweep"));
        }
    }
    if cli.profile != "all" && Profile::parse(&cli.profile).is_none() {
        die(&format!("unknown --profile {:?}", cli.profile));
    }
    for (flag, zero) in [
        ("--points", cli.points == 0),
        ("--producers", cli.producers == 0),
        ("--batch-size", cli.batch_size == 0),
        ("--channels", cli.channels == 0),
        ("--step-secs", cli.step_secs == 0),
        ("--steady-secs", cli.steady_secs == Some(0)),
        ("--pool-size", cli.pool_size == Some(0)),
        ("--window", cli.window == Some(0)),
        ("--chunk-bytes", cli.chunk_bytes == Some(0)),
    ] {
        if zero {
            die(&format!("{flag} must be greater than zero"));
        }
    }
    cli
}

/// Reads required live settings. Never falls back to a default (e.g. production) URL.
fn live_env(cli: &Cli) -> (BearerToken, ResourceIdentifier, String) {
    let non_empty = |v: Option<String>| v.filter(|s| !s.trim().is_empty());
    let api_url =
        non_empty(cli.api_url.clone()).or_else(|| non_empty(std::env::var("NOMINAL_API_URL").ok()));
    let token = non_empty(std::env::var("NOMINAL_TOKEN").ok());
    let dataset = non_empty(std::env::var("NOMINAL_DATASET_RID").ok());

    let mut missing = Vec::new();
    if api_url.is_none() {
        missing.push("NOMINAL_API_URL (or --api-url <url>)");
    }
    if token.is_none() {
        missing.push("NOMINAL_TOKEN");
    }
    if dataset.is_none() {
        missing.push("NOMINAL_DATASET_RID");
    }
    if !missing.is_empty() {
        eprintln!(
            "error: --live/--sweep requires explicit configuration; missing or empty: {}",
            missing.join(", ")
        );
        eprintln!("(no production URL fallback is applied)");
        std::process::exit(EXIT_USAGE);
    }
    let token = BearerToken::new(&token.unwrap()).unwrap_or_else(|_| die("invalid NOMINAL_TOKEN"));
    let dataset_rid = ResourceIdentifier::new(&dataset.unwrap())
        .unwrap_or_else(|_| die("invalid NOMINAL_DATASET_RID"));
    (token, dataset_rid, api_url.unwrap())
}

fn build_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|e| {
            eprintln!("error: failed to build tokio runtime: {e}");
            std::process::exit(EXIT_FATAL);
        })
}

fn compression_name(c: V2Compression) -> &'static str {
    match c {
        V2Compression::Gzip => "gzip",
        V2Compression::Zstd => "zstd",
        _ => "none",
    }
}

fn fmt_bytes(b: usize) -> String {
    if b >= 1024 * 1024 && b.is_multiple_of(1024 * 1024) {
        format!("{}M", b / (1024 * 1024))
    } else if b >= 1024 && b.is_multiple_of(1024) {
        format!("{}K", b / 1024)
    } else {
        format!("{b}")
    }
}

fn csv_escape(field: &str) -> String {
    if field.contains([',', '"', '\n']) {
        format!("\"{}\"", field.replace('"', "\"\""))
    } else {
        field.to_string()
    }
}

/// One CSV row per run/step; field order matches [`CSV_HEADER`].
struct CsvRow {
    label: String,
    mode: String,
    profile: String,
    transport: &'static str,
    compression: String,
    k: String,
    s_bytes: String,
    w: String,
    producers: usize,
    fresh: bool,
    points_acked: u64,
    points_spilled: u64,
    points_rejected: u64,
    bytes_acked: u64,
    mib_per_s: f64,
    pts_per_s: f64,
    chunks_acked: String,
    reconnects: String,
    p50_ms: f64,
    p99_ms: f64,
    errors: u64,
}

fn open_csv(path: &Path) {
    // Validate writability and write the header up-front so a bad path fails before any load.
    if let Err(e) = append_csv_line(path, None) {
        die(&format!("cannot open --csv {}: {e}", path.display()));
    }
}

fn append_csv_line(path: &Path, row: Option<&CsvRow>) -> std::io::Result<()> {
    let mut f = OpenOptions::new().create(true).append(true).open(path)?;
    if f.metadata()?.len() == 0 {
        writeln!(f, "{CSV_HEADER}")?;
    }
    if let Some(r) = row {
        let bytes_per_pt = r.bytes_acked as f64 / r.points_acked.max(1) as f64;
        writeln!(
            f,
            "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{:.4},{:.4},{:.1},{},{},{:.2},{:.2},{}",
            csv_escape(&r.label),
            csv_escape(&r.mode),
            csv_escape(&r.profile),
            r.transport,
            r.compression,
            r.k,
            r.s_bytes,
            r.w,
            r.producers,
            r.fresh,
            r.points_acked,
            r.points_spilled,
            r.points_rejected,
            r.bytes_acked,
            bytes_per_pt,
            r.mib_per_s,
            r.pts_per_s,
            r.chunks_acked,
            r.reconnects,
            r.p50_ms,
            r.p99_ms,
            r.errors,
        )?;
    }
    Ok(())
}

fn write_csv_row(path: Option<&Path>, row: &CsvRow) {
    if let Some(path) = path {
        if let Err(e) = append_csv_line(path, Some(row)) {
            eprintln!("error: failed to append CSV row to {}: {e}", path.display());
            std::process::exit(EXIT_FATAL);
        }
    }
}

fn dur_ms(d: Option<Duration>) -> f64 {
    d.map(|d| d.as_secs_f64() * 1000.0).unwrap_or(0.0)
}

#[allow(clippy::too_many_arguments)]
fn run_live_one(
    rt: &tokio::runtime::Runtime,
    token: &BearerToken,
    dataset_rid: &ResourceIdentifier,
    api_url: &str,
    profile: Profile,
    points: usize,
    seed: u64,
    transport: StreamTransport,
    v2_opts: &V2StreamOpts,
    csv: Option<&Path>,
    label: &str,
) -> bool {
    let entries = generate_entries(profile, points, seed);
    let actual_points = count_points(&entries);
    let est_raw_bytes = match transport {
        StreamTransport::V1Http => to_v1_request(&entries).encoded_len(),
        _ => to_v2_chunk(&entries).encoded_len(),
    };

    let tracker = LiveErrorTracker::new();
    let opts = NominalStreamOpts::default()
        .with_base_api_url(api_url.to_string())
        .with_transport(transport)
        .with_v2_opts(v2_opts.clone())
        .with_max_request_delay(if matches!(profile, Profile::TinyChunks) {
            Duration::from_millis(1)
        } else {
            Duration::from_millis(100)
        });

    let start = Instant::now();
    let stream = NominalDatasetStreamBuilder::new()
        .stream_to_core(token.clone(), dataset_rid.clone(), rt.handle().clone())
        .with_options(opts)
        .add_listener(tracker.clone())
        .build();

    for (desc, pts) in entries {
        stream.enqueue(&desc, pts);
    }
    stream.flush();
    let elapsed = start.elapsed();
    let secs = elapsed.as_secs_f64().max(1e-9);

    if let Some(m) = stream.v2_metrics() {
        let b_per_pt = m.bytes_acked as f64 / m.points_acked.max(1) as f64;
        let mib_per_s = (m.bytes_acked as f64 / (1024.0 * 1024.0)) / secs;
        let pts_per_s = m.points_acked as f64 / secs;
        let p50_ms = dur_ms(m.ack_latency_p50);
        let p99_ms = dur_ms(m.ack_latency_p99);
        println!(
            "{:<22} {:<7} {:>8} {:>8} {:>8} {:>10} {:>8.2} {:>7.2} {:>9.0} {:>5} {:>4} {:>7.1} {:>7.1} {:>4}",
            profile.name(),
            format!("v2-{}", compression_name(v2_opts.compression)),
            m.points_acked,
            m.points_spilled_to_fallback,
            m.points_rejected,
            m.bytes_acked,
            b_per_pt,
            mib_per_s,
            pts_per_s,
            m.chunks_acked,
            m.reconnects,
            p50_ms,
            p99_ms,
            tracker.total_errors(),
        );
        if m.points_spilled_to_fallback > 0 {
            println!(
                "  !! points_spilled_to_fallback={} ({})",
                m.points_spilled_to_fallback,
                profile.name()
            );
        }
        write_csv_row(
            csv,
            &CsvRow {
                label: label.to_string(),
                mode: "live".into(),
                profile: profile.name().into(),
                transport: "v2-grpc",
                compression: compression_name(v2_opts.compression).into(),
                k: v2_opts.pool_size.to_string(),
                s_bytes: v2_opts.max_chunk_bytes.to_string(),
                w: v2_opts.max_in_flight_per_stream.to_string(),
                producers: 1,
                fresh: true,
                points_acked: m.points_acked,
                points_spilled: m.points_spilled_to_fallback,
                points_rejected: m.points_rejected,
                bytes_acked: m.bytes_acked,
                mib_per_s,
                pts_per_s,
                chunks_acked: m.chunks_acked.to_string(),
                reconnects: m.reconnects.to_string(),
                p50_ms,
                p99_ms,
                errors: tracker.total_errors(),
            },
        );
    } else {
        let mib_per_s = (est_raw_bytes as f64 / (1024.0 * 1024.0)) / secs;
        let pts_per_s = actual_points as f64 / secs;
        let b_per_pt = est_raw_bytes as f64 / actual_points.max(1) as f64;
        println!(
            "{:<22} {:<7} {:>8} {:>8} {:>8} {:>10} {:>8.2} {:>7.2} {:>9.0} {:>5} {:>4} {:>7} {:>7} {:>4}",
            profile.name(),
            "v1-http",
            actual_points,
            "-",
            0,
            est_raw_bytes,
            b_per_pt,
            mib_per_s,
            pts_per_s,
            "-",
            "-",
            "-",
            "-",
            tracker.total_errors(),
        );
        write_csv_row(
            csv,
            &CsvRow {
                label: label.to_string(),
                mode: "live".into(),
                profile: profile.name().into(),
                transport: "v1-http",
                compression: "-".into(),
                k: "-".into(),
                s_bytes: "-".into(),
                w: "-".into(),
                producers: 1,
                fresh: true,
                points_acked: actual_points as u64,
                points_spilled: 0,
                points_rejected: 0,
                bytes_acked: est_raw_bytes as u64,
                mib_per_s,
                pts_per_s,
                chunks_acked: "-".into(),
                reconnects: "-".into(),
                p50_ms: 0.0,
                p99_ms: 0.0,
                errors: tracker.total_errors(),
            },
        );
    }
    if let Some(sample) = tracker.first_sample() {
        println!("  !! error sample ({}): {}", profile.name(), sample);
    }
    let had_errors = tracker.total_errors() > 0;
    drop(stream);
    had_errors
}

/// Returns the process exit code.
fn run_live(cli: &Cli, v2_opts: V2StreamOpts) -> i32 {
    let (token, dataset_rid, api_url) = live_env(cli);
    if let Some(csv) = &cli.csv {
        open_csv(csv);
    }
    let rt = build_runtime();

    println!(
        "{:<22} {:<7} {:>8} {:>8} {:>8} {:>10} {:>8} {:>7} {:>9} {:>5} {:>4} {:>7} {:>7} {:>4}",
        "profile",
        "mode",
        "acked",
        "spill",
        "rej",
        "bytes_ack",
        "B/pt",
        "MiB/s",
        "pts/s",
        "chnk",
        "rcnn",
        "p50ms",
        "p99ms",
        "errs"
    );
    let profiles: Vec<Profile> = if cli.profile == "all" {
        ALL_PROFILES.to_vec()
    } else {
        vec![Profile::parse(&cli.profile).expect("profile validated in parse_cli")]
    };
    let mut any_errors = false;
    for profile in profiles {
        any_errors |= run_live_one(
            &rt,
            &token,
            &dataset_rid,
            &api_url,
            profile,
            cli.points,
            cli.seed,
            cli.transport,
            &v2_opts,
            cli.csv.as_deref(),
            &cli.label,
        );
    }
    if any_errors {
        EXIT_FATAL
    } else {
        0
    }
}

fn sweep_timestamp(idx: usize, base_sec: i64) -> Timestamp {
    Timestamp {
        seconds: base_sec + (idx as i64) / 1000,
        nanos: ((idx % 1000) * 1_000_000) as i32,
    }
}

/// Fresh noisy-double batch: random walk with 36 fresh random mantissa bits per point.
fn fresh_noisy_batch(
    rng: &mut SeededRng,
    walk: &mut f64,
    base_sec: i64,
    n: usize,
) -> Vec<DoublePoint> {
    (0..n)
        .map(|i| {
            *walk += (rng.next_f64_unit() - 0.5) * 0.01;
            let noisy_bits = (walk.to_bits() & !0x0000_000f_ffff_ffff)
                | (rng.next_u64() & 0x0000_000f_ffff_ffff);
            DoublePoint {
                timestamp: Some(sweep_timestamp(i, base_sec)),
                value: f64::from_bits(noisy_bits),
            }
        })
        .collect()
}

struct SweepStep {
    label: String,
    mode: String,
    target_pts_per_sec: Option<u64>,
    pool_size: usize,
    chunk_bytes: usize,
    window: usize,
    compression: V2Compression,
}

/// Safe, bounded rate & concurrency sweep against a live backend.
/// Stops immediately if any step observes server rejections, fallback spills, or v2 errors.
/// Returns the process exit code.
fn run_sweep(cli: &Cli) -> i32 {
    let (token, dataset_rid, api_url) = live_env(cli);
    if let Some(csv) = &cli.csv {
        open_csv(csv);
    }
    let rt = build_runtime();

    let channels = cli.channels;
    let batch_size = cli.batch_size;
    let producers = cli.producers;
    let fresh = !cli.replay_template;
    let window_secs = cli.steady_secs.unwrap_or(cli.step_secs);
    let warmup_secs = cli.warmup_secs;
    let default_window = V2StreamOpts::default().max_in_flight_per_stream;
    let w = cli.window.unwrap_or(default_window);
    let values_tag = if fresh { "fresh" } else { "replay-template" };

    let channel_descs: Vec<ChannelDescriptor> = (0..channels)
        .map(|c| ChannelDescriptor::new(format!("sweep_noisy_{c}")))
        .collect();
    // Template replay (opt-in best case): one pre-generated batch per channel, re-stamped per send.
    let templates: Vec<Vec<DoublePoint>> = if fresh {
        Vec::new()
    } else {
        let mut rng = SeededRng::new(cli.seed);
        (0..channels)
            .map(|c| {
                let mut walk = 1000.0_f64 + c as f64;
                fresh_noisy_batch(&mut rng, &mut walk, BASE_EPOCH_SECS, batch_size)
            })
            .collect()
    };

    let mode = cli.sweep.as_deref().unwrap_or("both");
    let label_prefix = if fresh { "" } else { " [replay-template]" };

    let run_step = |step: &SweepStep| -> bool {
        let tracker = LiveErrorTracker::new();
        let v2_opts = V2StreamOpts::default()
            .with_pool_size(step.pool_size)
            .with_max_chunk_bytes(step.chunk_bytes)
            .with_max_in_flight_per_stream(step.window)
            .with_compression(step.compression)
            .with_global_byte_budget(128 * 1024 * 1024);
        let opts = NominalStreamOpts::default()
            .with_base_api_url(api_url.clone())
            .with_transport(StreamTransport::V2Grpc)
            .with_v2_opts(v2_opts)
            .with_max_request_delay(Duration::from_millis(50));

        let stream = NominalDatasetStreamBuilder::new()
            .stream_to_core(token.clone(), dataset_rid.clone(), rt.handle().clone())
            .with_options(opts)
            .add_listener(tracker.clone())
            .build();

        let warmup = Duration::from_secs(warmup_secs);
        let window = Duration::from_secs(window_secs);
        let stop = AtomicBool::new(false);
        let counter = AtomicU64::new(0);
        let per_producer_target = step
            .target_pts_per_sec
            .map(|t| (t as f64 / producers as f64).max(1.0));

        // Shadow with references so `move` producer closures only copy handles.
        let stream_ref = &stream;
        let stop_ref = &stop;
        let counter_ref = &counter;
        let tracker_ref = &tracker;
        let descs = &channel_descs;
        let templates = &templates;
        let seed = cli.seed;

        let start = Instant::now();
        let (steady_pts, steady_bytes, steady_secs, tripped) = std::thread::scope(|scope| {
            for p in 0..producers {
                scope.spawn(move || {
                    let mut rng =
                        SeededRng::new(seed ^ (p as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
                    let mut walks: Vec<f64> =
                        (0..channels).map(|c| 1000.0_f64 + c as f64).collect();
                    let mut sent_pts: u64 = 0;
                    while !stop_ref.load(Ordering::Relaxed) {
                        // Globally unique batch index keeps timestamps distinct across producers.
                        let iter = counter_ref.fetch_add(1, Ordering::Relaxed);
                        let ch = (iter as usize) % channels;
                        let base_sec = BASE_EPOCH_SECS + 100_000 + (iter as i64) * 10;
                        let pts = if fresh {
                            fresh_noisy_batch(&mut rng, &mut walks[ch], base_sec, batch_size)
                        } else {
                            let mut pts = templates[ch].clone();
                            for (idx, pt) in pts.iter_mut().enumerate() {
                                pt.timestamp = Some(sweep_timestamp(idx, base_sec));
                            }
                            pts
                        };
                        stream_ref.enqueue(&descs[ch], pts.into_points());
                        sent_pts += batch_size as u64;

                        if let Some(target) = per_producer_target {
                            let desired = Duration::from_secs_f64(sent_pts as f64 / target);
                            if let Some(sleep_for) = desired.checked_sub(start.elapsed()) {
                                if sleep_for >= Duration::from_millis(1) {
                                    std::thread::sleep(sleep_for);
                                }
                            }
                        }
                        if tracker_ref.total_errors() > 0 {
                            stop_ref.store(true, Ordering::Relaxed);
                        }
                    }
                });
            }

            // Sample metrics at the start and end of the steady-state window; stop early on
            // any rejection, fallback spill, or error so a bad step never keeps hammering.
            let mut tripped = false;
            let mut wait_until = |deadline: Instant| {
                while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
                    let left = deadline.saturating_duration_since(Instant::now());
                    std::thread::sleep(left.min(Duration::from_millis(50)));
                    if let Some(m) = stream.v2_metrics() {
                        if m.points_rejected > 0
                            || m.chunks_rejected > 0
                            || m.points_spilled_to_fallback > 0
                            || tracker.total_errors() > 0
                        {
                            tripped = true;
                            stop.store(true, Ordering::Relaxed);
                        }
                    }
                }
            };
            wait_until(start + warmup);
            let begin = if stop.load(Ordering::Relaxed) {
                None
            } else {
                Some((stream.v2_metrics().expect("v2 metrics"), Instant::now()))
            };
            wait_until(start + warmup + window);
            let end = (stream.v2_metrics().expect("v2 metrics"), Instant::now());
            stop.store(true, Ordering::Relaxed);
            let (pts, bytes, secs) = match begin {
                Some((b, t0)) => (
                    end.0.points_acked.saturating_sub(b.points_acked),
                    end.0.bytes_acked.saturating_sub(b.bytes_acked),
                    end.1.duration_since(t0).as_secs_f64().max(1e-9),
                ),
                None => (0, 0, 1.0),
            };
            (pts, bytes, secs, tripped)
        });

        let drain_start = Instant::now();
        stream.flush();
        let drain_secs = drain_start.elapsed().as_secs_f64();
        let m = stream.v2_metrics().expect("v2 metrics");

        let b_per_pt = m.bytes_acked as f64 / m.points_acked.max(1) as f64;
        let mib_per_s = (steady_bytes as f64 / (1024.0 * 1024.0)) / steady_secs;
        let pts_per_s = steady_pts as f64 / steady_secs;
        let p50_ms = dur_ms(m.ack_latency_p50);
        let p99_ms = dur_ms(m.ack_latency_p99);
        println!(
            "{:<42} {:>9} {:>10} {:>8} {:>6} {:>7.2} {:>7.2} {:>10.0} {:>6} {:>4} {:>7.1} {:>7.1} {:>4} {:>8.2}",
            step.label,
            step.target_pts_per_sec
                .map(|v| format!("{v}"))
                .unwrap_or_else(|| "uncapped".into()),
            m.points_acked,
            m.points_spilled_to_fallback,
            m.points_rejected,
            b_per_pt,
            mib_per_s,
            pts_per_s,
            m.chunks_acked,
            m.reconnects,
            p50_ms,
            p99_ms,
            tracker.total_errors(),
            drain_secs,
        );
        write_csv_row(
            cli.csv.as_deref(),
            &CsvRow {
                label: cli.label.clone(),
                mode: step.mode.clone(),
                profile: "sweep-noisy-doubles".into(),
                transport: "v2-grpc",
                compression: compression_name(step.compression).into(),
                k: step.pool_size.to_string(),
                s_bytes: step.chunk_bytes.to_string(),
                w: step.window.to_string(),
                producers,
                fresh,
                points_acked: m.points_acked,
                points_spilled: m.points_spilled_to_fallback,
                points_rejected: m.points_rejected,
                bytes_acked: m.bytes_acked,
                mib_per_s,
                pts_per_s,
                chunks_acked: m.chunks_acked.to_string(),
                reconnects: m.reconnects.to_string(),
                p50_ms,
                p99_ms,
                errors: tracker.total_errors(),
            },
        );
        let stopped = tripped
            || m.points_rejected > 0
            || m.chunks_rejected > 0
            || m.points_spilled_to_fallback > 0
            || tracker.total_errors() > 0;
        if m.points_spilled_to_fallback > 0 {
            println!(
                "  !! points_spilled_to_fallback={} ({})",
                m.points_spilled_to_fallback, step.label
            );
        }
        if let Some(sample) = tracker.first_sample() {
            println!("  !! error sample ({}): {sample}", step.label);
        }
        drop(stream);
        stopped
    };

    println!(
        "values: {}  producers: {producers}  warmup: {warmup_secs}s  window: {window_secs}s  batch: {batch_size}  channels: {channels}",
        if fresh {
            "FRESH (new noisy doubles per batch)".to_string()
        } else {
            "REPLAY-TEMPLATE (best case: same template per channel; rewards deep buffers under zstd)".to_string()
        }
    );
    println!("MiB/s and pts/s are steady-state over the window; drain_s is flush time afterwards.");
    println!(
        "{:<42} {:>9} {:>10} {:>8} {:>6} {:>7} {:>7} {:>10} {:>6} {:>4} {:>7} {:>7} {:>4} {:>8}",
        "step",
        "target",
        "acked",
        "spill",
        "rej",
        "B/pt",
        "MiB/s",
        "pts/s",
        "chnk",
        "rcnn",
        "p50ms",
        "p99ms",
        "errs",
        "drain_s"
    );

    let mk_step =
        |mode: &str, target: Option<u64>, k: usize, s: usize, comp: V2Compression| -> SweepStep {
            let at = target
                .map(|t| format!(" @{t}"))
                .unwrap_or_else(|| " uncapped".into());
            SweepStep {
                label: format!(
                    "K={k} S={} W={w} {}{at}{label_prefix}",
                    fmt_bytes(s),
                    compression_name(comp)
                ),
                mode: format!("sweep-{mode}-{values_tag}"),
                target_pts_per_sec: target,
                pool_size: k,
                chunk_bytes: s,
                window: w,
                compression: comp,
            }
        };

    const S_1M: usize = 1024 * 1024;
    const S_4M: usize = 4 * S_1M;
    const S_16M: usize = 16 * S_1M;

    let mut steps: Vec<(&str, Vec<SweepStep>)> = Vec::new();
    if mode == "rate" || mode == "both" {
        let targets = [
            Some(25_000),
            Some(100_000),
            Some(250_000),
            Some(500_000),
            Some(1_000_000),
            None,
        ];
        steps.push((
            "rate",
            targets
                .into_iter()
                .map(|t| mk_step("rate", t, 4, S_4M, V2Compression::None))
                .collect(),
        ));
    }
    if mode == "pool" || mode == "both" {
        // Capped at K <= 16 to stay far below staging's 200/pod InflightLimitFilter.
        let configs = [
            (1, S_4M, V2Compression::None),
            (2, S_4M, V2Compression::None),
            (4, S_4M, V2Compression::None),
            (8, S_4M, V2Compression::None),
            (16, S_4M, V2Compression::None),
            (4, S_1M, V2Compression::None),
            (4, S_16M, V2Compression::None),
            (8, S_16M, V2Compression::None),
            (4, S_4M, V2Compression::Gzip),
            (8, S_4M, V2Compression::Gzip),
            (4, S_4M, V2Compression::Zstd),
            (8, S_4M, V2Compression::Zstd),
        ];
        steps.push((
            "pool",
            configs
                .into_iter()
                .map(|(k, s, c)| mk_step("pool", None, k, s, c))
                .collect(),
        ));
    }
    if mode == "zstd" {
        let configs = [
            (1, S_4M),
            (2, S_4M),
            (4, S_4M),
            (8, S_4M),
            (16, S_4M),
            (4, S_1M),
        ];
        steps.push((
            "zstd",
            configs
                .into_iter()
                .map(|(k, s)| mk_step("zstd", None, k, s, V2Compression::Zstd))
                .collect(),
        ));
    }

    for (name, group) in steps {
        for step in &group {
            if run_step(step) {
                println!("Stopping {name} sweep on first rejection, fallback spill, or error.");
                return EXIT_SWEEP_STOPPED;
            }
        }
    }
    0
}

fn main() {
    let cli = parse_cli();

    if cli.sweep.is_some() {
        std::process::exit(run_sweep(&cli));
    }

    if cli.live {
        let mut v2_opts = V2StreamOpts::default();
        if let Some(k) = cli.pool_size {
            v2_opts = v2_opts.with_pool_size(k);
        }
        if let Some(w) = cli.window {
            v2_opts = v2_opts.with_max_in_flight_per_stream(w);
        }
        if let Some(s) = cli.chunk_bytes {
            v2_opts = v2_opts.with_max_chunk_bytes(s);
        }
        if let Some(c) = cli.compression {
            v2_opts = v2_opts.with_compression(c);
        }
        std::process::exit(run_live(&cli, v2_opts));
    }

    println!(
        "{:<22} {:>8} {:>11} {:>11} {:>7} {:>11} {:>11} {:>7} {:>7} {:>7} {:>7}",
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
        "v2_ms"
    );
    if cli.profile == "all" {
        for &profile in ALL_PROFILES {
            run_offline_profile(profile, cli.points, cli.seed);
        }
    } else {
        let profile = Profile::parse(&cli.profile).expect("profile validated in parse_cli");
        run_offline_profile(profile, cli.points, cli.seed);
    }
}
